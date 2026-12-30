//! ACP JSON-RPC over HTTP/SSE client for `codebuddy --serve`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reqwest::Client;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::error::BridgeError;
use crate::sse::SseParser;

/// Hard ceiling for a single unary JSON-RPC call.
const UNARY_TIMEOUT: Duration = Duration::from_secs(60);

/// Model entry reported by CodeBuddy's `session/new` response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvailableModel {
    /// Model ID accepted by `session/set_model`.
    pub id: String,
    /// Display name from CodeBuddy's catalog, when present.
    pub name: Option<String>,
}

/// Account model catalog reported by a `session/new` response.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AvailableModels {
    /// Account's currently selected default model ID, when reported.
    pub current_model: Option<String>,
    /// Models advertised as available for the account.
    pub models: Vec<AvailableModel>,
}

/// Client for the public REST + ACP endpoints of `codebuddy --serve`.
pub struct AcpClient {
    http: Client,
    base_url: String,
    password: Option<String>,
    connection: Mutex<Option<String>>,
    next_id: AtomicU64,
}

/// Streaming SSE response of a JSON-RPC request.
pub struct RpcStream {
    parser: SseParser,
    resp: reqwest::Response,
    eof: bool,
}

impl RpcStream {
    fn new(resp: reqwest::Response) -> Self {
        Self {
            parser: SseParser::default(),
            resp,
            eof: false,
        }
    }

    /// Yield the next JSON-RPC message (notification or response) from the stream.
    pub async fn next_json(&mut self) -> Result<Option<Value>, BridgeError> {
        loop {
            if let Some(event) = self.parser.next_event() {
                if event.data.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<Value>(&event.data) {
                    Ok(value) => return Ok(Some(value)),
                    Err(_) => {
                        tracing::debug!(data = %event.data, "ignoring non-JSON SSE event payload");
                        continue;
                    }
                }
            }
            if self.eof {
                return Ok(None);
            }
            match self.resp.chunk().await? {
                Some(chunk) => self.parser.push(&chunk),
                None => {
                    self.eof = true;
                    if let Some(event) = self.parser.flush() {
                        if let Ok(value) = serde_json::from_str::<Value>(&event.data) {
                            return Ok(Some(value));
                        }
                    }
                    return Ok(None);
                }
            }
        }
    }
}

impl AcpClient {
    /// Create a client pointing at a running `codebuddy --serve` instance.
    pub fn new(base_url: String, password: Option<String>) -> Result<Self, BridgeError> {
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .pool_idle_timeout(Duration::from_secs(90))
            .build()?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
            password: password.filter(|p| !p.is_empty()),
            connection: Mutex::new(None),
            next_id: AtomicU64::new(1),
        })
    }

    /// Base URL of the upstream serve instance.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Create a client for an independent ACP connection to the same serve.
    /// Shares the HTTP connection pool, but gets its own `acp-connection-id`
    /// and JSON-RPC id sequence so CodeBuddy binds a separate AcpAgent and
    /// prompt render loop to this session only.
    pub fn fork(&self) -> Self {
        Self {
            http: self.http.clone(),
            base_url: self.base_url.clone(),
            password: self.password.clone(),
            connection: Mutex::new(None),
            next_id: AtomicU64::new(1),
        }
    }

    /// Probe `GET /api/v1/health`.
    pub async fn health(&self) -> Result<Value, BridgeError> {
        let resp = self
            .common(self.http.get(self.url("/api/v1/health")))
            .timeout(Duration::from_secs(3))
            .send()
            .await?;
        let status = resp.status();
        let text = resp.text().await?;
        if !status.is_success() {
            return Err(BridgeError::UpstreamHttp {
                status: status.as_u16(),
                body: text,
            });
        }
        Ok(serde_json::from_str(&text)?)
    }

    /// Ensure an ACP connection exists and has completed `initialize`.
    pub async fn ensure_connected(&self) -> Result<String, BridgeError> {
        let mut guard = self.connection.lock().await;
        if let Some(id) = guard.as_ref() {
            return Ok(id.clone());
        }

        let resp = self
            .common(self.http.post(self.url("/api/v1/acp/connect")))
            .header("Content-Type", "application/json")
            .body("{}")
            .send()
            .await?;
        let status = resp.status();
        let text = resp.text().await?;
        if !status.is_success() {
            return Err(BridgeError::UpstreamHttp {
                status: status.as_u16(),
                body: text,
            });
        }
        let value: Value = serde_json::from_str(&text)?;
        let conn = value
            .get("connectionId")
            .or_else(|| value.pointer("/data/connectionId"))
            .and_then(Value::as_str)
            .ok_or_else(|| {
                BridgeError::Protocol(format!("missing connectionId in connect response: {text}"))
            })?
            .to_string();

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientInfo": {
                    "name": "codebuddy-bridge",
                    "version": env!("CARGO_PKG_VERSION")
                },
                "clientCapabilities": {
                    "fs": { "readTextFile": false, "writeTextFile": false },
                    "terminal": false
                }
            }
        });
        let resp = self.acp_post(&conn).json(&payload).send().await?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await?;
            return Err(BridgeError::UpstreamHttp {
                status: status.as_u16(),
                body: text,
            });
        }
        let mut stream = RpcStream::new(resp);
        loop {
            match stream.next_json().await? {
                Some(msg) if msg.get("id").and_then(Value::as_u64) == Some(id) => {
                    if let Some(err) = msg.get("error") {
                        return Err(acp_error(err));
                    }
                    break;
                }
                Some(_) => continue,
                None => {
                    return Err(BridgeError::Protocol(
                        "ACP initialize stream ended without a response".to_string(),
                    ));
                }
            }
        }

        tracing::info!(connection_id = %conn, "ACP connection initialized");
        *guard = Some(conn.clone());
        Ok(conn)
    }

    /// Send a unary JSON-RPC request and wait for its result.
    ///
    /// Retries once on a fresh connection when the cached connection id looks
    /// stale (serve restarted), and always gives up after `UNARY_TIMEOUT` so a
    /// hung upstream can never wedge callers that hold locks across the call.
    pub async fn rpc_unary(&self, method: &str, params: Value) -> Result<Value, BridgeError> {
        match self.rpc_unary_once(method, &params).await {
            Err(err) if err.is_connection_lost() => {
                tracing::warn!(method, error = %err, "ACP connection looks stale, reconnecting once");
                self.reset_connection().await;
                self.rpc_unary_once(method, &params).await
            }
            other => other,
        }
    }

    async fn rpc_unary_once(&self, method: &str, params: &Value) -> Result<Value, BridgeError> {
        let work = async {
            let conn = self.ensure_connected().await?;
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let payload = json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params
            });
            let resp = self.acp_post(&conn).json(&payload).send().await?;
            let status = resp.status();
            if !status.is_success() {
                let text = resp.text().await?;
                return Err(BridgeError::UpstreamHttp {
                    status: status.as_u16(),
                    body: text,
                });
            }
            let mut stream = RpcStream::new(resp);
            loop {
                match stream.next_json().await? {
                    Some(msg) if msg.get("id").and_then(Value::as_u64) == Some(id) => {
                        if let Some(err) = msg.get("error") {
                            return Err(acp_error(err));
                        }
                        return Ok(msg.get("result").cloned().unwrap_or(Value::Null));
                    }
                    Some(_) => continue,
                    None => {
                        return Err(BridgeError::Protocol(format!(
                            "ACP {method} stream ended without a response"
                        )));
                    }
                }
            }
        };
        match tokio::time::timeout(UNARY_TIMEOUT, work).await {
            Ok(result) => result,
            Err(_) => Err(BridgeError::Timeout(format!(
                "ACP {method} timed out after {}s",
                UNARY_TIMEOUT.as_secs()
            ))),
        }
    }

    /// Forget the cached connection id so the next call re-initializes.
    async fn reset_connection(&self) {
        let mut guard = self.connection.lock().await;
        *guard = None;
    }

    /// Start a streaming JSON-RPC request; returns its id and SSE message stream.
    ///
    /// Never retried: a prompt that already reached the upstream must not be
    /// replayed. A stale connection id is only dropped so the next call recovers.
    pub async fn rpc_stream(
        &self,
        method: &str,
        params: Value,
    ) -> Result<(u64, RpcStream), BridgeError> {
        let conn = self.ensure_connected().await?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        });
        let resp = match self.acp_post(&conn).json(&payload).send().await {
            Ok(resp) => resp,
            Err(err) => {
                let err = BridgeError::Http(err);
                if err.is_connection_lost() {
                    self.reset_connection().await;
                }
                return Err(err);
            }
        };
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await?;
            let err = BridgeError::UpstreamHttp {
                status: status.as_u16(),
                body: text,
            };
            if err.is_connection_lost() {
                self.reset_connection().await;
            }
            return Err(err);
        }
        Ok((id, RpcStream::new(resp)))
    }

    /// Read the account's available model catalog via a throwaway `session/new`.
    pub async fn list_models(&self, cwd: &str) -> Result<AvailableModels, BridgeError> {
        let result = self
            .rpc_unary("session/new", json!({ "cwd": cwd, "mcpServers": [] }))
            .await?;
        Ok(decode_available_models(&result))
    }

    /// Send a JSON-RPC notification (no id).
    pub async fn notify(&self, method: &str, params: Value) -> Result<(), BridgeError> {
        let conn = self.ensure_connected().await?;
        let payload = json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params
        });
        let resp = self.acp_post(&conn).json(&payload).send().await?;
        let status = resp.status();
        let _ = tokio::time::timeout(Duration::from_secs(5), resp.bytes()).await;
        if !status.is_success() {
            return Err(BridgeError::UpstreamHttp {
                status: status.as_u16(),
                body: String::new(),
            });
        }
        Ok(())
    }

    /// Best-effort close of the ACP connection.
    pub async fn close(&self) {
        let conn = self.connection.lock().await.take();
        if let Some(conn) = conn {
            let req = self
                .common(self.http.delete(self.url("/api/v1/acp")))
                .header("acp-connection-id", &conn)
                .header("Accept", "application/json, text/event-stream")
                .timeout(Duration::from_secs(3));
            let _ = req.send().await;
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }

    fn common(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        let req = req.header("X-CodeBuddy-Request", "1");
        match &self.password {
            Some(password) => req.header("Authorization", format!("Bearer {password}")),
            None => req,
        }
    }

    fn acp_post(&self, connection_id: &str) -> reqwest::RequestBuilder {
        self.common(self.http.post(self.url("/api/v1/acp")))
            .header("acp-connection-id", connection_id)
            .header("Accept", "application/json, text/event-stream")
    }
}

fn acp_error(err: &Value) -> BridgeError {
    if let Some(data) = err.get("data") {
        tracing::debug!(data = %data, "ACP error detail");
    }
    BridgeError::Acp {
        code: err.get("code").and_then(Value::as_i64).unwrap_or(-32000),
        message: err
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("unknown ACP error")
            .to_string(),
    }
}

fn decode_available_models(result: &Value) -> AvailableModels {
    let current_model = result
        .pointer("/models/currentModelId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(str::to_string);
    let mut models: Vec<AvailableModel> = Vec::new();
    if let Some(items) = result
        .pointer("/models/availableModels")
        .and_then(Value::as_array)
    {
        for item in items {
            let Some(id) = item
                .get("modelId")
                .or_else(|| item.get("id"))
                .and_then(Value::as_str)
                .filter(|id| !id.is_empty())
            else {
                continue;
            };
            if models.iter().any(|model| model.id == id) {
                continue;
            }
            models.push(AvailableModel {
                id: id.to_string(),
                name: item.get("name").and_then(Value::as_str).map(str::to_string),
            });
        }
    }
    if models.is_empty() {
        if let Some(current) = &current_model {
            models.push(AvailableModel {
                id: current.clone(),
                name: None,
            });
        }
    }
    AvailableModels {
        current_model,
        models,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_available_models_and_skips_duplicates() {
        let result = json!({
            "models": {
                "currentModelId": "hy4.1-flash",
                "availableModels": [
                    { "modelId": "hy4.1-flash", "name": "Hy4.1 flash" },
                    { "modelId": "glm-5.4", "name": "GLM-5.4" },
                    { "modelId": "hy4.1-flash", "name": "duplicate" },
                    { "name": "missing id" }
                ]
            }
        });
        let decoded = decode_available_models(&result);
        assert_eq!(decoded.current_model.as_deref(), Some("hy4.1-flash"));
        assert_eq!(
            decoded.models,
            vec![
                AvailableModel {
                    id: "hy4.1-flash".to_string(),
                    name: Some("Hy4.1 flash".to_string()),
                },
                AvailableModel {
                    id: "glm-5.4".to_string(),
                    name: Some("GLM-5.4".to_string()),
                },
            ]
        );
    }

    #[test]
    fn falls_back_to_current_model_when_list_missing() {
        let result = json!({ "models": { "currentModelId": "hy4std" } });
        let decoded = decode_available_models(&result);
        assert_eq!(decoded.current_model.as_deref(), Some("hy4std"));
        assert_eq!(
            decoded.models,
            vec![AvailableModel {
                id: "hy4std".to_string(),
                name: None,
            }]
        );
    }
}

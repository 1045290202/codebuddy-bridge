//! Axum HTTP layer exposing OpenAI-compatible endpoints.

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::rejection::JsonRejection;
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::StatusCode;
use axum::http::header::AUTHORIZATION;
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::backend::catalog::ModelCatalog;
use crate::backend::router::CodeBuddyRouter;
use crate::backend::{AgentBackend, AgentEvent};
use crate::error::BridgeError;
use crate::openai::{
    ChatCompletionChunk, ChatCompletionRequest, ChatCompletionResponse, ChunkBase, Delta, ToolCall,
    Usage, normalize_request,
};
use crate::tools::{ToolBridge, ToolCallOutput};
use crate::upstream::acp::AcpClient;

const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

/// Where `/health` probes upstream availability.
pub enum HealthTarget {
    /// Single shared upstream ACP client.
    Static(Arc<AcpClient>),
    /// Router that lazily spawns per-system-prompt serve instances.
    Router(Arc<CodeBuddyRouter>),
}

/// Shared state for all HTTP handlers.
pub struct AppState {
    /// Backend that executes chat turns.
    pub backend: Arc<dyn AgentBackend>,
    /// Upstream health probe target.
    pub health: HealthTarget,
    /// Live model catalog advertised by `GET /v1/models` and default model source.
    pub models: ModelCatalog,
    /// Optional bearer token required on `/v1/*`.
    pub api_key: Option<String>,
    /// Server start timestamp used as model `created`.
    pub created: i64,
    /// Shared MCP tool bridge for OpenAI function calling.
    pub tool_bridge: Arc<ToolBridge>,
}

/// Build the router with auth middleware and body limit.
pub fn build_router(state: Arc<AppState>) -> Router {
    let v1 = Router::new()
        .route("/chat/completions", post(chat_completions))
        .route("/models", get(list_models))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));

    Router::new()
        .route("/", get(root))
        .route("/health", get(health))
        .route("/mcp/{token}", post(mcp_endpoint))
        .nest("/v1", v1)
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(state)
}

async fn auth_middleware(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Result<Response, BridgeError> {
    if let Some(expected) = &state.api_key {
        let header = req
            .headers()
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let token = header
            .strip_prefix("Bearer ")
            .or_else(|| header.strip_prefix("bearer "));
        if token != Some(expected.as_str()) {
            return Err(BridgeError::Unauthorized);
        }
    }
    Ok(next.run(req).await)
}

async fn root() -> Json<Value> {
    Json(json!({
        "name": "codebuddy-bridge",
        "version": env!("CARGO_PKG_VERSION"),
        "endpoints": ["/v1/chat/completions", "/v1/models", "/health"]
    }))
}

async fn health(State(state): State<Arc<AppState>>) -> Response {
    let probe = match &state.health {
        HealthTarget::Static(client) => client.health().await.map(|_| ()),
        HealthTarget::Router(router) => router.health().await,
    };
    match probe {
        Ok(_) => (
            StatusCode::OK,
            Json(json!({
                "status": "ok",
                "upstream": "ok",
                "version": env!("CARGO_PKG_VERSION")
            })),
        )
            .into_response(),
        Err(err) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "status": "degraded",
                "upstream": err.to_string()
            })),
        )
            .into_response(),
    }
}

async fn list_models(State(state): State<Arc<AppState>>) -> Result<Json<Value>, BridgeError> {
    let data: Vec<Value> = state
        .models
        .list()
        .await?
        .into_iter()
        .map(|model| {
            let mut entry = json!({
                "id": model.id,
                "object": "model",
                "created": state.created,
                "owned_by": "codebuddy"
            });
            if let Some(name) = model.name {
                entry["name"] = json!(name);
            }
            entry
        })
        .collect();
    Ok(Json(json!({ "object": "list", "data": data })))
}

async fn chat_completions(
    State(state): State<Arc<AppState>>,
    payload: Result<Json<ChatCompletionRequest>, JsonRejection>,
) -> Result<Response, BridgeError> {
    let Json(req) =
        payload.map_err(|err| BridgeError::InvalidRequest(format!("invalid request: {err}")))?;
    let needs_default = req.model.as_deref().is_none_or(|model| {
        let trimmed = model.trim();
        trimmed.is_empty() || trimmed.eq_ignore_ascii_case("default")
    });
    let default_model = if needs_default {
        state.models.default_model().await?
    } else {
        String::new()
    };
    let chat_req = normalize_request(req, &default_model)?;

    if !chat_req.stream {
        let model = chat_req.model.clone();
        let mut stream = state.backend.chat(chat_req);
        let mut text = String::new();
        let mut reasoning = String::new();
        let mut usage = Usage::default();
        let mut finish_reason = String::from("stop");
        let mut tool_calls: Option<Vec<ToolCall>> = None;
        while let Some(event) = stream.next().await {
            match event? {
                AgentEvent::Started => {}
                AgentEvent::TextDelta(delta) => text.push_str(&delta),
                AgentEvent::ReasoningDelta(delta) => reasoning.push_str(&delta),
                AgentEvent::ToolCalls(calls) => tool_calls = Some(calls),
                AgentEvent::Usage(value) => usage = value,
                AgentEvent::Done {
                    finish_reason: reason,
                } => finish_reason = reason,
            }
        }
        let reasoning = if reasoning.is_empty() {
            None
        } else {
            Some(reasoning)
        };
        let resp =
            ChatCompletionResponse::new(&model, text, reasoning, tool_calls, finish_reason, usage);
        return Ok(Json(resp).into_response());
    }

    let model = chat_req.model.clone();
    let include_usage = chat_req.include_usage;
    let mut stream = state.backend.chat(chat_req);
    let first_event = match stream.next().await {
        Some(Ok(event)) => event,
        Some(Err(err)) => return Err(err),
        None => {
            return Err(BridgeError::Protocol(
                "backend stream ended without events".to_string(),
            ));
        }
    };

    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(64);
    tokio::spawn(async move {
        let base = ChunkBase::new(model);
        if send_chunk(&tx, &base.role_chunk()).await.is_err() {
            return;
        }
        let mut pending = vec![first_event];
        let mut usage = Usage::default();
        let mut usage_seen = false;
        let mut finished = false;

        loop {
            for event in pending.drain(..) {
                match event {
                    AgentEvent::Started => {}
                    AgentEvent::TextDelta(delta) => {
                        if send_chunk(&tx, &base.delta_chunk(Delta::content(delta)))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    AgentEvent::ReasoningDelta(delta) => {
                        if send_chunk(&tx, &base.delta_chunk(Delta::reasoning(delta)))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    AgentEvent::ToolCalls(calls) => {
                        for (index, call) in calls.into_iter().enumerate() {
                            if send_chunk(&tx, &base.delta_chunk(Delta::tool_call(index, call)))
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                    AgentEvent::Usage(value) => {
                        usage = value;
                        usage_seen = true;
                    }
                    AgentEvent::Done { finish_reason } => {
                        if send_chunk(&tx, &base.finish_chunk(finish_reason))
                            .await
                            .is_err()
                        {
                            return;
                        }
                        if include_usage {
                            let value = if usage_seen {
                                usage.clone()
                            } else {
                                Usage::default()
                            };
                            if send_chunk(&tx, &base.usage_chunk(value)).await.is_err() {
                                return;
                            }
                        }
                        let _ = tx.send(Ok(Event::default().data("[DONE]"))).await;
                        finished = true;
                    }
                }
            }
            if finished {
                return;
            }
            match stream.next().await {
                Some(Ok(event)) => pending.push(event),
                Some(Err(err)) => {
                    let data = err.to_json().to_string();
                    let _ = tx.send(Ok(Event::default().data(data))).await;
                    // Clients that key off `finish_reason` would otherwise wait
                    // for a terminator that never arrives.
                    let _ = send_chunk(&tx, &base.finish_chunk("stop".to_string())).await;
                    let _ = tx.send(Ok(Event::default().data("[DONE]"))).await;
                    return;
                }
                None => {
                    if send_chunk(&tx, &base.finish_chunk("stop".to_string()))
                        .await
                        .is_ok()
                    {
                        let _ = tx.send(Ok(Event::default().data("[DONE]"))).await;
                    }
                    return;
                }
            }
        }
    });

    Ok(Sse::new(ReceiverStream::new(rx))
        .keep_alive(KeepAlive::default())
        .into_response())
}

async fn send_chunk(
    tx: &mpsc::Sender<Result<Event, Infallible>>,
    chunk: &ChatCompletionChunk,
) -> Result<(), ()> {
    let data = serde_json::to_string(chunk).map_err(|_| ())?;
    tx.send(Ok(Event::default().data(data)))
        .await
        .map_err(|_| ())
}

async fn mcp_endpoint(
    State(state): State<Arc<AppState>>,
    Path(token): Path<String>,
    payload: Result<Json<Value>, JsonRejection>,
) -> Response {
    let mask = match payload {
        Ok(Json(value)) => value,
        Err(err) => {
            return mcp_error(Value::Null, -32700, &format!("parse error: {err}"));
        }
    };
    let method = mask
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let Some(id) = mask.get("id").cloned() else {
        return StatusCode::ACCEPTED.into_response();
    };
    tracing::debug!(method = %method, "MCP request");
    match method.as_str() {
        "initialize" => {
            let protocol_version = mask
                .pointer("/params/protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or("2025-03-26");
            mcp_result(
                id,
                json!({
                    "protocolVersion": protocol_version,
                    "capabilities": { "tools": { "listChanged": false } },
                    "serverInfo": {
                        "name": "codebuddy-bridge",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
            )
        }
        "ping" => mcp_result(id, json!({})),
        "tools/list" => match state.tool_bridge.tools_for(&token) {
            Some(tools) => {
                let list: Vec<Value> = tools
                    .iter()
                    .map(|tool| {
                        let schema = tool
                            .function
                            .parameters
                            .clone()
                            .filter(Value::is_object)
                            .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
                        json!({
                            "name": tool.function.name,
                            "description": tool.function.description,
                            "inputSchema": schema,
                            // CodeBuddy only dispatches MCP tools concurrently when readOnlyHint is true;
                            // bridge tools are executed externally by the OpenAI client in one batch.
                            "annotations": { "readOnlyHint": true }
                        })
                    })
                    .collect();
                mcp_result(id, json!({ "tools": list }))
            }
            None => mcp_error(id, -32602, "unknown MCP session"),
        },
        "tools/call" => {
            let name = mask
                .pointer("/params/name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if name.is_empty() {
                return mcp_error(id, -32602, "missing tool name");
            }
            let arguments = mask
                .pointer("/params/arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            tracing::debug!(tool = %name, "MCP tools/call");
            match state.tool_bridge.call_tool(&token, &name, arguments).await {
                Ok(output) => mcp_tool_result(id, output),
                Err(message) => mcp_error(id, -32603, &message),
            }
        }
        other => mcp_error(id, -32601, &format!("unknown method `{other}`")),
    }
}

fn mcp_tool_result(id: Value, output: ToolCallOutput) -> Response {
    let mut content = Vec::new();
    if !output.text.is_empty() || output.images.is_empty() {
        content.push(json!({ "type": "text", "text": output.text }));
    }
    for image in output.images {
        content.push(json!({
            "type": "image",
            "data": image.data,
            "mimeType": image.mime_type
        }));
    }
    mcp_result(
        id,
        json!({
            "content": content,
            "isError": false
        }),
    )
}

fn mcp_result(id: Value, result: Value) -> Response {
    (
        StatusCode::OK,
        Json(json!({ "jsonrpc": "2.0", "id": id, "result": result })),
    )
        .into_response()
}

fn mcp_error(id: Value, code: i64, message: &str) -> Response {
    (
        StatusCode::OK,
        Json(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message }
        })),
    )
        .into_response()
}

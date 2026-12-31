//! End-to-end bridge tests against an in-process mock of `codebuddy --serve`.

use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::stream;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use codebuddy_bridge::backend::catalog::ModelCatalog;
use codebuddy_bridge::backend::codebuddy::{CodeBuddyBackend, CodeBuddyBackendConfig};
use codebuddy_bridge::server::{AppState, HealthTarget, build_router};
use codebuddy_bridge::tools::ToolBridge;
use codebuddy_bridge::upstream::acp::AcpClient;

struct MockState {
    prompts: AtomicUsize,
    session_news: AtomicUsize,
    last_prompt_text: Mutex<String>,
    mcp_url: Mutex<Option<String>>,
    mcp_urls: Mutex<Vec<String>>,
    mcp_tools: Mutex<Vec<String>>,
    mcp_readonly_hints: Mutex<Vec<bool>>,
    last_mcp_result: Mutex<Option<Value>>,
    cancels: Mutex<Vec<String>>,
    hang_session_new: bool,
    next_conn: AtomicUsize,
    tool_prompt_used: AtomicBool,
    current_model: String,
    available_models: Vec<Value>,
    config_calls: Mutex<Vec<(String, String)>>,
    default_config_options: Value,
    model_config_options: Option<Value>,
}

impl Default for MockState {
    fn default() -> Self {
        Self {
            prompts: AtomicUsize::new(0),
            session_news: AtomicUsize::new(0),
            last_prompt_text: Mutex::new(String::new()),
            mcp_url: Mutex::new(None),
            mcp_urls: Mutex::new(Vec::new()),
            mcp_tools: Mutex::new(Vec::new()),
            mcp_readonly_hints: Mutex::new(Vec::new()),
            last_mcp_result: Mutex::new(None),
            cancels: Mutex::new(Vec::new()),
            hang_session_new: false,
            next_conn: AtomicUsize::new(0),
            tool_prompt_used: AtomicBool::new(false),
            current_model: "hy4.1-flash".to_string(),
            available_models: vec![
                json!({ "modelId": "hy4.1-flash", "name": "Hy4.1 flash" }),
                json!({ "modelId": "glm-5.4", "name": "GLM-5.4" }),
            ],
            config_calls: Mutex::new(Vec::new()),
            default_config_options: json!([
                {
                    "type": "select",
                    "id": "context_window",
                    "currentValue": "300000",
                    "options": [
                        { "value": "300000", "name": "300K" },
                        { "value": "960000", "name": "960K" }
                    ]
                }
            ]),
            model_config_options: None,
        }
    }
}

async fn spawn_mock() -> (Arc<MockState>, String) {
    spawn_mock_with(MockState::default()).await
}

async fn spawn_mock_with(state: MockState) -> (Arc<MockState>, String) {
    let state = Arc::new(state);
    let app = Router::new()
        .route(
            "/api/v1/health",
            get(|| async { Json(json!({ "data": { "status": "ok" } })) }),
        )
        .route(
            "/api/v1/acp/connect",
            post(|State(state): State<Arc<MockState>>| async move {
                let n = state.next_conn.fetch_add(1, Ordering::SeqCst) + 1;
                Json(json!({ "connectionId": format!("conn-{n}") }))
            }),
        )
        .route("/api/v1/acp", post(mock_acp))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (state, format!("http://{addr}"))
}

async fn mock_acp(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    Json(req): Json<Value>,
) -> Response {
    assert_eq!(
        headers
            .get("x-codebuddy-request")
            .and_then(|v| v.to_str().ok()),
        Some("1")
    );
    assert!(
        headers
            .get("acp-connection-id")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("conn-"))
    );
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    match req
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default()
    {
        "initialize" => sse_many(vec![json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "protocolVersion": 1 }
        })]),
        "session/new" => {
            if state.hang_session_new {
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            let sid = format!(
                "sess-{}",
                state.session_news.fetch_add(1, Ordering::SeqCst) + 1
            );
            if let Some(url) = req
                .pointer("/params/mcpServers/0/url")
                .and_then(Value::as_str)
            {
                *state.mcp_url.lock().unwrap() = Some(url.to_string());
                state.mcp_urls.lock().unwrap().push(url.to_string());
            }
            sse_many(vec![
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid.clone(),
                        "update": { "sessionUpdate": "config_option_update", "configOptions": [] }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "sessionId": sid.clone(),
                        "models": {
                            "currentModelId": state.current_model,
                            "availableModels": state.available_models
                        },
                        "modes": {},
                        "configOptions": state.default_config_options
                    }
                }),
            ])
        }
        "session/set_model" => sse_many(vec![json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "modelId": req.pointer("/params/modelId").cloned().unwrap_or(Value::Null) }
        })]),
        "session/set_config_option" => {
            let config_id = req
                .pointer("/params/configId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let value = req
                .pointer("/params/value")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            state
                .config_calls
                .lock()
                .unwrap()
                .push((config_id.clone(), value));
            let config_options = if config_id == "model" {
                state
                    .model_config_options
                    .clone()
                    .unwrap_or_else(|| state.default_config_options.clone())
            } else {
                state.default_config_options.clone()
            };
            sse_many(vec![json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "configOptions": config_options }
            })])
        }
        "session/prompt" => {
            state.prompts.fetch_add(1, Ordering::SeqCst);
            let sid = req
                .pointer("/params/sessionId")
                .and_then(Value::as_str)
                .unwrap_or("sess-1")
                .to_string();
            let text = req
                .pointer("/params/prompt/0/text")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            *state.last_prompt_text.lock().unwrap() = text.clone();
            let mcp_url = state.mcp_url.lock().unwrap().clone();
            let use_tools =
                mcp_url.is_some() && !state.tool_prompt_used.swap(true, Ordering::SeqCst);
            if let Some(mcp_url) = mcp_url.filter(|_| use_tools) {
                let state = state.clone();
                let events = async_stream::stream! {
                    let http = reqwest::Client::new();
                    if let Ok(resp) = http
                        .post(&mcp_url)
                        .json(&json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "tools/list"
                        }))
                        .send()
                        .await
                    {
                        if let Ok(value) = resp.json::<Value>().await {
                            let names: Vec<String> = value
                                .pointer("/result/tools")
                                .and_then(Value::as_array)
                                .map(|tools| {
                                    tools
                                        .iter()
                                        .filter_map(|tool| {
                                            tool.get("name").and_then(Value::as_str).map(str::to_string)
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            let hints: Vec<bool> = value
                                .pointer("/result/tools")
                                .and_then(Value::as_array)
                                .map(|tools| {
                                    tools
                                        .iter()
                                        .map(|tool| {
                                            tool.pointer("/annotations/readOnlyHint")
                                                .and_then(Value::as_bool)
                                                .unwrap_or(false)
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            *state.mcp_readonly_hints.lock().unwrap() = hints;
                            *state.mcp_tools.lock().unwrap() = names;
                        }
                    }
                    let result_text = match http
                        .post(&mcp_url)
                        .json(&json!({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "method": "tools/call",
                            "params": {
                                "name": "Read",
                                "arguments": { "file_path": "a.txt" }
                            }
                        }))
                        .send()
                        .await
                    {
                        Ok(resp) => match resp.json::<Value>().await {
                            Ok(value) => {
                                *state.last_mcp_result.lock().unwrap() =
                                    value.get("result").cloned();
                                value
                                    .pointer("/result/content/0/text")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string()
                            }
                            Err(err) => format!("mcp result error: {err}"),
                        },
                        Err(err) => format!("mcp error: {err}"),
                    };
                    yield Ok::<_, Infallible>(
                        Event::default().event("message").data(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "session/update",
                                "params": {
                                    "sessionId": sid.clone(),
                                    "update": {
                                        "sessionUpdate": "agent_message_chunk",
                                        "content": {
                                            "type": "text",
                                            "text": format!("tool said: {result_text}")
                                        }
                                    }
                                }
                            })
                            .to_string(),
                        ),
                    );
                    yield Ok(
                        Event::default().event("message").data(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "stopReason": "end_turn",
                                    "_meta": { "codebuddy.ai/finishReason": "stop" }
                                }
                            })
                            .to_string(),
                        ),
                    );
                };
                return Sse::new(events).into_response();
            }
            if text.contains("TRIGGER_COMPACT_STREAM") {
                let msg_chunk = |text: &str, extra: Value| {
                    let mut update = json!({
                        "sessionUpdate": "agent_message_chunk",
                        "content": { "type": "text", "text": text }
                    });
                    for (k, v) in extra.as_object().into_iter().flatten() {
                        update[k] = v.clone();
                    }
                    json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": { "sessionId": sid.clone(), "update": update }
                    })
                };
                return sse_many(vec![
                    msg_chunk("前段", json!({})),
                    msg_chunk(
                        "<conversation_history_summary><summary>LEAKED_SUMMARY",
                        json!({ "_meta": { "codebuddy.ai/isCompactInternal": true } }),
                    ),
                    json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": {
                            "sessionId": sid.clone(),
                            "update": {
                                "sessionUpdate": "agent_thought_chunk",
                                "content": { "type": "text", "text": "LEAKED_THOUGHT" },
                                "_meta": { "codebuddy.ai/isCompactInternal": true }
                            }
                        }
                    }),
                    msg_chunk(
                        "<conversation_history_summary><summary>",
                        json!({ "messageId": "compact-maxtoken-test-123" }),
                    ),
                    msg_chunk(
                        "</summary></conversation_history_summary>",
                        json!({ "_meta": { "codebuddy.ai/isCompactInternal": true } }),
                    ),
                    msg_chunk("后段", json!({})),
                    json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "stopReason": "end_turn",
                            "_meta": { "codebuddy.ai/finishReason": "stop" }
                        }
                    }),
                ]);
            }
            sse_many(vec![
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid.clone(),
                        "update": { "sessionUpdate": "usage_update", "used": 10, "size": 100 }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid.clone(),
                        "update": {
                            "sessionUpdate": "agent_thought_chunk",
                            "content": { "type": "text", "text": "think" }
                        }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid.clone(),
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "你" }
                        }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid.clone(),
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": "好" }
                        }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {
                        "sessionId": sid.clone(),
                        "update": {
                            "sessionUpdate": "usage_update",
                            "used": 30,
                            "size": 100,
                            "_meta": {
                                "codebuddy.ai/messageId": "m1",
                                "usage": {
                                    "prompt_tokens": 10,
                                    "completion_tokens": 5,
                                    "total_tokens": 15
                                }
                            }
                        }
                    }
                }),
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "stopReason": "end_turn",
                        "_meta": { "codebuddy.ai/finishReason": "stop" }
                    }
                }),
            ])
        }
        "session/cancel" => {
            if let Some(session_id) = req.pointer("/params/sessionId").and_then(Value::as_str) {
                state.cancels.lock().unwrap().push(session_id.to_string());
            }
            sse_many(vec![])
        }
        other => sse_many(vec![json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("unknown method {other}") }
        })]),
    }
}

fn sse_many(items: Vec<Value>) -> Response {
    let events = stream::iter(items.into_iter().map(|value| {
        Ok::<_, Infallible>(Event::default().event("message").data(value.to_string()))
    }));
    Sse::new(events).into_response()
}

async fn spawn_bridge(mock_url: &str) -> String {
    spawn_bridge_with_key(mock_url, None).await
}

async fn spawn_bridge_with_key(mock_url: &str, api_key: Option<&str>) -> String {
    spawn_bridge_with_client(mock_url, api_key, |client| {
        ModelCatalog::live_single(client, ".".to_string())
    })
    .await
}

async fn spawn_bridge_with_client(
    mock_url: &str,
    api_key: Option<&str>,
    catalog: impl FnOnce(Arc<AcpClient>) -> ModelCatalog,
) -> String {
    spawn_bridge_with_client_and_idle(mock_url, api_key, Duration::from_secs(5), catalog).await
}

async fn spawn_bridge_with_client_and_idle(
    mock_url: &str,
    api_key: Option<&str>,
    idle_timeout: Duration,
    catalog: impl FnOnce(Arc<AcpClient>) -> ModelCatalog,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let bridge_url = format!("http://{addr}");
    let client = Arc::new(AcpClient::new(mock_url.to_string(), None).unwrap());
    client.ensure_connected().await.unwrap();
    let tool_bridge = Arc::new(ToolBridge::new());
    let backend = Arc::new(CodeBuddyBackend::new(
        client.clone(),
        tool_bridge.clone(),
        CodeBuddyBackendConfig {
            cwd: ".".to_string(),
            idle_timeout,
            session_ttl: Duration::from_secs(60),
            max_sessions: 4,
            embed_system_prompt: true,
            mcp_base_url: bridge_url.clone(),
        },
    ));
    let models = catalog(client.clone());
    let state = Arc::new(AppState {
        backend,
        health: HealthTarget::Static(client),
        models,
        api_key: api_key.map(str::to_string),
        created: codebuddy_bridge::unix_now(),
        tool_bridge,
    });
    let app = build_router(state);
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    bridge_url
}

#[tokio::test]
async fn non_stream_chat_completion() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();

    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "codebuddy/hy4.1-flash",
            "messages": [
                { "role": "system", "content": "be brief" },
                { "role": "user", "content": "hi" }
            ]
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["object"], "chat.completion");
    assert_eq!(body["model"], "hy4.1-flash");
    assert_eq!(body["choices"][0]["message"]["content"], "你好");
    assert_eq!(body["choices"][0]["message"]["reasoning_content"], "think");
    assert_eq!(body["choices"][0]["finish_reason"], "stop");
    assert_eq!(body["usage"]["prompt_tokens"], 10);
    assert_eq!(body["usage"]["completion_tokens"], 5);
    assert_eq!(body["usage"]["total_tokens"], 15);

    assert_eq!(mock.session_news.load(Ordering::SeqCst), 1);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 1);
    let prompt = mock.last_prompt_text.lock().unwrap().clone();
    assert!(prompt.contains("[System Instructions]\nbe brief"));
}

#[tokio::test]
async fn stream_chat_reuses_session_and_emits_usage() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();

    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let first_body: Value = first.json().await.unwrap();
    assert_eq!(first_body["model"], "hy4.1-flash");
    assert_eq!(first_body["choices"][0]["message"]["content"], "你好");

    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "stream_options": { "include_usage": true },
            "messages": [
                { "role": "user", "content": "hi" },
                { "role": "assistant", "content": "你好" },
                { "role": "user", "content": "next" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let text = resp.text().await.unwrap();

    assert!(text.contains("\"role\":\"assistant\""));
    assert!(text.contains("\"content\":\"你\""));
    assert!(text.contains("\"content\":\"好\""));
    assert!(text.contains("\"reasoning_content\":\"think\""));
    assert!(text.contains("\"finish_reason\":\"stop\""));
    assert!(
        text.contains(
            "\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}"
        )
    );
    assert!(text.contains("data: [DONE]"));

    // One session/new for the model catalog default lookup + one chat session.
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 2);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 2);
    assert_eq!(*mock.last_prompt_text.lock().unwrap(), "next");
}

#[tokio::test]
async fn rejects_invalid_requests_with_openai_error() {
    let (_mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();

    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "messages": [{ "role": "assistant", "content": "no user turn" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], "invalid_request_error");
}

#[tokio::test]
async fn lists_live_models_from_upstream_and_caches() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge_with_client(&mock_url, None, |client| {
        ModelCatalog::live_single(client, ".".to_string())
    })
    .await;
    let http = reqwest::Client::new();

    let first = http
        .get(format!("{bridge}/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let body: Value = first.json().await.unwrap();
    assert_eq!(body["object"], "list");
    assert_eq!(body["data"][0]["id"], "hy4.1-flash");
    assert_eq!(body["data"][0]["name"], "Hy4.1 flash");
    assert_eq!(body["data"][1]["id"], "glm-5.4");
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 1);

    let second = http
        .get(format!("{bridge}/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn omitted_model_uses_upstream_current_model() {
    let (mock, mock_url) = spawn_mock_with(MockState {
        current_model: "glm-5.4".to_string(),
        ..MockState::default()
    })
    .await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();

    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({ "messages": [{ "role": "user", "content": "hi" }] }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["model"], "glm-5.4");
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn context_window_budget_pinned_to_max_for_current_model() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();

    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        *mock.config_calls.lock().unwrap(),
        vec![("context_window".to_string(), "960000".to_string())]
    );
}

#[tokio::test]
async fn context_window_budget_reads_post_switch_model_options() {
    let (mock, mock_url) = spawn_mock_with(MockState {
        model_config_options: Some(json!([
            {
                "type": "select",
                "id": "context_window",
                "currentValue": "200000",
                "options": [
                    { "value": "200000", "name": "200K" },
                    { "value": "1000000", "name": "1M" }
                ]
            }
        ])),
        ..MockState::default()
    })
    .await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();

    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "glm-5.4",
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        *mock.config_calls.lock().unwrap(),
        vec![
            ("model".to_string(), "glm-5.4".to_string()),
            ("context_window".to_string(), "1000000".to_string())
        ]
    );
}

#[tokio::test]
async fn context_window_not_sent_for_single_tier_model() {
    let (mock, mock_url) = spawn_mock_with(MockState {
        default_config_options: json!([]),
        ..MockState::default()
    })
    .await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();

    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert!(mock.config_calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn compact_internal_chunks_are_not_forwarded_to_client() {
    let (_mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();

    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "messages": [{ "role": "user", "content": "TRIGGER_COMPACT_STREAM" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(body.contains("前段"), "missing leading text: {body}");
    assert!(body.contains("后段"), "missing trailing text: {body}");
    assert!(
        !body.contains("conversation_history_summary"),
        "leaked summary tag: {body}"
    );
    assert!(
        !body.contains("LEAKED_SUMMARY"),
        "leaked summary body: {body}"
    );
    assert!(
        !body.contains("LEAKED_THOUGHT"),
        "leaked compact thought: {body}"
    );
    assert!(body.contains("\"finish_reason\":\"stop\""));
}

#[tokio::test]
async fn enforces_bearer_token_when_configured() {
    let (_mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge_with_key(&mock_url, Some("secret")).await;
    let http = reqwest::Client::new();

    let unauthorized = http
        .get(format!("{bridge}/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), 401);
    let body: Value = unauthorized.json().await.unwrap();
    assert_eq!(body["error"]["type"], "authentication_error");

    let authorized = http
        .get(format!("{bridge}/v1/models"))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap();
    assert_eq!(authorized.status(), 200);
    let body: Value = authorized.json().await.unwrap();
    assert_eq!(body["data"][0]["id"], "hy4.1-flash");
}

fn read_tools() -> Value {
    json!([{
        "type": "function",
        "function": {
            "name": "Read",
            "description": "read a file",
            "parameters": {
                "type": "object",
                "properties": { "file_path": { "type": "string" } },
                "required": ["file_path"]
            }
        }
    }])
}

fn streamed_tool_call_id(text: &str) -> String {
    text.lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter_map(|data| {
            if data == "[DONE]" {
                return None;
            }
            serde_json::from_str::<Value>(data).ok()
        })
        .find_map(|value| {
            value
                .pointer("/choices/0/delta/tool_calls/0/id")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .expect("tool call id in stream")
}

#[tokio::test]
async fn stream_tool_call_round_trip() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();
    let tools = read_tools();

    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [{ "role": "user", "content": "read a.txt" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let first_text = first.text().await.unwrap();

    let mut call_id = None;
    let mut arguments = None;
    for line in first_text.lines() {
        let Some(data) = line.strip_prefix("data: ") else {
            continue;
        };
        if data == "[DONE]" {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(data) else {
            continue;
        };
        if let Some(tool) = value.pointer("/choices/0/delta/tool_calls/0") {
            call_id = tool.get("id").and_then(Value::as_str).map(str::to_string);
            arguments = tool
                .pointer("/function/arguments")
                .and_then(Value::as_str)
                .map(str::to_string);
        }
    }
    let call_id = call_id.expect("tool call id in stream");
    assert!(call_id.starts_with("call_"));
    assert_eq!(arguments.as_deref(), Some("{\"file_path\":\"a.txt\"}"));
    assert!(first_text.contains("\"finish_reason\":\"tool_calls\""));
    assert!(first_text.contains("data: [DONE]"));

    let mut mcp_tools = Vec::new();
    for _ in 0..50 {
        mcp_tools = mock.mcp_tools.lock().unwrap().clone();
        if !mcp_tools.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(mcp_tools, vec!["Read".to_string()]);
    assert_eq!(mock.mcp_readonly_hints.lock().unwrap().as_slice(), &[true]);
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 1);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 1);

    let second = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [
                { "role": "user", "content": "read a.txt" },
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": "Read",
                            "arguments": "{\"file_path\":\"a.txt\"}"
                        }
                    }]
                },
                { "role": "tool", "tool_call_id": call_id, "content": "FILE_CONTENT" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let second_text = second.text().await.unwrap();
    assert!(second_text.contains("tool said: FILE_CONTENT"));
    assert!(second_text.contains("\"finish_reason\":\"stop\""));
    assert!(second_text.contains("data: [DONE]"));
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 1);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 1);

    let third = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [
                { "role": "user", "content": "read a.txt" },
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": "Read",
                            "arguments": "{\"file_path\":\"a.txt\"}"
                        }
                    }]
                },
                { "role": "tool", "tool_call_id": call_id, "content": "FILE_CONTENT" },
                { "role": "assistant", "content": "tool said: FILE_CONTENT" },
                { "role": "user", "content": "thanks" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(third.status(), 200);
    let third_text = third.text().await.unwrap();
    assert!(third_text.contains("\"content\":\"你\""));
    assert!(third_text.contains("\"finish_reason\":\"stop\""));
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 1);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 2);
    assert_eq!(*mock.last_prompt_text.lock().unwrap(), "thanks");
}

#[tokio::test]
async fn starts_fresh_turn_for_user_message_after_tool_results() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();
    let tools = read_tools();

    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [{ "role": "user", "content": "read a.txt" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let first_text = first.text().await.unwrap();
    let call_id = streamed_tool_call_id(&first_text);

    let second = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [
                { "role": "user", "content": "read a.txt" },
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": "Read",
                            "arguments": "{\"file_path\":\"a.txt\"}"
                        }
                    }]
                },
                { "role": "tool", "tool_call_id": call_id, "content": "FILE_CONTENT" },
                { "role": "user", "content": "then list files" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let second_text = second.text().await.unwrap();
    assert!(second_text.contains("\"finish_reason\":\"stop\""));

    // The user message stays a real user prompt on a fresh session, and the
    // previous suspended tool turn is cancelled to free the serve prompt slot.
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 2);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 2);
    let fresh_prompt = mock.last_prompt_text.lock().unwrap().clone();
    assert!(fresh_prompt.contains("Tool:"));
    assert!(fresh_prompt.contains("FILE_CONTENT"));
    assert!(fresh_prompt.contains("[Current User Message]\nthen list files"));
    assert!(!fresh_prompt.contains("[User message sent while the tool was running]"));
    assert!(mock.last_mcp_result.lock().unwrap().is_none());
}

#[tokio::test]
async fn forwards_tool_result_images_to_mcp() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();
    let tools = read_tools();

    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [{ "role": "user", "content": "look at a.png" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let first_text = first.text().await.unwrap();
    let call_id = streamed_tool_call_id(&first_text);

    let second = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [
                { "role": "user", "content": "look at a.png" },
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": "Read",
                            "arguments": "{\"file_path\":\"a.txt\"}"
                        }
                    }]
                },
                {
                    "role": "tool",
                    "tool_call_id": call_id,
                    "content": [
                        { "type": "text", "text": "screenshot" },
                        {
                            "type": "image_url",
                            "image_url": { "url": "data:image/png;base64,QUJD" }
                        }
                    ]
                }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let second_text = second.text().await.unwrap();
    assert!(second_text.contains("screenshot"));
    assert!(second_text.contains("\"finish_reason\":\"stop\""));

    let mcp_result = mock
        .last_mcp_result
        .lock()
        .unwrap()
        .clone()
        .expect("mcp result");
    let content = mcp_result["content"].as_array().expect("content array");
    let text_block = content
        .iter()
        .find(|block| block["type"] == "text")
        .expect("text block");
    let text = text_block["text"].as_str().unwrap();
    assert!(text.contains("screenshot"));
    let images: Vec<&Value> = content
        .iter()
        .filter(|block| block["type"] == "image")
        .collect();
    assert_eq!(images.len(), 1);
    assert_eq!(images[0]["mimeType"], "image/png");
    assert_eq!(images[0]["data"], "QUJD");
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 1);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 1);
}

fn assistant_read_call(id: &str) -> Value {
    json!({
        "role": "assistant",
        "content": "",
        "tool_calls": [{
            "id": id,
            "type": "function",
            "function": { "name": "Read", "arguments": "{\"file_path\":\"a.txt\"}" }
        }]
    })
}

#[tokio::test]
async fn compaction_fork_and_preserved_tool_result_do_not_break() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();
    let tools = read_tools();

    // 1. Normal tool call suspends the upstream prompt on an MCP call.
    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [{ "role": "user", "content": "read a.txt" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let call_id = streamed_tool_call_id(&first.text().await.unwrap());

    // 2. Compaction fork request: full history ending in tool results plus an
    // internal compaction instruction user message. It must NOT resume the
    // suspended tool turn or deliver the instruction as tool output.
    let compact_instruction = "CRITICAL: Respond with TEXT ONLY. This message is an internal compaction instruction, not user-authored conversation content. Create a detailed summary.";
    let fork_resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [
                { "role": "user", "content": "read a.txt" },
                assistant_read_call(&call_id),
                { "role": "tool", "tool_call_id": call_id, "content": "FILE_CONTENT" },
                { "role": "user", "content": compact_instruction }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(fork_resp.status(), 200);
    let fork_text = fork_resp.text().await.unwrap();
    assert!(fork_text.contains("\"finish_reason\":\"stop\""));
    assert!(mock.last_mcp_result.lock().unwrap().is_none());
    let fork_prompt = mock.last_prompt_text.lock().unwrap().clone();
    assert!(fork_prompt.contains("FILE_CONTENT"));
    assert!(fork_prompt.contains(compact_instruction));
    assert!(!fork_prompt.contains("[User message sent while the tool was running]"));

    // 3. Post-compaction main request with preserved segment ending in the old
    // tool result. Previously failed with 400 `no pending tool call`.
    let summary = "This session is being continued from a previous conversation. Summary: SUMMARY_MARKER continue trading task.";
    let cont_resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [
                { "role": "user", "content": summary },
                assistant_read_call(&call_id),
                { "role": "tool", "tool_call_id": call_id, "content": "FILE_CONTENT" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(cont_resp.status(), 200);
    let cont_text = cont_resp.text().await.unwrap();
    assert!(cont_text.contains("\"finish_reason\":\"stop\""));
    assert!(cont_text.contains("\"content\":\"你\""));
    let cont_prompt = mock.last_prompt_text.lock().unwrap().clone();
    assert!(cont_prompt.contains("Tool:"));
    assert!(cont_prompt.contains("FILE_CONTENT"));
    assert!(cont_prompt.contains("[Current Instruction]"));
    assert_eq!(cont_prompt.matches("SUMMARY_MARKER").count(), 1);
}

#[tokio::test]
async fn rewritten_history_with_pending_tool_id_starts_fresh() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();
    let tools = read_tools();

    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [{ "role": "user", "content": "read a.txt" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let call_id = streamed_tool_call_id(&first.text().await.unwrap());

    // The tool_call_id is still pending in bridge memory, but the client rewrote
    // the preceding history (e.g. compaction). Must not resume the old context.
    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [
                { "role": "user", "content": "SUMMARY_ONLY" },
                assistant_read_call(&call_id),
                { "role": "tool", "tool_call_id": call_id, "content": "FILE_CONTENT" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.text().await.unwrap();
    assert!(body.contains("\"finish_reason\":\"stop\""));
    assert!(mock.last_mcp_result.lock().unwrap().is_none());
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 2);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn non_stream_tool_call_round_trip() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();
    let tools = read_tools();

    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "tools": &tools,
            "messages": [{ "role": "user", "content": "read a.txt" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let first_body: Value = first.json().await.unwrap();
    assert_eq!(first_body["choices"][0]["finish_reason"], "tool_calls");
    let tool_call = &first_body["choices"][0]["message"]["tool_calls"][0];
    assert_eq!(tool_call["type"], "function");
    assert_eq!(tool_call["function"]["name"], "Read");
    assert_eq!(
        tool_call["function"]["arguments"],
        "{\"file_path\":\"a.txt\"}"
    );
    let call_id = tool_call["id"].as_str().unwrap().to_string();

    let second = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "tools": &tools,
            "messages": [
                { "role": "user", "content": "read a.txt" },
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": "Read",
                            "arguments": "{\"file_path\":\"a.txt\"}"
                        }
                    }]
                },
                { "role": "tool", "tool_call_id": call_id, "content": "FILE_CONTENT" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let second_body: Value = second.json().await.unwrap();
    assert_eq!(
        second_body["choices"][0]["message"]["content"],
        "tool said: FILE_CONTENT"
    );
    assert_eq!(second_body["choices"][0]["finish_reason"], "stop");
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 1);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn session_reuse_tolerates_injected_user_context() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();

    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let first_body: Value = first.json().await.unwrap();
    assert_eq!(first_body["choices"][0]["message"]["content"], "你好");

    let second = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "messages": [
                {
                    "role": "user",
                    "content": "<system-reminder>\ncontext block\n</system-reminder>\nhi"
                },
                { "role": "assistant", "content": "你好" },
                { "role": "user", "content": "next" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let second_body: Value = second.json().await.unwrap();
    assert_eq!(second_body["choices"][0]["message"]["content"], "你好");
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 1);
    assert_eq!(mock.prompts.load(Ordering::SeqCst), 2);
    assert_eq!(*mock.last_prompt_text.lock().unwrap(), "next");
}

#[tokio::test]
async fn sessions_on_same_backend_share_one_mcp_url() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();
    let tools = read_tools();

    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [{ "role": "user", "content": "read a.txt" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let first_text = first.text().await.unwrap();
    let call_id = streamed_tool_call_id(&first_text);

    let second = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [
                { "role": "user", "content": "read a.txt" },
                {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": "Read",
                            "arguments": "{\"file_path\":\"a.txt\"}"
                        }
                    }]
                },
                { "role": "tool", "tool_call_id": call_id, "content": "FILE_CONTENT" }
            ]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let _ = second.text().await.unwrap();

    let third = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [{ "role": "user", "content": "another task" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(third.status(), 200);
    let _ = third.text().await.unwrap();

    assert_eq!(mock.session_news.load(Ordering::SeqCst), 2);
    let urls = mock.mcp_urls.lock().unwrap().clone();
    assert_eq!(urls.len(), 2);
    assert_eq!(urls[0], urls[1]);
    assert!(urls[0].contains("/mcp/serve-"));
}

#[tokio::test]
async fn session_preparation_timeout_returns_gateway_timeout() {
    let (mock, mock_url) = spawn_mock_with(MockState {
        hang_session_new: true,
        ..MockState::default()
    })
    .await;
    let bridge =
        spawn_bridge_with_client_and_idle(&mock_url, None, Duration::from_millis(200), |client| {
            ModelCatalog::live_single(client, ".".to_string())
        })
        .await;
    let http = reqwest::Client::new();

    let resp = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "messages": [{ "role": "user", "content": "hi" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 504);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["error"]["type"], "timeout_error");
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn new_session_cancels_abandoned_suspended_turn() {
    let (mock, mock_url) = spawn_mock().await;
    let bridge = spawn_bridge(&mock_url).await;
    let http = reqwest::Client::new();
    let tools = read_tools();

    let first = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [{ "role": "user", "content": "read a.txt" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    let first_text = first.text().await.unwrap();
    assert!(first_text.contains("\"finish_reason\":\"tool_calls\""));

    let second = http
        .post(format!("{bridge}/v1/chat/completions"))
        .json(&json!({
            "model": "hy4.1-flash",
            "stream": true,
            "tools": &tools,
            "messages": [{ "role": "user", "content": "another task" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 200);
    let second_text = second.text().await.unwrap();
    assert!(second_text.contains("\"finish_reason\":\"stop\""));
    assert_eq!(mock.session_news.load(Ordering::SeqCst), 2);
    assert!(
        mock.cancels
            .lock()
            .unwrap()
            .iter()
            .any(|session_id| session_id == "sess-1")
    );
}

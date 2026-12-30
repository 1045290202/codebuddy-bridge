//! OpenAI-compatible request/response models and request normalization.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::BridgeError;
use crate::unix_now;

/// `POST /v1/chat/completions` request body.
#[derive(Debug, Clone, Deserialize)]
pub struct ChatCompletionRequest {
    /// Requested model ID; missing or `"default"` uses the configured default.
    #[serde(default)]
    pub model: Option<String>,
    /// Conversation messages in OpenAI format.
    pub messages: Vec<ChatMessage>,
    /// When true, stream the response as SSE.
    #[serde(default)]
    pub stream: bool,
    /// Streaming-specific options.
    #[serde(default)]
    pub stream_options: Option<StreamOptions>,
    /// Caller-provided user identifier used for session affinity.
    #[serde(default)]
    pub user: Option<String>,
    /// Accepted for OpenAI compatibility, ignored by the bridge.
    #[serde(default)]
    pub max_tokens: Option<u32>,
    /// Accepted for OpenAI compatibility, ignored by the bridge.
    #[serde(default)]
    pub max_completion_tokens: Option<u32>,
    /// Function tools exposed to the model.
    #[serde(default)]
    pub tools: Option<Vec<ToolDefinition>>,
    /// Any other fields (temperature, tool_choice, ...) are accepted and ignored.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// OpenAI `stream_options`.
#[derive(Debug, Clone, Deserialize)]
pub struct StreamOptions {
    /// Emit a final usage-only chunk when streaming.
    #[serde(default)]
    pub include_usage: bool,
}

/// One OpenAI chat message.
#[derive(Debug, Clone, Deserialize)]
pub struct ChatMessage {
    /// Role: `system`, `developer`, `user`, `assistant` or `tool`.
    pub role: String,
    /// Message content: a plain string or an array of content parts.
    #[serde(default)]
    pub content: Option<MessageContent>,
    /// Optional sender name (ignored).
    #[serde(default)]
    pub name: Option<String>,
    /// Tool calls attached to an assistant message.
    #[serde(default)]
    pub tool_calls: Option<Vec<ToolCall>>,
    /// Tool call ID attached to a `tool` message.
    #[serde(default)]
    pub tool_call_id: Option<String>,
    /// Unknown extra fields.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// OpenAI message content union.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum MessageContent {
    /// Plain text content.
    Text(String),
    /// Multi-part content array.
    Parts(Vec<ContentPart>),
}

/// One element of a multi-part message.
#[derive(Debug, Clone, Deserialize)]
pub struct ContentPart {
    /// Part type such as `text` or `image_url`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Text payload for `text` parts.
    #[serde(default)]
    pub text: Option<String>,
    /// Image payload for `image_url` parts.
    #[serde(default)]
    pub image_url: Option<ImageUrl>,
    /// Unknown extra fields.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// OpenAI `image_url` object.
#[derive(Debug, Clone, Deserialize)]
pub struct ImageUrl {
    /// Image URL; `data:<mime>;base64,<data>` is forwarded, other URLs degrade to text.
    pub url: String,
    /// OpenAI detail hint (ignored).
    #[serde(default)]
    pub detail: Option<String>,
}

/// One OpenAI function tool definition.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ToolDefinition {
    /// Tool type; only `function` is supported.
    #[serde(rename = "type", default = "default_tool_kind")]
    pub kind: String,
    /// Function name, description and JSON Schema parameters.
    pub function: FunctionDefinition,
}

/// OpenAI `function` tool schema.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FunctionDefinition {
    /// Function name exposed to the model.
    pub name: String,
    /// Human-readable description of the function.
    #[serde(default)]
    pub description: String,
    /// JSON Schema for the arguments object.
    #[serde(default)]
    pub parameters: Option<Value>,
}

/// One tool call emitted by the assistant or echoed in request history.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct ToolCall {
    /// Tool call ID correlated with the matching `tool` message.
    pub id: String,
    /// Tool kind, always `"function"`.
    #[serde(rename = "type", default = "default_tool_kind")]
    pub kind: String,
    /// Function name and JSON-encoded arguments.
    pub function: FunctionCall,
}

/// Function name and arguments of a tool call.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct FunctionCall {
    /// Function/tool name.
    pub name: String,
    /// JSON-encoded argument object.
    #[serde(default)]
    pub arguments: String,
}

fn default_tool_kind() -> String {
    "function".to_string()
}

/// One trailing OpenAI `tool` message that continues a suspended turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolResult {
    /// Tool call ID this result answers.
    pub tool_call_id: String,
    /// Result text returned by the client tool.
    pub text: String,
    /// Inline images returned by the client tool.
    pub images: Vec<ImagePart>,
}

/// Canonical conversation turn (non-system messages only).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatTurn {
    /// Lower-cased role (`user`, `assistant`, `tool`, ...).
    pub role: String,
    /// Plain text content; inline images are represented by placeholders.
    pub text: String,
    /// Tool calls attached to an assistant turn.
    pub tool_calls: Vec<ToolCall>,
    /// Tool call ID attached to a `tool` turn.
    pub tool_call_id: Option<String>,
}

/// Base64 image forwarded to CodeBuddy as an ACP image block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImagePart {
    /// Image MIME type such as `image/png`.
    pub mime_type: String,
    /// Base64 image data without the data-URL prefix.
    pub data: String,
}

/// Normalized request consumed by agent backends.
#[derive(Debug, Clone)]
pub struct ChatRequest {
    /// CodeBuddy model ID to run.
    pub model: String,
    /// Whether the client asked for SSE streaming.
    pub stream: bool,
    /// Whether the client asked for a trailing usage chunk.
    pub include_usage: bool,
    /// Combined `system`/`developer` instruction text.
    pub system_text: String,
    /// Full turn history except the final user message.
    pub messages_before: Vec<ChatTurn>,
    /// Final user message that triggers this turn.
    pub last_user: ChatTurn,
    /// All non-system turns including the final user message.
    pub all_turns: Vec<ChatTurn>,
    /// Images embedded in the final user message, or in the trailing user
    /// messages of a mid-turn interjection.
    pub images: Vec<ImagePart>,
    /// Caller user identifier used for session affinity.
    pub client_key: String,
    /// Function tools supplied by the client.
    pub tools: Vec<ToolDefinition>,
    /// Stable fingerprint of `tools` for session pool matching.
    pub tools_fingerprint: String,
    /// Trailing `tool` results when the message list ends with `tool` messages.
    /// They only resume a suspended turn if they match its pending tool calls
    /// and expected history; otherwise they are replayed as history in a fresh turn.
    pub tool_results: Vec<ToolResult>,
}

/// Token usage in OpenAI format.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct Usage {
    /// Input tokens billed for this turn.
    pub prompt_tokens: u32,
    /// Output tokens (including reasoning tokens) for this turn.
    pub completion_tokens: u32,
    /// Sum of prompt and completion tokens.
    pub total_tokens: u32,
}

/// Assistant message in a non-streaming response.
#[derive(Debug, Clone, Serialize)]
pub struct AssistantMessage {
    /// Always `"assistant"`.
    pub role: &'static str,
    /// Final answer text.
    pub content: String,
    /// Optional reasoning text from `agent_thought_chunk` events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_content: Option<String>,
    /// Tool calls requested by the model, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCall>>,
}

/// One non-streaming choice.
#[derive(Debug, Clone, Serialize)]
pub struct Choice {
    /// Choice index (always 0).
    pub index: u32,
    /// Assistant message.
    pub message: AssistantMessage,
    /// Stop reason mapped to OpenAI vocabulary.
    pub finish_reason: Option<String>,
    /// Always null for CodeBuddy.
    pub logprobs: Option<Value>,
}

/// `chat.completion` response body.
#[derive(Debug, Clone, Serialize)]
pub struct ChatCompletionResponse {
    /// Response ID.
    pub id: String,
    /// Always `"chat.completion"`.
    pub object: &'static str,
    /// Unix timestamp in seconds.
    pub created: i64,
    /// Model ID echoed from the request.
    pub model: String,
    /// Choices.
    pub choices: Vec<Choice>,
    /// Token usage.
    pub usage: Usage,
}

impl ChatCompletionResponse {
    /// Build a single-choice completion response.
    pub fn new(
        model: &str,
        content: String,
        reasoning_content: Option<String>,
        tool_calls: Option<Vec<ToolCall>>,
        finish_reason: String,
        usage: Usage,
    ) -> Self {
        Self {
            id: format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
            object: "chat.completion",
            created: unix_now(),
            model: model.to_string(),
            choices: vec![Choice {
                index: 0,
                message: AssistantMessage {
                    role: "assistant",
                    content,
                    reasoning_content,
                    tool_calls,
                },
                finish_reason: Some(finish_reason),
                logprobs: None,
            }],
            usage,
        }
    }
}

/// Streaming delta payload.
#[derive(Debug, Clone, Serialize, Default)]
pub struct Delta {
    /// First chunk carries `role: "assistant"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<&'static str>,
    /// Incremental answer text.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    /// Incremental reasoning text.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_content: Option<String>,
    /// Incremental tool call chunks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCallDelta>>,
}

impl Delta {
    /// Content delta.
    pub fn content(text: String) -> Self {
        Self {
            content: Some(text),
            ..Self::default()
        }
    }

    /// Reasoning delta.
    pub fn reasoning(text: String) -> Self {
        Self {
            reasoning_content: Some(text),
            ..Self::default()
        }
    }

    /// Tool call delta for one complete tool call chunk.
    pub fn tool_call(index: usize, call: ToolCall) -> Self {
        Self {
            tool_calls: Some(vec![ToolCallDelta {
                index,
                id: Some(call.id),
                kind: Some("function"),
                function: FunctionCallDelta {
                    name: Some(call.function.name),
                    arguments: call.function.arguments,
                },
            }]),
            ..Self::default()
        }
    }
}

/// Streaming delta for a single tool call.
#[derive(Debug, Clone, Serialize)]
pub struct ToolCallDelta {
    /// Index of the tool call in the assistant message.
    pub index: usize,
    /// Tool call ID sent on the first delta for this call.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Tool kind sent on the first delta for this call.
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<&'static str>,
    /// Function name and argument delta.
    pub function: FunctionCallDelta,
}

/// Streaming delta for a function call.
#[derive(Debug, Clone, Serialize)]
pub struct FunctionCallDelta {
    /// Function name sent on the first delta for this call.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// JSON-encoded arguments.
    pub arguments: String,
}

/// One streaming choice.
#[derive(Debug, Clone, Serialize)]
pub struct ChunkChoice {
    /// Choice index (always 0).
    pub index: u32,
    /// Incremental payload.
    pub delta: Delta,
    /// Non-null on the final content chunk.
    pub finish_reason: Option<String>,
}

/// `chat.completion.chunk` SSE payload.
#[derive(Debug, Clone, Serialize)]
pub struct ChatCompletionChunk {
    /// Chunk stream ID shared by every chunk of one response.
    pub id: String,
    /// Always `"chat.completion.chunk"`.
    pub object: &'static str,
    /// Unix timestamp in seconds.
    pub created: i64,
    /// Model ID echoed from the request.
    pub model: String,
    /// Choices (empty on the usage-only chunk).
    pub choices: Vec<ChunkChoice>,
    /// Present only on the trailing usage chunk.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}

/// Shared identifiers for building all chunks of one streamed response.
#[derive(Debug, Clone)]
pub struct ChunkBase {
    /// Chunk stream ID.
    pub id: String,
    /// Unix timestamp in seconds.
    pub created: i64,
    /// Model ID echoed from the request.
    pub model: String,
}

impl ChunkBase {
    /// Create a base with a fresh response ID.
    pub fn new(model: String) -> Self {
        Self {
            id: format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
            created: unix_now(),
            model,
        }
    }

    fn chunk(&self, choices: Vec<ChunkChoice>, usage: Option<Usage>) -> ChatCompletionChunk {
        ChatCompletionChunk {
            id: self.id.clone(),
            object: "chat.completion.chunk",
            created: self.created,
            model: self.model.clone(),
            choices,
            usage,
        }
    }

    /// Initial chunk announcing the assistant role.
    pub fn role_chunk(&self) -> ChatCompletionChunk {
        self.chunk(
            vec![ChunkChoice {
                index: 0,
                delta: Delta {
                    role: Some("assistant"),
                    ..Delta::default()
                },
                finish_reason: None,
            }],
            None,
        )
    }

    /// Content or reasoning delta chunk.
    pub fn delta_chunk(&self, delta: Delta) -> ChatCompletionChunk {
        self.chunk(
            vec![ChunkChoice {
                index: 0,
                delta,
                finish_reason: None,
            }],
            None,
        )
    }

    /// Final chunk carrying `finish_reason`.
    pub fn finish_chunk(&self, finish_reason: String) -> ChatCompletionChunk {
        self.chunk(
            vec![ChunkChoice {
                index: 0,
                delta: Delta::default(),
                finish_reason: Some(finish_reason),
            }],
            None,
        )
    }

    /// Trailing usage-only chunk.
    pub fn usage_chunk(&self, usage: Usage) -> ChatCompletionChunk {
        self.chunk(Vec::new(), Some(usage))
    }
}

/// Normalize an OpenAI request into the internal representation.
pub fn normalize_request(
    req: ChatCompletionRequest,
    default_model: &str,
) -> Result<ChatRequest, BridgeError> {
    if req.messages.is_empty() {
        return Err(BridgeError::InvalidRequest(
            "messages must not be empty".to_string(),
        ));
    }
    let model = resolve_model(req.model.as_deref(), default_model)?;
    let mut tools: Vec<ToolDefinition> = Vec::new();
    for tool in req.tools.unwrap_or_default() {
        if !tool.kind.is_empty() && tool.kind != "function" {
            return Err(BridgeError::InvalidRequest(format!(
                "unsupported tool type `{}`; only `function` tools are supported",
                tool.kind
            )));
        }
        if tool.function.name.trim().is_empty() {
            continue;
        }
        tools.push(tool);
    }
    let tools_fingerprint = tools_fingerprint(&tools);
    let mut system_parts: Vec<String> = Vec::new();
    let mut parsed_turns: Vec<(ChatTurn, Vec<ImagePart>)> = Vec::new();

    for msg in &req.messages {
        let role = msg.role.trim().to_ascii_lowercase();
        let parsed = parse_content(msg)?;
        if role == "system" || role == "developer" {
            if !parsed.text.is_empty() {
                system_parts.push(parsed.text);
            }
            continue;
        }
        let mut text = parsed.text;
        // Tool results forward their images as real image blocks, so a textual
        // placeholder would duplicate them for the model.
        if role != "tool" {
            for img in &parsed.images {
                if !text.is_empty() && !text.ends_with('\n') {
                    text.push('\n');
                }
                text.push_str(&image_placeholder(&img.mime_type, &img.data));
            }
        }
        let tool_calls = if role == "assistant" {
            msg.tool_calls.clone().unwrap_or_default()
        } else {
            Vec::new()
        };
        let tool_call_id = if role == "tool" {
            msg.tool_call_id.clone()
        } else {
            None
        };
        parsed_turns.push((
            ChatTurn {
                role: role.clone(),
                text,
                tool_calls,
                tool_call_id,
            },
            parsed.images,
        ));
    }

    let Some((last_turn, last_images)) = parsed_turns.last().cloned() else {
        return Err(BridgeError::InvalidRequest(
            "messages must contain at least one user message".to_string(),
        ));
    };
    let all_turns: Vec<ChatTurn> = parsed_turns.iter().map(|(turn, _)| turn.clone()).collect();

    let len = all_turns.len();
    let last_role = last_turn.role.as_str();
    if last_role != "user" && last_role != "tool" {
        return Err(BridgeError::InvalidRequest(
            "the last message must have role 'user' or 'tool'".to_string(),
        ));
    }

    // Only a message list ending in pure `tool` messages carries callback tool
    // results. A trailing `user` message keeps its own semantics and runs through
    // start_turn with the full preceding history (including tool turns).
    let mut tool_results = Vec::new();
    let mut tool_start = len;
    if last_role == "tool" {
        while tool_start > 0 && all_turns[tool_start - 1].role == "tool" {
            tool_start -= 1;
        }
        for index in tool_start..len {
            let turn = &all_turns[index];
            let Some(tool_call_id) = turn.tool_call_id.clone() else {
                return Err(BridgeError::InvalidRequest(
                    "tool message must include tool_call_id".to_string(),
                ));
            };
            tool_results.push(ToolResult {
                tool_call_id,
                text: turn.text.clone(),
                images: parsed_turns[index].1.clone(),
            });
        }
    }

    let (messages_before, images) = if last_role == "user" {
        (all_turns[..len - 1].to_vec(), last_images)
    } else {
        (all_turns[..tool_start].to_vec(), Vec::new())
    };
    let last_user = if last_role == "user" {
        last_turn
    } else {
        all_turns
            .iter()
            .rev()
            .find(|turn| turn.role == "user")
            .cloned()
            .ok_or_else(|| {
                BridgeError::InvalidRequest(
                    "messages must contain at least one user message".to_string(),
                )
            })?
    };

    Ok(ChatRequest {
        model,
        stream: req.stream,
        include_usage: req
            .stream_options
            .as_ref()
            .map(|o| o.include_usage)
            .unwrap_or(false),
        system_text: system_parts.join("\n\n"),
        messages_before,
        last_user,
        all_turns,
        images,
        client_key: req.user.unwrap_or_default(),
        tools,
        tools_fingerprint,
        tool_results,
    })
}

/// Stable fingerprint of the tool definitions for session pool matching.
pub fn tools_fingerprint(tools: &[ToolDefinition]) -> String {
    let mut sorted: Vec<&ToolDefinition> = tools.iter().collect();
    sorted.sort_by(|a, b| a.function.name.cmp(&b.function.name));
    let mut hasher = DefaultHasher::new();
    serde_json::to_string(&sorted)
        .unwrap_or_default()
        .hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

fn resolve_model(model: Option<&str>, default_model: &str) -> Result<String, BridgeError> {
    let explicit = model
        .map(str::trim)
        .filter(|m| !m.is_empty() && !m.eq_ignore_ascii_case("default"));
    let raw = match explicit {
        Some(model) => model,
        None => {
            let fallback = default_model.trim();
            if fallback.is_empty() {
                return Err(BridgeError::InvalidRequest(
                    "model is required when upstream reports no default model".to_string(),
                ));
            }
            fallback
        }
    };
    let id = raw.strip_prefix("codebuddy/").unwrap_or(raw).trim();
    if id.is_empty() {
        return Err(BridgeError::InvalidRequest(
            "model must not be empty".to_string(),
        ));
    }
    Ok(id.to_string())
}

struct ParsedContent {
    text: String,
    images: Vec<ImagePart>,
}

fn parse_content(msg: &ChatMessage) -> Result<ParsedContent, BridgeError> {
    let mut text = String::new();
    let mut images = Vec::new();
    match msg.content.as_ref() {
        None => {}
        Some(MessageContent::Text(s)) => text.push_str(s),
        Some(MessageContent::Parts(parts)) => {
            for part in parts {
                match part.kind.as_str() {
                    "text" => {
                        if let Some(t) = &part.text {
                            if !t.is_empty() {
                                if !text.is_empty() && !text.ends_with('\n') && !t.starts_with('\n')
                                {
                                    text.push('\n');
                                }
                                text.push_str(t);
                            }
                        }
                    }
                    "image_url" => {
                        let url = part
                            .image_url
                            .as_ref()
                            .map(|img| img.url.as_str())
                            .unwrap_or_default();
                        if let Some((mime, data)) = parse_data_url(url) {
                            images.push(ImagePart {
                                mime_type: mime.to_string(),
                                data: data.to_string(),
                            });
                        } else if !url.is_empty() {
                            if !text.is_empty() && !text.ends_with('\n') {
                                text.push('\n');
                            }
                            text.push_str(&format!("[image: {url}]"));
                        }
                    }
                    other => tracing::debug!(kind = other, "ignoring unsupported content part"),
                }
            }
        }
    }
    Ok(ParsedContent { text, images })
}

fn parse_data_url(url: &str) -> Option<(&str, &str)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let meta = meta.strip_suffix(";base64")?;
    // `data:image/png;charset=utf-8;base64,...` must yield `image/png`.
    let mime = meta.split(';').next().unwrap_or("").trim();
    if mime.is_empty() || data.is_empty() {
        return None;
    }
    Some((mime, data))
}

/// Stable placeholder for an inline image inside conversation history.
pub fn image_placeholder(mime_type: &str, data: &str) -> String {
    let mut hasher = DefaultHasher::new();
    data.hash(&mut hasher);
    format!("[image:{mime_type}:{:016x}]", hasher.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(role: &str, content: &str) -> ChatMessage {
        ChatMessage {
            role: role.to_string(),
            content: Some(MessageContent::Text(content.to_string())),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: Map::new(),
        }
    }

    #[test]
    fn extracts_system_and_history() {
        let req = ChatCompletionRequest {
            model: Some("codebuddy/hy4.1-flash".to_string()),
            messages: vec![
                msg("system", "be brief"),
                msg("developer", "use zh"),
                msg("user", "hi"),
                msg("assistant", "hello"),
                msg("user", "how are you"),
            ],
            stream: true,
            stream_options: Some(StreamOptions {
                include_usage: true,
            }),
            user: Some("u-1".to_string()),
            max_tokens: None,
            max_completion_tokens: None,
            tools: None,
            extra: Map::new(),
        };
        let out = normalize_request(req, "hy4.1-flash").unwrap();
        assert_eq!(out.model, "hy4.1-flash");
        assert!(out.stream);
        assert!(out.include_usage);
        assert_eq!(out.system_text, "be brief\n\nuse zh");
        assert_eq!(out.last_user.text, "how are you");
        assert_eq!(
            out.messages_before,
            vec![
                ChatTurn {
                    role: "user".to_string(),
                    text: "hi".to_string(),
                    tool_calls: Vec::new(),
                    tool_call_id: None,
                },
                ChatTurn {
                    role: "assistant".to_string(),
                    text: "hello".to_string(),
                    tool_calls: Vec::new(),
                    tool_call_id: None,
                }
            ]
        );
        assert_eq!(out.all_turns.len(), 3);
        assert_eq!(out.client_key, "u-1");
    }

    #[test]
    fn joins_multiple_text_parts_with_newline() {
        let sys_msg = ChatMessage {
            role: "system".to_string(),
            content: Some(MessageContent::Parts(vec![
                ContentPart {
                    kind: "text".to_string(),
                    text: Some("part one".to_string()),
                    image_url: None,
                    extra: Map::new(),
                },
                ContentPart {
                    kind: "text".to_string(),
                    text: Some("# part two".to_string()),
                    image_url: None,
                    extra: Map::new(),
                },
            ])),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: Map::new(),
        };
        let req = ChatCompletionRequest {
            model: None,
            messages: vec![sys_msg, msg("user", "hi")],
            stream: false,
            stream_options: None,
            user: None,
            max_tokens: None,
            max_completion_tokens: None,
            tools: None,
            extra: Map::new(),
        };
        let out = normalize_request(req, "hy4.1-flash").unwrap();
        assert_eq!(out.system_text, "part one\n# part two");
    }

    #[test]
    fn parses_data_url_image() {
        let image_msg = ChatMessage {
            role: "user".to_string(),
            content: Some(MessageContent::Parts(vec![
                ContentPart {
                    kind: "text".to_string(),
                    text: Some("describe".to_string()),
                    image_url: None,
                    extra: Map::new(),
                },
                ContentPart {
                    kind: "image_url".to_string(),
                    text: None,
                    image_url: Some(ImageUrl {
                        url: "data:image/png;base64,QUJD".to_string(),
                        detail: None,
                    }),
                    extra: Map::new(),
                },
            ])),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: Map::new(),
        };
        let req = ChatCompletionRequest {
            model: None,
            messages: vec![image_msg],
            stream: false,
            stream_options: None,
            user: None,
            max_tokens: None,
            max_completion_tokens: None,
            tools: None,
            extra: Map::new(),
        };
        let out = normalize_request(req, "hy4.1-flash").unwrap();
        assert_eq!(out.model, "hy4.1-flash");
        assert_eq!(out.images.len(), 1);
        assert_eq!(out.images[0].mime_type, "image/png");
        assert_eq!(out.images[0].data, "QUJD");
        assert!(out.last_user.text.contains("[image:image/png:"));
    }

    #[test]
    fn rejects_non_user_last_message() {
        let req = ChatCompletionRequest {
            model: None,
            messages: vec![msg("user", "hi"), msg("assistant", "hello")],
            stream: false,
            stream_options: None,
            user: None,
            max_tokens: None,
            max_completion_tokens: None,
            tools: None,
            extra: Map::new(),
        };
        let err = normalize_request(req, "hy4.1-flash").unwrap_err();
        assert!(err.to_string().contains("role 'user'"));
    }

    #[test]
    fn normalizes_tool_definitions_and_continuation() {
        let tools = vec![ToolDefinition {
            kind: "function".to_string(),
            function: FunctionDefinition {
                name: "Read".to_string(),
                description: "read a file".to_string(),
                parameters: Some(serde_json::json!({
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                })),
            },
        }];
        let mut assistant = msg("assistant", "");
        assistant.content = None;
        assistant.tool_calls = Some(vec![ToolCall {
            id: "call_1".to_string(),
            kind: "function".to_string(),
            function: FunctionCall {
                name: "Read".to_string(),
                arguments: "{\"file_path\":\"a.txt\"}".to_string(),
            },
        }]);
        let mut tool = msg("tool", "FILE_BODY");
        tool.tool_call_id = Some("call_1".to_string());
        let req = ChatCompletionRequest {
            model: None,
            messages: vec![msg("user", "read a.txt"), assistant, tool],
            stream: false,
            stream_options: None,
            user: None,
            max_tokens: None,
            max_completion_tokens: None,
            tools: Some(tools),
            extra: Map::new(),
        };
        let out = normalize_request(req, "hy4.1-flash").unwrap();
        assert_eq!(out.tools.len(), 1);
        assert_eq!(out.tools[0].function.name, "Read");
        assert!(!out.tools_fingerprint.is_empty());
        assert_eq!(
            out.tool_results,
            vec![ToolResult {
                tool_call_id: "call_1".to_string(),
                text: "FILE_BODY".to_string(),
                images: Vec::new(),
            }]
        );
        assert_eq!(out.last_user.text, "read a.txt");
        assert_eq!(out.all_turns.len(), 3);
        assert_eq!(out.all_turns[1].tool_calls[0].function.name, "Read");
        assert_eq!(out.all_turns[2].tool_call_id.as_deref(), Some("call_1"));
        assert_eq!(out.messages_before.len(), 2);
    }

    #[test]
    fn normalizes_user_message_after_tool_results() {
        let mut assistant = msg("assistant", "");
        assistant.content = None;
        assistant.tool_calls = Some(vec![ToolCall {
            id: "call_1".to_string(),
            kind: "function".to_string(),
            function: FunctionCall {
                name: "Read".to_string(),
                arguments: "{\"file_path\":\"a.txt\"}".to_string(),
            },
        }]);
        let mut tool = msg("tool", "FILE_BODY");
        tool.tool_call_id = Some("call_1".to_string());
        let req = ChatCompletionRequest {
            model: None,
            messages: vec![
                msg("user", "read a.txt"),
                assistant,
                tool,
                msg("user", "also check b.txt"),
            ],
            stream: false,
            stream_options: None,
            user: None,
            max_tokens: None,
            max_completion_tokens: None,
            tools: None,
            extra: Map::new(),
        };
        let out = normalize_request(req, "hy4.1-flash").unwrap();
        assert!(out.tool_results.is_empty());
        assert_eq!(out.messages_before.len(), 3);
        assert_eq!(out.messages_before[2].role, "tool");
        assert_eq!(out.last_user.text, "also check b.txt");
        assert_eq!(out.all_turns.len(), 4);
    }

    #[test]
    fn extracts_tool_result_images() {
        let mut assistant = msg("assistant", "");
        assistant.content = None;
        assistant.tool_calls = Some(vec![ToolCall {
            id: "call_1".to_string(),
            kind: "function".to_string(),
            function: FunctionCall {
                name: "Read".to_string(),
                arguments: "{\"file_path\":\"a.png\"}".to_string(),
            },
        }]);
        let tool = ChatMessage {
            role: "tool".to_string(),
            content: Some(MessageContent::Parts(vec![
                ContentPart {
                    kind: "text".to_string(),
                    text: Some("screenshot".to_string()),
                    image_url: None,
                    extra: Map::new(),
                },
                ContentPart {
                    kind: "image_url".to_string(),
                    text: None,
                    image_url: Some(ImageUrl {
                        url: "data:image/png;base64,QUJD".to_string(),
                        detail: None,
                    }),
                    extra: Map::new(),
                },
            ])),
            name: None,
            tool_calls: None,
            tool_call_id: Some("call_1".to_string()),
            extra: Map::new(),
        };
        let req = ChatCompletionRequest {
            model: None,
            messages: vec![msg("user", "look at a.png"), assistant, tool],
            stream: false,
            stream_options: None,
            user: None,
            max_tokens: None,
            max_completion_tokens: None,
            tools: None,
            extra: Map::new(),
        };
        let out = normalize_request(req, "hy4.1-flash").unwrap();
        assert_eq!(
            out.tool_results,
            vec![ToolResult {
                tool_call_id: "call_1".to_string(),
                // No textual placeholder: the image is forwarded as a real block.
                text: "screenshot".to_string(),
                images: vec![ImagePart {
                    mime_type: "image/png".to_string(),
                    data: "QUJD".to_string(),
                }],
            }]
        );
    }

    #[test]
    fn rejects_unsupported_tool_types() {
        let mut req = ChatCompletionRequest {
            model: None,
            messages: vec![msg("user", "hi")],
            stream: false,
            stream_options: None,
            user: None,
            max_tokens: None,
            max_completion_tokens: None,
            tools: Some(vec![ToolDefinition {
                kind: "code_interpreter".to_string(),
                function: FunctionDefinition {
                    name: "run".to_string(),
                    description: String::new(),
                    parameters: None,
                },
            }]),
            extra: Map::new(),
        };
        let err = normalize_request(req.clone(), "hy4.1-flash").unwrap_err();
        assert!(matches!(err, BridgeError::InvalidRequest(_)));

        req.tools = Some(vec![ToolDefinition {
            kind: "function".to_string(),
            function: FunctionDefinition {
                name: "run".to_string(),
                description: String::new(),
                parameters: None,
            },
        }]);
        assert!(normalize_request(req, "hy4.1-flash").is_ok());
    }

    #[test]
    fn parses_data_url_with_extra_parameters() {
        let (mime, data) = parse_data_url("data:image/png;charset=utf-8;base64,QUJD").unwrap();
        assert_eq!(mime, "image/png");
        assert_eq!(data, "QUJD");
        assert!(parse_data_url("data:;base64,QUJD").is_none());
        assert!(parse_data_url("https://example.com/a.png").is_none());
    }

    #[test]
    fn stream_chunks_serialize_expected_fields() {
        let base = ChunkBase::new("hy4.1-flash".to_string());
        let role = serde_json::to_value(base.role_chunk()).unwrap();
        assert_eq!(role["choices"][0]["delta"]["role"], "assistant");
        assert!(role.get("usage").is_none());
        let content = serde_json::to_value(base.delta_chunk(Delta::content("hi".into()))).unwrap();
        assert_eq!(content["choices"][0]["delta"]["content"], "hi");
        assert!(content["choices"][0]["delta"].get("role").is_none());
        let tool = serde_json::to_value(base.delta_chunk(Delta::tool_call(
            0,
            ToolCall {
                id: "call_1".to_string(),
                kind: "function".to_string(),
                function: FunctionCall {
                    name: "Read".to_string(),
                    arguments: "{\"file_path\":\"a.txt\"}".to_string(),
                },
            },
        )))
        .unwrap();
        assert_eq!(tool["choices"][0]["delta"]["tool_calls"][0]["index"], 0);
        assert_eq!(tool["choices"][0]["delta"]["tool_calls"][0]["id"], "call_1");
        assert_eq!(
            tool["choices"][0]["delta"]["tool_calls"][0]["function"]["name"],
            "Read"
        );
        assert_eq!(
            tool["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
            "{\"file_path\":\"a.txt\"}"
        );
        let finish = serde_json::to_value(base.finish_chunk("stop".into())).unwrap();
        assert_eq!(finish["choices"][0]["finish_reason"], "stop");
        let usage = serde_json::to_value(base.usage_chunk(Usage {
            prompt_tokens: 1,
            completion_tokens: 2,
            total_tokens: 3,
        }))
        .unwrap();
        assert_eq!(usage["usage"]["total_tokens"], 3);
        assert_eq!(usage["choices"].as_array().unwrap().len(), 0);
    }
}

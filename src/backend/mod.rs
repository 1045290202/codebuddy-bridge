//! Pluggable agent backends behind the OpenAI-compatible facade.

use futures_util::stream::BoxStream;

use crate::error::BridgeError;
use crate::openai::{ChatRequest, Usage};

/// Backend-agnostic turn events consumed by the HTTP layer.
#[derive(Debug, Clone)]
pub enum AgentEvent {
    /// Upstream accepted the turn; emitted before any content.
    Started,
    /// Incremental answer text.
    TextDelta(String),
    /// Incremental reasoning/thought text.
    ReasoningDelta(String),
    /// Tool calls requested by the model; the client must submit results next.
    ToolCalls(Vec<crate::openai::ToolCall>),
    /// Token usage for the completed turn.
    Usage(Usage),
    /// Turn finished with an OpenAI `finish_reason`.
    Done {
        /// OpenAI finish reason, e.g. `stop` or `length`.
        finish_reason: String,
    },
}

/// Something that can serve an OpenAI chat request.
pub trait AgentBackend: Send + Sync + 'static {
    /// Run one chat turn and stream its events in order.
    fn chat(&self, req: ChatRequest) -> BoxStream<'static, Result<AgentEvent, BridgeError>>;
}

/// Model catalog backing `GET /v1/models`.
pub mod catalog;
/// CodeBuddy CLI backend.
pub mod codebuddy;
/// Per-system-prompt managed serve router.
pub mod router;

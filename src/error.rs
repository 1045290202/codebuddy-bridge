//! Bridge error types and OpenAI-style error responses.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::json;

/// All errors surfaced by the bridge.
#[derive(Debug, thiserror::Error)]
pub enum BridgeError {
    /// Client sent an invalid request.
    #[error("{0}")]
    InvalidRequest(String),
    /// Client failed bearer token authentication.
    #[error("unauthorized")]
    Unauthorized,
    /// Upstream service could not be reached or started.
    #[error("upstream unavailable: {0}")]
    UpstreamUnavailable(String),
    /// Upstream returned a non-success HTTP status.
    #[error("upstream HTTP {status}: {body}")]
    UpstreamHttp { status: u16, body: String },
    /// Upstream returned a JSON-RPC error object.
    #[error("ACP error {code}: {message}")]
    Acp { code: i64, message: String },
    /// Upstream violated the expected ACP/SSE protocol.
    #[error("upstream protocol error: {0}")]
    Protocol(String),
    /// Upstream did not produce an event within the idle timeout.
    #[error("upstream timeout: {0}")]
    Timeout(String),
    /// Upstream refused the request with a message.
    #[error("upstream refused the request: {0}")]
    Refusal(String),
    /// Upstream rate limited or quota-exhausted the request.
    #[error("upstream rate limited: {0}")]
    RateLimit(String),
    /// Filesystem or process I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// HTTP client error while talking to the upstream.
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    /// JSON (de)serialization error.
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    /// Invalid configuration file or settings.
    #[error("configuration error: {0}")]
    Config(String),
}

impl BridgeError {
    /// HTTP status code to return to the OpenAI client.
    pub fn status(&self) -> StatusCode {
        match self {
            Self::InvalidRequest(_) => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::RateLimit(_) => StatusCode::TOO_MANY_REQUESTS,
            Self::Acp { code: -32602, .. } => StatusCode::BAD_REQUEST,
            Self::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
            Self::Refusal(_)
            | Self::UpstreamUnavailable(_)
            | Self::UpstreamHttp { .. }
            | Self::Protocol(_)
            | Self::Acp { .. }
            | Self::Http(_) => StatusCode::BAD_GATEWAY,
            Self::Config(_) | Self::Io(_) | Self::Json(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// OpenAI `error.type` string for this error.
    pub fn error_type(&self) -> &'static str {
        match self {
            Self::InvalidRequest(_) => "invalid_request_error",
            Self::Unauthorized => "authentication_error",
            Self::RateLimit(_) => "rate_limit_error",
            Self::Timeout(_) => "timeout_error",
            Self::Refusal(_) => "upstream_error",
            _ => "api_error",
        }
    }

    /// Render as an OpenAI-style error envelope.
    pub fn to_json(&self) -> serde_json::Value {
        json!({
            "error": {
                "message": self.to_string(),
                "type": self.error_type(),
                "param": null,
                "code": null
            }
        })
    }

    /// Whether the failure suggests a cached upstream ACP connection id is gone
    /// and the call is worth retrying on a fresh connection.
    pub fn is_connection_lost(&self) -> bool {
        match self {
            Self::UpstreamHttp { status, .. } => matches!(status, 400 | 404 | 409 | 410),
            Self::Http(err) => err.is_connect() || err.is_request(),
            Self::Protocol(_) => true,
            _ => false,
        }
    }
}

impl IntoResponse for BridgeError {
    fn into_response(self) -> Response {
        (self.status(), Json(self.to_json())).into_response()
    }
}

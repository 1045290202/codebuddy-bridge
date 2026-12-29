//! OpenAI-compatible HTTP bridge backed by the CodeBuddy CLI.
//!
//! The bridge starts (or connects to) `codebuddy --serve`, talks to its
//! ACP-over-HTTP endpoint, and exposes `/v1/chat/completions` and `/v1/models`
//! for other harnesses.

pub mod backend;
pub mod config;
pub mod error;
pub mod openai;
pub mod server;
pub mod sse;
pub mod tools;
pub mod update;
pub mod upstream;

use std::time::{SystemTime, UNIX_EPOCH};

/// Current Unix time in seconds.
pub fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

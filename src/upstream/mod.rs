//! Upstream integration with an external or managed `codebuddy --serve` process.

/// ACP-over-HTTP client.
pub mod acp;
/// Managed `codebuddy --serve` child process.
pub mod process;

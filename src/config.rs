//! Bridge configuration loaded from TOML.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::error::BridgeError;

/// Top-level configuration.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// HTTP server settings for the OpenAI facade.
    pub server: ServerConfig,
    /// CodeBuddy upstream settings.
    pub codebuddy: CodeBuddyConfig,
}

/// Listener settings for the OpenAI-compatible facade.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ServerConfig {
    /// Address the bridge listens on.
    pub listen: SocketAddr,
    /// Optional client API key; when non-empty `/v1/*` requires
    /// `Authorization: Bearer <api_key>`.
    pub api_key: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: SocketAddr::from(([127, 0, 0, 1], 8321)),
            api_key: String::new(),
        }
    }
}

/// CodeBuddy upstream and session settings.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CodeBuddyConfig {
    /// Spawn and supervise `codebuddy --serve` from the bridge.
    pub managed: bool,
    /// Executable name or path of the CodeBuddy CLI.
    pub bin: String,
    /// Host the managed `codebuddy --serve` binds to.
    pub host: String,
    /// Port the managed `codebuddy --serve` listens on.
    pub port: u16,
    /// Base URL of an external `codebuddy --serve` (used when `managed = false`).
    /// When empty, `http://{host}:{port}` is used.
    pub base_url: String,
    /// Password when an external serve runs with password auth.
    pub password: String,
    /// Run serve with an isolated `CODEBUDDY_CONFIG_DIR` so user plugins,
    /// skills, rules and memory are not loaded.
    pub isolated_profile: bool,
    /// Isolated CodeBuddy config dir; empty picks a per-user data directory.
    pub profile_dir: PathBuf,
    /// Value for `--setting-sources`; empty omits the flag.
    pub setting_sources: String,
    /// Replace CodeBuddy's built-in system prompt via `--system-prompt`.
    pub strip_builtin_prompt: bool,
    /// Replacement system prompt; blank values become a single space.
    pub system_prompt: String,
    /// Route each distinct caller system prompt to its own managed serve
    /// process via `--system-prompt-file` (managed mode only).
    pub use_harness_system_prompt: bool,
    /// Soft cap on retained idle warm serve lanes. Active and tool-suspended
    /// sessions always get exclusive lanes and are never evicted to meet it.
    /// Only lanes idle for more than 60 seconds are evicted past the cap.
    pub max_upstreams: usize,
    /// Skip the built-in plugin marketplace.
    pub skip_builtin_marketplace: bool,
    /// Default working directory for CodeBuddy sessions.
    pub cwd: PathBuf,
    /// Pass `--tools ""` to disable built-in tools.
    pub disable_tools: bool,
    /// Persist CodeBuddy session transcripts on disk.
    pub persist_sessions: bool,
    /// Default permission mode passed to the managed serve process.
    pub permission_mode: String,
    /// Extra CLI arguments appended to `codebuddy --serve`.
    pub extra_args: Vec<String>,
    /// Idle timeout while waiting for the next upstream SSE event.
    pub stream_idle_timeout_secs: u64,
    /// Session pool idle eviction TTL.
    pub session_ttl_secs: u64,
    /// Maximum number of pooled sessions.
    pub max_sessions: usize,
}

impl Default for CodeBuddyConfig {
    fn default() -> Self {
        Self {
            managed: true,
            bin: "codebuddy".to_string(),
            host: "127.0.0.1".to_string(),
            port: 8322,
            base_url: String::new(),
            password: String::new(),
            isolated_profile: true,
            profile_dir: PathBuf::new(),
            setting_sources: "none".to_string(),
            strip_builtin_prompt: true,
            system_prompt: String::new(),
            use_harness_system_prompt: true,
            max_upstreams: 16,
            skip_builtin_marketplace: true,
            cwd: PathBuf::from("."),
            disable_tools: true,
            persist_sessions: false,
            permission_mode: "dontAsk".to_string(),
            extra_args: Vec::new(),
            stream_idle_timeout_secs: 120,
            session_ttl_secs: 1800,
            max_sessions: 64,
        }
    }
}

impl CodeBuddyConfig {
    /// Directory used as isolated `CODEBUDDY_CONFIG_DIR`.
    pub fn resolved_profile_dir(&self) -> PathBuf {
        if !self.profile_dir.as_os_str().is_empty() {
            return self.profile_dir.clone();
        }
        #[cfg(windows)]
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(local)
                .join("codebuddy-bridge")
                .join("profile");
        }
        if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")) {
            return PathBuf::from(home)
                .join(".local/share/codebuddy-bridge")
                .join("profile");
        }
        PathBuf::from(".codebuddy-bridge-profile")
    }

    /// Effective session working directory; isolated mode defaults to `<profile>/workdir`.
    pub fn resolved_cwd(&self) -> PathBuf {
        let empty_or_dot = self.cwd.as_os_str().is_empty() || self.cwd == Path::new(".");
        if self.cwd.as_os_str().is_empty() || (self.isolated_profile && empty_or_dot) {
            return self.resolved_profile_dir().join("workdir");
        }
        std::path::absolute(&self.cwd).unwrap_or_else(|_| self.cwd.clone())
    }

    /// Create the isolated profile and working directories if needed.
    pub fn prepare_dirs(&self) -> Result<(), BridgeError> {
        if self.isolated_profile {
            let profile = self.resolved_profile_dir();
            std::fs::create_dir_all(&profile).map_err(|e| {
                BridgeError::Config(format!(
                    "failed to create profile dir {}: {e}",
                    profile.display()
                ))
            })?;
        }
        let cwd = self.resolved_cwd();
        std::fs::create_dir_all(&cwd).map_err(|e| {
            BridgeError::Config(format!(
                "failed to create working dir {}: {e}",
                cwd.display()
            ))
        })?;
        Ok(())
    }

    /// Replacement system prompt value passed to `--system-prompt`.
    pub fn effective_system_prompt(&self) -> String {
        if self.system_prompt.trim().is_empty() {
            " ".to_string()
        } else {
            self.system_prompt.clone()
        }
    }

    /// Whether requests should be routed to per-system-prompt managed serves.
    pub fn routes_system_prompts(&self) -> bool {
        self.managed && self.strip_builtin_prompt && self.use_harness_system_prompt
    }
}

fn is_loopback_host(host: &str) -> bool {
    let host = host.trim();
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    host.parse::<std::net::IpAddr>()
        .map(|ip| ip.is_loopback())
        .unwrap_or(false)
}

impl Config {
    /// Load configuration from an explicit path, or `./codebuddy-bridge.toml`    /// when present, falling back to built-in defaults.
    pub fn load(path: Option<&Path>) -> Result<Self, BridgeError> {
        let cfg = match path {
            Some(path) => Self::from_file(path)?,
            None => {
                let default_path = Path::new("codebuddy-bridge.toml");
                if default_path.is_file() {
                    Self::from_file(default_path)?
                } else {
                    Self::default()
                }
            }
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Parse configuration from a TOML file.
    pub fn from_file(path: &Path) -> Result<Self, BridgeError> {
        let text = std::fs::read_to_string(path).map_err(|e| {
            BridgeError::Config(format!("failed to read config {}: {e}", path.display()))
        })?;
        Self::parse_toml(&text).map_err(|e| {
            BridgeError::Config(format!("failed to parse config {}: {e}", path.display()))
        })
    }

    /// Parse TOML while ignoring legacy model fields removed in favor of the
    /// live CodeBuddy model catalog.
    fn parse_toml(text: &str) -> Result<Self, toml::de::Error> {
        let mut value: toml::Value = toml::from_str(text)?;
        if let Some(codebuddy) = value
            .get_mut("codebuddy")
            .and_then(toml::Value::as_table_mut)
        {
            codebuddy.remove("default_model");
            codebuddy.remove("models");
            codebuddy.remove("live_models");
        }
        value.try_into()
    }

    /// Validate cross-field constraints.
    pub fn validate(&self) -> Result<(), BridgeError> {
        if !self.server.listen.ip().is_loopback() && self.server.api_key.is_empty() {
            return Err(BridgeError::Config(format!(
                "server.listen ({}) is reachable from other machines but server.api_key is empty; \
                 set an api_key or bind to a loopback address",
                self.server.listen
            )));
        }
        if self.codebuddy.managed {
            if !is_loopback_host(&self.codebuddy.host) {
                return Err(BridgeError::Config(format!(
                    "codebuddy.host ({}) must be a loopback address because the managed serve runs with --auth none",
                    self.codebuddy.host
                )));
            }
            if self.codebuddy.port == 0 {
                return Err(BridgeError::Config(
                    "codebuddy.port must not be 0 when managed = true".to_string(),
                ));
            }
            if self.server.listen.port() == self.codebuddy.port
                && self.server.listen.ip().is_loopback()
            {
                return Err(BridgeError::Config(format!(
                    "server.listen ({}) conflicts with codebuddy.port ({})",
                    self.server.listen, self.codebuddy.port
                )));
            }
        }
        if self.codebuddy.max_sessions == 0 {
            return Err(BridgeError::Config(
                "codebuddy.max_sessions must be greater than 0".to_string(),
            ));
        }
        if self.codebuddy.session_ttl_secs == 0 {
            return Err(BridgeError::Config(
                "codebuddy.session_ttl_secs must be greater than 0".to_string(),
            ));
        }
        if self.codebuddy.max_upstreams == 0 {
            return Err(BridgeError::Config(
                "codebuddy.max_upstreams must be greater than 0".to_string(),
            ));
        }
        Ok(())
    }

    /// Effective upstream base URL.
    pub fn upstream_base_url(&self) -> String {
        if !self.codebuddy.base_url.is_empty() {
            self.codebuddy.base_url.trim_end_matches('/').to_string()
        } else {
            format!("http://{}:{}", self.codebuddy.host, self.codebuddy.port)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid() {
        let cfg = Config::default();
        cfg.validate().unwrap();
        assert_eq!(cfg.upstream_base_url(), "http://127.0.0.1:8322");
    }

    #[test]
    fn parses_example_config() {
        let text = include_str!("../config.example.toml");
        let cfg: Config = toml::from_str(text).unwrap();
        cfg.validate().unwrap();
        assert!(cfg.codebuddy.managed);
        assert_eq!(cfg.server.listen, "127.0.0.1:8321".parse().unwrap());
    }

    #[test]
    fn rejects_conflicting_ports() {
        let mut cfg = Config::default();
        cfg.server.listen = "127.0.0.1:8322".parse().unwrap();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn rejects_exposed_listener_without_api_key() {
        let mut cfg = Config::default();
        cfg.server.listen = "0.0.0.0:8321".parse().unwrap();
        assert!(cfg.validate().is_err());
        cfg.server.api_key = "secret".to_string();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn rejects_non_loopback_upstream_host() {
        let mut cfg = Config::default();
        cfg.codebuddy.host = "0.0.0.0".to_string();
        assert!(cfg.validate().is_err());
        cfg.codebuddy.host = "localhost".to_string();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn ignores_legacy_model_fields() {
        let text = r#"
[codebuddy]
default_model = "old-model"
models = ["a", "b"]
live_models = false
managed = false
base_url = "http://127.0.0.1:9000"
"#;
        let cfg = Config::parse_toml(text).unwrap();
        cfg.validate().unwrap();
        assert!(!cfg.codebuddy.managed);
        assert_eq!(cfg.upstream_base_url(), "http://127.0.0.1:9000");
    }

    #[test]
    fn external_base_url_is_trimmed() {
        let mut cfg = Config::default();
        cfg.codebuddy.managed = false;
        cfg.codebuddy.base_url = "http://127.0.0.1:9000/".to_string();
        assert_eq!(cfg.upstream_base_url(), "http://127.0.0.1:9000");
    }

    #[test]
    fn isolation_defaults() {
        let cfg = Config::default();
        assert!(cfg.codebuddy.isolated_profile);
        assert!(cfg.codebuddy.strip_builtin_prompt);
        assert_eq!(cfg.codebuddy.setting_sources, "none");
        assert!(cfg.codebuddy.skip_builtin_marketplace);
        assert!(cfg.codebuddy.use_harness_system_prompt);
        assert_eq!(cfg.codebuddy.max_upstreams, 16);
        assert!(cfg.codebuddy.routes_system_prompts());
        assert_eq!(cfg.codebuddy.effective_system_prompt(), " ");

        let mut custom = cfg.codebuddy.clone();
        custom.system_prompt = "  ".to_string();
        assert_eq!(custom.effective_system_prompt(), " ");
        custom.system_prompt = "harness".to_string();
        assert_eq!(custom.effective_system_prompt(), "harness");
    }

    #[test]
    fn isolated_cwd_defaults_into_profile() {
        let mut cfg = Config::default();
        cfg.codebuddy.profile_dir = PathBuf::from("E:/tmp/profile");
        assert_eq!(
            cfg.codebuddy.resolved_cwd(),
            PathBuf::from("E:/tmp/profile/workdir")
        );
        cfg.codebuddy.cwd = PathBuf::from("E:/repo");
        assert!(cfg.codebuddy.resolved_cwd().ends_with("repo"));
    }
}

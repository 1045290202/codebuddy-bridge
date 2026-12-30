//! Routes chat requests to per-system-prompt managed CodeBuddy serve instances.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_stream::try_stream;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use tokio::sync::Mutex;

use crate::backend::codebuddy::{CodeBuddyBackend, CodeBuddyBackendConfig};
use crate::backend::{AgentBackend, AgentEvent};
use crate::config::CodeBuddyConfig;
use crate::error::BridgeError;
use crate::openai::ChatRequest;
use crate::tools::ToolBridge;
use crate::upstream::acp::{AcpClient, AvailableModels};
use crate::upstream::process::{ManagedServe, SystemPromptArg, spawn_serve_on};

/// Backend that lazily starts one isolated `codebuddy --serve` per distinct
/// caller system prompt, passing it through `--system-prompt-file`.
#[derive(Clone)]
pub struct CodeBuddyRouter {
    inner: Arc<Inner>,
}

struct Inner {
    cfg: CodeBuddyConfig,
    cwd: PathBuf,
    idle_timeout: Duration,
    session_ttl: Duration,
    max_sessions: usize,
    tools: Arc<ToolBridge>,
    mcp_base_url: String,
    instances: Mutex<HashMap<String, Arc<PromptInstance>>>,
    catalog_instance: Mutex<Option<Arc<PromptInstance>>>,
}

struct PromptInstance {
    port: u16,
    _serve: ManagedServe,
    prompt_file: Option<PathBuf>,
    client: Arc<AcpClient>,
    backend: Arc<CodeBuddyBackend>,
    last_used: StdMutex<Instant>,
    /// Chat streams currently reading from this instance.
    inflight: AtomicUsize,
}

impl PromptInstance {
    fn is_evictable(&self) -> bool {
        self.inflight.load(Ordering::SeqCst) == 0 && !self.backend.has_suspended_turns()
    }
}

/// Keeps an instance alive for as long as a chat stream is reading from it.
struct InflightGuard(Arc<PromptInstance>);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Drop for PromptInstance {
    fn drop(&mut self) {
        if let Some(path) = &self.prompt_file {
            let _ = std::fs::remove_file(path);
        }
        tracing::info!(
            port = self.port,
            "stopped per-prompt codebuddy serve instance"
        );
    }
}

impl CodeBuddyRouter {
    /// Create a router; serve processes are spawned on first use.
    pub fn new(
        cfg: CodeBuddyConfig,
        tools: Arc<ToolBridge>,
        mcp_base_url: String,
    ) -> Result<Self, BridgeError> {
        cfg.prepare_dirs()?;
        let cwd = cfg.resolved_cwd();
        let idle_timeout = Duration::from_secs(cfg.stream_idle_timeout_secs);
        let session_ttl = Duration::from_secs(cfg.session_ttl_secs);
        let max_sessions = cfg.max_sessions;
        Ok(Self {
            inner: Arc::new(Inner {
                cfg,
                cwd,
                idle_timeout,
                session_ttl,
                max_sessions,
                tools,
                mcp_base_url,
                instances: Mutex::new(HashMap::new()),
                catalog_instance: Mutex::new(None),
            }),
        })
    }

    /// Probe live serve instances; returns OK when no instance exists yet.
    pub async fn health(&self) -> Result<(), BridgeError> {
        let clients: Vec<Arc<AcpClient>> = {
            let map = self.inner.instances.lock().await;
            map.values()
                .map(|instance| instance.client.clone())
                .collect()
        };
        if clients.is_empty() {
            return Ok(());
        }
        let mut last_err = None;
        for client in clients {
            match client.health().await {
                Ok(_) => return Ok(()),
                Err(err) => last_err = Some(err),
            }
        }
        Err(last_err.unwrap_or_else(|| BridgeError::UpstreamUnavailable("no live upstream".into())))
    }

    /// Fetch the CodeBuddy account model catalog on a dedicated catalog-only
    /// serve. CodeBuddy keeps dynamic MCP config process-wide: a `session/new`
    /// on a chat serve reconciles and can evict the `bridge` MCP connection of
    /// a suspended tool turn, so catalog queries must never share chat serves.
    pub async fn list_models(&self) -> Result<AvailableModels, BridgeError> {
        let cwd = self.inner.cwd.to_string_lossy().into_owned();
        let instance = self.catalog_instance().await?;
        instance.client.list_models(&cwd).await
    }

    /// Close connections and stop all managed serve instances.
    pub async fn shutdown(&self) {
        let instances: Vec<Arc<PromptInstance>> = {
            let mut map = self.inner.instances.lock().await;
            map.drain().map(|(_, instance)| instance).collect()
        };
        let catalog = self.inner.catalog_instance.lock().await.take();
        for instance in instances.iter().chain(catalog.iter()) {
            instance.client.close().await;
        }
    }

    async fn catalog_instance(&self) -> Result<Arc<PromptInstance>, BridgeError> {
        let mut slot = self.inner.catalog_instance.lock().await;
        if let Some(instance) = slot.as_ref() {
            return Ok(instance.clone());
        }
        let chat_ports: Vec<u16> = {
            let map = self.inner.instances.lock().await;
            map.values().map(|instance| instance.port).collect()
        };
        let port = self.allocate_port(&chat_ports).await?;
        tracing::info!(port, "spawning catalog-only codebuddy serve instance");
        let instance = self
            .spawn_instance(port, SystemPromptArg::Inline(" ".to_string()), None)
            .await?;
        *slot = Some(instance.clone());
        Ok(instance)
    }

    async fn acquire(&self, system_text: &str) -> Result<Arc<PromptInstance>, BridgeError> {
        let key = if system_text.trim().is_empty() {
            String::new()
        } else {
            system_text.to_string()
        };
        let mut map = self.inner.instances.lock().await;
        if let Some(instance) = map.get(&key) {
            *instance.last_used.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
            return Ok(instance.clone());
        }

        while map.len() >= self.inner.cfg.max_upstreams {
            let oldest = map
                .iter()
                .filter(|(_, instance)| instance.is_evictable())
                .min_by_key(|(_, instance)| {
                    *instance.last_used.lock().unwrap_or_else(|e| e.into_inner())
                })
                .map(|(key, _)| key.clone());
            match oldest {
                Some(oldest) => {
                    map.remove(&oldest);
                    tracing::info!("evicted per-prompt serve instance (max_upstreams reached)");
                }
                None => {
                    return Err(BridgeError::UpstreamUnavailable(format!(
                        "all {} serve instances are busy with in-flight or pending tool turns",
                        self.inner.cfg.max_upstreams
                    )));
                }
            }
        }

        let chat_ports: Vec<u16> = map.values().map(|instance| instance.port).collect();
        let port = self.allocate_port(&chat_ports).await?;
        let (prompt_arg, prompt_file) = if key.is_empty() {
            (SystemPromptArg::Inline(" ".to_string()), None)
        } else {
            let dir = self.inner.cfg.resolved_profile_dir().join("system-prompts");
            std::fs::create_dir_all(&dir).map_err(|e| {
                BridgeError::Config(format!(
                    "failed to create system prompt dir {}: {e}",
                    dir.display()
                ))
            })?;
            let file = dir.join(format!("system-{port}.txt"));
            std::fs::write(&file, &key).map_err(|e| {
                BridgeError::Config(format!(
                    "failed to write system prompt file {}: {e}",
                    file.display()
                ))
            })?;
            (SystemPromptArg::File(file.clone()), Some(file))
        };

        tracing::info!(
            port,
            system_chars = key.chars().count(),
            "spawning per-system-prompt codebuddy serve"
        );
        let instance = self.spawn_instance(port, prompt_arg, prompt_file).await?;
        map.insert(key, instance.clone());
        Ok(instance)
    }

    async fn spawn_instance(
        &self,
        port: u16,
        prompt_arg: SystemPromptArg,
        prompt_file: Option<PathBuf>,
    ) -> Result<Arc<PromptInstance>, BridgeError> {
        let serve = spawn_serve_on(&self.inner.cfg, port, prompt_arg).await?;
        let base_url = format!("http://127.0.0.1:{port}");
        let client = Arc::new(AcpClient::new(base_url, None)?);
        client.ensure_connected().await?;
        let backend = Arc::new(CodeBuddyBackend::new(
            client.clone(),
            self.inner.tools.clone(),
            CodeBuddyBackendConfig {
                cwd: self.inner.cwd.to_string_lossy().into_owned(),
                idle_timeout: self.inner.idle_timeout,
                session_ttl: self.inner.session_ttl,
                max_sessions: self.inner.max_sessions,
                embed_system_prompt: false,
                mcp_base_url: self.inner.mcp_base_url.clone(),
            },
        ));
        Ok(Arc::new(PromptInstance {
            port,
            _serve: serve,
            prompt_file,
            client,
            backend,
            last_used: StdMutex::new(Instant::now()),
            inflight: AtomicUsize::new(0),
        }))
    }

    async fn allocate_port(&self, reserved: &[u16]) -> Result<u16, BridgeError> {
        let start = self.inner.cfg.port;
        for offset in 0..64u16 {
            let Some(port) = start.checked_add(offset) else {
                break;
            };
            if port == 0 || port == u16::MAX {
                continue;
            }
            if reserved.contains(&port) {
                continue;
            }
            if tokio::net::TcpListener::bind(("127.0.0.1", port))
                .await
                .is_ok()
            {
                return Ok(port);
            }
        }
        Err(BridgeError::UpstreamUnavailable(format!(
            "no free port in {}..{} for codebuddy serve",
            start,
            start.saturating_add(63)
        )))
    }
}

impl AgentBackend for CodeBuddyRouter {
    fn chat(&self, req: ChatRequest) -> BoxStream<'static, Result<AgentEvent, BridgeError>> {
        let this = self.clone();
        Box::pin(try_stream! {
            let system_text = req.system_text.clone();
            let instance = this.acquire(&system_text).await?;
            instance.inflight.fetch_add(1, Ordering::SeqCst);
            let _inflight = InflightGuard(instance.clone());
            let mut stream = instance.backend.chat(req);
            while let Some(event) = stream.next().await {
                yield event?;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn allocate_port_skips_bound_and_reserved_ports() {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let bound = listener.local_addr().unwrap().port();
        if bound >= u16::MAX - 64 {
            return;
        }
        let profile_dir =
            std::env::temp_dir().join(format!("cb-router-test-{}", uuid::Uuid::new_v4().simple()));
        let cfg = CodeBuddyConfig {
            port: bound,
            profile_dir: profile_dir.clone(),
            ..Default::default()
        };
        let router = CodeBuddyRouter::new(
            cfg,
            Arc::new(ToolBridge::new()),
            "http://127.0.0.1:1".to_string(),
        )
        .unwrap();
        let reserved = bound + 1;
        let port = router.allocate_port(&[reserved]).await.unwrap();
        assert!(port != bound && port != reserved);
        drop(router);
        drop(listener);
        let _ = std::fs::remove_dir_all(profile_dir);
    }
}

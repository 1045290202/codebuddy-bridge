//! Routes chat requests to isolated managed CodeBuddy serve lanes.
//!
//! One lane is one `codebuddy --serve` process executing at most one prompt
//! turn (running or suspended on client tools) at a time, and each fresh
//! CodeBuddy session on that lane uses its own ACP connection. Once a lane hosts
//! a live `SessionEntry`, it belongs to that conversation and is never rebound
//! to another session; only lane retirement (poisoned, TTL, or over-cap idle
//! past the grace window) closes it. `max_upstreams` is a soft cap on retained
//! idle warm lanes: active or tool-suspended lanes are never evicted to satisfy it.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant};

use async_stream::try_stream;
use futures_util::StreamExt;
use futures_util::stream::BoxStream;
use tokio::sync::Mutex;

use crate::backend::codebuddy::{CodeBuddyBackend, CodeBuddyBackendConfig, LaneWork, within_idle};
use crate::backend::{AgentBackend, AgentEvent};
use crate::config::CodeBuddyConfig;
use crate::error::BridgeError;
use crate::openai::ChatRequest;
use crate::tools::ToolBridge;
use crate::upstream::acp::{AcpClient, AvailableModels};
use crate::upstream::process::{ManagedServe, SystemPromptArg, spawn_serve_on};

/// Minimum continuous idle time before an over-cap lane is eligible for LRU
/// retirement. Protects warm conversations from churn when subagents finish.
const IDLE_LANE_EVICT_GRACE: Duration = Duration::from_secs(60);

type ServeSpawner = Arc<
    dyn Fn(
            u16,
            Option<SystemPromptArg>,
        ) -> Pin<Box<dyn Future<Output = Result<SpawnedServe, BridgeError>> + Send>>
        + Send
        + Sync,
>;

pub(crate) struct SpawnedServe {
    base_url: String,
    serve: Option<ManagedServe>,
    cleanup: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// Backend that lazily maintains isolated serve lanes per caller system prompt.
#[derive(Clone)]
pub struct CodeBuddyRouter {
    inner: Arc<Inner>,
}

struct Inner {
    cfg: CodeBuddyConfig,
    cwd: PathBuf,
    idle_timeout: Duration,
    session_ttl: Duration,
    routed_prompts: bool,
    tools: Arc<ToolBridge>,
    mcp_base_url: String,
    lanes: StdMutex<HashMap<String, Arc<Lane>>>,
    reserved_ports: Arc<StdMutex<HashSet<u16>>>,
    catalog_slot: Mutex<Option<Arc<CatalogLane>>>,
    spawner: ServeSpawner,
}

struct Lane {
    id: String,
    lane_key: String,
    port: u16,
    _serve: Option<ManagedServe>,
    prompt_file: Option<PathBuf>,
    cleanup: Option<Arc<dyn Fn() + Send + Sync>>,
    backend: CodeBuddyBackend,
    reserved_ports: Arc<StdMutex<HashSet<u16>>>,
}

impl Drop for Lane {
    fn drop(&mut self) {
        self.backend.close_background();
        if let Some(cleanup) = &self.cleanup {
            cleanup();
        }
        if let Some(path) = &self.prompt_file {
            let _ = std::fs::remove_file(path);
        }
        self.reserved_ports
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.port);
        tracing::info!(port = self.port, "stopped lane codebuddy serve instance");
    }
}

struct CatalogLane {
    port: u16,
    _serve: Option<ManagedServe>,
    client: Arc<AcpClient>,
    cleanup: Option<Arc<dyn Fn() + Send + Sync>>,
    reserved_ports: Arc<StdMutex<HashSet<u16>>>,
}

impl Drop for CatalogLane {
    fn drop(&mut self) {
        if let Some(cleanup) = &self.cleanup {
            cleanup();
        }
        let client = self.client.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                client.close().await;
            });
        }
        self.reserved_ports
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.port);
    }
}

impl CodeBuddyRouter {
    /// Create a router; serve processes are spawned lazily per isolated lane.
    pub fn new(
        cfg: CodeBuddyConfig,
        tools: Arc<ToolBridge>,
        mcp_base_url: String,
    ) -> Result<Self, BridgeError> {
        let spawner_cfg = cfg.clone();
        let spawner: ServeSpawner = Arc::new(move |port, prompt_arg| {
            let cfg = spawner_cfg.clone();
            Box::pin(async move {
                let serve = spawn_serve_on(&cfg, port, prompt_arg).await?;
                let base_url = serve.base_url().to_string();
                Ok(SpawnedServe {
                    base_url,
                    serve: Some(serve),
                    cleanup: None,
                })
            })
        });
        Self::with_spawner(cfg, tools, mcp_base_url, spawner)
    }

    pub(crate) fn with_spawner(
        cfg: CodeBuddyConfig,
        tools: Arc<ToolBridge>,
        mcp_base_url: String,
        spawner: ServeSpawner,
    ) -> Result<Self, BridgeError> {
        cfg.prepare_dirs()?;
        let cwd = cfg.resolved_cwd();
        let idle_timeout = Duration::from_secs(cfg.stream_idle_timeout_secs);
        let session_ttl = Duration::from_secs(cfg.session_ttl_secs);
        let routed_prompts = cfg.routes_system_prompts();
        let inner = Arc::new(Inner {
            cfg,
            cwd,
            idle_timeout,
            session_ttl,
            routed_prompts,
            tools,
            mcp_base_url,
            lanes: StdMutex::new(HashMap::new()),
            reserved_ports: Arc::new(StdMutex::new(HashSet::new())),
            catalog_slot: Mutex::new(None),
            spawner,
        });
        spawn_lane_reaper(Arc::downgrade(&inner));
        Ok(Self { inner })
    }

    /// Probe live serve lanes; returns OK when no lane exists yet.
    pub async fn health(&self) -> Result<(), BridgeError> {
        let clients: Vec<Arc<AcpClient>> = {
            let map = self.inner.lanes.lock().unwrap_or_else(|e| e.into_inner());
            map.values()
                .map(|lane| lane.backend.health_client())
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
    /// serve, isolated from all chat lanes and their MCP sessions.
    pub async fn list_models(&self) -> Result<AvailableModels, BridgeError> {
        let cwd = self.inner.cwd.to_string_lossy().into_owned();
        let instance = self.catalog_instance().await?;
        instance.client.list_models(&cwd).await
    }

    /// Close connections and stop all managed serve instances.
    pub async fn shutdown(&self) {
        let lanes: Vec<Arc<Lane>> = {
            let mut map = self.inner.lanes.lock().unwrap_or_else(|e| e.into_inner());
            map.drain().map(|(_, lane)| lane).collect()
        };
        for lane in &lanes {
            lane.backend.close_background();
        }
        drop(lanes);
        if let Some(catalog) = self.inner.catalog_slot.lock().await.take() {
            catalog.client.close().await;
        }
    }

    #[cfg(test)]
    pub(crate) fn lane_count_for_test(&self) -> usize {
        self.inner
            .lanes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    async fn catalog_instance(&self) -> Result<Arc<CatalogLane>, BridgeError> {
        if let Some(existing) = self.inner.catalog_slot.lock().await.clone() {
            return Ok(existing);
        }
        let port = self.reserve_port(&[])?;
        let spawned = match (self.inner.spawner)(
            port,
            Some(SystemPromptArg::Inline(" ".to_string())),
        )
        .await
        {
            Ok(spawned) => spawned,
            Err(err) => {
                self.release_port(port);
                return Err(err);
            }
        };
        let setup: Result<Arc<AcpClient>, BridgeError> = async {
            let client = Arc::new(AcpClient::new(spawned.base_url.clone(), None)?);
            within_idle(
                self.inner.idle_timeout,
                "catalog ACP initialize",
                client.ensure_connected(),
            )
            .await?;
            Ok(client)
        }
        .await;
        let client = match setup {
            Ok(client) => client,
            Err(err) => {
                self.release_port(port);
                drop(spawned.serve);
                return Err(err);
            }
        };
        let lane = Arc::new(CatalogLane {
            port,
            _serve: spawned.serve,
            client,
            cleanup: spawned.cleanup,
            reserved_ports: self.inner.reserved_ports.clone(),
        });
        let mut slot = self.inner.catalog_slot.lock().await;
        Ok(slot.get_or_insert_with(|| lane.clone()).clone())
    }

    fn release_port(&self, port: u16) {
        self.inner
            .reserved_ports
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&port);
    }

    fn reserve_port(&self, extra_reserved: &[u16]) -> Result<u16, BridgeError> {
        let start = self.inner.cfg.port;
        let mut reserved = self
            .inner
            .reserved_ports
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for offset in 0..128u16 {
            let Some(port) = start.checked_add(offset) else {
                break;
            };
            if port == 0 || port == u16::MAX {
                continue;
            }
            if reserved.contains(&port) || extra_reserved.contains(&port) {
                continue;
            }
            if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
                reserved.insert(port);
                return Ok(port);
            }
        }
        Err(BridgeError::UpstreamUnavailable(format!(
            "no free port in {}..{} for codebuddy serve",
            start,
            start.saturating_add(127)
        )))
    }

    fn lane_key(&self, system_text: &str) -> String {
        if !self.inner.routed_prompts || system_text.trim().is_empty() {
            String::new()
        } else {
            system_text.to_string()
        }
    }

    async fn spawn_lane(
        &self,
        system_text: &str,
        lane_key: String,
    ) -> Result<Arc<Lane>, BridgeError> {
        let port = self.reserve_port(&[])?;
        let prepare_prompt =
            || -> Result<(Option<SystemPromptArg>, Option<PathBuf>), BridgeError> {
                if !self.inner.routed_prompts {
                    return Ok((None, None));
                }
                if lane_key.is_empty() {
                    return Ok((Some(SystemPromptArg::Inline(" ".to_string())), None));
                }
                let dir = self.inner.cfg.resolved_profile_dir().join("system-prompts");
                std::fs::create_dir_all(&dir).map_err(|e| {
                    BridgeError::Config(format!(
                        "failed to create system prompt dir {}: {e}",
                        dir.display()
                    ))
                })?;
                let file = dir.join(format!("system-{port}.txt"));
                std::fs::write(&file, &lane_key).map_err(|e| {
                    BridgeError::Config(format!(
                        "failed to write system prompt file {}: {e}",
                        file.display()
                    ))
                })?;
                Ok((Some(SystemPromptArg::File(file.clone())), Some(file)))
            };
        let (prompt_arg, prompt_file) = match prepare_prompt() {
            Ok(pair) => pair,
            Err(err) => {
                self.release_port(port);
                return Err(err);
            }
        };
        tracing::info!(
            port,
            system_chars = system_text.chars().count(),
            "spawning lane codebuddy serve"
        );
        let spawned = match (self.inner.spawner)(port, prompt_arg).await {
            Ok(spawned) => spawned,
            Err(err) => {
                if let Some(path) = &prompt_file {
                    let _ = std::fs::remove_file(path);
                }
                self.release_port(port);
                return Err(err);
            }
        };
        let client_setup: Result<Arc<AcpClient>, BridgeError> = async {
            let client = Arc::new(AcpClient::new(spawned.base_url.clone(), None)?);
            within_idle(
                self.inner.idle_timeout,
                "lane ACP initialize",
                client.ensure_connected(),
            )
            .await?;
            Ok(client)
        }
        .await;
        let client = match client_setup {
            Ok(client) => client,
            Err(err) => {
                self.release_port(port);
                if let Some(path) = &prompt_file {
                    let _ = std::fs::remove_file(path);
                }
                drop(spawned.serve);
                if let Some(cleanup) = &spawned.cleanup {
                    cleanup();
                }
                return Err(err);
            }
        };
        let backend = CodeBuddyBackend::new(
            client,
            self.inner.tools.clone(),
            CodeBuddyBackendConfig {
                cwd: self.inner.cwd.to_string_lossy().into_owned(),
                idle_timeout: self.inner.idle_timeout,
                session_ttl: self.inner.session_ttl,
                max_sessions: self.inner.cfg.max_sessions,
                embed_system_prompt: !self.inner.routed_prompts,
                mcp_base_url: self.inner.mcp_base_url.clone(),
            },
        );
        Ok(Arc::new(Lane {
            id: format!("lane-{}", uuid::Uuid::new_v4().simple()),
            lane_key,
            port,
            _serve: spawned.serve,
            prompt_file,
            cleanup: spawned.cleanup,
            backend,
            reserved_ports: self.inner.reserved_ports.clone(),
        }))
    }

    async fn claim_or_spawn(
        &self,
        req: &ChatRequest,
    ) -> Result<(Arc<Lane>, LaneWork), BridgeError> {
        let lane_key = self.lane_key(&req.system_text);
        let mut retired: Vec<(Arc<Lane>, tokio::sync::OwnedMutexGuard<()>)> = Vec::new();
        let claimed = {
            let mut map = self.inner.lanes.lock().unwrap_or_else(|e| e.into_inner());
            let found = find_claim_in_lanes(&map, &lane_key, req);
            if found.is_some() {
                retired = reap_lanes_locked(&self.inner, &mut map);
            }
            found
        };
        drop(retired);

        if let Some(pair) = claimed {
            return Ok(pair);
        }

        let lane = self.spawn_lane(&req.system_text, lane_key).await?;
        let guard = lane.backend.try_claim_fresh().ok_or_else(|| {
            BridgeError::UpstreamUnavailable("brand-new serve lane is unexpectedly busy".into())
        })?;
        {
            let mut map = self.inner.lanes.lock().unwrap_or_else(|e| e.into_inner());
            map.insert(lane.id.clone(), lane.clone());
        }
        self.reap_lanes();
        Ok((
            lane,
            LaneWork::Fresh {
                guard,
                reason: "no_claimable_lane",
            },
        ))
    }

    fn reap_lanes(&self) {
        let removed = {
            let mut map = self.inner.lanes.lock().unwrap_or_else(|e| e.into_inner());
            reap_lanes_locked(&self.inner, &mut map)
        };
        drop(removed);
    }
}

fn find_claim_in_lanes(
    map: &HashMap<String, Arc<Lane>>,
    lane_key: &str,
    req: &ChatRequest,
) -> Option<(Arc<Lane>, LaneWork)> {
    // 1. Resume the exact suspended turn matching the trailing tool results.
    if !req.tool_results.is_empty() {
        for lane in map.values() {
            if lane.lane_key != lane_key || lane.backend.is_poisoned() {
                continue;
            }
            if let Some(turn) = lane.backend.try_take_suspended(req) {
                lane.backend.touch();
                return Some((lane.clone(), LaneWork::Resume(turn)));
            }
        }
    }

    // 2. Continue an idle compatible session (pure user turn) on its own lane/connection.
    for lane in map.values() {
        if lane.lane_key != lane_key || lane.backend.is_poisoned() {
            continue;
        }
        if let Some((session, guard)) = lane.backend.try_claim_continuation(req) {
            return Some((lane.clone(), LaneWork::Continue { session, guard }));
        }
    }

    // 3. Rebind only a completely blank idle lane (no live SessionEntry). A lane
    //    that already hosts another conversation's session is never preempted.
    for lane in map.values() {
        if lane.lane_key != lane_key || lane.backend.is_poisoned() {
            continue;
        }
        if let Some(guard) = lane.backend.try_claim_blank_fresh() {
            lane.backend.touch();
            return Some((
                lane.clone(),
                LaneWork::Fresh {
                    guard,
                    reason: "rebind_blank_lane",
                },
            ));
        }
    }

    None
}

fn reap_lanes_locked(
    inner: &Inner,
    map: &mut HashMap<String, Arc<Lane>>,
) -> Vec<(Arc<Lane>, tokio::sync::OwnedMutexGuard<()>)> {
    reap_lanes_at(inner, map, Instant::now())
}

fn reap_lanes_at(
    inner: &Inner,
    map: &mut HashMap<String, Arc<Lane>>,
    now: Instant,
) -> Vec<(Arc<Lane>, tokio::sync::OwnedMutexGuard<()>)> {
    let mut removed: Vec<(Arc<Lane>, tokio::sync::OwnedMutexGuard<()>)> = Vec::new();

    let expired_or_poisoned: Vec<String> = map
        .iter()
        .filter(|(_, lane)| {
            lane.backend.is_poisoned()
                || now.saturating_duration_since(lane.backend.last_used()) >= inner.session_ttl
        })
        .map(|(id, _)| id.clone())
        .collect();
    for id in expired_or_poisoned {
        let Some(lane) = map.get(&id) else {
            continue;
        };
        if let Some(guard) = lane.backend.try_lock_clean_idle()
            && let Some(lane) = map.remove(&id)
        {
            removed.push((lane, guard));
        }
    }

    while map.len() > inner.cfg.max_upstreams {
        let mut candidates: Vec<(Instant, String)> = map
            .iter()
            .filter(|(_, lane)| {
                now.saturating_duration_since(lane.backend.last_used()) >= IDLE_LANE_EVICT_GRACE
            })
            .map(|(id, lane)| (lane.backend.last_used(), id.clone()))
            .collect();
        candidates.sort_by_key(|(time, _)| *time);
        let mut evicted_one = false;
        for (_, id) in candidates {
            if map.len() <= inner.cfg.max_upstreams {
                break;
            }
            let Some(lane) = map.get(&id) else {
                continue;
            };
            if let Some(guard) = lane.backend.try_lock_clean_idle()
                && let Some(lane) = map.remove(&id)
            {
                removed.push((lane, guard));
                evicted_one = true;
                break;
            }
        }
        if !evicted_one {
            break;
        }
    }

    removed
}

fn spawn_lane_reaper(weak: Weak<Inner>) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(30));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            let Some(inner) = weak.upgrade() else {
                break;
            };
            let removed = {
                let mut map = inner.lanes.lock().unwrap_or_else(|e| e.into_inner());
                reap_lanes_locked(&inner, &mut map)
            };
            drop(removed);
        }
    });
}

impl AgentBackend for CodeBuddyRouter {
    fn chat(&self, req: ChatRequest) -> BoxStream<'static, Result<AgentEvent, BridgeError>> {
        let this = self.clone();
        Box::pin(try_stream! {
            let (lane, work) = this.claim_or_spawn(&req).await?;
            let mut stream = lane.backend.lane_work_stream(req, work);
            while let Some(item) = stream.next().await {
                match item {
                    Ok(event) => yield event,
                    Err(err) => {
                        lane.backend.touch();
                        this.reap_lanes();
                        Err(err)?;
                    }
                }
            }
            lane.backend.touch();
            this.reap_lanes();
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::sse::{Event, Sse};
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use axum::{Json, Router as AxumRouter};
    use futures_util::StreamExt;
    use futures_util::stream;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use crate::openai::{ChatCompletionRequest, normalize_request};

    #[test]
    fn reserve_port_skips_bound_and_reserved_ports() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let bound = listener.local_addr().unwrap().port();
        if bound >= u16::MAX - 128 {
            return;
        }
        let mut cfg = CodeBuddyConfig {
            port: bound,
            ..Default::default()
        };
        cfg.profile_dir =
            std::env::temp_dir().join(format!("cb-router-port-{}", uuid::Uuid::new_v4().simple()));
        let mut router = CodeBuddyRouter::new(
            cfg,
            Arc::new(ToolBridge::new()),
            "http://127.0.0.1:1".into(),
        )
        .unwrap();
        Arc::get_mut(&mut router.inner).unwrap().cfg.port = bound;
        let p1 = router.reserve_port(&[]).unwrap();
        assert_ne!(p1, bound);
        let p2 = router.reserve_port(&[]).unwrap();
        assert_ne!(p2, p1);
        assert_ne!(p2, bound);
        let p3 = router.reserve_port(&[p1, p2]).unwrap();
        assert!(p3 != p1 && p3 != p2 && p3 != bound);
    }

    struct LaneMock {
        next_conn: AtomicUsize,
        next_session: AtomicUsize,
        session_news: AtomicUsize,
        multi_session_on_conn: AtomicUsize,
        prompt_count: AtomicUsize,
        conn_sessions: StdMutex<HashMap<String, String>>,
        session_mcp: StdMutex<HashMap<String, String>>,
        conn_ids: StdMutex<Vec<String>>,
        closed_conns: StdMutex<Vec<String>>,
        cancels: StdMutex<Vec<String>>,
        shutdown: Arc<AtomicBool>,
    }

    impl LaneMock {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                next_conn: AtomicUsize::new(0),
                next_session: AtomicUsize::new(0),
                session_news: AtomicUsize::new(0),
                multi_session_on_conn: AtomicUsize::new(0),
                prompt_count: AtomicUsize::new(0),
                conn_sessions: StdMutex::new(HashMap::new()),
                session_mcp: StdMutex::new(HashMap::new()),
                conn_ids: StdMutex::new(Vec::new()),
                closed_conns: StdMutex::new(Vec::new()),
                cancels: StdMutex::new(Vec::new()),
                shutdown: Arc::new(AtomicBool::new(false)),
            })
        }
    }

    fn sse_one(value: Value) -> Response {
        let events = stream::iter(vec![Ok::<_, Infallible>(
            Event::default().event("message").data(value.to_string()),
        )]);
        Sse::new(events).into_response()
    }

    async fn mock_connect(State(mock): State<Arc<LaneMock>>) -> Json<Value> {
        let n = mock.next_conn.fetch_add(1, Ordering::SeqCst) + 1;
        let cid = format!("conn-{n}");
        mock.conn_ids.lock().unwrap().push(cid.clone());
        Json(json!({ "connectionId": cid }))
    }

    async fn mock_delete_acp(State(mock): State<Arc<LaneMock>>, headers: HeaderMap) -> StatusCode {
        if let Some(conn) = headers
            .get("acp-connection-id")
            .and_then(|v| v.to_str().ok())
        {
            mock.closed_conns.lock().unwrap().push(conn.to_string());
        }
        StatusCode::OK
    }

    async fn mock_acp(
        State(mock): State<Arc<LaneMock>>,
        headers: HeaderMap,
        Json(req): Json<Value>,
    ) -> Response {
        let conn = headers
            .get("acp-connection-id")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        match req
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
        {
            "initialize" => {
                sse_one(json!({ "jsonrpc": "2.0", "id": id, "result": { "protocolVersion": 1 } }))
            }
            "session/new" => {
                let mut map = mock.conn_sessions.lock().unwrap();
                if map.contains_key(&conn) {
                    mock.multi_session_on_conn.fetch_add(1, Ordering::SeqCst);
                }
                let sid = format!("s-{}", mock.next_session.fetch_add(1, Ordering::SeqCst) + 1);
                map.insert(conn.clone(), sid.clone());
                if let Some(url) = req
                    .pointer("/params/mcpServers/0/url")
                    .and_then(Value::as_str)
                {
                    mock.session_mcp
                        .lock()
                        .unwrap()
                        .insert(sid.clone(), url.to_string());
                }
                drop(map);
                mock.session_news.fetch_add(1, Ordering::SeqCst);
                sse_one(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "sessionId": sid,
                        "models": { "currentModelId": "minimax-m4", "availableModels": [{ "modelId": "minimax-m4" }] }
                    }
                }))
            }
            "session/set_model" => sse_one(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
            "session/prompt" => {
                mock.prompt_count.fetch_add(1, Ordering::SeqCst);
                let sid = req
                    .pointer("/params/sessionId")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let expected_sid = mock
                    .conn_sessions
                    .lock()
                    .unwrap()
                    .get(&conn)
                    .cloned()
                    .unwrap_or_default();
                let text = req
                    .pointer("/params/prompt")
                    .and_then(Value::as_array)
                    .and_then(|arr| arr.first())
                    .and_then(|b| b.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                if sid != expected_sid || sid.is_empty() {
                    return sse_one(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32000, "message": format!("cross-session prompt routed to wrong connection session {sid} != {expected_sid}") }
                    }));
                }
                let mcp_url = mock.session_mcp.lock().unwrap().get(&sid).cloned();
                let events = async_stream::stream! {
                    yield Ok::<_, Infallible>(Event::default().event("message").data(json!({
                        "jsonrpc": "2.0",
                        "method": "session/update",
                        "params": { "sessionId": "foreign-session", "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "FOREIGN_DELTA" } } }
                    }).to_string()));

                    if text.contains("hang-forever") {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        return;
                    }
                    if text.contains("slow") {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }

                    if text.contains("parallel-preview")
                        && let Some(mcp_url) = mcp_url
                    {
                        for update in [
                            json!({
                                "sessionUpdate": "tool_call", "toolCallId": "upstream-tc-read",
                                "title": "mcp__bridge__Read", "status": "in_progress", "rawInput": {},
                                "_meta": { "codebuddy.ai/toolName": "mcp__bridge__Read" }
                            }),
                            json!({
                                "sessionUpdate": "tool_call", "toolCallId": "upstream-tc-read",
                                "title": "Read", "status": "pending", "rawInput": { "file_path": "late.txt" },
                                "_meta": { "codebuddy.ai/toolName": "mcp__bridge__Read", "codebuddy.ai/toolArgumentsComplete": true }
                            }),
                            json!({
                                "sessionUpdate": "tool_call", "toolCallId": "upstream-tc-grep",
                                "title": "mcp__bridge__Grep", "status": "in_progress", "rawInput": {},
                                "_meta": { "codebuddy.ai/toolName": "mcp__bridge__Grep" }
                            }),
                            json!({
                                "sessionUpdate": "tool_call", "toolCallId": "upstream-tc-grep",
                                "title": "Grep", "status": "pending", "rawInput": { "pattern": "needle" },
                                "_meta": { "codebuddy.ai/toolName": "mcp__bridge__Grep", "codebuddy.ai/toolArgumentsComplete": true }
                            }),
                        ] {
                            yield Ok(Event::default().event("message").data(json!({
                                "jsonrpc": "2.0", "method": "session/update",
                                "params": { "sessionId": sid, "update": update }
                            }).to_string()));
                        }

                        let http = reqwest::Client::new();
                        // Grep arrives immediately (before Read), Read arrives at ~200ms
                        // (well beyond the old 80ms grace window). Expected preview order
                        // is [Read, Grep], so suspension must collect both and reorder.
                        let grep_task = tokio::spawn({
                            let mcp_url = mcp_url.clone();
                            let http = http.clone();
                            async move {
                                post_mock_mcp_call(&http, &mcp_url, 101, "Grep", json!({ "pattern": "needle" })).await
                            }
                        });
                        let read_task = tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                            post_mock_mcp_call(&http, &mcp_url, 102, "Read", json!({ "file_path": "late.txt" })).await
                        });
                        let grep_resp = grep_task.await.unwrap();
                        let read_resp = read_task.await.unwrap();
                        assert!(grep_resp.get("error").is_none(), "grep MCP call failed: {grep_resp}");
                        assert!(read_resp.get("error").is_none(), "read MCP call failed: {read_resp}");
                        let grep_text = grep_resp.pointer("/result/content/0/text").and_then(Value::as_str).unwrap_or("");
                        let read_text = read_resp.pointer("/result/content/0/text").and_then(Value::as_str).unwrap_or("");
                        yield Ok(Event::default().event("message").data(json!({
                            "jsonrpc": "2.0", "method": "session/update",
                            "params": { "sessionId": sid, "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": { "type": "text", "text": format!("parallel-saw:read={read_text};grep={grep_text}") }
                            } }
                        }).to_string()));
                    } else if text.contains("parallel-no-preview")
                        && let Some(mcp_url) = mcp_url
                    {
                        let http = reqwest::Client::new();
                        let first_task = tokio::spawn({
                            let mcp_url = mcp_url.clone();
                            let http = http.clone();
                            async move {
                                post_mock_mcp_call(&http, &mcp_url, 201, "Read", json!({ "file_path": "first.txt" })).await
                            }
                        });
                        let second_task = tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            post_mock_mcp_call(&http, &mcp_url, 202, "Read", json!({ "file_path": "second.txt" })).await
                        });
                        let first_resp = first_task.await.unwrap();
                        let second_resp = second_task.await.unwrap();
                        assert!(first_resp.get("error").is_none());
                        assert!(second_resp.get("error").is_none());
                        let t1 = first_resp.pointer("/result/content/0/text").and_then(Value::as_str).unwrap_or("");
                        let t2 = second_resp.pointer("/result/content/0/text").and_then(Value::as_str).unwrap_or("");
                        yield Ok(Event::default().event("message").data(json!({
                            "jsonrpc": "2.0", "method": "session/update",
                            "params": { "sessionId": sid, "update": {
                                "sessionUpdate": "agent_message_chunk",
                                "content": { "type": "text", "text": format!("quiet-saw:{t1}|{t2}") }
                            } }
                        }).to_string()));
                    } else if text.contains("tool-call")
                        && let Some(mcp_url) = mcp_url
                    {
                        let http = reqwest::Client::new();
                        let list: Value = http.post(&mcp_url).json(&json!({
                            "jsonrpc": "2.0", "id": 1, "method": "tools/list"
                        })).send().await.unwrap().json().await.unwrap();
                        let tool_name = list.pointer("/result/tools/0/name").and_then(Value::as_str).unwrap_or("Read").to_string();
                        let resp: Value = http.post(&mcp_url).json(&json!({
                            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                            "params": { "name": tool_name, "arguments": { "file_path": "a.txt" } }
                        })).send().await.unwrap().json().await.unwrap();
                        let result_text = resp.pointer("/result/content/0/text").and_then(Value::as_str).unwrap_or("").to_string();
                        yield Ok(Event::default().event("message").data(json!({
                            "jsonrpc": "2.0", "method": "session/update",
                            "params": { "sessionId": sid, "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": format!("tool-said:{result_text}") } } }
                        }).to_string()));
                    } else if text.contains("emit-fake-script") {
                        yield Ok(Event::default().event("message").data(json!({
                            "jsonrpc": "2.0", "method": "session/update",
                            "params": { "sessionId": sid, "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": "我先查。 [tool_calls: mcp_call({\"toolName\":\"x\"})]" } } }
                        }).to_string()));
                    } else {
                        let reply = format!("ok:{text}");
                        yield Ok(Event::default().event("message").data(json!({
                            "jsonrpc": "2.0", "method": "session/update",
                            "params": { "sessionId": sid, "update": { "sessionUpdate": "agent_message_chunk", "content": { "type": "text", "text": reply } } }
                        }).to_string()));
                    }

                    yield Ok(Event::default().event("message").data(json!({
                        "jsonrpc": "2.0", "id": id,
                        "result": { "stopReason": "end_turn", "_meta": { "codebuddy.ai/finishReason": "stop" } }
                    }).to_string()));
                };
                Sse::new(events).into_response()
            }
            "session/cancel" => {
                if let Some(sid) = req.pointer("/params/sessionId").and_then(Value::as_str) {
                    mock.cancels.lock().unwrap().push(sid.to_string());
                }
                sse_one(json!({}))
            }
            _ => sse_one(
                json!({ "jsonrpc": "2.0", "id": id, "error": { "code": -32601, "message": "unknown" } }),
            ),
        }
    }

    struct TestPool {
        router: CodeBuddyRouter,
        lanes: Arc<StdMutex<Vec<Arc<LaneMock>>>>,
    }

    async fn spawn_test_pool(max_upstreams: usize, idle_timeout: Duration) -> TestPool {
        let dir = tempfile::tempdir().unwrap().keep();
        let cfg = CodeBuddyConfig {
            port: 23000 + (uuid::Uuid::new_v4().as_u128() % 500) as u16,
            max_upstreams,
            session_ttl_secs: 3600,
            profile_dir: dir,
            ..Default::default()
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bridge_addr = listener.local_addr().unwrap();
        let mcp_base_url = format!("http://{bridge_addr}");
        let tools = Arc::new(ToolBridge::new());
        let lanes: Arc<StdMutex<Vec<Arc<LaneMock>>>> = Arc::new(StdMutex::new(Vec::new()));
        let lanes_for_spawn = lanes.clone();

        let spawner: ServeSpawner = Arc::new(move |_port, _prompt| {
            let lanes = lanes_for_spawn.clone();
            Box::pin(async move {
                let mock = LaneMock::new();
                let app = AxumRouter::new()
                    .route(
                        "/api/v1/health",
                        get(|| async { Json(json!({ "ok": true })) }),
                    )
                    .route("/api/v1/acp/connect", post(mock_connect))
                    .route("/api/v1/acp", post(mock_acp).delete(mock_delete_acp))
                    .with_state(mock.clone());
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let (tx, rx) = tokio::sync::watch::channel(false);
                tokio::spawn(async move {
                    axum::serve(listener, app)
                        .with_graceful_shutdown(async move {
                            let mut rx = rx;
                            let _ = rx.changed().await;
                        })
                        .await
                        .unwrap();
                });
                let mock_for_cleanup = mock.clone();
                let cleanup = Arc::new(move || {
                    mock_for_cleanup.shutdown.store(true, Ordering::SeqCst);
                    let _ = tx.send(true);
                });
                let base_url = format!("http://{addr}");
                lanes.lock().unwrap().push(mock);
                Ok(SpawnedServe {
                    base_url,
                    serve: None,
                    cleanup: Some(cleanup),
                })
            })
        });

        let cfg = CodeBuddyConfig {
            stream_idle_timeout_secs: idle_timeout.as_secs().max(1),
            ..cfg
        };
        let router =
            CodeBuddyRouter::with_spawner(cfg, tools.clone(), mcp_base_url, spawner).unwrap();
        let state = Arc::new(crate::server::AppState {
            backend: Arc::new(router.clone()),
            health: crate::server::HealthTarget::Router(Arc::new(router.clone())),
            models: crate::backend::catalog::ModelCatalog::live_router(Arc::new(router.clone())),
            api_key: None,
            created: 0,
            tool_bridge: tools,
        });
        let app = crate::server::build_router(state);
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        TestPool { router, lanes }
    }

    fn make_req(system: &str, user: &str, tools: bool) -> ChatRequest {
        make_messages_req(
            system,
            vec![json!({ "role": "user", "content": user })],
            tools,
        )
    }

    fn make_messages_req(system: &str, body_messages: Vec<Value>, tools: bool) -> ChatRequest {
        let mut messages = vec![json!({ "role": "system", "content": system })];
        messages.extend(body_messages);
        let mut body = json!({ "model": "minimax-m4", "stream": true, "messages": messages });
        if tools {
            body["tools"] = json!([{
                "type": "function",
                "function": {
                    "name": "Read",
                    "parameters": { "type": "object", "properties": { "file_path": { "type": "string" } } }
                }
            }]);
        }
        let parsed: ChatCompletionRequest = serde_json::from_value(body).unwrap();
        normalize_request(parsed, "minimax-m4").unwrap()
    }

    async fn drain_text(mut stream: BoxStream<'static, Result<AgentEvent, BridgeError>>) -> String {
        let mut out = String::new();
        while let Some(item) = stream.next().await {
            if let AgentEvent::TextDelta(d) = item.unwrap() {
                out.push_str(&d);
            }
        }
        out
    }

    async fn drain_tool_call(
        mut stream: BoxStream<'static, Result<AgentEvent, BridgeError>>,
    ) -> (crate::openai::ToolCall, String) {
        let mut call = None;
        let mut finish = String::new();
        while let Some(item) = stream.next().await {
            match item.unwrap() {
                AgentEvent::ToolCalls(mut calls) => call = calls.pop(),
                AgentEvent::Done { finish_reason } => finish = finish_reason,
                _ => {}
            }
        }
        assert_eq!(finish, "tool_calls");
        (call.expect("expected tool call"), finish)
    }

    async fn post_mock_mcp_call(
        http: &reqwest::Client,
        mcp_url: &str,
        id: u64,
        name: &str,
        arguments: Value,
    ) -> Value {
        http.post(mcp_url)
            .json(&json!({
                "jsonrpc": "2.0", "id": id, "method": "tools/call",
                "params": { "name": name, "arguments": arguments }
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    fn make_parallel_tools_req(system: &str, body_messages: Vec<Value>) -> ChatRequest {
        let mut messages = vec![json!({ "role": "system", "content": system })];
        messages.extend(body_messages);
        let body = json!({
            "model": "minimax-m4",
            "stream": true,
            "messages": messages,
            "tools": [
                {
                    "type": "function",
                    "function": {
                        "name": "Read",
                        "parameters": { "type": "object", "properties": { "file_path": { "type": "string" } } }
                    }
                },
                {
                    "type": "function",
                    "function": {
                        "name": "Grep",
                        "parameters": { "type": "object", "properties": { "pattern": { "type": "string" } } }
                    }
                }
            ]
        });
        let parsed: ChatCompletionRequest = serde_json::from_value(body).unwrap();
        normalize_request(parsed, "minimax-m4").unwrap()
    }

    async fn drain_tool_calls_vec(
        mut stream: BoxStream<'static, Result<AgentEvent, BridgeError>>,
    ) -> (Vec<Vec<crate::openai::ToolCall>>, String) {
        let mut batches = Vec::new();
        let mut finish = String::new();
        while let Some(item) = stream.next().await {
            match item.unwrap() {
                AgentEvent::ToolCalls(calls) => batches.push(calls),
                AgentEvent::Done { finish_reason } => finish = finish_reason,
                _ => {}
            }
        }
        (batches, finish)
    }

    #[tokio::test]
    async fn parallel_tool_calls_collected_beyond_80ms_and_resumed() {
        let pool = spawn_test_pool(1, Duration::from_secs(10)).await;
        let sys = "You are an agent for Qoder";
        let req = make_parallel_tools_req(
            sys,
            vec![json!({ "role": "user", "content": "parallel-preview now" })],
        );
        let (batches, finish) = drain_tool_calls_vec(pool.router.chat(req)).await;
        assert_eq!(finish, "tool_calls");
        assert_eq!(batches.len(), 1, "expected a single ToolCalls batch");
        let calls = &batches[0];
        assert_eq!(calls.len(), 2, "both parallel calls must be in one batch");
        // Ordered by announced preview order [Read, Grep] despite Grep arriving first.
        assert_eq!(calls[0].function.name, "Read");
        assert_eq!(calls[0].function.arguments, "{\"file_path\":\"late.txt\"}");
        assert_eq!(calls[1].function.name, "Grep");
        assert_eq!(calls[1].function.arguments, "{\"pattern\":\"needle\"}");

        let msgs = vec![
            json!({ "role": "user", "content": "parallel-preview now" }),
            json!({ "role": "assistant", "content": "", "tool_calls": [
                serde_json::to_value(&calls[0]).unwrap(),
                serde_json::to_value(&calls[1]).unwrap(),
            ] }),
            json!({ "role": "tool", "tool_call_id": calls[0].id, "content": "RESULT_READ_LATE" }),
            json!({ "role": "tool", "tool_call_id": calls[1].id, "content": "RESULT_GREP_FIRST" }),
        ];
        let resume_req = make_parallel_tools_req(sys, msgs);
        assert_eq!(resume_req.tool_results.len(), 2);
        let out = drain_text(pool.router.chat(resume_req)).await;
        assert!(out.contains("parallel-saw:"), "got {out}");
        assert!(out.contains("RESULT_READ_LATE"), "got {out}");
        assert!(out.contains("RESULT_GREP_FIRST"), "got {out}");

        let lanes = pool.lanes.lock().unwrap();
        assert_eq!(lanes.len(), 1, "resume must reuse the suspended lane");
        assert_eq!(lanes[0].session_news.load(Ordering::SeqCst), 1);
        assert_eq!(
            lanes[0].prompt_count.load(Ordering::SeqCst),
            1,
            "resume must continue the original session/prompt SSE stream"
        );
    }

    #[tokio::test]
    async fn parallel_tool_calls_without_preview_uses_quiet_window() {
        let pool = spawn_test_pool(1, Duration::from_secs(10)).await;
        let sys = "You are an agent for Qoder";
        let req = make_parallel_tools_req(
            sys,
            vec![json!({ "role": "user", "content": "parallel-no-preview now" })],
        );
        let (batches, finish) = drain_tool_calls_vec(pool.router.chat(req)).await;
        assert_eq!(finish, "tool_calls");
        assert_eq!(batches.len(), 1, "quiet window must group both calls once");
        assert_eq!(batches[0].len(), 2);

        let calls = &batches[0];
        let msgs = vec![
            json!({ "role": "user", "content": "parallel-no-preview now" }),
            json!({ "role": "assistant", "content": "", "tool_calls": [
                serde_json::to_value(&calls[0]).unwrap(),
                serde_json::to_value(&calls[1]).unwrap(),
            ] }),
            json!({ "role": "tool", "tool_call_id": calls[0].id, "content": "QUIET_ONE" }),
            json!({ "role": "tool", "tool_call_id": calls[1].id, "content": "QUIET_TWO" }),
        ];
        let out = drain_text(pool.router.chat(make_parallel_tools_req(sys, msgs))).await;
        assert!(out.contains("quiet-saw:"), "got {out}");
        assert!(
            out.contains("QUIET_ONE") && out.contains("QUIET_TWO"),
            "got {out}"
        );
    }

    #[tokio::test]
    async fn concurrent_subagents_get_isolated_lanes_and_filter_foreign_updates() {
        let pool = spawn_test_pool(1, Duration::from_secs(10)).await;
        let mut handles = Vec::new();
        for i in 0..4 {
            let router = pool.router.clone();
            handles.push(tokio::spawn(async move {
                let req = make_req(
                    "You are an agent for Qoder",
                    &format!("slow task-{i}"),
                    false,
                );
                drain_text(router.chat(req)).await
            }));
        }
        for (i, h) in handles.into_iter().enumerate() {
            let text = h.await.unwrap();
            assert!(text.contains(&format!("task-{i}")), "got {text}");
            assert!(!text.contains("FOREIGN_DELTA"));
        }

        tokio::time::sleep(Duration::from_millis(30)).await;
        let lanes = pool.lanes.lock().unwrap();
        assert_eq!(
            lanes.len(),
            4,
            "four overlapping slow turns spawn four lanes even above idle cap"
        );
        assert!(
            lanes
                .iter()
                .all(|m| m.session_news.load(Ordering::SeqCst) == 1)
        );
        assert!(
            lanes
                .iter()
                .all(|m| m.multi_session_on_conn.load(Ordering::SeqCst) == 0)
        );
        assert!(lanes.iter().all(|m| m.cancels.lock().unwrap().is_empty()));
        drop(lanes);
        assert_eq!(
            pool.router.lane_count_for_test(),
            4,
            "freshly finished idle lanes survive over-cap reaping during the grace window"
        );

        // After the grace window, over-cap idle lanes are retired down to max_upstreams (1).
        {
            let mut map = pool
                .router
                .inner
                .lanes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let removed = reap_lanes_at(
                &pool.router.inner,
                &mut map,
                Instant::now() + IDLE_LANE_EVICT_GRACE + Duration::from_secs(1),
            );
            drop(removed);
        }
        assert!(pool.router.lane_count_for_test() <= 1);
    }

    #[tokio::test]
    async fn parallel_suspended_turns_survive_unrelated_sessions_and_resume_on_original_stream() {
        let pool = spawn_test_pool(2, Duration::from_secs(10)).await;
        let sys = "You are an agent for Qoder";
        let r1 = pool.router.clone();
        let r2 = pool.router.clone();
        let (a, b) = tokio::join!(
            async move {
                let req = make_req(sys, "tool-call alpha", true);
                drain_tool_call(r1.chat(req)).await
            },
            async move {
                let req = make_req(sys, "tool-call beta", true);
                drain_tool_call(r2.chat(req)).await
            },
        );
        let (call_a, _) = a;
        let (call_b, _) = b;
        assert_ne!(call_a.id, call_b.id);
        let ab_lanes: Vec<Arc<LaneMock>> = pool.lanes.lock().unwrap().clone();
        assert_eq!(ab_lanes.len(), 2);

        // Unrelated new session arrives while both A and B are suspended on tool results.
        let unrelated = drain_text(pool.router.chat(make_req(sys, "unrelated task", true))).await;
        assert!(unrelated.contains("unrelated task"));
        assert!(!unrelated.contains("FOREIGN_DELTA"));

        {
            let lanes = pool.lanes.lock().unwrap();
            assert_eq!(lanes.len(), 3);
            assert!(
                lanes.iter().all(|m| m.cancels.lock().unwrap().is_empty()),
                "no suspended turn may be cancelled by an unrelated session"
            );
        }
        assert!(
            ab_lanes.iter().all(|m| !m.shutdown.load(Ordering::SeqCst)),
            "suspended lanes must stay alive while other idle lanes are kept warm"
        );

        // Resume both with their exact tool calls and distinct tool results concurrently.
        let build_resume = |user: &str, tc: &crate::openai::ToolCall, result_text: &str| {
            let msgs = vec![
                json!({ "role": "user", "content": user }),
                json!({ "role": "assistant", "content": "", "tool_calls": [serde_json::to_value(tc).unwrap()] }),
                json!({ "role": "tool", "tool_call_id": tc.id, "content": result_text }),
            ];
            make_messages_req(sys, msgs, true)
        };
        let req_a = build_resume("tool-call alpha", &call_a, "RESULT_ALPHA");
        let req_b = build_resume("tool-call beta", &call_b, "RESULT_BETA");
        let r3 = pool.router.clone();
        let r4 = pool.router.clone();
        let (out_a, out_b) = tokio::join!(drain_text(r3.chat(req_a)), drain_text(r4.chat(req_b)),);
        assert!(out_a.contains("tool-said:RESULT_ALPHA"), "got {out_a}");
        assert!(!out_a.contains("RESULT_BETA"));
        assert!(out_b.contains("tool-said:RESULT_BETA"), "got {out_b}");
        assert!(!out_b.contains("RESULT_ALPHA"));

        {
            let lanes = pool.lanes.lock().unwrap();
            assert_eq!(
                lanes.len(),
                3,
                "resumes must reuse the suspended sessions, not create new sessions"
            );
            assert!(
                lanes
                    .iter()
                    .all(|m| m.session_news.load(Ordering::SeqCst) == 1)
            );
            assert!(
                lanes
                    .iter()
                    .all(|m| m.prompt_count.load(Ordering::SeqCst) == 1),
                "resume must continue the original session/prompt stream"
            );
            assert!(
                lanes
                    .iter()
                    .all(|m| m.multi_session_on_conn.load(Ordering::SeqCst) == 0)
            );
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            pool.router.lane_count_for_test(),
            3,
            "idle lane is retained during the grace window"
        );
    }

    #[tokio::test]
    async fn plain_text_followup_continues_original_session_across_sessions() {
        let pool = spawn_test_pool(4, Duration::from_secs(10)).await;
        let sys = "You are an agent for Qoder";

        let a_first = drain_text(
            pool.router
                .chat(make_req(sys, "alpha first question", false)),
        )
        .await;
        assert_eq!(a_first, "ok:alpha first question");

        let b_first = drain_text(
            pool.router
                .chat(make_req(sys, "beta unrelated question", false)),
        )
        .await;
        assert_eq!(b_first, "ok:beta unrelated question");

        // Same system prompt, different conversation history: must get its own lane
        // and must not close or rebind conversation A's lane or ACP connection.
        {
            let lanes = pool.lanes.lock().unwrap();
            assert_eq!(lanes.len(), 2, "distinct conversations get distinct lanes");
            assert!(
                lanes
                    .iter()
                    .all(|m| m.session_news.load(Ordering::SeqCst) == 1)
            );
            assert!(
                lanes
                    .iter()
                    .all(|m| m.closed_conns.lock().unwrap().is_empty())
            );
        }

        let a_second_msgs = vec![
            json!({ "role": "user", "content": "alpha first question" }),
            json!({ "role": "assistant", "content": a_first }),
            json!({ "role": "user", "content": "alpha plain followup" }),
        ];
        let a_second = drain_text(pool.router.chat(make_messages_req(
            sys,
            a_second_msgs.clone(),
            false,
        )))
        .await;
        assert_eq!(a_second, "ok:alpha plain followup");

        // Third pure text follow-up on A after B ran in between: still native continuation.
        let a_third_msgs = {
            let mut v = a_second_msgs;
            v.push(json!({ "role": "assistant", "content": a_second }));
            v.push(json!({ "role": "user", "content": "alpha third turn" }));
            v
        };
        let a_third = drain_text(
            pool.router
                .chat(make_messages_req(sys, a_third_msgs, false)),
        )
        .await;
        assert_eq!(a_third, "ok:alpha third turn");

        {
            let lanes = pool.lanes.lock().unwrap();
            assert_eq!(lanes.len(), 2);
            assert_eq!(
                lanes[0].session_news.load(Ordering::SeqCst),
                1,
                "no session/new on lane A for plain text follow-ups"
            );
            assert_eq!(lanes[0].prompt_count.load(Ordering::SeqCst), 3);
            assert_eq!(lanes[0].conn_ids.lock().unwrap().len(), 1);
            assert!(lanes[0].closed_conns.lock().unwrap().is_empty());
            assert_eq!(lanes[0].multi_session_on_conn.load(Ordering::SeqCst), 0);
        }
    }

    #[tokio::test]
    async fn over_cap_reaper_waits_for_grace_and_never_touches_suspended_lanes() {
        let pool = spawn_test_pool(1, Duration::from_secs(10)).await;
        let sys = "You are an agent for Qoder";

        // One suspended lane plus one idle lane, both within the 60s grace window.
        let (call, _) =
            drain_tool_call(pool.router.chat(make_req(sys, "tool-call suspend", true))).await;
        let _ = drain_text(pool.router.chat(make_req(sys, "unrelated idle", false))).await;
        assert_eq!(pool.router.lane_count_for_test(), 2);

        {
            let mut map = pool
                .router
                .inner
                .lanes
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            // Over-cap reaper right now must not kill the idle lane (within grace).
            let removed_now = reap_lanes_at(&pool.router.inner, &mut map, Instant::now());
            assert!(removed_now.is_empty());
            drop(removed_now);

            // Past grace: only the non-suspended lane may be retired; suspended lane survives.
            let removed_later = reap_lanes_at(
                &pool.router.inner,
                &mut map,
                Instant::now() + IDLE_LANE_EVICT_GRACE + Duration::from_secs(1),
            );
            assert_eq!(removed_later.len(), 1);
            drop(removed_later);
        }
        assert_eq!(pool.router.lane_count_for_test(), 1);

        // Suspended turn still resumes on its original stream.
        let resume_msgs = vec![
            json!({ "role": "user", "content": "tool-call suspend" }),
            json!({ "role": "assistant", "content": "", "tool_calls": [serde_json::to_value(&call).unwrap()] }),
            json!({ "role": "tool", "tool_call_id": call.id, "content": "RESULT_OK" }),
        ];
        let out = drain_text(pool.router.chat(make_messages_req(sys, resume_msgs, true))).await;
        assert!(out.contains("RESULT_OK"), "got {out}");
    }

    #[tokio::test]
    async fn fabricated_tool_script_on_fresh_turn_discards_poisoned_lane() {
        let pool = spawn_test_pool(4, Duration::from_secs(10)).await;
        let sys = "You are an agent for Qoder";
        let history = vec![
            json!({ "role": "user", "content": "prior" }),
            json!({ "role": "assistant", "content": "earlier" }),
        ];
        let fake_prompt = |mut msgs: Vec<Value>| {
            msgs.push(json!({ "role": "user", "content": "please emit-fake-script now" }));
            msgs
        };

        // Non-streaming fresh turn: must surface an error and retire the poisoned lane.
        let mut req = make_messages_req(sys, fake_prompt(history.clone()), false);
        req.stream = false;
        let mut stream = pool.router.chat(req);
        let mut saw_err = false;
        while let Some(item) = stream.next().await {
            if item.is_err() {
                saw_err = true;
                break;
            }
        }
        drop(stream);
        assert!(saw_err, "non-stream fake script must fail the turn");
        assert_eq!(pool.router.lane_count_for_test(), 0);

        // Streaming fresh turn: closes its stream, marks lane poisoned, router reaps it.
        let stream_req = make_messages_req(sys, fake_prompt(history), false);
        let text = drain_text(pool.router.chat(stream_req)).await;
        assert!(
            text.contains(" [tool_calls:"),
            "stream already forwarded deltas"
        );
        assert_eq!(
            pool.router.lane_count_for_test(),
            0,
            "lane emitting fake script on fresh turn must be retired"
        );
    }

    #[tokio::test]
    async fn timed_out_lane_is_poisoned_and_retired() {
        let pool = spawn_test_pool(4, Duration::from_millis(300)).await;
        let sys = "You are an agent for Qoder";
        let mut s = pool.router.chat(make_req(sys, "hang-forever", false));
        let mut saw_err = false;
        while let Some(item) = s.next().await {
            if item.is_err() {
                saw_err = true;
                break;
            }
        }
        drop(s);
        assert!(saw_err, "hanging prompt should fail with timeout");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            pool.router.lane_count_for_test(),
            0,
            "poisoned lane is removed from pool"
        );

        let text = drain_text(pool.router.chat(make_req(sys, "healthy prompt", false))).await;
        assert!(text.contains("healthy prompt"));
        let lanes = pool.lanes.lock().unwrap();
        assert_eq!(lanes.len(), 2, "replacement request uses a fresh lane");
        assert!(
            lanes[0].shutdown.load(Ordering::SeqCst),
            "old lane serve is shut down"
        );
    }
}

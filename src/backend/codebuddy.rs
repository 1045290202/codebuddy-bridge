//! CodeBuddy CLI backend built on ACP-over-HTTP sessions.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant};

use futures_util::stream::BoxStream;
use serde_json::{Value, json};
use tokio::sync::{OwnedMutexGuard, RwLock, mpsc};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;

use crate::backend::{AgentBackend, AgentEvent};
use crate::error::BridgeError;
use crate::openai::{ChatRequest, ChatTurn, FunctionCall, ToolCall, Usage};
use crate::tools::{ActiveTurnGuard, IncomingToolCall, ToolBridge, ToolCallOutput};
use crate::upstream::acp::{AcpClient, RpcStream};

const TOOL_CALL_GRACE_MS: u64 = 80;

/// Runtime settings for the CodeBuddy backend.
#[derive(Debug, Clone)]
pub struct CodeBuddyBackendConfig {
    /// Working directory passed to `session/new`.
    pub cwd: String,
    /// Idle timeout while waiting for the next SSE event of a prompt.
    pub idle_timeout: Duration,
    /// Idle TTL for pooled sessions and suspended tool turns.
    pub session_ttl: Duration,
    /// Maximum number of pooled sessions.
    pub max_sessions: usize,
    /// Embed caller system text into the first user prompt. Disable when the
    /// system prompt is passed to CodeBuddy as the real system prompt.
    pub embed_system_prompt: bool,
    /// Base URL of the bridge as reachable from local CodeBuddy serve processes.
    pub mcp_base_url: String,
}

/// Chat backend that owns a pool of CodeBuddy ACP sessions.
#[derive(Clone)]
pub struct CodeBuddyBackend {
    inner: Arc<Inner>,
}

struct Inner {
    client: Arc<AcpClient>,
    pool: SessionPool,
    cfg: CodeBuddyBackendConfig,
    tools: Arc<ToolBridge>,
    suspended: StdMutex<SuspendedStore>,
    /// Stable MCP token for this serve instance. Every session on the same
    /// serve shares it, because CodeBuddy keeps a single process-wide dynamic
    /// MCP server slot keyed by server name and replaces it when a session
    /// registers a different URL.
    mcp_token: String,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.tools.unregister_catalog(&self.mcp_token);
    }
}

impl CodeBuddyBackend {
    /// Create a backend sharing the given ACP client and tool bridge.
    pub fn new(
        client: Arc<AcpClient>,
        tools: Arc<ToolBridge>,
        cfg: CodeBuddyBackendConfig,
    ) -> Self {
        let pool = SessionPool::new(cfg.session_ttl, cfg.max_sessions);
        let inner = Arc::new(Inner {
            client,
            pool,
            cfg,
            tools,
            suspended: StdMutex::new(SuspendedStore::default()),
            mcp_token: format!("serve-{}", uuid::Uuid::new_v4().simple()),
        });
        spawn_suspended_reaper(Arc::downgrade(&inner));
        Self { inner }
    }

    /// Whether a tool turn is parked waiting for client tool results.
    pub fn has_suspended_turns(&self) -> bool {
        !self
            .inner
            .suspended
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .turns
            .is_empty()
    }
}

struct SessionEntry {
    session_id: String,
    model: String,
    system_text: String,
    client_key: String,
    tools_fingerprint: String,
    mcp_token: Option<String>,
    history: RwLock<Vec<ChatTurn>>,
    turn_lock: Arc<tokio::sync::Mutex<()>>,
    suspended: AtomicBool,
    /// A turn currently owns this session; TTL pruning and eviction skip it.
    busy: AtomicBool,
    last_used: StdMutex<Instant>,
}

struct SessionPool {
    sessions: StdMutex<HashMap<String, Arc<SessionEntry>>>,
    ttl: Duration,
    max_sessions: usize,
}

impl SessionPool {
    fn new(ttl: Duration, max_sessions: usize) -> Self {
        Self {
            sessions: StdMutex::new(HashMap::new()),
            ttl,
            max_sessions,
        }
    }

    fn prune(&self, map: &mut HashMap<String, Arc<SessionEntry>>) {
        let now = Instant::now();
        map.retain(|_, entry| {
            if entry.busy.load(Ordering::SeqCst) {
                return true;
            }
            let last = *entry.last_used.lock().unwrap_or_else(|e| e.into_inner());
            now.saturating_duration_since(last) < self.ttl
        });
    }

    async fn find(
        &self,
        model: &str,
        system_text: &str,
        client_key: &str,
        tools_fingerprint: &str,
        history: &[ChatTurn],
    ) -> Option<Arc<SessionEntry>> {
        let candidates: Vec<Arc<SessionEntry>> = {
            let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            self.prune(&mut map);
            map.values()
                .filter(|entry| {
                    entry.model == model
                        && entry.system_text == system_text
                        && entry.client_key == client_key
                        && entry.tools_fingerprint == tools_fingerprint
                        && !entry.suspended.load(Ordering::SeqCst)
                })
                .cloned()
                .collect()
        };
        let mut best: Option<(bool, Instant, Arc<SessionEntry>)> = None;
        for entry in candidates {
            let history_guard = entry.history.read().await;
            let exact = history_guard.as_slice() == history;
            let compatible = exact || history_matches(&history_guard, history);
            drop(history_guard);
            if !compatible {
                continue;
            }
            let last_used = *entry.last_used.lock().unwrap_or_else(|e| e.into_inner());
            let better = match &best {
                None => true,
                Some((prev_exact, prev_time, _)) => {
                    (exact && !*prev_exact) || (exact == *prev_exact && last_used > *prev_time)
                }
            };
            if better {
                best = Some((exact, last_used, entry));
            }
        }
        best.map(|(exact, _, entry)| {
            if !exact {
                tracing::debug!(
                    session_id = %entry.session_id,
                    "reusing session with drifted history (tolerant match)"
                );
            }
            entry
        })
    }

    fn insert(&self, entry: Arc<SessionEntry>) {
        let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        self.prune(&mut map);
        while map.len() >= self.max_sessions {
            let oldest = map
                .iter()
                .filter(|(_, entry)| !entry.busy.load(Ordering::SeqCst))
                .min_by_key(|(_, entry)| *entry.last_used.lock().unwrap_or_else(|e| e.into_inner()))
                .map(|(id, _)| id.clone());
            match oldest {
                Some(id) => {
                    map.remove(&id);
                }
                None => break,
            }
        }
        map.insert(entry.session_id.clone(), entry);
    }

    fn remove(&self, session_id: &str) {
        let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(session_id);
    }
}

struct Prepared {
    entry: Arc<SessionEntry>,
    guard: OwnedMutexGuard<()>,
    prompt_blocks: Vec<Value>,
    fresh: bool,
}

/// Cleans up a session when a turn ends abnormally or its stream is dropped.
struct TurnGuard {
    inner: Arc<Inner>,
    entry: Arc<SessionEntry>,
    finished: bool,
}

impl TurnGuard {
    fn new(inner: Arc<Inner>, entry: Arc<SessionEntry>) -> Self {
        entry.busy.store(true, Ordering::SeqCst);
        Self {
            inner,
            entry,
            finished: false,
        }
    }

    fn disarm(&mut self) {
        self.finished = true;
        self.entry.busy.store(false, Ordering::SeqCst);
    }
}

impl Drop for TurnGuard {
    fn drop(&mut self) {
        self.entry.busy.store(false, Ordering::SeqCst);
        if self.finished {
            return;
        }
        let session_id = self.entry.session_id.clone();
        self.inner.pool.remove(&session_id);
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let client = self.inner.client.clone();
        handle.spawn(async move {
            if let Err(err) = client
                .notify("session/cancel", json!({ "sessionId": session_id }))
                .await
            {
                tracing::debug!(error = %err, "failed to send session/cancel");
            }
        });
    }
}

#[derive(Default)]
struct SuspendedStore {
    turns: HashMap<String, SuspendedTurn>,
    by_tool_call: HashMap<String, String>,
}

/// A CodeBuddy prompt paused on MCP tool call(s), waiting for OpenAI tool results.
struct SuspendedTurn {
    entry: Arc<SessionEntry>,
    _turn_lock: OwnedMutexGuard<()>,
    rpc_id: u64,
    rpc: RpcStream,
    tool_call_ids: Vec<String>,
    /// Message history a genuine continuation places right before its trailing
    /// tool results (`all_turns` at prompt start plus the tool-calling assistant turn).
    expected_before: Vec<ChatTurn>,
    last_used: Instant,
    cleanup: TurnGuard,
}

/// Active state while reading one CodeBuddy prompt stream.
struct TurnState {
    entry: Arc<SessionEntry>,
    turn_lock: OwnedMutexGuard<()>,
    rpc_id: u64,
    rpc: RpcStream,
    cleanup: TurnGuard,
}

impl Inner {
    fn insert_suspended(&self, turn_id: &str, turn: SuspendedTurn, call_ids: &[String]) {
        turn.entry.suspended.store(true, Ordering::SeqCst);
        let mut store = self.suspended.lock().unwrap_or_else(|e| e.into_inner());
        for call_id in call_ids {
            store
                .by_tool_call
                .insert(call_id.clone(), turn_id.to_string());
        }
        store.turns.insert(turn_id.to_string(), turn);
    }

    fn remove_suspended(&self, turn_id: &str) {
        let removed = {
            let mut store = self.suspended.lock().unwrap_or_else(|e| e.into_inner());
            let removed = store.turns.remove(turn_id);
            if let Some(turn) = &removed {
                turn.entry.suspended.store(false, Ordering::SeqCst);
                for call_id in &turn.tool_call_ids {
                    store.by_tool_call.remove(call_id);
                }
            }
            removed
        };
        drop(removed);
    }

    /// Atomically remove and return the suspended turn only when `req` is a true
    /// continuation of it: pure trailing tool results with exact tool call IDs,
    /// matching model/tooling affinity and unchanged history before the results.
    /// Returns `None` without mutating state when the request is instead new or
    /// rewritten context (e.g. post-compaction replay, fork or retry).
    fn find_and_take_suspended(&self, req: &ChatRequest) -> Option<SuspendedTurn> {
        if req.tool_results.is_empty() {
            return None;
        }
        let tool_call_ids: Vec<String> = req
            .tool_results
            .iter()
            .map(|result| result.tool_call_id.clone())
            .collect();
        let mut store = self.suspended.lock().unwrap_or_else(|e| e.into_inner());
        let mut turn_id: Option<String> = None;
        for call_id in &tool_call_ids {
            let found = store.by_tool_call.get(call_id.as_str())?;
            match &turn_id {
                Some(existing) if existing != found => return None,
                None => turn_id = Some(found.clone()),
                _ => {}
            }
        }
        let turn_id = turn_id?;
        {
            let turn = store.turns.get(&turn_id)?;
            if turn.tool_call_ids.len() != tool_call_ids.len()
                || turn.entry.model != req.model
                || turn.entry.tools_fingerprint != req.tools_fingerprint
                || turn.entry.client_key != req.client_key
            {
                return None;
            }
            let provided: HashSet<&str> = tool_call_ids.iter().map(String::as_str).collect();
            if turn
                .tool_call_ids
                .iter()
                .any(|call_id| !provided.contains(call_id.as_str()))
            {
                return None;
            }
            if !history_matches(&turn.expected_before, &req.messages_before) {
                return None;
            }
        }
        let turn = store.turns.remove(&turn_id)?;
        turn.entry.suspended.store(false, Ordering::SeqCst);
        for call_id in &turn.tool_call_ids {
            store.by_tool_call.remove(call_id);
        }
        Some(turn)
    }

    fn prune_suspended(&self) {
        let now = Instant::now();
        let ttl = self.cfg.session_ttl;
        let expired: Vec<SuspendedTurn> = {
            let mut store = self.suspended.lock().unwrap_or_else(|e| e.into_inner());
            let ids: Vec<String> = store
                .turns
                .iter()
                .filter(|(_, turn)| now.saturating_duration_since(turn.last_used) >= ttl)
                .map(|(id, _)| id.clone())
                .collect();
            let mut removed = Vec::new();
            for id in ids {
                if let Some(turn) = store.turns.remove(&id) {
                    turn.entry.suspended.store(false, Ordering::SeqCst);
                    for call_id in &turn.tool_call_ids {
                        store.by_tool_call.remove(call_id);
                    }
                    removed.push(turn);
                }
            }
            removed
        };
        for turn in expired {
            tracing::info!(
                session_id = %turn.entry.session_id,
                tool_calls = turn.tool_call_ids.len(),
                "expired suspended tool turn"
            );
            self.tools.cancel_pending(&turn.tool_call_ids);
            drop(turn);
        }
    }

    /// Drop every suspended tool turn on this backend and cancel their
    /// sessions. CodeBuddy serve runs one prompt at a time per process and
    /// can leave a parked prompt queue stuck after an abnormal prompt exit, so
    /// abandoned suspended turns are cancelled before starting a fresh one.
    async fn cancel_suspended_turns(&self, reason: &'static str) -> usize {
        let removed: Vec<SuspendedTurn> = {
            let mut store = self.suspended.lock().unwrap_or_else(|e| e.into_inner());
            store.by_tool_call.clear();
            store.turns.drain().map(|(_, turn)| turn).collect()
        };
        let count = removed.len();
        if count == 0 {
            return 0;
        }
        for turn in &removed {
            turn.entry.suspended.store(false, Ordering::SeqCst);
            self.tools.cancel_pending(&turn.tool_call_ids);
        }
        for turn in &removed {
            let params = json!({ "sessionId": turn.entry.session_id });
            let _ = timeout(
                Duration::from_secs(5),
                self.client.notify("session/cancel", params),
            )
            .await;
        }
        tracing::info!(turns = count, reason, "cancelled suspended tool turns");
        drop(removed);
        count
    }
}

fn spawn_suspended_reaper(weak: Weak<Inner>) {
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
            inner.prune_suspended();
        }
    });
}

impl CodeBuddyBackend {
    async fn prepare(&self, req: &ChatRequest) -> Result<Prepared, BridgeError> {
        // Reusing a pooled session only sends `last_user`; requests carrying
        // unresumed tool results must take the fresh path so tool results are rendered.
        for _ in 0..2 {
            if req.tool_results.is_empty()
                && let Some(entry) = self
                    .inner
                    .pool
                    .find(
                        &req.model,
                        &req.system_text,
                        &req.client_key,
                        &req.tools_fingerprint,
                        &req.messages_before,
                    )
                    .await
            {
                let guard = entry.turn_lock.clone().lock_owned().await;
                let still_matches = {
                    let history = entry.history.read().await;
                    history.as_slice() == req.messages_before.as_slice()
                        || history_matches(&history, &req.messages_before)
                };
                if still_matches {
                    return Ok(Prepared {
                        entry,
                        guard,
                        prompt_blocks: build_continuation_blocks(req),
                        fresh: false,
                    });
                }
            }
        }

        self.inner.cancel_suspended_turns("new session").await;
        let idle = self.inner.cfg.idle_timeout;
        let entry = within_idle(idle, "session preparation", self.create_session(req)).await?;
        let guard = entry.turn_lock.clone().lock_owned().await;
        self.inner.pool.insert(entry.clone());
        Ok(Prepared {
            entry,
            guard,
            prompt_blocks: build_fresh_blocks(req, self.inner.cfg.embed_system_prompt),
            fresh: true,
        })
    }

    async fn create_session(&self, req: &ChatRequest) -> Result<Arc<SessionEntry>, BridgeError> {
        let mut mcp_token = None;
        let mut mcp_servers = Vec::new();
        if !req.tools.is_empty() {
            let base = self.inner.cfg.mcp_base_url.trim().trim_end_matches('/');
            if base.is_empty() {
                return Err(BridgeError::Config(
                    "mcp_base_url is required to expose tools".to_string(),
                ));
            }
            let token = self.inner.mcp_token.clone();
            self.inner.tools.register_catalog(&token, req.tools.clone());
            mcp_servers.push(json!({
                "type": "http",
                "name": "bridge",
                "url": format!("{base}/mcp/{token}"),
                "headers": []
            }));
            mcp_token = Some(token);
        }

        let outcome: Result<Arc<SessionEntry>, BridgeError> = async {
            let result = self
                .inner
                .client
                .rpc_unary(
                    "session/new",
                    json!({ "cwd": self.inner.cfg.cwd, "mcpServers": mcp_servers }),
                )
                .await?;
            let session_id = result
                .get("sessionId")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    BridgeError::Protocol(format!(
                        "session/new response missing sessionId: {result}"
                    ))
                })?
                .to_string();
            let current_model = result
                .pointer("/models/currentModelId")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if !req.model.is_empty() && current_model != req.model {
                let switched = self
                    .inner
                    .client
                    .rpc_unary(
                        "session/set_model",
                        json!({ "sessionId": session_id, "modelId": req.model }),
                    )
                    .await;
                match switched {
                    Ok(_) => {}
                    Err(BridgeError::Acp {
                        code: -32602,
                        message,
                    }) => {
                        return Err(BridgeError::InvalidRequest(format!(
                            "unsupported model `{}`: {message}",
                            req.model
                        )));
                    }
                    Err(err) => return Err(err),
                }
            }
            tracing::debug!(
                session_id = %session_id,
                model = %req.model,
                tools = req.tools.len(),
                tool_names = ?req.tools.iter().map(|tool| tool.function.name.as_str()).collect::<Vec<_>>(),
                "created CodeBuddy session"
            );
            Ok(Arc::new(SessionEntry {
                session_id,
                model: req.model.clone(),
                system_text: req.system_text.clone(),
                client_key: req.client_key.clone(),
                tools_fingerprint: req.tools_fingerprint.clone(),
                mcp_token: mcp_token.clone(),
                history: RwLock::new(req.messages_before.clone()),
                turn_lock: Arc::new(tokio::sync::Mutex::new(())),
                suspended: AtomicBool::new(false),
                busy: AtomicBool::new(false),
                last_used: StdMutex::new(Instant::now()),
            }))
        }
        .await;
        outcome
    }
}

enum DriveStep {
    Upstream(Result<Option<Value>, BridgeError>),
    Tool(IncomingToolCall),
}

impl CodeBuddyBackend {
    async fn run_request(
        &self,
        req: ChatRequest,
        out: mpsc::Sender<Result<AgentEvent, BridgeError>>,
    ) -> Result<(), BridgeError> {
        if let Some(turn) = self.inner.find_and_take_suspended(&req) {
            self.resume_turn(req, turn, out).await
        } else {
            self.start_turn(req, out).await
        }
    }

    async fn start_turn(
        &self,
        req: ChatRequest,
        out: mpsc::Sender<Result<AgentEvent, BridgeError>>,
    ) -> Result<(), BridgeError> {
        let idle = self.inner.cfg.idle_timeout;
        // Queueing behind another turn on the same session is deliberately not
        // bounded by the idle timeout: waiting is not an upstream stall.
        let prepared = self.prepare(&req).await?;
        let Prepared {
            entry,
            guard,
            prompt_blocks,
            fresh,
        } = prepared;
        let session_id = entry.session_id.clone();
        tracing::debug!(
            session_id = %session_id,
            model = %req.model,
            fresh,
            "starting prompt"
        );
        let cleanup = TurnGuard::new(self.inner.clone(), entry.clone());
        let (rpc_id, rpc) = within_idle(
            idle,
            "upstream prompt acceptance",
            self.inner.client.rpc_stream(
                "session/prompt",
                json!({ "sessionId": session_id, "prompt": prompt_blocks }),
            ),
        )
        .await?;
        send_event(&out, AgentEvent::Started).await?;
        self.drive_turn(
            &req,
            TurnState {
                entry,
                turn_lock: guard,
                rpc_id,
                rpc,
                cleanup,
            },
            out,
        )
        .await
    }

    async fn resume_turn(
        &self,
        req: ChatRequest,
        turn: SuspendedTurn,
        out: mpsc::Sender<Result<AgentEvent, BridgeError>>,
    ) -> Result<(), BridgeError> {
        let SuspendedTurn {
            entry,
            _turn_lock: turn_lock,
            rpc_id,
            rpc,
            tool_call_ids,
            expected_before: _,
            last_used: _,
            cleanup,
        } = turn;
        let last_result = req.tool_results.len().saturating_sub(1);
        let mut all_resolved = true;
        for (index, result) in req.tool_results.iter().enumerate() {
            let is_last = index == last_result;
            let mut images = result.images.clone();
            if is_last {
                images.extend(req.images.iter().cloned());
            }
            let output = ToolCallOutput {
                text: result.text.clone(),
                images,
            };
            if !self
                .inner
                .tools
                .resolve_tool_result(&result.tool_call_id, output)
            {
                all_resolved = false;
            }
        }
        if !all_resolved {
            self.inner.tools.cancel_pending(&tool_call_ids);
            return Err(BridgeError::InvalidRequest(
                "tool result does not match a waiting tool call".to_string(),
            ));
        }
        tracing::debug!(
            session_id = %entry.session_id,
            model = %req.model,
            "resuming prompt after tool results"
        );
        send_event(&out, AgentEvent::Started).await?;
        self.drive_turn(
            &req,
            TurnState {
                entry,
                turn_lock,
                rpc_id,
                rpc,
                cleanup,
            },
            out,
        )
        .await
    }

    async fn drive_turn(
        &self,
        req: &ChatRequest,
        turn: TurnState,
        out: mpsc::Sender<Result<AgentEvent, BridgeError>>,
    ) -> Result<(), BridgeError> {
        let TurnState {
            entry,
            turn_lock,
            rpc_id,
            mut rpc,
            mut cleanup,
        } = turn;
        let inner = &self.inner;
        let session_id = entry.session_id.clone();
        let idle = inner.cfg.idle_timeout;
        let mut usage_acc = UsageAccumulator::default();
        let mut text = String::new();
        let mut finish_reason: Option<String> = None;
        let mut refusal_message: Option<String> = None;
        let mut done = false;

        let mut tool_rx: Option<mpsc::UnboundedReceiver<IncomingToolCall>> = None;
        let mut tool_guard: Option<ActiveTurnGuard> = None;
        if let Some(token) = &entry.mcp_token {
            let (tx, rx) = mpsc::unbounded_channel();
            tool_guard = Some(inner.tools.register_active(token, tx));
            tool_rx = Some(rx);
        }

        loop {
            let step = if let Some(rx) = tool_rx.as_mut() {
                tokio::select! {
                    biased;
                    incoming = rx.recv() => match incoming {
                        Some(call) => DriveStep::Tool(call),
                        None => {
                            tool_rx = None;
                            continue;
                        }
                    },
                    res = timeout(idle, rpc.next_json()) => {
                        DriveStep::Upstream(map_timeout(res, idle))
                    }
                }
            } else {
                DriveStep::Upstream(map_timeout(timeout(idle, rpc.next_json()).await, idle))
            };

            let Some(msg) = (match step {
                DriveStep::Upstream(result) => result?,
                DriveStep::Tool(first) => {
                    let mut calls = vec![first];
                    tokio::time::sleep(Duration::from_millis(TOOL_CALL_GRACE_MS)).await;
                    if let Some(rx) = tool_rx.as_mut() {
                        while let Ok(more) = rx.try_recv() {
                            calls.push(more);
                        }
                    }
                    drop(tool_rx.take());
                    drop(tool_guard.take());

                    let tool_calls: Vec<ToolCall> = calls
                        .iter()
                        .map(|call| ToolCall {
                            id: call.tool_call_id.clone(),
                            kind: "function".to_string(),
                            function: FunctionCall {
                                name: call.name.clone(),
                                arguments: encode_tool_arguments(&call.arguments),
                            },
                        })
                        .collect();
                    let call_ids: Vec<String> =
                        calls.iter().map(|call| call.tool_call_id.clone()).collect();
                    let usage = std::mem::take(&mut usage_acc).finish();
                    let turn_id = uuid::Uuid::new_v4().simple().to_string();
                    let mut expected_before = req.all_turns.clone();
                    expected_before.push(ChatTurn {
                        role: "assistant".to_string(),
                        text: text.clone(),
                        tool_calls: tool_calls.clone(),
                        tool_call_id: None,
                    });
                    let suspended = SuspendedTurn {
                        entry: entry.clone(),
                        _turn_lock: turn_lock,
                        rpc_id,
                        rpc,
                        tool_call_ids: call_ids.clone(),
                        expected_before,
                        last_used: Instant::now(),
                        cleanup,
                    };
                    tracing::debug!(
                        session_id = %session_id,
                        tool_calls = tool_calls.len(),
                        "suspending prompt turn on MCP tool calls"
                    );
                    inner.insert_suspended(&turn_id, suspended, &call_ids);
                    let send_result: Result<(), BridgeError> = async {
                        send_event(&out, AgentEvent::ToolCalls(tool_calls)).await?;
                        if let Some(usage) = usage {
                            send_event(&out, AgentEvent::Usage(usage)).await?;
                        }
                        send_event(
                            &out,
                            AgentEvent::Done {
                                finish_reason: "tool_calls".to_string(),
                            },
                        )
                        .await
                    }
                    .await;
                    if let Err(err) = send_result {
                        inner.remove_suspended(&turn_id);
                        inner.tools.cancel_pending(&call_ids);
                        return Err(err);
                    }
                    return Ok(());
                }
            }) else {
                break;
            };

            if let Some(guard) = tool_guard.as_ref() {
                guard.focus();
            }

            if let Some(method) = msg.get("method").and_then(Value::as_str) {
                if method == "session/update" {
                    if let Some(update) = msg.pointer("/params/update") {
                        let kind = update
                            .get("sessionUpdate")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        match kind {
                            "agent_message_chunk" => {
                                if let Some(delta) =
                                    update.pointer("/content/text").and_then(Value::as_str)
                                {
                                    if !delta.is_empty() {
                                        text.push_str(delta);
                                        send_event(&out, AgentEvent::TextDelta(delta.to_string()))
                                            .await?;
                                    }
                                }
                            }
                            "agent_thought_chunk" => {
                                if let Some(delta) =
                                    update.pointer("/content/text").and_then(Value::as_str)
                                {
                                    if !delta.is_empty() {
                                        send_event(
                                            &out,
                                            AgentEvent::ReasoningDelta(delta.to_string()),
                                        )
                                        .await?;
                                    }
                                }
                            }
                            "usage_update" => {
                                if let Some(meta) = update.get("_meta") {
                                    usage_acc.observe(meta);
                                }
                            }
                            "interruption_request" => {
                                let interruption_id = update
                                    .get("interruptionId")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string();
                                tracing::warn!(
                                    session_id = %session_id,
                                    interruption_id = %interruption_id,
                                    "denying tool permission request"
                                );
                                let client = inner.client.clone();
                                let sid = session_id.clone();
                                tokio::spawn(async move {
                                    let params = json!({
                                        "sessionId": sid,
                                        "toolCallId": interruption_id,
                                        "decision": "deny"
                                    });
                                    if let Err(err) = client
                                        .rpc_unary("_codebuddy.ai/resolveInterruption", params)
                                        .await
                                    {
                                        tracing::warn!(error = %err, "failed to deny interruption");
                                    }
                                });
                            }
                            "session_end" => {
                                let stop = update
                                    .get("stopReason")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default();
                                if stop == "refusal" && refusal_message.is_none() {
                                    refusal_message = update
                                        .get("errorMessage")
                                        .and_then(Value::as_str)
                                        .map(str::to_string);
                                }
                            }
                            _ => {}
                        }
                    }
                } else {
                    tracing::debug!(method, "ignoring ACP notification");
                }
                continue;
            }

            if msg.get("id").and_then(Value::as_u64) == Some(rpc_id) {
                if let Some(err) = msg.get("error") {
                    let code = err.get("code").and_then(Value::as_i64).unwrap_or(-32000);
                    let message = err
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown ACP error")
                        .to_string();
                    return Err(BridgeError::Acp { code, message });
                }
                let result = msg.get("result").cloned().unwrap_or(Value::Null);
                let stop_reason = result
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or("end_turn");
                let error_message = result
                    .get("errorMessage")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| {
                        result
                            .pointer("/_meta/codebuddy.ai~1errorMessage")
                            .and_then(Value::as_str)
                            .map(str::to_string)
                    });
                let finish_raw = result
                    .pointer("/_meta/codebuddy.ai~1finishReason")
                    .and_then(Value::as_str);
                if stop_reason == "refusal" {
                    if let Some(raw) = error_message.or(refusal_message) {
                        tracing::debug!(session_id = %session_id, error = %raw, "upstream refused prompt");
                        return Err(classify_refusal(&raw));
                    }
                }
                finish_reason = Some(map_finish_reason(stop_reason, finish_raw));
                done = true;
                break;
            }
        }

        if !done {
            return Err(BridgeError::Protocol(
                "upstream prompt stream ended before the JSON-RPC response".to_string(),
            ));
        }

        {
            let mut history = entry.history.write().await;
            let mut new_history = req.all_turns.clone();
            if !text.is_empty() {
                new_history.push(ChatTurn {
                    role: "assistant".to_string(),
                    text,
                    tool_calls: Vec::new(),
                    tool_call_id: None,
                });
            }
            *history = new_history;
            *entry.last_used.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
        }
        cleanup.disarm();

        if let Some(usage) = usage_acc.finish() {
            send_event(&out, AgentEvent::Usage(usage)).await?;
        }
        send_event(
            &out,
            AgentEvent::Done {
                finish_reason: finish_reason.unwrap_or_else(|| "stop".to_string()),
            },
        )
        .await?;
        Ok(())
    }
}

impl AgentBackend for CodeBuddyBackend {
    fn chat(&self, req: ChatRequest) -> BoxStream<'static, Result<AgentEvent, BridgeError>> {
        let (tx, rx) = mpsc::channel::<Result<AgentEvent, BridgeError>>(64);
        let this = self.clone();
        tokio::spawn(async move {
            if let Err(err) = this.run_request(req, tx.clone()).await {
                let _ = tx.send(Err(err)).await;
            }
        });
        Box::pin(ReceiverStream::new(rx))
    }
}

fn map_timeout<T>(
    result: Result<Result<T, BridgeError>, tokio::time::error::Elapsed>,
    idle: Duration,
) -> Result<T, BridgeError> {
    match result {
        Ok(inner) => inner,
        Err(_) => Err(BridgeError::Timeout(format!(
            "no upstream event for {}s",
            idle.as_secs()
        ))),
    }
}

async fn within_idle<T>(
    idle: Duration,
    what: &'static str,
    future: impl std::future::Future<Output = Result<T, BridgeError>>,
) -> Result<T, BridgeError> {
    match timeout(idle, future).await {
        Ok(result) => result,
        Err(_) => Err(BridgeError::Timeout(format!(
            "{what} timed out after {}s",
            idle.as_secs()
        ))),
    }
}

async fn send_event(
    out: &mpsc::Sender<Result<AgentEvent, BridgeError>>,
    event: AgentEvent,
) -> Result<(), BridgeError> {
    out.send(Ok(event))
        .await
        .map_err(|_| BridgeError::Protocol("client disconnected".to_string()))
}

fn encode_tool_arguments(arguments: &Value) -> String {
    if arguments.is_null() {
        "{}".to_string()
    } else {
        serde_json::to_string(arguments).unwrap_or_else(|_| "{}".to_string())
    }
}

/// Accumulates per-model-call usage reported through `usage_update` events.
#[derive(Default)]
struct UsageAccumulator {
    stages: Vec<(String, u32, u32)>,
    index: HashMap<String, usize>,
}

impl UsageAccumulator {
    fn observe(&mut self, meta: &Value) {
        let Some(usage) = meta.get("usage") else {
            return;
        };
        let prompt = usage
            .get("prompt_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32;
        let completion = usage
            .get("completion_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32;
        let key = meta
            .get("codebuddy.ai/messageId")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("anonymous:{}", self.stages.len()));
        match self.index.get(&key) {
            Some(&slot) => {
                self.stages[slot] = (key, prompt, completion);
            }
            None => {
                let slot = self.stages.len();
                self.index.insert(key.clone(), slot);
                self.stages.push((key, prompt, completion));
            }
        }
    }

    fn finish(self) -> Option<Usage> {
        if self.stages.is_empty() {
            return None;
        }
        let prompt_tokens: u32 = self.stages.iter().map(|(_, p, _)| *p).sum();
        let completion_tokens: u32 = self.stages.iter().map(|(_, _, c)| *c).sum();
        Some(Usage {
            prompt_tokens,
            completion_tokens,
            total_tokens: prompt_tokens.saturating_add(completion_tokens),
        })
    }
}

fn map_finish_reason(stop_reason: &str, raw: Option<&str>) -> String {
    if stop_reason == "refusal" {
        return "content_filter".to_string();
    }
    if stop_reason == "max_tokens" {
        return "length".to_string();
    }
    match raw {
        Some("length") => "length".to_string(),
        Some("content_filter") => "content_filter".to_string(),
        Some("tool_calls") | Some("tool_use") => "tool_calls".to_string(),
        _ => "stop".to_string(),
    }
}

fn classify_refusal(raw: &str) -> BridgeError {
    let parsed = serde_json::from_str::<Value>(raw).ok();
    let message = extract_refusal_message(raw, parsed.as_ref());
    let status = parsed
        .as_ref()
        .and_then(|v| v.pointer("/data/statusCode").and_then(Value::as_u64))
        .map(|s| s as u16);
    let category = parsed
        .as_ref()
        .and_then(|v| v.pointer("/data/category").and_then(Value::as_str))
        .unwrap_or_default();
    let code = parsed
        .as_ref()
        .and_then(|v| v.get("code").and_then(Value::as_i64));
    if status == Some(400) || code == Some(-32602) {
        BridgeError::InvalidRequest(message)
    } else if status == Some(429) || category == "quota" || category == "rate_limit" {
        BridgeError::RateLimit(message)
    } else {
        BridgeError::Refusal(message)
    }
}

fn extract_refusal_message(raw: &str, parsed: Option<&Value>) -> String {
    if let Some(value) = parsed {
        let message = value
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let details = value
            .pointer("/data/details")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !details.is_empty() && details != message {
            if message.is_empty() {
                return details.to_string();
            }
            return format!("{message}: {details}");
        }
        if !message.is_empty() {
            return message.to_string();
        }
        if let Some(message) = value.pointer("/error/message").and_then(Value::as_str) {
            return message.to_string();
        }
    }
    raw.to_string()
}

fn build_continuation_blocks(req: &ChatRequest) -> Vec<Value> {
    let mut blocks = vec![json!({ "type": "text", "text": req.last_user.text })];
    for image in &req.images {
        blocks.push(json!({
            "type": "image",
            "data": image.data,
            "mimeType": image.mime_type
        }));
    }
    blocks
}

fn build_fresh_blocks(req: &ChatRequest, embed_system_prompt: bool) -> Vec<Value> {
    let mut history = req.messages_before.clone();
    for result in &req.tool_results {
        history.push(ChatTurn {
            role: "tool".to_string(),
            text: result.text.clone(),
            tool_calls: Vec::new(),
            tool_call_id: Some(result.tool_call_id.clone()),
        });
    }
    let last_user = if req.tool_results.is_empty() {
        Some(&req.last_user)
    } else {
        None
    };
    let text = render_fresh_prompt(embed_system_prompt, &req.system_text, &history, last_user);
    let mut blocks = vec![json!({ "type": "text", "text": text })];
    for image in &req.images {
        blocks.push(json!({
            "type": "image",
            "data": image.data,
            "mimeType": image.mime_type
        }));
    }
    for result in &req.tool_results {
        for image in &result.images {
            blocks.push(json!({
                "type": "image",
                "data": image.data,
                "mimeType": image.mime_type
            }));
        }
    }
    blocks
}

/// Render a fresh CodeBuddy prompt from system text, history and an optional
/// current user message. `None` continues right after trailing tool results.
pub fn render_fresh_prompt(
    embed_system: bool,
    system_text: &str,
    history: &[ChatTurn],
    last_user: Option<&ChatTurn>,
) -> String {
    if history.is_empty() {
        if let Some(user) = last_user {
            if !embed_system || system_text.is_empty() {
                return user.text.clone();
            }
            return format!(
                "[System Instructions]\n{system_text}\n\n[User Message]\n{}",
                user.text
            );
        }
    }
    let mut out = if last_user.is_some() {
        String::from("Continue the conversation below. Reply only to the last user message.\n\n")
    } else {
        String::from("Continue the conversation below from the latest tool results.\n\n")
    };
    if embed_system && !system_text.is_empty() {
        out.push_str("[System Instructions]\n");
        out.push_str(system_text);
        out.push_str("\n\n");
    }
    out.push_str("[Conversation History]\n");
    for turn in history {
        let label = match turn.role.as_str() {
            "user" => "User",
            "assistant" => "Assistant",
            "tool" => "Tool",
            other => other,
        };
        out.push_str(label);
        out.push_str(": ");
        if turn.role == "tool" {
            if let Some(id) = &turn.tool_call_id {
                out.push('[');
                out.push_str(id);
                out.push_str("] ");
            }
        }
        out.push_str(&turn.text);
        if !turn.tool_calls.is_empty() {
            let calls: Vec<String> = turn
                .tool_calls
                .iter()
                .map(|call| format!("{}({})", call.function.name, call.function.arguments))
                .collect();
            out.push_str(" [tool_calls: ");
            out.push_str(&calls.join(", "));
            out.push(']');
        }
        out.push_str("\n\n");
    }
    match last_user {
        Some(user) => {
            out.push_str("[Current User Message]\n");
            out.push_str(&user.text);
        }
        None => {
            out.push_str(
                "[Current Instruction]\nContinue the task based on the tool results above.",
            );
        }
    }
    out
}

/// Compare stored session history with the rebuilt client history. Clients may
/// re-render attachment/system-reminder context blocks before user turns on
/// every request, so user text can drift while the rest of the conversation is
/// identical.
fn history_matches(stored: &[ChatTurn], incoming: &[ChatTurn]) -> bool {
    if stored.len() != incoming.len() {
        return false;
    }
    stored.iter().zip(incoming).all(|(a, b)| {
        if a == b {
            return true;
        }
        if a.role != b.role || a.tool_call_id != b.tool_call_id || a.tool_calls != b.tool_calls {
            return false;
        }
        if a.role == "user" {
            user_text_matches(&a.text, &b.text)
        } else {
            a.text == b.text
        }
    })
}

fn user_text_matches(a: &str, b: &str) -> bool {
    let a = a.trim();
    let b = b.trim();
    if a == b {
        return true;
    }
    if a.is_empty() || b.is_empty() {
        return false;
    }
    if a.ends_with(b) || b.ends_with(a) {
        return true;
    }
    let a = strip_system_reminders(a);
    let b = strip_system_reminders(b);
    let (a, b) = (a.trim(), b.trim());
    a == b || (!a.is_empty() && !b.is_empty() && (a.ends_with(b) || b.ends_with(a)))
}

fn strip_system_reminders(text: &str) -> String {
    const OPEN: &str = "<system-reminder";
    const CLOSE: &str = "</system-reminder>";
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find(OPEN) {
        out.push_str(&rest[..start]);
        let after = &rest[start..];
        let Some(open_end) = after.find('>') else {
            break;
        };
        let Some(close_rel) = after[open_end..].find(CLOSE) else {
            break;
        };
        rest = &after[open_end + close_rel + CLOSE.len()..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn(role: &str, text: &str) -> ChatTurn {
        ChatTurn {
            role: role.to_string(),
            text: text.to_string(),
            tool_calls: Vec::new(),
            tool_call_id: None,
        }
    }

    #[test]
    fn fresh_prompt_first_turn() {
        assert_eq!(
            render_fresh_prompt(true, "", &[], Some(&turn("user", "hi"))),
            "hi"
        );
        assert_eq!(
            render_fresh_prompt(true, "be brief", &[], Some(&turn("user", "hi"))),
            "[System Instructions]\nbe brief\n\n[User Message]\nhi"
        );
        assert_eq!(
            render_fresh_prompt(false, "be brief", &[], Some(&turn("user", "hi"))),
            "hi"
        );
    }

    #[test]
    fn fresh_prompt_with_history() {
        let history = vec![turn("user", "hi"), turn("assistant", "hello")];
        let prompt = render_fresh_prompt(true, "be brief", &history, Some(&turn("user", "next")));
        assert!(prompt.contains("[System Instructions]\nbe brief"));
        assert!(prompt.contains("User: hi\n\nAssistant: hello\n\n"));
        assert!(prompt.contains("[Current User Message]\nnext"));

        let routed = render_fresh_prompt(false, "be brief", &history, Some(&turn("user", "next")));
        assert!(!routed.contains("[System Instructions]"));
        assert!(routed.contains("User: hi\n\nAssistant: hello\n\n"));
    }

    #[test]
    fn fresh_prompt_ends_with_tool_results() {
        let mut tool = turn("tool", "FILE_BODY");
        tool.tool_call_id = Some("call_1".to_string());
        let history = vec![turn("user", "read a.txt"), tool];
        let prompt = render_fresh_prompt(false, "", &history, None);
        assert!(prompt.contains("Tool: [call_1] FILE_BODY"));
        assert!(prompt.contains("Continue the task based on the tool results above."));
        assert!(!prompt.contains("[Current User Message]"));
    }

    #[test]
    fn usage_accumulates_distinct_stages_and_dedupes() {
        let mut acc = UsageAccumulator::default();
        acc.observe(&json!({
            "_meta": {},
            "usage": { "prompt_tokens": 100, "completion_tokens": 10 },
            "codebuddy.ai/messageId": "m1"
        }));
        acc.observe(&json!({
            "_meta": {},
            "usage": { "prompt_tokens": 200, "completion_tokens": 20 },
            "codebuddy.ai/messageId": "m2"
        }));
        acc.observe(&json!({
            "_meta": {},
            "usage": { "prompt_tokens": 150, "completion_tokens": 15 },
            "codebuddy.ai/messageId": "m1"
        }));
        let usage = acc.finish().unwrap();
        assert_eq!(usage.prompt_tokens, 350);
        assert_eq!(usage.completion_tokens, 35);
        assert_eq!(usage.total_tokens, 385);
    }

    #[test]
    fn usage_ignores_context_only_updates() {
        let mut acc = UsageAccumulator::default();
        acc.observe(&json!({ "used": 100, "size": 300000 }));
        assert!(acc.finish().is_none());
    }

    #[test]
    fn finish_reason_mapping() {
        assert_eq!(map_finish_reason("end_turn", Some("stop")), "stop");
        assert_eq!(map_finish_reason("end_turn", Some("length")), "length");
        assert_eq!(map_finish_reason("end_turn", None), "stop");
        assert_eq!(map_finish_reason("refusal", Some("stop")), "content_filter");
        assert_eq!(map_finish_reason("cancelled", Some("stop")), "stop");
        assert_eq!(map_finish_reason("max_tokens", None), "length");
    }

    #[test]
    fn classifies_refusal_payloads() {
        let invalid = r#"{"code":-32602,"message":"Invalid request","data":{"statusCode":400,"details":"400 model [no-such-model] service info not found"}}"#;
        let err = classify_refusal(invalid);
        assert!(matches!(err, BridgeError::InvalidRequest(_)));
        assert!(err.to_string().contains("no-such-model"));

        let quota = r#"{"code":-32000,"message":"Quota exceeded: limit","data":{"statusCode":429,"category":"quota"}}"#;
        assert!(matches!(classify_refusal(quota), BridgeError::RateLimit(_)));

        assert!(matches!(
            classify_refusal("plain failure"),
            BridgeError::Refusal(_)
        ));
    }

    #[test]
    fn tolerant_history_matching_ignores_injected_user_context() {
        assert!(user_text_matches(
            "hi",
            "<system-reminder>\ncontext block\n</system-reminder>\nhi"
        ));
        assert!(user_text_matches(
            "prefix\n<system-reminder>\nctx\n</system-reminder>\nread a.txt",
            "read a.txt"
        ));
        assert!(!user_text_matches("read a.txt", "delete a.txt"));

        let stored = vec![
            turn("user", "hi"),
            turn("assistant", "hello"),
            turn("user", "next"),
        ];
        let drifted = vec![
            turn("user", "<system-reminder>\nenv\n</system-reminder>\nhi"),
            turn("assistant", "hello"),
            turn("user", "next"),
        ];
        assert!(history_matches(&stored, &drifted));

        let mut changed = drifted;
        changed[1] = turn("assistant", "different");
        assert!(!history_matches(&stored, &changed));
    }
}

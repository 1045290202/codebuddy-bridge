//! CodeBuddy CLI backend built on ACP-over-HTTP sessions.
//!
//! A `CodeBuddyBackend` drives one CodeBuddy lane (at most one running or
//! tool-suspended turn at a time). Every fresh CodeBuddy session is created on
//! its own dedicated ACP connection (`AcpClient::fork`) so CodeBuddy's
//! per-connection `AcpAgent` / prompt render loop is never shared by two
//! sessions. `CodeBuddyRouter` pools lanes and never multiplexes concurrent or
//! suspended sessions onto one serve.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant};

use futures_util::stream::BoxStream;
use serde_json::{Value, json};
use tokio::sync::{OwnedMutexGuard, mpsc};
use tokio::time::timeout;
use tokio_stream::wrappers::ReceiverStream;

use crate::backend::{AgentBackend, AgentEvent};
use crate::error::BridgeError;
use crate::openai::{ChatRequest, ChatTurn, FunctionCall, ToolCall, ToolDefinition, Usage};
use crate::tools::{ActiveTurnGuard, IncomingToolCall, ToolBridge, ToolCallOutput};
use crate::upstream::acp::{AcpClient, RpcStream};

const MCP_BRIDGE_TOOL_PREFIX: &str = "mcp__bridge__";
/// Hard fallback while announced bridge tools are still missing from MCP.
const TOOL_CALL_BATCH_TIMEOUT_MS: u64 = 1000;
/// Quiet window between MCP calls when the upstream sent no usable preview.
const TOOL_CALL_QUIET_WINDOW_MS: u64 = 120;

/// Runtime settings for the CodeBuddy backend.
#[derive(Debug, Clone)]
pub struct CodeBuddyBackendConfig {
    /// Working directory passed to `session/new`.
    pub cwd: String,
    /// Idle timeout while waiting for the next SSE event of a prompt.
    pub idle_timeout: Duration,
    /// Idle TTL for pooled sessions and suspended tool turns.
    pub session_ttl: Duration,
    /// Configuration compatibility field; lanes are bounded by the router.
    pub max_sessions: usize,
    /// Embed caller system text into the first user prompt. Disable when the
    /// system prompt is passed to CodeBuddy as the real system prompt.
    pub embed_system_prompt: bool,
    /// Base URL of the bridge as reachable from local CodeBuddy serve processes.
    pub mcp_base_url: String,
}

/// Chat backend driving one lane's current CodeBuddy session.
#[derive(Clone)]
pub struct CodeBuddyBackend {
    inner: Arc<Inner>,
}

struct Inner {
    /// Current ACP client and whether it has already hosted a `session/new`.
    current_client: StdMutex<(Arc<AcpClient>, bool)>,
    session: StdMutex<Option<Arc<SessionEntry>>>,
    cfg: CodeBuddyBackendConfig,
    tools: Arc<ToolBridge>,
    suspended: StdMutex<SuspendedStore>,
    mcp_token: String,
    turn_lock: Arc<tokio::sync::Mutex<()>>,
    last_used: StdMutex<Instant>,
    poisoned: AtomicBool,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.tools.unregister_catalog(&self.mcp_token);
    }
}

impl CodeBuddyBackend {
    /// Create a lane backend sharing the given initial ACP client and tool bridge.
    pub fn new(
        client: Arc<AcpClient>,
        tools: Arc<ToolBridge>,
        cfg: CodeBuddyBackendConfig,
    ) -> Self {
        let inner = Arc::new(Inner {
            current_client: StdMutex::new((client, false)),
            session: StdMutex::new(None),
            cfg,
            tools,
            suspended: StdMutex::new(SuspendedStore::default()),
            mcp_token: format!("serve-{}", uuid::Uuid::new_v4().simple()),
            turn_lock: Arc::new(tokio::sync::Mutex::new(())),
            last_used: StdMutex::new(Instant::now()),
            poisoned: AtomicBool::new(false),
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

    pub(crate) fn is_poisoned(&self) -> bool {
        self.inner.poisoned.load(Ordering::SeqCst)
    }

    pub(crate) fn touch(&self) {
        *self
            .inner
            .last_used
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Instant::now();
    }

    pub(crate) fn last_used(&self) -> Instant {
        *self
            .inner
            .last_used
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn health_client(&self) -> Arc<AcpClient> {
        self.inner
            .current_client
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .0
            .clone()
    }

    pub(crate) fn close_background(&self) {
        let client = self.health_client();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                client.close().await;
            });
        }
    }

    /// Non-blocking continuation claim for a pure user turn: succeeds only when
    /// the lane is idle, clean, and its current session matches `req` affinity
    /// and history. Tool results must resume a suspended turn (or fall back to
    /// fresh history import) so tool outputs are never dropped.
    pub(crate) fn try_claim_continuation(
        &self,
        req: &ChatRequest,
    ) -> Option<(Arc<SessionEntry>, OwnedMutexGuard<()>)> {
        if !req.tool_results.is_empty() {
            return None;
        }
        let guard = self.inner.turn_lock.clone().try_lock_owned().ok()?;
        if self.has_suspended_turns() {
            return None;
        }
        let entry = self
            .inner
            .session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()?;
        if !self.session_matches(&entry, req) {
            return None;
        }
        self.touch();
        Some((entry, guard))
    }

    fn session_matches(&self, entry: &SessionEntry, req: &ChatRequest) -> bool {
        entry.model == req.model
            && entry.system_text == req.system_text
            && entry.tools_fingerprint == req.tools_fingerprint
            && entry.client_key == req.client_key
            && {
                let history = entry.history.lock().unwrap_or_else(|e| e.into_inner());
                history.as_slice() == req.messages_before.as_slice()
                    || history_matches(&history, &req.messages_before)
            }
    }

    /// Non-blocking fresh-session claim on an idle lane with no pending tools.
    pub(crate) fn try_claim_fresh(&self) -> Option<OwnedMutexGuard<()>> {
        let guard = self.inner.turn_lock.clone().try_lock_owned().ok()?;
        if self.has_suspended_turns() {
            return None;
        }
        Some(guard)
    }

    /// Non-blocking fresh-session claim on an idle lane that does not currently
    /// own a live session. Lanes hosting another conversation's session are
    /// never rebound, so that conversation keeps its native ACP session.
    pub(crate) fn try_claim_blank_fresh(&self) -> Option<OwnedMutexGuard<()>> {
        let guard = self.inner.turn_lock.clone().try_lock_owned().ok()?;
        if self.has_suspended_turns() {
            return None;
        }
        if self
            .inner
            .session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
        {
            return None;
        }
        Some(guard)
    }

    /// Claim the lane lock for lane retirement; never disturbs suspended turns.
    pub(crate) fn try_lock_clean_idle(&self) -> Option<OwnedMutexGuard<()>> {
        self.try_claim_fresh()
    }

    pub(crate) fn try_take_suspended(&self, req: &ChatRequest) -> Option<Box<SuspendedTurn>> {
        self.inner.find_and_take_suspended(req).map(Box::new)
    }

    async fn prepare_fresh(
        &self,
        req: &ChatRequest,
        reason: &'static str,
    ) -> Result<(Arc<SessionEntry>, Vec<Value>), BridgeError> {
        if req.messages_before.is_empty() && req.tool_results.is_empty() {
            tracing::debug!(reason, model = %req.model, "preparing fresh CodeBuddy session");
        } else {
            tracing::warn!(
                reason,
                model = %req.model,
                history_turns = req.messages_before.len(),
                tool_results = req.tool_results.len(),
                "rebuilding non-empty client history into a fresh CodeBuddy prompt"
            );
        }
        self.inner
            .session
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let idle = self.inner.cfg.idle_timeout;
        let entry = match within_idle(idle, "session preparation", self.create_session(req)).await {
            Ok(entry) => entry,
            Err(err) => {
                self.inner.poisoned.store(true, Ordering::SeqCst);
                return Err(err);
            }
        };
        *self.inner.session.lock().unwrap_or_else(|e| e.into_inner()) = Some(entry.clone());
        Ok((
            entry,
            build_fresh_blocks(req, self.inner.cfg.embed_system_prompt),
        ))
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

        // Reuse the lane's initial client for its first session. Any later
        // session on this serve uses a brand-new ACP connection so CodeBuddy
        // starts a fresh AcpAgent and prompt render loop bound to that session.
        let (client, is_new) = {
            let mut slot = self
                .inner
                .current_client
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if !slot.1 {
                slot.1 = true;
                (slot.0.clone(), false)
            } else {
                (Arc::new(slot.0.fork()), true)
            }
        };
        if is_new {
            client.ensure_connected().await?;
            let old = {
                let mut slot = self
                    .inner
                    .current_client
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                std::mem::replace(&mut *slot, (client.clone(), true)).0
            };
            let _ = tokio::time::timeout(Duration::from_secs(5), old.close()).await;
        }

        let result = client
            .rpc_unary(
                "session/new",
                json!({ "cwd": self.inner.cfg.cwd, "mcpServers": mcp_servers }),
            )
            .await?;
        let session_id = result
            .get("sessionId")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                BridgeError::Protocol(format!("session/new response missing sessionId: {result}"))
            })?
            .to_string();
        let current_model = result
            .pointer("/models/currentModelId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let mut config_options = result.get("configOptions").cloned();
        if !req.model.is_empty() && current_model != req.model {
            match client
                .rpc_unary(
                    "session/set_config_option",
                    json!({
                        "sessionId": session_id,
                        "configId": "model",
                        "value": req.model,
                    }),
                )
                .await
            {
                Ok(resp) => {
                    if let Some(opts) = resp.get("configOptions") {
                        config_options = Some(opts.clone());
                    }
                }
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
        if let Some(max_window) = config_options.as_ref().and_then(max_context_window_option) {
            // ACP sessions default to supportedLengths[0] (e.g. 300K even on a
            // 960K model); pin the budget to the model's largest supported tier.
            if let Err(err) = client
                .rpc_unary(
                    "session/set_config_option",
                    json!({
                        "sessionId": session_id,
                        "configId": "context_window",
                        "value": max_window,
                    }),
                )
                .await
            {
                tracing::warn!(
                    session_id = %session_id,
                    context_window = %max_window,
                    error = %err,
                    "failed to set max context_window budget"
                );
            }
        }
        tracing::debug!(
            session_id = %session_id,
            model = %req.model,
            tools = req.tools.len(),
            "created CodeBuddy session on dedicated ACP connection"
        );
        Ok(Arc::new(SessionEntry {
            session_id,
            model: req.model.clone(),
            system_text: req.system_text.clone(),
            client_key: req.client_key.clone(),
            tools_fingerprint: req.tools_fingerprint.clone(),
            client,
            mcp_token,
            history: StdMutex::new(req.messages_before.clone()),
        }))
    }

    async fn run_lane_work(
        &self,
        req: ChatRequest,
        work: LaneWork,
        out: mpsc::Sender<Result<AgentEvent, BridgeError>>,
    ) -> Result<(), BridgeError> {
        match work {
            LaneWork::Continue { session, guard } => {
                self.start_turn_with(
                    &req,
                    session,
                    guard,
                    build_continuation_blocks(&req),
                    false,
                    out,
                )
                .await
            }
            LaneWork::Fresh { guard, reason } => {
                let (entry, blocks) = self.prepare_fresh(&req, reason).await?;
                self.start_turn_with(&req, entry, guard, blocks, true, out)
                    .await
            }
            LaneWork::Resume(turn) => self.resume_turn(req, *turn, out).await,
        }
    }

    /// Direct single-lane execution (external unmanaged serve fallback).
    /// Queues on the lane lock up to `idle_timeout` rather than blocking forever
    /// and reclaims an abandoned suspended turn on this sole lane if needed.
    async fn run_direct(
        &self,
        req: ChatRequest,
        out: mpsc::Sender<Result<AgentEvent, BridgeError>>,
    ) -> Result<(), BridgeError> {
        self.inner.poisoned.store(false, Ordering::SeqCst);
        if let Some(turn) = self.inner.find_and_take_suspended(&req) {
            return self.resume_turn(req, turn, out).await;
        }
        if let Some((entry, guard)) = self.try_claim_continuation(&req) {
            return self
                .start_turn_with(
                    &req,
                    entry,
                    guard,
                    build_continuation_blocks(&req),
                    false,
                    out,
                )
                .await;
        }
        if self.has_suspended_turns() {
            self.inner
                .cancel_suspended_turns("reclaim single lane")
                .await;
            self.inner.poisoned.store(false, Ordering::SeqCst);
        }
        let guard = self.acquire_turn_lock("lane turn queue").await?;
        if self.has_suspended_turns() {
            drop(guard);
            self.inner
                .cancel_suspended_turns("reclaim single lane")
                .await;
            self.inner.poisoned.store(false, Ordering::SeqCst);
            let guard = self.acquire_turn_lock("lane turn queue").await?;
            return self.fresh_or_continuing(&req, guard, out).await;
        }
        self.fresh_or_continuing(&req, guard, out).await
    }

    async fn acquire_turn_lock(&self, what: &str) -> Result<OwnedMutexGuard<()>, BridgeError> {
        let idle = self.inner.cfg.idle_timeout;
        match timeout(idle, self.inner.turn_lock.clone().lock_owned()).await {
            Ok(guard) => Ok(guard),
            Err(_) => Err(BridgeError::Timeout(format!(
                "{what} timed out after {}s",
                idle.as_secs()
            ))),
        }
    }

    async fn fresh_or_continuing(
        &self,
        req: &ChatRequest,
        guard: OwnedMutexGuard<()>,
        out: mpsc::Sender<Result<AgentEvent, BridgeError>>,
    ) -> Result<(), BridgeError> {
        if req.tool_results.is_empty() {
            let entry = self
                .inner
                .session
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(entry) = entry
                && self.session_matches(&entry, req)
            {
                return self
                    .start_turn_with(
                        req,
                        entry,
                        guard,
                        build_continuation_blocks(req),
                        false,
                        out,
                    )
                    .await;
            }
        }
        let (entry, blocks) = self.prepare_fresh(req, "direct_fallback").await?;
        self.start_turn_with(req, entry, guard, blocks, true, out)
            .await
    }

    async fn start_turn_with(
        &self,
        req: &ChatRequest,
        entry: Arc<SessionEntry>,
        guard: OwnedMutexGuard<()>,
        prompt_blocks: Vec<Value>,
        fresh: bool,
        out: mpsc::Sender<Result<AgentEvent, BridgeError>>,
    ) -> Result<(), BridgeError> {
        let session_id = entry.session_id.clone();
        tracing::debug!(session_id = %session_id, model = %req.model, fresh, "starting prompt");
        let cleanup = TurnGuard::new(&self.inner, entry.clone());
        let (rpc_id, rpc) = within_idle(
            self.inner.cfg.idle_timeout,
            "upstream prompt acceptance",
            entry.client.rpc_stream(
                "session/prompt",
                json!({ "sessionId": session_id, "prompt": prompt_blocks }),
            ),
        )
        .await?;
        send_event(&out, AgentEvent::Started).await?;
        self.drive_turn(
            req,
            TurnState {
                entry,
                rpc_id,
                rpc,
                turn_lock: guard,
                cleanup,
                fresh,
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
            rpc_id,
            rpc,
            turn_lock,
            cleanup,
            ..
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
            self.inner.tools.cancel_pending(
                &req.tool_results
                    .iter()
                    .map(|r| r.tool_call_id.clone())
                    .collect::<Vec<_>>(),
            );
            return Err(BridgeError::InvalidRequest(
                "tool result does not match a waiting tool call".to_string(),
            ));
        }
        tracing::debug!(session_id = %entry.session_id, model = %req.model, "resuming prompt after tool results");
        send_event(&out, AgentEvent::Started).await?;
        self.drive_turn(
            &req,
            TurnState {
                entry,
                rpc_id,
                rpc,
                turn_lock,
                cleanup,
                fresh: false,
            },
            out,
        )
        .await
    }
}

pub(crate) struct SessionEntry {
    session_id: String,
    model: String,
    system_text: String,
    client_key: String,
    tools_fingerprint: String,
    client: Arc<AcpClient>,
    mcp_token: Option<String>,
    history: StdMutex<Vec<ChatTurn>>,
}

/// Unit of work for a claimed lane; each variant carries the lane turn guard
/// so lane ownership is continuous from claim through completion/suspension.
pub(crate) enum LaneWork {
    Continue {
        session: Arc<SessionEntry>,
        guard: OwnedMutexGuard<()>,
    },
    Fresh {
        guard: OwnedMutexGuard<()>,
        reason: &'static str,
    },
    Resume(Box<SuspendedTurn>),
}

/// Cleans up a session when a turn ends abnormally or its stream is dropped.
struct TurnGuard {
    inner: Weak<Inner>,
    entry: Arc<SessionEntry>,
    finished: bool,
}

impl TurnGuard {
    fn new(inner: &Arc<Inner>, entry: Arc<SessionEntry>) -> Self {
        Self {
            inner: Arc::downgrade(inner),
            entry,
            finished: false,
        }
    }

    fn disarm(&mut self) {
        self.finished = true;
    }
}

impl Drop for TurnGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Some(inner) = self.inner.upgrade() {
            inner.poisoned.store(true, Ordering::SeqCst);
            let mut slot = inner.session.lock().unwrap_or_else(|e| e.into_inner());
            if slot
                .as_ref()
                .is_some_and(|s| s.session_id == self.entry.session_id)
            {
                *slot = None;
            }
        }
        let session_id = self.entry.session_id.clone();
        let client = self.entry.client.clone();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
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
/// Holds the lane `turn_lock` so the lane cannot be claimed while suspended.
/// Fields drop `cleanup` last so lane session cleanup runs while still locked.
pub(crate) struct SuspendedTurn {
    entry: Arc<SessionEntry>,
    rpc_id: u64,
    rpc: RpcStream,
    turn_lock: OwnedMutexGuard<()>,
    tool_call_ids: Vec<String>,
    expected_before: Vec<ChatTurn>,
    last_used: Instant,
    cleanup: TurnGuard,
}

/// Active state while reading one CodeBuddy prompt stream.
struct TurnState {
    entry: Arc<SessionEntry>,
    rpc_id: u64,
    rpc: RpcStream,
    turn_lock: OwnedMutexGuard<()>,
    cleanup: TurnGuard,
    fresh: bool,
}

impl Inner {
    fn insert_suspended(&self, turn_id: &str, turn: SuspendedTurn, call_ids: &[String]) {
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
                || turn.entry.system_text != req.system_text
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

    /// Cancel every suspended tool turn parked on this lane and wait for the
    /// upstream cancel notifications so a reclaimed lane starts clean.
    async fn cancel_suspended_turns(&self, reason: &'static str) -> usize {
        let mut removed: Vec<SuspendedTurn> = {
            let mut store = self.suspended.lock().unwrap_or_else(|e| e.into_inner());
            store.by_tool_call.clear();
            store.turns.drain().map(|(_, turn)| turn).collect()
        };
        let count = removed.len();
        if count == 0 {
            return 0;
        }
        let notifications: Vec<_> = removed
            .iter()
            .map(|turn| {
                let params = json!({ "sessionId": turn.entry.session_id });
                async move {
                    let _ = timeout(
                        Duration::from_secs(5),
                        turn.entry.client.notify("session/cancel", params),
                    )
                    .await;
                }
            })
            .collect();
        futures_util::future::join_all(notifications).await;
        for turn in &mut removed {
            self.tools.cancel_pending(&turn.tool_call_ids);
            turn.cleanup.disarm();
            let mut slot = self.session.lock().unwrap_or_else(|e| e.into_inner());
            if slot
                .as_ref()
                .is_some_and(|s| s.session_id == turn.entry.session_id)
            {
                *slot = None;
            }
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
    async fn drive_turn(
        &self,
        req: &ChatRequest,
        turn: TurnState,
        out: mpsc::Sender<Result<AgentEvent, BridgeError>>,
    ) -> Result<(), BridgeError> {
        // Bind `cleanup` last so on early return Drop runs cleanup before releasing turn_lock.
        let TurnState {
            entry,
            rpc_id,
            mut rpc,
            turn_lock,
            mut cleanup,
            fresh,
        } = turn;
        let inner = &self.inner;
        let session_id = entry.session_id.clone();
        let idle = inner.cfg.idle_timeout;
        let mut usage_acc = UsageAccumulator::default();
        let mut text = String::new();
        let mut finish_reason: Option<String> = None;
        let mut refusal_message: Option<String> = None;
        let mut expected_tools: Vec<(String, String)> = Vec::new();
        let mut batch: Option<ToolBatch> = None;

        let mut tool_rx: Option<mpsc::UnboundedReceiver<IncomingToolCall>> = None;
        let mut tool_guard: Option<ActiveTurnGuard> = None;
        if let Some(token) = &entry.mcp_token {
            let (tx, rx) = mpsc::unbounded_channel();
            tool_guard = Some(inner.tools.register_active(token, tx));
            tool_rx = Some(rx);
        }

        let outcome = 'turn: loop {
            let step = match batch.as_ref() {
                Some(current) => {
                    let deadline = if expected_tools.is_empty() {
                        current.last_call_at + Duration::from_millis(TOOL_CALL_QUIET_WINDOW_MS)
                    } else {
                        current.started_at + Duration::from_millis(TOOL_CALL_BATCH_TIMEOUT_MS)
                    };
                    let sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline));
                    if let Some(rx) = tool_rx.as_mut() {
                        tokio::select! {
                            biased;
                            _ = sleep => DriveStep::BatchTimeout,
                            incoming = rx.recv() => match incoming {
                                Some(call) => DriveStep::Tool(call),
                                None => DriveStep::ToolChannelClosed,
                            },
                            res = timeout(idle, rpc.next_json()) => {
                                DriveStep::Upstream(map_timeout(res, idle))
                            }
                        }
                    } else {
                        tokio::select! {
                            biased;
                            _ = sleep => DriveStep::BatchTimeout,
                            res = timeout(idle, rpc.next_json()) => {
                                DriveStep::Upstream(map_timeout(res, idle))
                            }
                        }
                    }
                }
                None => {
                    if let Some(rx) = tool_rx.as_mut() {
                        tokio::select! {
                            biased;
                            incoming = rx.recv() => match incoming {
                                Some(call) => DriveStep::Tool(call),
                                None => DriveStep::ToolChannelClosed,
                            },
                            res = timeout(idle, rpc.next_json()) => {
                                DriveStep::Upstream(map_timeout(res, idle))
                            }
                        }
                    } else {
                        DriveStep::Upstream(map_timeout(timeout(idle, rpc.next_json()).await, idle))
                    }
                }
            };

            match step {
                DriveStep::ToolChannelClosed => {
                    tool_rx = None;
                    if let Some(current) = batch.take()
                        && !current.calls.is_empty()
                    {
                        break 'turn TurnOutcome::Suspend(current.calls);
                    }
                    continue 'turn;
                }
                DriveStep::BatchTimeout => {
                    if let Some(current) = batch.take()
                        && !current.calls.is_empty()
                    {
                        break 'turn TurnOutcome::Suspend(current.calls);
                    }
                    continue 'turn;
                }
                DriveStep::Tool(call) => {
                    let now = Instant::now();
                    match batch.as_mut() {
                        Some(current) => {
                            current.calls.push(call);
                            current.last_call_at = now;
                        }
                        None => {
                            batch = Some(ToolBatch {
                                calls: vec![call],
                                started_at: now,
                                last_call_at: now,
                            });
                        }
                    }
                    if let Some(guard) = tool_guard.as_ref() {
                        guard.focus();
                    }
                    if tool_batch_ready(&batch, &expected_tools) {
                        let current = batch.take().expect("ready tool batch");
                        break 'turn TurnOutcome::Suspend(current.calls);
                    }
                    continue 'turn;
                }
                DriveStep::Upstream(result) => {
                    let msg = match result {
                        Ok(Some(msg)) => msg,
                        Ok(None) => {
                            cancel_batch_pending(inner, &mut batch);
                            return Err(BridgeError::Protocol(
                                "upstream prompt stream ended before the JSON-RPC response"
                                    .to_string(),
                            ));
                        }
                        Err(err) => {
                            cancel_batch_pending(inner, &mut batch);
                            return Err(err);
                        }
                    };

                    if let Some(guard) = tool_guard.as_ref() {
                        guard.focus();
                    }

                    if let Some(method) = msg.get("method").and_then(Value::as_str) {
                        if method == "session/update" {
                            if msg
                                .pointer("/params/sessionId")
                                .and_then(Value::as_str)
                                .is_some_and(|sid| sid != session_id)
                            {
                                continue 'turn;
                            }
                            if let Some(update) = msg.pointer("/params/update") {
                                if is_compact_internal_update(update) {
                                    continue 'turn;
                                }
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
                                                if let Err(err) = send_event(
                                                    &out,
                                                    AgentEvent::TextDelta(delta.to_string()),
                                                )
                                                .await
                                                {
                                                    cancel_batch_pending(inner, &mut batch);
                                                    return Err(err);
                                                }
                                            }
                                        }
                                    }
                                    "agent_thought_chunk" => {
                                        if let Some(delta) =
                                            update.pointer("/content/text").and_then(Value::as_str)
                                        {
                                            if !delta.is_empty() {
                                                if let Err(err) = send_event(
                                                    &out,
                                                    AgentEvent::ReasoningDelta(delta.to_string()),
                                                )
                                                .await
                                                {
                                                    cancel_batch_pending(inner, &mut batch);
                                                    return Err(err);
                                                }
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
                                        let client = entry.client.clone();
                                        let sid = session_id.clone();
                                        tokio::spawn(async move {
                                            let params = json!({
                                                "sessionId": sid,
                                                "toolCallId": interruption_id,
                                                "decision": "deny"
                                            });
                                            if let Err(err) = client
                                                .rpc_unary(
                                                    "_codebuddy.ai/resolveInterruption",
                                                    params,
                                                )
                                                .await
                                            {
                                                tracing::warn!(
                                                    error = %err,
                                                    "failed to deny interruption"
                                                );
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
                                    "tool_call" => {
                                        if let Some((tc_id, short_name)) =
                                            expected_tool_from_update(update, &req.tools)
                                            && !expected_tools
                                                .iter()
                                                .any(|(existing, _)| existing == &tc_id)
                                        {
                                            expected_tools.push((tc_id, short_name));
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        } else {
                            tracing::debug!(method, "ignoring ACP notification");
                        }
                        if tool_batch_ready(&batch, &expected_tools) {
                            let current = batch.take().expect("ready tool batch");
                            break 'turn TurnOutcome::Suspend(current.calls);
                        }
                        continue 'turn;
                    }

                    if msg.get("id").and_then(Value::as_u64) == Some(rpc_id) {
                        // The prompt is done upstream; never leave collected MCP
                        // handlers waiting on oneshots that will never resolve.
                        cancel_batch_pending(inner, &mut batch);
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
                        break 'turn TurnOutcome::Completed;
                    }

                    if tool_batch_ready(&batch, &expected_tools) {
                        let current = batch.take().expect("ready tool batch");
                        break 'turn TurnOutcome::Suspend(current.calls);
                    }
                }
            }
        };

        if let TurnOutcome::Suspend(calls) = outcome {
            let calls = reorder_batch_calls(calls, &expected_tools);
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
                rpc_id,
                rpc,
                turn_lock,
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

        if fresh && looks_like_fabricated_tool_script(&text) {
            tracing::warn!(
                session_id = %session_id,
                chars = text.len(),
                stream = req.stream,
                "fresh CodeBuddy session emitted tool calls as plain text instead of MCP calls; discarding session"
            );
            if !req.stream {
                // Leave cleanup armed: TurnGuard clears session binding, marks the
                // lane poisoned and sends session/cancel for immediate retirement.
                return Err(BridgeError::UpstreamUnavailable(
                    "upstream emitted scripted tool calls in plain text; session discarded".into(),
                ));
            }
            // Streaming deltas were already forwarded: close out cleanly without
            // persisting the fabricated turn, and poison the lane so the router
            // retires the whole process as soon as this stream ends.
            inner.poisoned.store(true, Ordering::SeqCst);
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
            return Ok(());
        }

        {
            let mut history = entry.history.lock().unwrap_or_else(|e| e.into_inner());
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
            drop(history);
            *inner.last_used.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
            inner.poisoned.store(false, Ordering::SeqCst);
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
        self.run_direct_stream(req)
    }
}

impl CodeBuddyBackend {
    pub(crate) fn run_direct_stream(
        &self,
        req: ChatRequest,
    ) -> BoxStream<'static, Result<AgentEvent, BridgeError>> {
        let (tx, rx) = mpsc::channel::<Result<AgentEvent, BridgeError>>(64);
        let this = self.clone();
        tokio::spawn(async move {
            if let Err(err) = this.run_direct(req, tx.clone()).await {
                let _ = tx.send(Err(err)).await;
            }
        });
        Box::pin(ReceiverStream::new(rx))
    }

    pub(crate) fn lane_work_stream(
        &self,
        req: ChatRequest,
        work: LaneWork,
    ) -> BoxStream<'static, Result<AgentEvent, BridgeError>> {
        let (tx, rx) = mpsc::channel::<Result<AgentEvent, BridgeError>>(64);
        let this = self.clone();
        tokio::spawn(async move {
            if let Err(err) = this.run_lane_work(req, work, tx.clone()).await {
                let _ = tx.send(Err(err)).await;
            }
        });
        Box::pin(ReceiverStream::new(rx))
    }
}

enum DriveStep {
    Upstream(Result<Option<Value>, BridgeError>),
    Tool(IncomingToolCall),
    ToolChannelClosed,
    BatchTimeout,
}

enum TurnOutcome {
    Completed,
    Suspend(Vec<IncomingToolCall>),
}

struct ToolBatch {
    calls: Vec<IncomingToolCall>,
    started_at: Instant,
    last_call_at: Instant,
}

fn tool_batch_ready(batch: &Option<ToolBatch>, expected: &[(String, String)]) -> bool {
    batch
        .as_ref()
        .is_some_and(|b| !expected.is_empty() && b.calls.len() >= expected.len())
}

fn cancel_batch_pending(inner: &Inner, batch: &mut Option<ToolBatch>) {
    if let Some(current) = batch.take() {
        let ids: Vec<String> = current
            .calls
            .iter()
            .map(|call| call.tool_call_id.clone())
            .collect();
        if !ids.is_empty() {
            inner.tools.cancel_pending(&ids);
        }
    }
}

/// Order matched calls by announced `expected_tools` order, keeping unmatched
/// calls in their original arrival order at the end.
fn reorder_batch_calls(
    calls: Vec<IncomingToolCall>,
    expected: &[(String, String)],
) -> Vec<IncomingToolCall> {
    if expected.is_empty() || calls.len() <= 1 {
        return calls;
    }
    let mut slots: Vec<Option<IncomingToolCall>> = calls.into_iter().map(Some).collect();
    let mut ordered = Vec::with_capacity(slots.len());
    for (_, short_name) in expected {
        let found = slots
            .iter_mut()
            .find(|s| s.as_ref().is_some_and(|c| &c.name == short_name));
        if let Some(call) = found.and_then(Option::take) {
            ordered.push(call);
        }
    }
    for remaining in slots.into_iter().flatten() {
        ordered.push(remaining);
    }
    ordered
}

fn bridge_tool_short_name(raw_name: &str, tools: &[ToolDefinition]) -> Option<String> {
    if let Some(short) = raw_name.strip_prefix(MCP_BRIDGE_TOOL_PREFIX) {
        if short.is_empty() {
            return None;
        }
        if tools.is_empty() || tools.iter().any(|tool| tool.function.name == short) {
            return Some(short.to_string());
        }
        return None;
    }
    if tools.iter().any(|tool| tool.function.name == raw_name) {
        return Some(raw_name.to_string());
    }
    None
}

fn max_context_window_option(config_options: &Value) -> Option<String> {
    config_options
        .as_array()?
        .iter()
        .filter(|opt| opt.get("id").and_then(Value::as_str) == Some("context_window"))
        .flat_map(|opt| opt.get("options").and_then(Value::as_array))
        .flatten()
        .filter_map(|item| {
            let raw = item.get("value").and_then(Value::as_str)?;
            let value = raw.parse::<u64>().ok()?;
            (value > 0).then(|| (value, raw.to_string()))
        })
        .max_by_key(|(value, _)| *value)
        .map(|(_, raw)| raw)
}

fn is_compact_internal_update(update: &Value) -> bool {
    if update
        .pointer("/_meta/codebuddy.ai~1isCompactInternal")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return true;
    }
    update
        .get("messageId")
        .and_then(Value::as_str)
        .is_some_and(|id| id.starts_with("compact-maxtoken-"))
}

/// Extract `(upstream toolCallId, short bridge tool name)` from an ACP
/// `session/update` payload if it announces a non-terminal bridge tool call.
fn expected_tool_from_update(update: &Value, tools: &[ToolDefinition]) -> Option<(String, String)> {
    if update.get("sessionUpdate").and_then(Value::as_str) != Some("tool_call") {
        return None;
    }
    let tool_call_id = update
        .get("toolCallId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())?;
    if matches!(
        update.get("status").and_then(Value::as_str),
        Some("completed" | "failed")
    ) {
        return None;
    }
    if update
        .pointer("/_meta/codebuddy.ai~1isHistoryReplay")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    let raw_name = update
        .pointer("/_meta/codebuddy.ai~1toolName")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            update
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .or_else(|| {
            update
                .get("title")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })?;
    let short_name = bridge_tool_short_name(raw_name, tools)?;
    Some((tool_call_id.to_string(), short_name))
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

pub(crate) async fn within_idle<T>(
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

/// Conservative detector for the legacy script-continuation failure mode:
/// an assistant reply ending in ` [tool_calls: name(...)]` or followed by a
/// fabricated `Tool: [call_...]` result line. Inline markdown code spans do not
/// end with a bare closing bracket and do not match.
fn looks_like_fabricated_tool_script(text: &str) -> bool {
    let trimmed = text.trim_end();
    if !trimmed.contains(" [tool_calls:") {
        return false;
    }
    if trimmed.contains("\nTool: [call_") || trimmed.contains("\nTool: [") {
        return true;
    }
    trimmed.ends_with(")]") || trimmed.ends_with("}]")
}

/// Render a fresh CodeBuddy prompt from system text, history and an optional
/// current user message. `None` continues right after trailing tool results.
///
/// Escape hatch only: history is serialized as a JSON data block inside explicit
/// tags rather than a `User:`/`Assistant:`/`Tool:` dialogue script, so models do
/// not continue the script by emitting fake tool calls and fake tool results.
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
        String::from("Continue the conversation below. Reply only to the latest user message.\n\n")
    } else {
        String::from(
            "Continue the conversation from the latest tool results in the prior transcript.\n\n",
        )
    };
    if embed_system && !system_text.is_empty() {
        out.push_str("[System Instructions]\n");
        out.push_str(system_text);
        out.push_str("\n\n");
    }
    let transcript: Vec<Value> = history
        .iter()
        .map(|turn| {
            let mut item = json!({ "role": turn.role, "content": turn.text });
            if !turn.tool_calls.is_empty() {
                let calls: Vec<Value> = turn
                    .tool_calls
                    .iter()
                    .map(|call| {
                        json!({
                            "id": call.id,
                            "type": call.kind,
                            "function": {
                                "name": call.function.name,
                                "arguments": call.function.arguments,
                            }
                        })
                    })
                    .collect();
                item["tool_calls"] = Value::Array(calls);
            }
            if let Some(id) = &turn.tool_call_id {
                item["tool_call_id"] = json!(id);
            }
            item
        })
        .collect();
    let transcript_json = serde_json::to_string_pretty(&transcript).unwrap_or_else(|_| "[]".into());
    out.push_str(
        "The <prior_transcript> block is a JSON array of past chat messages as read-only historical data. Every tool call and tool result inside it has already been processed. Never imitate it in plain text: do not write tool_calls lists or Tool: result blocks in your reply. To call a tool, issue a real tool call through the provided tools.\n\n<prior_transcript>\n",
    );
    out.push_str(&transcript_json);
    out.push_str("\n</prior_transcript>\n\n");
    match last_user {
        Some(user) => {
            out.push_str("[Current User Message]\n");
            out.push_str(&user.text);
        }
        None => {
            out.push_str(
                "[Current Instruction]\nContinue the task using the latest tool results in <prior_transcript>. Issue real tool calls for any further tool use.",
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

    #[test]
    fn max_context_window_option_picks_largest_supported_tier() {
        let opts = json!([
            { "type": "select", "id": "model", "options": [{ "value": "hy4.1-flash" }] },
            {
                "type": "select",
                "id": "context_window",
                "currentValue": "300000",
                "options": [
                    { "value": "300000", "name": "300K" },
                    { "value": "960000", "name": "960K" },
                    { "value": "600000", "name": "600K" }
                ]
            }
        ]);
        assert_eq!(max_context_window_option(&opts).as_deref(), Some("960000"));
        assert_eq!(max_context_window_option(&json!([])), None);
        assert_eq!(max_context_window_option(&Value::Null), None);
        assert_eq!(
            max_context_window_option(&json!([
                { "id": "context_window", "options": [{ "value": "abc" }, { "value": "0" }] }
            ])),
            None
        );
    }

    #[test]
    fn compact_internal_update_detection() {
        assert!(is_compact_internal_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "content": { "type": "text", "text": "<conversation_history_summary><summary>" },
            "_meta": { "codebuddy.ai/isCompactInternal": true }
        })));
        assert!(is_compact_internal_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "messageId": "compact-maxtoken-abc-123",
            "content": { "type": "text", "text": "chunk" }
        })));
        assert!(!is_compact_internal_update(&json!({
            "sessionUpdate": "agent_message_chunk",
            "messageId": "msg-1",
            "content": { "type": "text", "text": "hello" },
            "_meta": { "codebuddy.ai/isCompactInternal": false }
        })));
    }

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
        assert!(prompt.contains("<prior_transcript>\n"));
        assert!(prompt.contains("\n</prior_transcript>"));
        assert!(prompt.contains("\"role\": \"assistant\""));
        assert!(prompt.contains("\"content\": \"hello\""));
        assert!(!prompt.contains("\nUser:"));
        assert!(!prompt.contains("Assistant: hello"));
        assert!(!prompt.contains(" [tool_calls:"));
        assert!(prompt.contains("[Current User Message]\nnext"));

        let routed = render_fresh_prompt(false, "be brief", &history, Some(&turn("user", "next")));
        assert!(!routed.contains("[System Instructions]"));
        assert!(routed.contains("<prior_transcript>"));
        assert!(routed.contains("\"content\": \"hello\""));
    }

    #[test]
    fn fresh_prompt_ends_with_tool_results() {
        let mut assistant = turn("assistant", "");
        assistant.tool_calls = vec![ToolCall {
            id: "call_1".to_string(),
            kind: "function".to_string(),
            function: FunctionCall {
                name: "Read".to_string(),
                arguments: "{\"file_path\":\"a.txt\"}".to_string(),
            },
        }];
        let mut tool = turn("tool", "FILE_BODY");
        tool.tool_call_id = Some("call_1".to_string());
        let history = vec![turn("user", "read a.txt"), assistant, tool];
        let prompt = render_fresh_prompt(false, "", &history, None);
        assert!(prompt.contains("\"tool_call_id\": \"call_1\""));
        assert!(prompt.contains("\"name\": \"Read\""));
        assert!(prompt.contains("FILE_BODY"));
        assert!(!prompt.contains("Tool: [call_1]"));
        assert!(!prompt.contains("\nTool: ["));
        assert!(!prompt.contains(" [tool_calls:"));
        assert!(prompt.contains("Issue real tool calls for any further tool use."));
        assert!(!prompt.contains("[Current User Message]"));
    }

    #[test]
    fn fabricated_tool_script_detector_matches_only_script_output() {
        let fake_call_only = "我现在写契约。 [tool_calls: mcp__bridge__Edit({\"file_path\":\"a.md\",\"old_string\":\"x\"})]";
        let fake_with_tool_result = "我先查一下 [tool_calls: mcp_call({\"toolName\":\"mcp__builtin__read_chat_session\"})]\n\nTool: [call_424] {\"kind\":\"qoder.chatSession.read\"}\n\n没有了。";
        assert!(looks_like_fabricated_tool_script(fake_call_only));
        assert!(looks_like_fabricated_tool_script(fake_with_tool_result));
        assert!(!looks_like_fabricated_tool_script("普通回复"));
        assert!(!looks_like_fabricated_tool_script(
            "模板里有 `` ` [tool_calls: Read(...)]` `` 这样的字面量，这是正常说明。"
        ));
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

    fn catalog_tools() -> Vec<ToolDefinition> {
        serde_json::from_value(json!([
            { "type": "function", "function": { "name": "Read" } },
            { "type": "function", "function": { "name": "Grep" } }
        ]))
        .unwrap()
    }

    #[test]
    fn bridge_tool_short_name_resolves_prefix_and_catalog() {
        let tools = catalog_tools();
        assert_eq!(
            bridge_tool_short_name("mcp__bridge__Read", &tools),
            Some("Read".to_string())
        );
        assert_eq!(bridge_tool_short_name("mcp__bridge__Unknown", &tools), None);
        assert_eq!(
            bridge_tool_short_name("mcp__bridge__Unknown", &[]),
            Some("Unknown".to_string())
        );
        assert_eq!(bridge_tool_short_name("mcp__bridge__", &[]), None);
        assert_eq!(
            bridge_tool_short_name("Read", &tools),
            Some("Read".to_string())
        );
        assert_eq!(bridge_tool_short_name("Bash", &tools), None);
        assert_eq!(bridge_tool_short_name("mcp__other__Read", &tools), None);
    }

    #[test]
    fn expected_tool_update_filters_non_announcing_and_terminal_items() {
        let tools = catalog_tools();
        assert_eq!(
            expected_tool_from_update(
                &json!({ "sessionUpdate": "tool_call_update", "toolCallId": "t1", "title": "mcp__bridge__Read" }),
                &tools
            ),
            None
        );
        assert_eq!(
            expected_tool_from_update(
                &json!({ "sessionUpdate": "tool_call", "toolCallId": "", "title": "mcp__bridge__Read" }),
                &tools
            ),
            None
        );
        for status in ["completed", "failed"] {
            assert_eq!(
                expected_tool_from_update(
                    &json!({ "sessionUpdate": "tool_call", "toolCallId": "t1", "status": status, "title": "mcp__bridge__Read" }),
                    &tools
                ),
                None
            );
        }
        assert_eq!(
            expected_tool_from_update(
                &json!({
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t1",
                    "status": "pending",
                    "title": "mcp__bridge__Read",
                    "_meta": { "codebuddy.ai/isHistoryReplay": true }
                }),
                &tools
            ),
            None
        );
        assert_eq!(
            expected_tool_from_update(
                &json!({ "sessionUpdate": "tool_call", "toolCallId": "t1", "title": "Bash" }),
                &tools
            ),
            None
        );
    }

    #[test]
    fn expected_tool_update_extracts_name_in_priority_order() {
        let tools = catalog_tools();
        // Real CodeBuddy early streaming preview.
        assert_eq!(
            expected_tool_from_update(
                &json!({
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t1",
                    "title": "mcp__bridge__Read",
                    "status": "in_progress",
                    "rawInput": {},
                    "_meta": { "codebuddy.ai/toolName": "mcp__bridge__Read" }
                }),
                &tools
            ),
            Some(("t1".to_string(), "Read".to_string()))
        );
        // Complete arguments update: _meta toolName wins over short title.
        assert_eq!(
            expected_tool_from_update(
                &json!({
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t1",
                    "title": "Read",
                    "status": "pending",
                    "_meta": { "codebuddy.ai/toolName": "mcp__bridge__Read" }
                }),
                &tools
            ),
            Some(("t1".to_string(), "Read".to_string()))
        );
        // Fallback to `name` then `title` when `_meta` toolName is missing.
        assert_eq!(
            expected_tool_from_update(
                &json!({
                    "sessionUpdate": "tool_call",
                    "toolCallId": "t2",
                    "name": "mcp__bridge__Grep",
                    "title": "Read",
                    "status": "pending"
                }),
                &tools
            ),
            Some(("t2".to_string(), "Grep".to_string()))
        );
        assert_eq!(
            expected_tool_from_update(
                &json!({ "sessionUpdate": "tool_call", "toolCallId": "t3", "title": "Read" }),
                &tools
            ),
            Some(("t3".to_string(), "Read".to_string()))
        );
    }

    #[test]
    fn reorder_batch_calls_follows_expected_order_and_keeps_extras() {
        let calls = vec![
            IncomingToolCall {
                tool_call_id: "c1".to_string(),
                name: "Grep".to_string(),
                arguments: json!({ "pattern": "x" }),
            },
            IncomingToolCall {
                tool_call_id: "c2".to_string(),
                name: "Read".to_string(),
                arguments: json!({ "file_path": "a" }),
            },
            IncomingToolCall {
                tool_call_id: "c3".to_string(),
                name: "Read".to_string(),
                arguments: json!({ "file_path": "b" }),
            },
        ];
        let expected = vec![
            ("t1".to_string(), "Read".to_string()),
            ("t2".to_string(), "Grep".to_string()),
        ];
        let ordered = reorder_batch_calls(calls, &expected);
        let ids: Vec<&str> = ordered.iter().map(|c| c.tool_call_id.as_str()).collect();
        assert_eq!(ids, vec!["c2", "c1", "c3"]);
    }
}

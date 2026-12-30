//! Managed `codebuddy --serve` child process lifecycle.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

use crate::config::CodeBuddyConfig;
use crate::error::BridgeError;
use crate::upstream::acp::AcpClient;

/// A `codebuddy --serve` child process killed when dropped.
pub struct ManagedServe {
    child: Child,
    base_url: String,
    /// Windows job object holding the whole process tree, so dropping the
    /// handle kills `cmd.exe`/node descendants instead of orphaning them.
    #[cfg(windows)]
    job: Option<JobHandle>,
}

/// Owned job object handle.
#[cfg(windows)]
#[derive(Debug)]
struct JobHandle(windows_sys::Win32::Foundation::HANDLE);

// SAFETY: the handle is owned exclusively by this wrapper and only used for
// TerminateJobObject/CloseHandle, which are safe to call from any thread.
#[cfg(windows)]
unsafe impl Send for JobHandle {}
#[cfg(windows)]
unsafe impl Sync for JobHandle {}

impl ManagedServe {
    /// OS process ID of the managed serve process.
    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// Base URL the managed serve process listens on.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }
}

#[cfg(windows)]
fn attach_to_kill_on_close_job(child: &Child) -> Option<JobHandle> {
    use std::mem::{size_of, zeroed};

    use windows_sys::Win32::Foundation::CloseHandle;
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject,
    };

    let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
    if job.is_null() {
        return None;
    }
    let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    let configured = unsafe {
        SetInformationJobObject(
            job,
            JobObjectExtendedLimitInformation,
            (&raw const limits).cast::<std::ffi::c_void>(),
            size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    } != 0;
    let Some(process) = child.raw_handle() else {
        unsafe { CloseHandle(job) };
        return None;
    };
    let assigned = configured && unsafe { AssignProcessToJobObject(job, process) } != 0;
    if !assigned {
        unsafe { CloseHandle(job) };
        return None;
    }
    Some(JobHandle(job))
}

impl Drop for ManagedServe {
    fn drop(&mut self) {
        #[cfg(windows)]
        if let Some(job) = self.job.take() {
            unsafe {
                windows_sys::Win32::System::JobObjects::TerminateJobObject(job.0, 0);
                windows_sys::Win32::Foundation::CloseHandle(job.0);
            }
        }
        let _ = self.child.start_kill();
    }
}

/// A resolved command line: program plus leading arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedCommand {
    /// Executable to spawn.
    pub program: String,
    /// Arguments prepended before bridge-managed flags.
    pub args_prefix: Vec<String>,
}

fn ext_is(path: &Path, ext: &str) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case(ext))
        .unwrap_or(false)
}

/// Locate the CodeBuddy CLI's node script inside `dir/node_modules/@<scope>/<pkg>/bin/codebuddy`.
#[cfg(windows)]
fn find_codebuddy_node_script(dir: &Path) -> Option<PathBuf> {
    let node_modules = dir.join("node_modules");
    for scope in fs_dir_entries(&node_modules)? {
        let scope_path = scope.path();
        let scope_name = scope.file_name();
        if !scope_path.is_dir() || !scope_name.to_string_lossy().starts_with('@') {
            continue;
        }
        for pkg in fs_dir_entries(&scope_path)? {
            let pkg_name = pkg.file_name();
            if !pkg_name.to_string_lossy().starts_with("codebuddy") {
                continue;
            }
            let script = pkg.path().join("bin").join("codebuddy");
            if script.is_file() {
                return Some(script);
            }
        }
    }
    None
}

#[cfg(windows)]
fn fs_dir_entries(dir: &Path) -> Option<Vec<std::fs::DirEntry>> {
    Some(std::fs::read_dir(dir).ok()?.flatten().collect())
}

/// Resolve the CodeBuddy CLI, preferring a direct `node.exe` invocation on Windows.
pub fn resolve_codebuddy_command(bin: &str) -> Result<ResolvedCommand, BridgeError> {
    #[cfg(windows)]
    {
        resolve_windows(bin)
    }
    #[cfg(not(windows))]
    {
        Ok(ResolvedCommand {
            program: bin.to_string(),
            args_prefix: Vec::new(),
        })
    }
}

#[cfg(windows)]
fn resolve_windows(bin: &str) -> Result<ResolvedCommand, BridgeError> {
    let path = Path::new(bin);
    let explicit = path.is_absolute() || bin.contains('/') || bin.contains('\\');
    let selected = if explicit {
        if !path.is_file() {
            return Err(BridgeError::Config(format!(
                "codebuddy binary not found: {}",
                path.display()
            )));
        }
        path.to_path_buf()
    } else {
        let dirs: Vec<PathBuf> = std::env::var_os("PATH")
            .map(|p| std::env::split_paths(&p).collect())
            .unwrap_or_default();
        let mut candidates = Vec::new();
        for dir in dirs {
            for ext in ["exe", "cmd", "bat"] {
                let candidate = dir.join(format!("{bin}.{ext}"));
                if candidate.is_file() {
                    candidates.push(candidate);
                }
            }
            if candidates.iter().any(|c| ext_is(c, "exe")) {
                break;
            }
        }
        candidates
            .iter()
            .find(|c| ext_is(c, "exe"))
            .or_else(|| candidates.iter().find(|c| ext_is(c, "cmd")))
            .or_else(|| candidates.iter().find(|c| ext_is(c, "bat")))
            .or_else(|| candidates.first())
            .cloned()
            .ok_or_else(|| {
                BridgeError::Config(format!(
                    "cannot find `{bin}` in PATH; install CodeBuddy CLI or set codebuddy.bin"
                ))
            })?
    };

    if ext_is(&selected, "exe") {
        return Ok(ResolvedCommand {
            program: selected.to_string_lossy().into_owned(),
            args_prefix: Vec::new(),
        });
    }

    if let Some(dir) = selected.parent() {
        let node = dir.join("node.exe");
        if node.is_file() {
            if let Some(script) = find_codebuddy_node_script(dir) {
                return Ok(ResolvedCommand {
                    program: node.to_string_lossy().into_owned(),
                    args_prefix: vec![script.to_string_lossy().into_owned()],
                });
            }
        }
    }

    Ok(ResolvedCommand {
        program: "cmd.exe".to_string(),
        args_prefix: vec!["/C".to_string(), selected.to_string_lossy().into_owned()],
    })
}

/// Per-instance system prompt argument override.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SystemPromptArg {
    /// Inline `--system-prompt <text>`.
    Inline(String),
    /// File-backed `--system-prompt-file <path>`.
    File(PathBuf),
}

/// Build the full argument list for `codebuddy --serve`.
pub(crate) fn build_serve_args(
    cfg: &CodeBuddyConfig,
    args_prefix: &[String],
    prompt_override: Option<&SystemPromptArg>,
) -> Vec<String> {
    let mut args = args_prefix.to_vec();
    args.extend([
        "--serve".to_string(),
        "--host".to_string(),
        cfg.host.clone(),
        "--port".to_string(),
        cfg.port.to_string(),
        "--auth".to_string(),
        "none".to_string(),
    ]);
    if !cfg.permission_mode.is_empty() {
        args.push("--permission-mode".to_string());
        args.push(cfg.permission_mode.clone());
    }
    if cfg.disable_tools {
        args.push("--tools".to_string());
        args.push(String::new());
    }
    args.extend([
        "--strict-mcp-config".to_string(),
        "--mcp-config".to_string(),
        "{}".to_string(),
    ]);
    if !cfg.persist_sessions {
        args.push("--no-session-persistence".to_string());
    }
    match prompt_override {
        Some(SystemPromptArg::Inline(text)) => {
            args.push("--system-prompt".to_string());
            args.push(text.clone());
        }
        Some(SystemPromptArg::File(path)) => {
            args.push("--system-prompt-file".to_string());
            args.push(path.to_string_lossy().into_owned());
        }
        None => {
            if cfg.strip_builtin_prompt {
                args.push("--system-prompt".to_string());
                args.push(cfg.effective_system_prompt());
            }
        }
    }
    if !cfg.setting_sources.trim().is_empty() {
        args.push("--setting-sources".to_string());
        args.push(cfg.setting_sources.trim().to_string());
    }
    args.extend(cfg.extra_args.iter().cloned());
    args
}

/// Build environment overrides applied to the managed `codebuddy --serve` child.
pub(crate) fn build_serve_env(cfg: &CodeBuddyConfig) -> Vec<(String, String)> {
    let mut env = vec![
        ("CODEBUDDY_DISABLE_AUTO_MEMORY".to_string(), "1".to_string()),
        ("CODEBUDDY_MEMORY_ENABLED".to_string(), "0".to_string()),
        (
            "CODEBUDDY_MEMORY_EXTRACTION_DISABLED".to_string(),
            "1".to_string(),
        ),
        (
            "CODEBUDDY_MEMORY_RELEVANCE_DISABLED".to_string(),
            "1".to_string(),
        ),
        (
            "CODEBUDDY_CODE_DISABLE_BACKGROUND_TASKS".to_string(),
            "1".to_string(),
        ),
        ("CODEBUDDY_DEFER_TOOL_LOADING".to_string(), "0".to_string()),
    ];
    if cfg.isolated_profile {
        env.push((
            "CODEBUDDY_CONFIG_DIR".to_string(),
            cfg.resolved_profile_dir().to_string_lossy().into_owned(),
        ));
    }
    if cfg.skip_builtin_marketplace {
        env.push((
            "CODEBUDDY_SKIP_BUILTIN_MARKETPLACE".to_string(),
            "1".to_string(),
        ));
    }
    env
}

/// Spawn `codebuddy --serve` with chat-like flags and wait until healthy.
pub async fn spawn_serve(cfg: &CodeBuddyConfig) -> Result<ManagedServe, BridgeError> {
    spawn_serve_inner(cfg, None).await
}

/// Spawn a `codebuddy --serve` instance on a specific port with an optional
/// per-instance system prompt override.
pub async fn spawn_serve_on(
    cfg: &CodeBuddyConfig,
    port: u16,
    prompt: Option<SystemPromptArg>,
) -> Result<ManagedServe, BridgeError> {
    let mut per_instance = cfg.clone();
    per_instance.port = port;
    spawn_serve_inner(&per_instance, prompt).await
}

async fn spawn_serve_inner(
    cfg: &CodeBuddyConfig,
    prompt_override: Option<SystemPromptArg>,
) -> Result<ManagedServe, BridgeError> {
    cfg.prepare_dirs()?;
    let resolved = resolve_codebuddy_command(&cfg.bin)?;
    let base_url = format!("http://{}:{}", cfg.host, cfg.port);
    let args = build_serve_args(cfg, &resolved.args_prefix, prompt_override.as_ref());
    let envs = build_serve_env(cfg);

    tracing::debug!(
        program = %resolved.program,
        args = ?args,
        isolated = cfg.isolated_profile,
        profile_dir = %cfg.resolved_profile_dir().display(),
        "spawning codebuddy --serve"
    );

    let mut command = Command::new(&resolved.program);
    command
        .args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    for (key, value) in &envs {
        command.env(key, value);
    }
    let mut child = command.spawn().map_err(|e| {
        BridgeError::UpstreamUnavailable(format!("failed to start `{}`: {e}", resolved.program))
    })?;

    let stderr_tail = Arc::new(StdMutex::new(VecDeque::<String>::new()));
    if let Some(stderr) = child.stderr.take() {
        let tail = stderr_tail.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                tracing::debug!(target: "codebuddy", "{line}");
                let mut guard = tail.lock().unwrap_or_else(|e| e.into_inner());
                if guard.len() >= 40 {
                    guard.pop_front();
                }
                guard.push_back(line);
            }
        });
    }

    let health_client = AcpClient::new(base_url.clone(), None)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            let tail = take_tail(&stderr_tail);
            return Err(BridgeError::UpstreamUnavailable(format!(
                "codebuddy --serve exited early ({status}): {tail}"
            )));
        }
        if health_client.health().await.is_ok() {
            tracing::info!(pid = child.id(), %base_url, "codebuddy --serve is ready");
            #[cfg(windows)]
            let job = attach_to_kill_on_close_job(&child);
            #[cfg(windows)]
            if job.is_none() {
                tracing::warn!(
                    pid = child.id(),
                    "could not place codebuddy --serve in a job object; its descendants may survive a restart"
                );
            }
            return Ok(ManagedServe {
                child,
                base_url,
                #[cfg(windows)]
                job,
            });
        }
        if tokio::time::Instant::now() >= deadline {
            let _ = child.start_kill();
            let tail = take_tail(&stderr_tail);
            return Err(BridgeError::UpstreamUnavailable(format!(
                "codebuddy --serve did not become healthy within 30s: {tail}"
            )));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn take_tail(tail: &Arc<StdMutex<VecDeque<String>>>) -> String {
    let guard = tail.lock().unwrap_or_else(|e| e.into_inner());
    guard.iter().cloned().collect::<Vec<_>>().join(" | ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::path::PathBuf;

    #[cfg(windows)]
    #[test]
    fn finds_scoped_codebuddy_script() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir
            .path()
            .join("node_modules")
            .join("@some-scope")
            .join("codebuddy-code")
            .join("bin")
            .join("codebuddy");
        std::fs::create_dir_all(script.parent().unwrap()).unwrap();
        std::fs::write(&script, "").unwrap();
        assert_eq!(find_codebuddy_node_script(dir.path()), Some(script));
    }

    fn has_flag(args: &[String], flag: &str, value: &str) -> bool {
        args.windows(2).any(|w| w[0] == flag && w[1] == value)
    }

    #[test]
    fn isolation_flags_and_env_are_added() {
        let cfg = CodeBuddyConfig {
            profile_dir: PathBuf::from("E:/tmp/profile"),
            ..Default::default()
        };
        let args = build_serve_args(&cfg, &["script.js".to_string()], None);
        assert_eq!(args[0], "script.js");
        assert!(has_flag(&args, "--setting-sources", "none"));
        assert!(has_flag(&args, "--system-prompt", " "));
        assert!(has_flag(&args, "--tools", ""));
        assert!(args.contains(&"--strict-mcp-config".to_string()));

        let env: HashMap<String, String> = build_serve_env(&cfg).into_iter().collect();
        assert_eq!(
            env.get("CODEBUDDY_CONFIG_DIR").map(String::as_str),
            Some("E:/tmp/profile")
        );
        assert_eq!(
            env.get("CODEBUDDY_SKIP_BUILTIN_MARKETPLACE")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            env.get("CODEBUDDY_MEMORY_ENABLED").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            env.get("CODEBUDDY_DEFER_TOOL_LOADING").map(String::as_str),
            Some("0")
        );
    }

    #[test]
    fn isolation_can_be_disabled() {
        let cfg = CodeBuddyConfig {
            isolated_profile: false,
            strip_builtin_prompt: false,
            setting_sources: String::new(),
            skip_builtin_marketplace: false,
            ..Default::default()
        };
        let args = build_serve_args(&cfg, &[], None);
        assert!(!args.iter().any(|a| a == "--system-prompt"));
        assert!(!args.iter().any(|a| a == "--setting-sources"));
        let env = build_serve_env(&cfg);
        assert!(!env.iter().any(|(k, _)| k == "CODEBUDDY_CONFIG_DIR"));
        assert!(
            !env.iter()
                .any(|(k, _)| k == "CODEBUDDY_SKIP_BUILTIN_MARKETPLACE")
        );
    }

    #[test]
    fn prompt_override_uses_file_flag() {
        let cfg = CodeBuddyConfig::default();
        let prompt = SystemPromptArg::File(PathBuf::from("E:/tmp/system.txt"));
        let args = build_serve_args(&cfg, &[], Some(&prompt));
        assert!(has_flag(&args, "--system-prompt-file", "E:/tmp/system.txt"));
        assert!(!args.iter().any(|a| a == "--system-prompt"));

        let inline = SystemPromptArg::Inline(" ".to_string());
        let args = build_serve_args(&cfg, &[], Some(&inline));
        assert!(has_flag(&args, "--system-prompt", " "));
        assert!(!args.iter().any(|a| a == "--system-prompt-file"));
    }
}

#![cfg_attr(windows, windows_subsystem = "windows")]
//! System tray manager for codebuddy-bridge (Windows only).
//!
//! Starts and supervises `codebuddy-bridge.exe`, shows a tray icon with status and
//! controls (open config/log, copy API URL, restart, autostart toggle, exit), and
//! puts the bridge and its `codebuddy --serve` descendants in a kill-on-close job.

#[cfg(not(windows))]
fn main() {}

#[cfg(windows)]
fn main() {
    imp::run();
}

#[cfg(windows)]
mod imp {
    use std::cell::RefCell;
    use std::ffi::{OsStr, c_void};
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::mem::{size_of, zeroed};
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::AsRawHandle;
    use std::os::windows::process::CommandExt;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Stdio};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    use codebuddy_bridge::config::{CodeBuddyConfig, Config};
    use codebuddy_bridge::unix_now;
    use codebuddy_bridge::update::{
        ReleaseInfo, current_version, download_installer, fetch_latest_release, is_newer,
        unique_installer_path,
    };
    use codebuddy_bridge::upstream::process::resolve_codebuddy_command;
    use windows_sys::Win32::Foundation::{
        CloseHandle, ERROR_ALREADY_EXISTS, GetLastError, GlobalFree, HANDLE, HWND, LPARAM, LRESULT,
        POINT, WPARAM,
    };
    use windows_sys::Win32::System::DataExchange::{
        CloseClipboard, EmptyClipboard, OpenClipboard, SetClipboardData,
    };
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        JOBOBJECT_BASIC_PROCESS_ID_LIST, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JobObjectBasicProcessIdList, JobObjectExtendedLimitInformation, QueryInformationJobObject,
        SetInformationJobObject, TerminateJobObject,
    };
    use windows_sys::Win32::System::LibraryLoader::GetModuleHandleW;
    use windows_sys::Win32::System::Memory::{
        GMEM_MOVEABLE, GlobalAlloc, GlobalLock, GlobalUnlock,
    };
    use windows_sys::Win32::System::Threading::{CREATE_NO_WINDOW, CreateMutexW};
    use windows_sys::Win32::UI::Shell::{
        NIF_ICON, NIF_INFO, NIF_MESSAGE, NIF_TIP, NIIF_INFO, NIM_ADD, NIM_DELETE, NIM_MODIFY,
        NIN_BALLOONUSERCLICK, NOTIFYICONDATAW, Shell_NotifyIconW, ShellExecuteW,
    };
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        AppendMenuW, CreatePopupMenu, CreateWindowExW, DefWindowProcW, DestroyIcon, DestroyMenu,
        DestroyWindow, DispatchMessageW, GetCursorPos, GetMessageW, GetSystemMetrics, HICON, HMENU,
        IDI_APPLICATION, IDNO, IDYES, IMAGE_ICON, KillTimer, LR_LOADFROMFILE, LoadIconW,
        LoadImageW, MB_ICONERROR, MB_ICONINFORMATION, MB_OK, MB_SETFOREGROUND, MB_YESNOCANCEL,
        MF_CHECKED, MF_DISABLED, MF_GRAYED, MF_SEPARATOR, MF_STRING, MSG, MessageBoxW,
        PostMessageW, PostQuitMessage, RegisterClassExW, RegisterWindowMessageW, SM_CXSMICON,
        SM_CYSMICON, SW_SHOWNORMAL, SetForegroundWindow, SetTimer, TPM_NONOTIFY, TPM_RETURNCMD,
        TPM_RIGHTBUTTON, TrackPopupMenuEx, TranslateMessage, WM_APP, WM_CLOSE, WM_CONTEXTMENU,
        WM_DESTROY, WM_LBUTTONDBLCLK, WM_NULL, WM_RBUTTONUP, WM_TIMER, WNDCLASSEXW,
    };
    use winreg::RegKey;
    use winreg::enums::HKEY_CURRENT_USER;

    const DEFAULT_CONFIG: &str = include_str!("../../config.example.toml");
    const RUN_KEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";
    const RUN_VALUE: &str = "CodeBuddyBridge";
    const MUTEX_NAME: &str = r"Local\CodeBuddyBridgeTray";
    const WINDOW_CLASS: &str = "CodeBuddyBridgeTrayWindow";

    const WM_TRAY_CALLBACK: u32 = WM_APP + 1;
    const WM_BRIDGE_EXIT: u32 = WM_APP + 2;
    const WM_UPDATE_CHECKED: u32 = WM_APP + 3;
    const WM_UPDATE_DOWNLOADED: u32 = WM_APP + 4;
    const TRAY_ICON_ID: u32 = 1;
    const TIMER_RESTART: usize = 1;
    const TIMER_UPDATE_CHECK: usize = 2;
    const CF_UNICODETEXT: u32 = 13;
    const MAX_AUTO_RESTARTS: u32 = 3;
    const RESTART_DELAY_MS: u32 = 2500;
    /// A run must last this long before the crash counter resets, so a loop
    /// that dies every minute still exhausts `MAX_AUTO_RESTARTS`.
    const STABLE_RUN_SECS: u64 = 600;
    const INITIAL_UPDATE_CHECK_MS: u32 = 15_000;
    const PERIODIC_UPDATE_CHECK_MS: u32 = 24 * 3600 * 1000;
    const UPDATE_CHECK_INTERVAL_SECS: i64 = 24 * 3600;
    const UPDATE_SETTINGS_KEY: &str = r"Software\CodeBuddyBridge";
    const UPDATE_LAST_CHECK_VALUE: &str = "LastUpdateCheck";

    const CMD_COPY_URL: u32 = 1001;
    const CMD_STATUS: u32 = 1002;
    const CMD_OPEN_CONFIG: u32 = 1003;
    const CMD_OPEN_LOG: u32 = 1004;
    const CMD_RESTART: u32 = 1005;
    const CMD_TOGGLE_AUTOSTART: u32 = 1006;
    const CMD_EXIT: u32 = 1007;
    const CMD_CHECK_UPDATE: u32 = 1008;

    static TASKBAR_CREATED_MSG: AtomicU32 = AtomicU32::new(0);

    #[derive(Debug, Clone)]
    enum RunStatus {
        Stopped,
        Running,
        Failed(String),
    }

    struct ConfigInfo {
        api_url: String,
        config_error: Option<String>,
        cli_status: String,
        listen: Option<std::net::SocketAddr>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum UpdateActivity {
        Idle,
        Checking,
        Downloading,
    }

    struct CheckFinished {
        manual: bool,
        result: Result<ReleaseInfo, String>,
    }

    struct TrayState {
        hwnd: HWND,
        hicon: HICON,
        owns_icon: bool,
        install_dir: PathBuf,
        data_dir: PathBuf,
        config_path: PathBuf,
        bridge_exe: PathBuf,
        bridge_log: PathBuf,
        info: ConfigInfo,
        status: RunStatus,
        job: Option<HANDLE>,
        bridge_pid: Option<u32>,
        started_at: Option<Instant>,
        generation: u64,
        auto_restarts: u32,
        shutting_down: bool,
        update_activity: UpdateActivity,
        available_update: Option<ReleaseInfo>,
    }

    thread_local! {
        static STATE: RefCell<Option<TrayState>> = const { RefCell::new(None) };
    }

    fn with_state<R>(f: impl FnOnce(&mut TrayState) -> R) -> Option<R> {
        STATE.with(|cell| cell.borrow_mut().as_mut().map(f))
    }

    fn wide(s: &str) -> Vec<u16> {
        s.encode_utf16().chain(std::iter::once(0)).collect()
    }

    fn wide_os(s: &OsStr) -> Vec<u16> {
        s.encode_wide().chain(std::iter::once(0)).collect()
    }

    fn exe_dir() -> PathBuf {
        std::env::current_exe()
            .ok()
            .and_then(|p| p.parent().map(Path::to_path_buf))
            .unwrap_or_else(|| PathBuf::from("."))
    }

    fn default_data_dir() -> PathBuf {
        if let Some(local) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(local).join("codebuddy-bridge");
        }
        if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")) {
            return PathBuf::from(home).join(".local/share/codebuddy-bridge");
        }
        PathBuf::from(".codebuddy-bridge")
    }

    fn resolve_config_path(data_dir: &Path) -> PathBuf {
        if let Some(value) = std::env::var_os("CODEBUDDY_BRIDGE_CONFIG") {
            if !value.is_empty() {
                return PathBuf::from(value);
            }
        }
        data_dir.join("codebuddy-bridge.toml")
    }

    fn append_log(data_dir: &Path, file: &str, message: &str) {
        let dir = data_dir.join("logs");
        if fs::create_dir_all(&dir).is_err() {
            return;
        }
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(file))
        {
            let _ = writeln!(f, "[{}] {message}", unix_now());
        }
    }

    fn ensure_config_file(config_path: &Path, data_dir: &Path) {
        if config_path.exists() {
            return;
        }
        if let Some(parent) = config_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Err(err) = fs::write(config_path, DEFAULT_CONFIG) {
            append_log(
                data_dir,
                "tray.log",
                &format!(
                    "failed to write default config {}: {err}",
                    config_path.display()
                ),
            );
        }
    }

    fn migrate_legacy_config(config_path: &Path, data_dir: &Path) {
        let Ok(text) = fs::read_to_string(config_path) else {
            return;
        };
        let Ok(mut doc) = text.parse::<toml_edit::DocumentMut>() else {
            return;
        };
        let mut changes = Vec::new();
        if let Some(codebuddy) = doc
            .get_mut("codebuddy")
            .and_then(|item| item.as_table_mut())
        {
            for key in ["default_model", "models", "live_models"] {
                if codebuddy.remove(key).is_some() {
                    changes.push(key.to_string());
                }
            }
            if codebuddy
                .get("max_upstreams")
                .and_then(|item| item.as_integer())
                == Some(4)
            {
                codebuddy["max_upstreams"] = toml_edit::value(16);
                changes.push("max_upstreams: 4 -> 16".to_string());
            }
        }
        if changes.is_empty() {
            return;
        }
        // Write through a temp file so a crash or an interrupted write can
        // never leave the user with a truncated configuration.
        let tmp_path = config_path.with_extension("toml.migrating");
        let written =
            fs::write(&tmp_path, doc.to_string()).and_then(|()| fs::rename(&tmp_path, config_path));
        if written.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        match written {
            Ok(()) => append_log(
                data_dir,
                "tray.log",
                &format!(
                    "migrated config {}: {}",
                    config_path.display(),
                    changes.join(", ")
                ),
            ),
            Err(err) => append_log(
                data_dir,
                "tray.log",
                &format!("failed to migrate config {}: {err}", config_path.display()),
            ),
        }
    }

    fn cli_status(cfg: &CodeBuddyConfig) -> String {
        if !cfg.managed {
            return "外部 serve 模式（不由本程序托管）".to_string();
        }
        match resolve_codebuddy_command(&cfg.bin) {
            Ok(resolved) => {
                if resolved.program.eq_ignore_ascii_case("cmd.exe") {
                    format!("已找到（{}）", cfg.bin)
                } else {
                    format!("已找到（{}）", resolved.program)
                }
            }
            Err(_) => format!(
                "未找到 `{}`，请先安装并登录 CodeBuddy CLI（或修改配置 codebuddy.bin）",
                cfg.bin
            ),
        }
    }

    fn load_config_info(config_path: &Path) -> ConfigInfo {
        match Config::load(Some(config_path)) {
            Ok(cfg) => ConfigInfo {
                api_url: format!("http://{}/v1", cfg.server.listen),
                config_error: None,
                cli_status: cli_status(&cfg.codebuddy),
                listen: Some(cfg.server.listen),
            },
            Err(err) => ConfigInfo {
                api_url: "http://127.0.0.1:8321/v1".to_string(),
                config_error: Some(format!("{err:#}")),
                cli_status: "未知（配置读取失败）".to_string(),
                listen: None,
            },
        }
    }

    /// Wait until the previous bridge released the listen port; binding while
    /// it is still shutting down would make the new process exit immediately.
    fn wait_port_free(addr: std::net::SocketAddr, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            if std::net::TcpListener::bind(addr).is_ok() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(150));
        }
    }

    fn autostart_enabled() -> bool {
        let Ok(exe) = std::env::current_exe() else {
            return false;
        };
        let expected = format!("\"{}\" --autostart", exe.display());
        RegKey::predef(HKEY_CURRENT_USER)
            .open_subkey(RUN_KEY)
            .ok()
            .and_then(|key| key.get_value::<String, _>(RUN_VALUE).ok())
            .is_some_and(|value| value.trim().eq_ignore_ascii_case(expected.trim()))
    }

    fn set_autostart(exe: &Path) -> std::io::Result<()> {
        let (key, _) = RegKey::predef(HKEY_CURRENT_USER).create_subkey(RUN_KEY)?;
        let value = format!("\"{}\" --autostart", exe.display());
        key.set_value(RUN_VALUE, &value)
    }

    fn clear_autostart() -> std::io::Result<()> {
        let key = RegKey::predef(HKEY_CURRENT_USER).open_subkey(RUN_KEY)?;
        match key.delete_value(RUN_VALUE) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(err),
        }
    }

    fn headline(state: &TrayState) -> &'static str {
        if state.info.config_error.is_some() {
            return "CodeBuddy Bridge · 配置错误";
        }
        match state.status {
            RunStatus::Running => "CodeBuddy Bridge · 运行中",
            RunStatus::Stopped => "CodeBuddy Bridge · 已停止",
            RunStatus::Failed(_) => "CodeBuddy Bridge · 启动失败",
        }
    }

    fn tooltip_text(state: &TrayState) -> String {
        if state.info.config_error.is_some() {
            return "CodeBuddy Bridge · 配置错误\n请检查配置文件".to_string();
        }
        let mut tip = format!("{}\n{}", headline(state), state.info.api_url);
        if let Some(update) = &state.available_update {
            tip.push_str(&format!("\n发现新版本 v{}", update.version));
        }
        tip
    }

    fn notify_data(hwnd: HWND, flags: u32, icon: HICON, tip: &str) -> NOTIFYICONDATAW {
        let mut data: NOTIFYICONDATAW = unsafe { zeroed() };
        data.cbSize = size_of::<NOTIFYICONDATAW>() as u32;
        data.hWnd = hwnd;
        data.uID = TRAY_ICON_ID;
        data.uFlags = flags;
        data.uCallbackMessage = WM_TRAY_CALLBACK;
        data.hIcon = icon;
        let chars: Vec<u16> = tip.encode_utf16().take(127).collect();
        for (slot, ch) in data.szTip.iter_mut().zip(chars) {
            *slot = ch;
        }
        data
    }

    fn tray_add(state: &TrayState) {
        let data = notify_data(
            state.hwnd,
            NIF_MESSAGE | NIF_ICON | NIF_TIP,
            state.hicon,
            &tooltip_text(state),
        );
        unsafe {
            Shell_NotifyIconW(NIM_ADD, &data);
        }
    }

    fn tray_refresh_tip(state: &TrayState) {
        let data = notify_data(state.hwnd, NIF_TIP, state.hicon, &tooltip_text(state));
        unsafe {
            Shell_NotifyIconW(NIM_MODIFY, &data);
        }
    }

    fn tray_remove(state: &TrayState) {
        let mut data: NOTIFYICONDATAW = unsafe { zeroed() };
        data.cbSize = size_of::<NOTIFYICONDATAW>() as u32;
        data.hWnd = state.hwnd;
        data.uID = TRAY_ICON_ID;
        unsafe {
            Shell_NotifyIconW(NIM_DELETE, &data);
        }
    }

    fn load_tray_icon(install_dir: &Path) -> (HICON, bool) {
        let ico_path = install_dir.join("codebuddy-bridge.ico");
        if ico_path.is_file() {
            let path_wide = wide_os(ico_path.as_os_str());
            let cx = unsafe { GetSystemMetrics(SM_CXSMICON) };
            let cy = unsafe { GetSystemMetrics(SM_CYSMICON) };
            let handle = unsafe {
                LoadImageW(
                    std::ptr::null_mut(),
                    path_wide.as_ptr(),
                    IMAGE_ICON,
                    cx,
                    cy,
                    LR_LOADFROMFILE,
                )
            };
            if !handle.is_null() {
                return (handle as HICON, true);
            }
        }
        let fallback = unsafe { LoadIconW(std::ptr::null_mut(), IDI_APPLICATION) };
        (fallback, false)
    }

    /// Number of processes still alive inside a job object.
    fn job_process_count(job: HANDLE) -> Option<u32> {
        let mut buf =
            vec![0u8; size_of::<JOBOBJECT_BASIC_PROCESS_ID_LIST>() + 256 * size_of::<usize>()];
        let mut returned: u32 = 0;
        let ok = unsafe {
            QueryInformationJobObject(
                job,
                JobObjectBasicProcessIdList,
                buf.as_mut_ptr().cast::<c_void>(),
                buf.len() as u32,
                &mut returned,
            )
        };
        if ok == 0 {
            return None;
        }
        let list = buf.as_ptr().cast::<JOBOBJECT_BASIC_PROCESS_ID_LIST>();
        Some(unsafe { (*list).NumberOfAssignedProcesses })
    }

    /// Block until the job is empty so a replacement process never races the
    /// old one for the listen port or for files the installer wants to replace.
    fn wait_job_empty(job: HANDLE, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            match job_process_count(job) {
                Some(0) => return true,
                None => return false,
                Some(_) => {}
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    fn stop_bridge(state: &mut TrayState) {
        if let Some(job) = state.job.take() {
            unsafe {
                TerminateJobObject(job, 0);
                if !wait_job_empty(job, Duration::from_secs(10)) {
                    append_log(
                        &state.data_dir,
                        "tray.log",
                        "job still had live processes 10s after termination",
                    );
                }
                CloseHandle(job);
            }
        }
        state.bridge_pid = None;
        state.started_at = None;
    }

    fn start_bridge(state: &mut TrayState, reset_failures: bool) -> Result<(), String> {
        stop_bridge(state);
        unsafe {
            KillTimer(state.hwnd, TIMER_RESTART);
        }
        if reset_failures {
            state.auto_restarts = 0;
        }
        state.generation = state.generation.wrapping_add(1);
        let generation = state.generation;
        state.info = load_config_info(&state.config_path);
        if let Some(err) = &state.info.config_error {
            state.status = RunStatus::Stopped;
            tray_refresh_tip(state);
            return Err(format!("配置错误：{err}"));
        }

        let log_path = state.bridge_log.clone();
        if let Some(parent) = log_path.parent() {
            let _ = fs::create_dir_all(parent);
        }
        if let Ok(meta) = fs::metadata(&log_path) {
            if meta.len() > 8 * 1024 * 1024 {
                let old = log_path.with_extension("log.old");
                let _ = fs::remove_file(&old);
                let _ = fs::rename(&log_path, &old);
            }
        }
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)
            .map_err(|e| format!("打开日志失败 {}: {e}", log_path.display()))?;
        let err_log = log
            .try_clone()
            .map_err(|e| format!("复制日志句柄失败: {e}"))?;

        if let Some(addr) = state.info.listen
            && !wait_port_free(addr, Duration::from_secs(10))
        {
            let message = format!("端口 {addr} 仍被占用，等待 10 秒后仍未释放，已取消启动");
            state.status = RunStatus::Failed(message.clone());
            tray_refresh_tip(state);
            append_log(&state.data_dir, "tray.log", &message);
            return Err(message);
        }

        let mut cmd = Command::new(&state.bridge_exe);
        cmd.arg("--config")
            .arg(&state.config_path)
            .current_dir(&state.install_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err_log))
            .creation_flags(CREATE_NO_WINDOW);
        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(err) => {
                let message = format!("启动 {} 失败: {err}", state.bridge_exe.display());
                state.status = RunStatus::Failed(message.clone());
                tray_refresh_tip(state);
                append_log(&state.data_dir, "tray.log", &message);
                return Err(message);
            }
        };
        let pid = child.id();
        let process_handle = child.as_raw_handle() as HANDLE;

        let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        let mut job_ready = false;
        if !job.is_null() {
            let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            let configured = unsafe {
                SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    (&raw const limits).cast::<c_void>(),
                    size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                )
            } != 0;
            let assigned =
                configured && unsafe { AssignProcessToJobObject(job, process_handle) } != 0;
            job_ready = assigned;
            if !assigned {
                append_log(
                    &state.data_dir,
                    "tray.log",
                    &format!(
                        "job object unusable for pid={pid} (configured={configured}); refusing to leave an unkillable bridge behind"
                    ),
                );
            }
        } else {
            append_log(&state.data_dir, "tray.log", "CreateJobObjectW failed");
        }

        if !job_ready {
            if !job.is_null() {
                unsafe { CloseHandle(job) };
            }
            // Without a job object the tray has no way to stop this process
            // later, so never hand it over to the wait thread.
            let _ = child.kill();
            let _ = child.wait();
            let message = format!(
                "无法把服务进程（PID {pid}）放入作业对象，已终止启动；请检查是否有安全软件或受限的作业策略阻止进程管理"
            );
            state.status = RunStatus::Failed(message.clone());
            tray_refresh_tip(state);
            append_log(&state.data_dir, "tray.log", &message);
            return Err(message);
        }

        state.job = Some(job);
        state.bridge_pid = Some(pid);
        state.started_at = Some(Instant::now());
        state.status = RunStatus::Running;
        tray_refresh_tip(state);
        append_log(
            &state.data_dir,
            "tray.log",
            &format!(
                "started bridge pid={pid} config={}",
                state.config_path.display()
            ),
        );

        let hwnd = state.hwnd as usize;
        thread::spawn(move || {
            let code = child
                .wait()
                .ok()
                .and_then(|status| status.code())
                .unwrap_or(-1);
            unsafe {
                PostMessageW(
                    hwnd as HWND,
                    WM_BRIDGE_EXIT,
                    generation as WPARAM,
                    code as isize as LPARAM,
                );
            }
        });
        Ok(())
    }

    fn status_dialog_text(state: &TrayState) -> String {
        let status = if let Some(err) = &state.info.config_error {
            format!("配置错误：{err}")
        } else {
            match &state.status {
                RunStatus::Running => match state.bridge_pid {
                    Some(pid) => format!("运行中（PID {pid}）"),
                    None => "运行中".to_string(),
                },
                RunStatus::Stopped => "已停止".to_string(),
                RunStatus::Failed(err) => format!("启动失败：{err}"),
            }
        };
        let autostart = if autostart_enabled() {
            "已开启（HKCU Run）"
        } else {
            "未开启"
        };
        format!(
            "服务状态：{status}\nOpenAI Base URL：{}\n配置文件：{}\n日志文件：{}\nCodeBuddy CLI：{}\n开机自启动：{autostart}",
            state.info.api_url,
            state.config_path.display(),
            state.bridge_log.display(),
            state.info.cli_status,
        )
    }

    fn show_status_dialog(hwnd: HWND) {
        let text = with_state(|state| status_dialog_text(state))
            .unwrap_or_else(|| "程序尚未初始化".to_string());
        let text = wide(&text);
        let caption = wide("CodeBuddy Bridge 状态");
        unsafe {
            MessageBoxW(
                hwnd,
                text.as_ptr(),
                caption.as_ptr(),
                MB_OK | MB_ICONINFORMATION | MB_SETFOREGROUND,
            );
        }
    }

    fn show_error(hwnd: HWND, message: &str) {
        let text = wide(message);
        let caption = wide("CodeBuddy Bridge");
        unsafe {
            MessageBoxW(
                hwnd,
                text.as_ptr(),
                caption.as_ptr(),
                MB_OK | MB_ICONERROR | MB_SETFOREGROUND,
            );
        }
    }

    fn show_info(hwnd: HWND, message: &str) {
        let text = wide(message);
        let caption = wide("CodeBuddy Bridge 更新");
        unsafe {
            MessageBoxW(
                hwnd,
                text.as_ptr(),
                caption.as_ptr(),
                MB_OK | MB_ICONINFORMATION | MB_SETFOREGROUND,
            );
        }
    }

    fn tray_balloon(state: &TrayState, title: &str, text: &str) {
        let mut data = notify_data(state.hwnd, NIF_INFO, state.hicon, "");
        let mut info_buf = [0u16; 256];
        for (slot, ch) in info_buf.iter_mut().zip(text.encode_utf16().take(255)) {
            *slot = ch;
        }
        data.szInfo = info_buf;
        let mut title_buf = [0u16; 64];
        for (slot, ch) in title_buf.iter_mut().zip(title.encode_utf16().take(63)) {
            *slot = ch;
        }
        data.szInfoTitle = title_buf;
        data.dwInfoFlags = NIIF_INFO;
        unsafe {
            Shell_NotifyIconW(NIM_MODIFY, &data);
        }
    }

    fn open_url(url: &str) {
        let op = wide("open");
        let target = wide(url);
        unsafe {
            ShellExecuteW(
                std::ptr::null_mut(),
                op.as_ptr(),
                target.as_ptr(),
                std::ptr::null(),
                std::ptr::null(),
                SW_SHOWNORMAL,
            );
        }
    }

    fn run_async<F, T>(future: F) -> Result<T, String>
    where
        F: std::future::Future<Output = T>,
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| format!("failed to build tokio runtime for update task: {err}"))?;
        Ok(rt.block_on(future))
    }

    fn last_auto_check_secs() -> i64 {
        RegKey::predef(HKEY_CURRENT_USER)
            .open_subkey(UPDATE_SETTINGS_KEY)
            .ok()
            .and_then(|key| key.get_value::<String, _>(UPDATE_LAST_CHECK_VALUE).ok())
            .and_then(|s| s.trim().parse::<i64>().ok())
            .unwrap_or(0)
    }

    fn record_auto_check() {
        if let Ok((key, _)) = RegKey::predef(HKEY_CURRENT_USER).create_subkey(UPDATE_SETTINGS_KEY) {
            let _ = key.set_value(UPDATE_LAST_CHECK_VALUE, &unix_now().to_string());
        }
    }

    fn post_box<T>(hwnd: HWND, msg: u32, value: Box<T>) {
        let ptr = Box::into_raw(value);
        let posted = unsafe { PostMessageW(hwnd, msg, 0, ptr as isize) } != 0;
        if !posted {
            unsafe { drop(Box::from_raw(ptr)) };
        }
    }

    fn spawn_update_check(hwnd: HWND, manual: bool) {
        let hwnd_addr = hwnd as usize;
        thread::spawn(move || {
            let result = match run_async(async {
                fetch_latest_release(Duration::from_secs(20))
                    .await
                    .map_err(|err| format!("{err:#}"))
            }) {
                Ok(inner) => inner,
                Err(err) => Err(err),
            };
            post_box(
                hwnd_addr as HWND,
                WM_UPDATE_CHECKED,
                Box::new(CheckFinished { manual, result }),
            );
        });
    }

    fn maybe_auto_check(hwnd: HWND) {
        if unix_now() - last_auto_check_secs() < UPDATE_CHECK_INTERVAL_SECS {
            return;
        }
        let started = with_state(|state| {
            if state.shutting_down || state.update_activity != UpdateActivity::Idle {
                false
            } else {
                state.update_activity = UpdateActivity::Checking;
                true
            }
        })
        .unwrap_or(false);
        if started {
            record_auto_check();
            append_log(
                &default_data_dir(),
                "tray.log",
                "starting scheduled update check",
            );
            spawn_update_check(hwnd, false);
        }
    }

    fn prompt_update(hwnd: HWND, info: &ReleaseInfo) {
        let notes_raw = if info.notes.trim().is_empty() {
            "（详情见 GitHub 发布页面）".to_string()
        } else {
            info.notes.trim().to_string()
        };
        let notes: String = notes_raw.chars().take(1200).collect();
        let ellipsis = if notes_raw.chars().count() > 1200 {
            "..."
        } else {
            ""
        };

        if info.asset_url.is_none() {
            let text = wide(&format!(
                "发现新版本 v{}（当前版本 v{}）\n\n更新说明：\n{}{}\n\n发布页未附带安装包资产，点击「是」打开浏览器到 GitHub 发布页查看（或点击「取消」关闭）。",
                info.version,
                current_version(),
                notes,
                ellipsis
            ));
            let caption = wide("CodeBuddy Bridge 发现新版本");
            let ret = unsafe {
                MessageBoxW(
                    hwnd,
                    text.as_ptr(),
                    caption.as_ptr(),
                    MB_YESNOCANCEL | MB_ICONINFORMATION | MB_SETFOREGROUND,
                )
            };
            if ret == IDYES {
                open_url(&info.html_url);
            }
            return;
        }

        let text = wide(&format!(
            "发现新版本 v{}（当前版本 v{}）\n\n更新说明：\n{}{}\n\n点击「是」立即下载安装包并启动安装程序（安装期间服务会重启）；\n点击「否」用浏览器打开发布页手动下载；\n点击「取消」稍后再更新。",
            info.version,
            current_version(),
            notes,
            ellipsis
        ));
        let caption = wide("CodeBuddy Bridge 发现新版本");
        let choice = unsafe {
            MessageBoxW(
                hwnd,
                text.as_ptr(),
                caption.as_ptr(),
                MB_YESNOCANCEL | MB_ICONINFORMATION | MB_SETFOREGROUND,
            )
        };
        if choice == IDYES {
            begin_download(hwnd, info);
        } else if choice == IDNO {
            open_url(&info.html_url);
        }
    }

    fn begin_download(hwnd: HWND, info: &ReleaseInfo) {
        let Some(url) = info.asset_url.clone() else {
            open_url(&info.html_url);
            return;
        };
        // Both the menu path and the balloon-click path land here, so the guard
        // has to live here: two concurrent downloads would write the same
        // installer file and one of them would launch a truncated binary.
        let claimed = with_state(|state| {
            if state.shutting_down || state.update_activity != UpdateActivity::Idle {
                return false;
            }
            state.update_activity = UpdateActivity::Downloading;
            true
        })
        .unwrap_or(false);
        if !claimed {
            return;
        }
        let data_dir = default_data_dir();
        let dest = unique_installer_path(&data_dir.join("updates"), &info.version);
        with_state(|state| {
            tray_balloon(
                state,
                "正在下载更新",
                &format!(
                    "正在后台下载 v{} 安装包，下载完成后将自动启动安装程序。",
                    info.version
                ),
            );
        });
        append_log(
            &data_dir,
            "tray.log",
            &format!("downloading update v{} from {url}", info.version),
        );
        let hwnd_addr = hwnd as usize;
        thread::spawn(move || {
            let result = match run_async(download_installer(&url, &dest)) {
                Ok(Ok(())) => Ok(dest),
                Ok(Err(err)) => Err(format!("{err:#}")),
                Err(err) => Err(err),
            };
            post_box(hwnd_addr as HWND, WM_UPDATE_DOWNLOADED, Box::new(result));
        });
    }

    fn handle_update_checked(hwnd: HWND, finished: CheckFinished) {
        with_state(|state| state.update_activity = UpdateActivity::Idle);
        match finished.result {
            Ok(info) if is_newer(&info.tag, current_version()) => {
                append_log(
                    &default_data_dir(),
                    "tray.log",
                    &format!("update available: {}", info.tag),
                );
                with_state(|state| {
                    state.available_update = Some(info.clone());
                    tray_refresh_tip(state);
                });
                if finished.manual {
                    prompt_update(hwnd, &info);
                } else {
                    with_state(|state| {
                        tray_balloon(
                            state,
                            "发现 CodeBuddy Bridge 新版本",
                            &format!(
                                "新版本 v{} 已发布（当前 v{}），点击此气泡或右键托盘菜单进行更新。",
                                info.version,
                                current_version()
                            ),
                        );
                    });
                }
            }
            Ok(info) => {
                with_state(|state| {
                    state.available_update = None;
                    tray_refresh_tip(state);
                });
                if finished.manual {
                    show_info(
                        hwnd,
                        &format!(
                            "当前已是最新版本。\n\n当前版本：v{}\nGitHub 最新发布：{}",
                            current_version(),
                            info.tag
                        ),
                    );
                }
            }
            Err(err) => {
                append_log(
                    &default_data_dir(),
                    "tray.log",
                    &format!("update check failed: {err}"),
                );
                if finished.manual {
                    show_error(
                        hwnd,
                        &format!(
                            "检查更新失败：{err}\n\n请确认网络可以访问 github.com（必要时开启系统代理）。"
                        ),
                    );
                }
            }
        }
    }

    fn handle_update_downloaded(hwnd: HWND, result: Result<PathBuf, String>) {
        with_state(|state| state.update_activity = UpdateActivity::Idle);
        let path = match result {
            Ok(path) => path,
            Err(err) => {
                append_log(
                    &default_data_dir(),
                    "tray.log",
                    &format!("update download failed: {err}"),
                );
                show_error(hwnd, &format!("下载安装包失败：{err}"));
                return;
            }
        };
        append_log(
            &default_data_dir(),
            "tray.log",
            &format!("launching installer {}", path.display()),
        );
        // The installer replaces the running executables, so the bridge and its
        // serve children have to be gone before it starts.
        with_state(stop_bridge);
        match Command::new(&path).spawn() {
            Ok(_) => request_exit(hwnd),
            Err(err) => {
                with_state(|state| {
                    let _ = start_bridge(state, true);
                });
                show_error(
                    hwnd,
                    &format!(
                        "安装包已下载到 {}，但启动失败：{err}\n请手动双击运行该文件完成更新。",
                        path.display()
                    ),
                )
            }
        }
    }

    fn handle_check_update_command(hwnd: HWND) {
        enum NextAction {
            ShowMessage(&'static str),
            Prompt(ReleaseInfo),
            StartCheck,
        }
        let next = with_state(|state| {
            if state.update_activity == UpdateActivity::Downloading {
                NextAction::ShowMessage("安装包正在后台下载中，请稍候。")
            } else if state.update_activity == UpdateActivity::Checking {
                NextAction::ShowMessage("正在检查更新，请稍候。")
            } else if let Some(info) = state.available_update.clone() {
                NextAction::Prompt(info)
            } else {
                state.update_activity = UpdateActivity::Checking;
                NextAction::StartCheck
            }
        });
        match next {
            Some(NextAction::ShowMessage(msg)) => show_info(hwnd, msg),
            Some(NextAction::Prompt(info)) => prompt_update(hwnd, &info),
            Some(NextAction::StartCheck) => spawn_update_check(hwnd, true),
            None => {}
        }
    }

    fn open_with_notepad(path: &Path) {
        let op = wide("open");
        let file = wide("notepad.exe");
        let params = wide(&format!("\"{}\"", path.display()));
        unsafe {
            ShellExecuteW(
                std::ptr::null_mut(),
                op.as_ptr(),
                file.as_ptr(),
                params.as_ptr(),
                std::ptr::null(),
                SW_SHOWNORMAL,
            );
        }
    }

    fn open_config_file() {
        let path = with_state(|s| {
            ensure_config_file(&s.config_path, &s.data_dir);
            s.config_path.clone()
        });
        if let Some(path) = path {
            open_with_notepad(&path);
        }
    }

    fn open_log_file() {
        let path = with_state(|s| {
            let _ = fs::create_dir_all(s.bridge_log.parent().unwrap_or(Path::new(".")));
            let _ = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&s.bridge_log);
            s.bridge_log.clone()
        });
        if let Some(path) = path {
            open_with_notepad(&path);
        }
    }

    fn copy_to_clipboard(hwnd: HWND, text: &str) -> bool {
        let wide_text: Vec<u16> = text.encode_utf16().chain(std::iter::once(0)).collect();
        let bytes = wide_text.len() * size_of::<u16>();
        unsafe {
            if OpenClipboard(hwnd) == 0 {
                return false;
            }
            if EmptyClipboard() == 0 {
                CloseClipboard();
                return false;
            }
            let handle = GlobalAlloc(GMEM_MOVEABLE, bytes);
            if handle.is_null() {
                CloseClipboard();
                return false;
            }
            let ptr = GlobalLock(handle) as *mut u16;
            if ptr.is_null() {
                GlobalFree(handle);
                CloseClipboard();
                return false;
            }
            std::ptr::copy_nonoverlapping(wide_text.as_ptr(), ptr, wide_text.len());
            GlobalUnlock(handle);
            if SetClipboardData(CF_UNICODETEXT, handle).is_null() {
                GlobalFree(handle);
            }
            CloseClipboard();
        }
        true
    }

    fn handle_command(hwnd: HWND, command: u32) {
        match command {
            CMD_COPY_URL => {
                if let Some(url) = with_state(|s| {
                    if s.info.config_error.is_some() {
                        None
                    } else {
                        Some(s.info.api_url.clone())
                    }
                })
                .flatten()
                {
                    if !copy_to_clipboard(hwnd, &url) {
                        show_error(hwnd, "复制到剪贴板失败");
                    }
                }
            }
            CMD_STATUS => show_status_dialog(hwnd),
            CMD_OPEN_CONFIG => open_config_file(),
            CMD_OPEN_LOG => open_log_file(),
            CMD_RESTART => {
                if let Some(Err(err)) = with_state(|s| start_bridge(s, true)) {
                    show_error(hwnd, &err);
                }
            }
            CMD_TOGGLE_AUTOSTART => {
                let result = if autostart_enabled() {
                    clear_autostart()
                } else {
                    std::env::current_exe()
                        .map_err(std::io::Error::other)
                        .and_then(|exe| set_autostart(&exe))
                };
                if let Err(err) = result {
                    show_error(hwnd, &format!("设置开机自启动失败：{err}"));
                }
            }
            CMD_CHECK_UPDATE => handle_check_update_command(hwnd),
            CMD_EXIT => request_exit(hwnd),
            _ => {}
        }
    }

    unsafe fn menu_add(menu: HMENU, flags: u32, id: u32, text: &str) {
        let w = wide(text);
        unsafe {
            AppendMenuW(menu, flags, id as usize, w.as_ptr());
        }
    }

    fn show_menu(hwnd: HWND) {
        let Some((headline_text, url, cfg_ok, auto, update_label, update_busy)) = with_state(|s| {
            let update_label = match s.update_activity {
                UpdateActivity::Checking => "正在检查更新...".to_string(),
                UpdateActivity::Downloading => "正在下载更新...".to_string(),
                UpdateActivity::Idle => match &s.available_update {
                    Some(info) => format!("安装新版本 v{}...", info.version),
                    None => "检查更新...".to_string(),
                },
            };
            (
                headline(s).to_string(),
                s.info.api_url.clone(),
                s.info.config_error.is_none(),
                autostart_enabled(),
                update_label,
                s.update_activity != UpdateActivity::Idle,
            )
        }) else {
            return;
        };

        unsafe {
            let menu = CreatePopupMenu();
            if menu.is_null() {
                return;
            }
            menu_add(menu, MF_STRING | MF_DISABLED | MF_GRAYED, 0, &headline_text);
            if cfg_ok {
                menu_add(menu, MF_STRING | MF_DISABLED | MF_GRAYED, 0, &url);
            }
            menu_add(menu, MF_SEPARATOR, 0, "");
            let action_flags = if cfg_ok {
                MF_STRING
            } else {
                MF_STRING | MF_DISABLED | MF_GRAYED
            };
            menu_add(menu, action_flags, CMD_COPY_URL, "复制 API 地址");
            menu_add(menu, MF_STRING, CMD_STATUS, "查看状态...");
            menu_add(menu, MF_STRING, CMD_OPEN_CONFIG, "打开配置文件");
            menu_add(menu, MF_STRING, CMD_OPEN_LOG, "打开日志");
            menu_add(menu, MF_SEPARATOR, 0, "");
            menu_add(menu, MF_STRING, CMD_RESTART, "重启服务");
            let auto_flags = if auto {
                MF_STRING | MF_CHECKED
            } else {
                MF_STRING
            };
            menu_add(menu, auto_flags, CMD_TOGGLE_AUTOSTART, "开机自启动");
            let update_flags = if update_busy {
                MF_STRING | MF_DISABLED | MF_GRAYED
            } else {
                MF_STRING
            };
            menu_add(menu, update_flags, CMD_CHECK_UPDATE, &update_label);
            menu_add(menu, MF_SEPARATOR, 0, "");
            menu_add(menu, MF_STRING, CMD_EXIT, "退出");

            let mut point = POINT { x: 0, y: 0 };
            GetCursorPos(&mut point);
            SetForegroundWindow(hwnd);
            let selected = TrackPopupMenuEx(
                menu,
                TPM_RETURNCMD | TPM_NONOTIFY | TPM_RIGHTBUTTON,
                point.x,
                point.y,
                hwnd,
                std::ptr::null(),
            );
            DestroyMenu(menu);
            PostMessageW(hwnd, WM_NULL, 0, 0);
            if selected != 0 {
                handle_command(hwnd, selected as u32);
            }
        }
    }

    fn request_exit(hwnd: HWND) {
        with_state(|state| {
            if state.shutting_down {
                return;
            }
            state.shutting_down = true;
            unsafe {
                KillTimer(hwnd, TIMER_RESTART);
                KillTimer(hwnd, TIMER_UPDATE_CHECK);
            }
            stop_bridge(state);
            tray_remove(state);
            let owns_icon = state.owns_icon;
            let hicon = state.hicon;
            append_log(&state.data_dir, "tray.log", "tray exiting");
            unsafe {
                if owns_icon && !hicon.is_null() {
                    DestroyIcon(hicon);
                }
                DestroyWindow(hwnd);
            }
        });
    }

    fn handle_bridge_exit(hwnd: HWND, generation: WPARAM, exit_code: LPARAM) {
        with_state(|state| {
            if state.shutting_down || generation as u64 != state.generation {
                return;
            }
            if let Some(job) = state.job.take() {
                unsafe {
                    // The bridge is gone but its `codebuddy --serve` children may
                    // still be alive inside the job.
                    TerminateJobObject(job, 0);
                    wait_job_empty(job, Duration::from_secs(5));
                    CloseHandle(job);
                }
            }
            let ran_for = state.started_at.map(|t| t.elapsed()).unwrap_or_default();
            let pid = state.bridge_pid.unwrap_or(0);
            state.bridge_pid = None;
            state.started_at = None;
            append_log(
                &state.data_dir,
                "tray.log",
                &format!(
                    "bridge exited pid={pid} code={exit_code} ran={}s",
                    ran_for.as_secs()
                ),
            );
            if ran_for >= Duration::from_secs(STABLE_RUN_SECS) {
                state.auto_restarts = 0;
            }
            state.auto_restarts += 1;
            if state.auto_restarts <= MAX_AUTO_RESTARTS {
                state.status = RunStatus::Stopped;
                tray_refresh_tip(state);
                unsafe {
                    SetTimer(hwnd, TIMER_RESTART, RESTART_DELAY_MS, None);
                }
            } else {
                state.status = RunStatus::Failed(format!(
                    "服务意外退出（退出码 {exit_code}），已停止自动重启，可右键托盘手动重启"
                ));
                tray_refresh_tip(state);
            }
        });
    }

    unsafe extern "system" fn wnd_proc(
        hwnd: HWND,
        msg: u32,
        wparam: WPARAM,
        lparam: LPARAM,
    ) -> LRESULT {
        let taskbar_msg = TASKBAR_CREATED_MSG.load(Ordering::Relaxed);
        if taskbar_msg != 0 && msg == taskbar_msg {
            with_state(|state| tray_add(state));
            return 0;
        }
        match msg {
            WM_TRAY_CALLBACK => {
                let event = lparam as u32;
                if event == WM_RBUTTONUP || event == WM_CONTEXTMENU {
                    show_menu(hwnd);
                } else if event == WM_LBUTTONDBLCLK {
                    show_status_dialog(hwnd);
                } else if event == NIN_BALLOONUSERCLICK {
                    let update = with_state(|s| s.available_update.clone()).flatten();
                    if let Some(info) = update {
                        prompt_update(hwnd, &info);
                    }
                }
                0
            }
            WM_BRIDGE_EXIT => {
                handle_bridge_exit(hwnd, wparam, lparam);
                0
            }
            WM_UPDATE_CHECKED => {
                if lparam != 0 {
                    let boxed = unsafe { Box::from_raw(lparam as *mut CheckFinished) };
                    handle_update_checked(hwnd, *boxed);
                }
                0
            }
            WM_UPDATE_DOWNLOADED => {
                if lparam != 0 {
                    let boxed = unsafe { Box::from_raw(lparam as *mut Result<PathBuf, String>) };
                    handle_update_downloaded(hwnd, *boxed);
                }
                0
            }
            WM_TIMER => {
                if wparam == TIMER_RESTART {
                    unsafe {
                        KillTimer(hwnd, TIMER_RESTART);
                    }
                    with_state(|state| {
                        if !state.shutting_down {
                            let _ = start_bridge(state, false);
                        }
                    });
                    0
                } else if wparam == TIMER_UPDATE_CHECK {
                    unsafe {
                        KillTimer(hwnd, TIMER_UPDATE_CHECK);
                        SetTimer(hwnd, TIMER_UPDATE_CHECK, PERIODIC_UPDATE_CHECK_MS, None);
                    }
                    maybe_auto_check(hwnd);
                    0
                } else {
                    unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) }
                }
            }
            WM_CLOSE => {
                request_exit(hwnd);
                0
            }
            WM_DESTROY => {
                unsafe {
                    PostQuitMessage(0);
                }
                0
            }
            _ => unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) },
        }
    }

    fn acquire_single_instance() -> bool {
        let name = wide(MUTEX_NAME);
        let handle = unsafe { CreateMutexW(std::ptr::null(), 0, name.as_ptr()) };
        if handle.is_null() {
            // Refuse to start rather than silently run a second tray that
            // fights the first one for the listen port.
            return false;
        }
        let err = unsafe { GetLastError() };
        err != ERROR_ALREADY_EXISTS
    }

    pub fn run() {
        let attrs: Vec<String> = std::env::args().skip(1).collect();
        let silent = attrs.iter().any(|a| a == "--autostart");
        if !acquire_single_instance() {
            if !silent {
                let text = wide("CodeBuddy Bridge 已在后台运行，请查看系统托盘图标。");
                let caption = wide("CodeBuddy Bridge");
                unsafe {
                    MessageBoxW(
                        std::ptr::null_mut(),
                        text.as_ptr(),
                        caption.as_ptr(),
                        MB_OK | MB_ICONINFORMATION | MB_SETFOREGROUND,
                    );
                }
            }
            return;
        }

        let install_dir = exe_dir();
        let data_dir = default_data_dir();
        let config_path = resolve_config_path(&data_dir);
        ensure_config_file(&config_path, &data_dir);
        migrate_legacy_config(&config_path, &data_dir);
        let bridge_exe = install_dir.join(if cfg!(windows) {
            "codebuddy-bridge.exe"
        } else {
            "codebuddy-bridge"
        });
        let bridge_log = data_dir.join("logs").join("bridge.log");

        let hinst = unsafe { GetModuleHandleW(std::ptr::null()) };
        let class_name = wide(WINDOW_CLASS);
        let (hicon, owns_icon) = load_tray_icon(&install_dir);
        let wc = WNDCLASSEXW {
            cbSize: size_of::<WNDCLASSEXW>() as u32,
            style: 0,
            lpfnWndProc: Some(wnd_proc),
            cbClsExtra: 0,
            cbWndExtra: 0,
            hInstance: hinst,
            hIcon: hicon,
            hCursor: std::ptr::null_mut(),
            hbrBackground: std::ptr::null_mut(),
            lpszMenuName: std::ptr::null(),
            lpszClassName: class_name.as_ptr(),
            hIconSm: hicon,
        };
        unsafe {
            RegisterClassExW(&wc);
        }
        let window_title = wide("CodeBuddy Bridge");
        let hwnd = unsafe {
            CreateWindowExW(
                0,
                class_name.as_ptr(),
                window_title.as_ptr(),
                0,
                0,
                0,
                0,
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                hinst,
                std::ptr::null(),
            )
        };
        if hwnd.is_null() {
            append_log(&data_dir, "tray.log", "CreateWindowExW failed");
            return;
        }
        let taskbar_msg = unsafe { RegisterWindowMessageW(wide("TaskbarCreated").as_ptr()) };
        TASKBAR_CREATED_MSG.store(taskbar_msg, Ordering::Relaxed);

        let state = TrayState {
            hwnd,
            hicon,
            owns_icon,
            install_dir,
            data_dir: data_dir.clone(),
            config_path: config_path.clone(),
            bridge_exe,
            bridge_log,
            info: load_config_info(&config_path),
            status: RunStatus::Stopped,
            job: None,
            bridge_pid: None,
            started_at: None,
            generation: 0,
            auto_restarts: 0,
            shutting_down: false,
            update_activity: UpdateActivity::Idle,
            available_update: None,
        };
        STATE.with(|cell| {
            *cell.borrow_mut() = Some(state);
        });
        with_state(|state| {
            tray_add(state);
            let _ = start_bridge(state, true);
            unsafe {
                SetTimer(
                    state.hwnd,
                    TIMER_UPDATE_CHECK,
                    INITIAL_UPDATE_CHECK_MS,
                    None,
                );
            }
        });

        let mut msg: MSG = unsafe { zeroed() };
        loop {
            let result = unsafe { GetMessageW(&mut msg, std::ptr::null_mut(), 0, 0) };
            if result <= 0 {
                break;
            }
            unsafe {
                TranslateMessage(&msg);
                DispatchMessageW(&msg);
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::migrate_legacy_config;
        use std::fs;

        #[test]
        fn migrate_updates_max_upstreams_and_removes_legacy_fields() {
            let dir = tempfile::tempdir().unwrap();
            let data_dir = dir.path().join("data");
            let config_path = dir.path().join("config.toml");
            let input = "[codebuddy]\n# 保留的空闲热备 lane 上限\nmax_upstreams = 4\ndefault_model = \"x\"\n";
            fs::write(&config_path, input).unwrap();

            migrate_legacy_config(&config_path, &data_dir);

            let output = fs::read_to_string(&config_path).unwrap();
            let parsed: toml::Value = toml::from_str(&output).unwrap();
            assert_eq!(parsed["codebuddy"]["max_upstreams"].as_integer(), Some(16));
            assert!(parsed["codebuddy"].get("default_model").is_none());
            assert!(output.contains("# 保留的空闲热备 lane 上限"));
        }

        #[test]
        fn migrate_leaves_custom_max_upstreams_untouched() {
            let dir = tempfile::tempdir().unwrap();
            let data_dir = dir.path().join("data");
            let config_path = dir.path().join("config.toml");
            let input = "[codebuddy]\nmax_upstreams = 8\n";
            fs::write(&config_path, input).unwrap();

            migrate_legacy_config(&config_path, &data_dir);

            assert_eq!(fs::read_to_string(&config_path).unwrap(), input);
        }

        #[test]
        fn migrate_writes_back_when_only_max_upstreams_changes() {
            let dir = tempfile::tempdir().unwrap();
            let data_dir = dir.path().join("data");
            let config_path = dir.path().join("config.toml");
            fs::write(&config_path, "[codebuddy]\nmax_upstreams = 4\n").unwrap();

            migrate_legacy_config(&config_path, &data_dir);

            let output = fs::read_to_string(&config_path).unwrap();
            let parsed: toml::Value = toml::from_str(&output).unwrap();
            assert_eq!(parsed["codebuddy"]["max_upstreams"].as_integer(), Some(16));
        }
    }
}

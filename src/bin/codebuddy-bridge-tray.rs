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
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
        SetInformationJobObject, TerminateJobObject,
    };
    use windows_sys::Win32::System::LibraryLoader::GetModuleHandleW;
    use windows_sys::Win32::System::Memory::{
        GMEM_MOVEABLE, GlobalAlloc, GlobalLock, GlobalUnlock,
    };
    use windows_sys::Win32::System::Threading::{CREATE_NO_WINDOW, CreateMutexW};
    use windows_sys::Win32::UI::Shell::{
        NIF_ICON, NIF_MESSAGE, NIF_TIP, NIM_ADD, NIM_DELETE, NIM_MODIFY, NOTIFYICONDATAW,
        Shell_NotifyIconW, ShellExecuteW,
    };
    use windows_sys::Win32::UI::WindowsAndMessaging::{
        AppendMenuW, CreatePopupMenu, CreateWindowExW, DefWindowProcW, DestroyIcon, DestroyMenu,
        DestroyWindow, DispatchMessageW, GetCursorPos, GetMessageW, GetSystemMetrics, HICON, HMENU,
        IDI_APPLICATION, IMAGE_ICON, KillTimer, LR_LOADFROMFILE, LoadIconW, LoadImageW,
        MB_ICONERROR, MB_ICONINFORMATION, MB_OK, MB_SETFOREGROUND, MF_CHECKED, MF_DISABLED,
        MF_GRAYED, MF_SEPARATOR, MF_STRING, MSG, MessageBoxW, PostMessageW, PostQuitMessage,
        RegisterClassExW, RegisterWindowMessageW, SM_CXSMICON, SM_CYSMICON, SW_SHOWNORMAL,
        SetForegroundWindow, SetTimer, TPM_NONOTIFY, TPM_RETURNCMD, TPM_RIGHTBUTTON,
        TrackPopupMenuEx, TranslateMessage, WM_APP, WM_CLOSE, WM_CONTEXTMENU, WM_DESTROY,
        WM_LBUTTONDBLCLK, WM_NULL, WM_RBUTTONUP, WM_TIMER, WNDCLASSEXW,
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
    const TRAY_ICON_ID: u32 = 1;
    const TIMER_RESTART: usize = 1;
    const CF_UNICODETEXT: u32 = 13;
    const MAX_AUTO_RESTARTS: u32 = 3;
    const RESTART_DELAY_MS: u32 = 2500;

    const CMD_COPY_URL: u32 = 1001;
    const CMD_STATUS: u32 = 1002;
    const CMD_OPEN_CONFIG: u32 = 1003;
    const CMD_OPEN_LOG: u32 = 1004;
    const CMD_RESTART: u32 = 1005;
    const CMD_TOGGLE_AUTOSTART: u32 = 1006;
    const CMD_EXIT: u32 = 1007;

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
        let mut removed = Vec::new();
        if let Some(codebuddy) = doc
            .get_mut("codebuddy")
            .and_then(|item| item.as_table_mut())
        {
            for key in ["default_model", "models", "live_models"] {
                if codebuddy.remove(key).is_some() {
                    removed.push(key);
                }
            }
        }
        if removed.is_empty() {
            return;
        }
        match fs::write(config_path, doc.to_string()) {
            Ok(()) => append_log(
                data_dir,
                "tray.log",
                &format!(
                    "migrated config {}: removed {}",
                    config_path.display(),
                    removed.join(", ")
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
            },
            Err(err) => ConfigInfo {
                api_url: "http://127.0.0.1:8321/v1".to_string(),
                config_error: Some(format!("{err:#}")),
                cli_status: "未知（配置读取失败）".to_string(),
            },
        }
    }

    fn autostart_enabled() -> bool {
        RegKey::predef(HKEY_CURRENT_USER)
            .open_subkey(RUN_KEY)
            .ok()
            .and_then(|key| key.get_value::<String, _>(RUN_VALUE).ok())
            .is_some()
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
        format!("{}\n{}", headline(state), state.info.api_url)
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

    fn stop_bridge(state: &mut TrayState) {
        if let Some(job) = state.job.take() {
            unsafe {
                TerminateJobObject(job, 0);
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
        if !job.is_null() {
            let mut limits: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
            limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
            unsafe {
                SetInformationJobObject(
                    job,
                    JobObjectExtendedLimitInformation,
                    (&raw const limits).cast::<c_void>(),
                    size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
                );
                if AssignProcessToJobObject(job, process_handle) == 0 {
                    append_log(
                        &state.data_dir,
                        "tray.log",
                        &format!("AssignProcessToJobObject failed for pid={pid}"),
                    );
                }
            }
        } else {
            append_log(&state.data_dir, "tray.log", "CreateJobObjectW failed");
        }

        state.job = if job.is_null() { None } else { Some(job) };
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
            EmptyClipboard();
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
        let Some((headline_text, url, cfg_ok, auto)) = with_state(|s| {
            (
                headline(s).to_string(),
                s.info.api_url.clone(),
                s.info.config_error.is_none(),
                autostart_enabled(),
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
            if ran_for >= Duration::from_secs(60) {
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
                }
                0
            }
            WM_BRIDGE_EXIT => {
                handle_bridge_exit(hwnd, wparam, lparam);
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
            return true;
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
        };
        STATE.with(|cell| {
            *cell.borrow_mut() = Some(state);
        });
        with_state(|state| {
            tray_add(state);
            let _ = start_bridge(state, true);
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
}

#![cfg_attr(windows, windows_subsystem = "windows")]
//! GUI-subsystem launcher used by the Windows scheduled task.
//!
//! It spawns the console-subsystem bridge with CREATE_NO_WINDOW and redirects
//! its output to `%LOCALAPPDATA%\codebuddy-bridge\logs\bridge.log`, so logon
//! tasks never flash a console window.

use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};

fn main() {
    if let Err(err) = launch() {
        append_log(&format!("bridge-launcher error: {err}"));
    }
}

fn exe_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("."))
}

fn data_dir() -> PathBuf {
    #[cfg(windows)]
    if let Some(local) = std::env::var_os("LOCALAPPDATA") {
        return PathBuf::from(local).join("codebuddy-bridge");
    }
    if let Some(home) = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")) {
        return PathBuf::from(home).join(".local/share/codebuddy-bridge");
    }
    PathBuf::from(".codebuddy-bridge")
}

fn launch() -> std::io::Result<()> {
    let dir = exe_dir();
    let bridge = dir.join(if cfg!(windows) {
        "codebuddy-bridge.exe"
    } else {
        "codebuddy-bridge"
    });
    if !bridge.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("bridge binary not found: {}", bridge.display()),
        ));
    }

    let log_dir = data_dir().join("logs");
    std::fs::create_dir_all(&log_dir)?;
    let log_path = log_dir.join("bridge.log");
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let err_log = log.try_clone()?;

    let mut cmd = Command::new(&bridge);
    cmd.current_dir(&dir)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err_log));
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    let child = cmd.spawn()?;
    append_log(&format!(
        "launched {} pid={} log={}",
        bridge.display(),
        child.id(),
        log_path.display()
    ));
    Ok(())
}

fn append_log(message: &str) {
    let log_dir = data_dir().join("logs");
    if std::fs::create_dir_all(&log_dir).is_err() {
        return;
    }
    if let Ok(mut file) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_dir.join("launcher.log"))
    {
        let _ = writeln!(file, "[{}] {message}", codebuddy_bridge::unix_now());
    }
}

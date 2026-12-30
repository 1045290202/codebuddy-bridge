use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, bail};
use reqwest::header::USER_AGENT;
use reqwest::redirect::Policy;
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const GITHUB_REPO: &str = "1045290202/codebuddy-bridge";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReleaseInfo {
    pub version: String,
    pub tag: String,
    pub name: String,
    pub notes: String,
    pub html_url: String,
    pub asset_url: Option<String>,
    pub asset_name: Option<String>,
}

#[derive(Deserialize)]
struct GithubRelease {
    tag_name: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    html_url: Option<String>,
    #[serde(default)]
    assets: Vec<GithubAsset>,
}

#[derive(Deserialize)]
struct GithubAsset {
    name: String,
    browser_download_url: String,
}

pub fn current_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

fn parse_version_parts(input: &str) -> Option<((u64, u64, u64), bool)> {
    let trimmed = input.trim();
    let trimmed = trimmed
        .strip_prefix('v')
        .or_else(|| trimmed.strip_prefix('V'))
        .unwrap_or(trimmed);
    let without_build = trimmed.split('+').next().unwrap_or("");
    let (core, pre) = match without_build.split_once('-') {
        Some((core, pre)) if !pre.is_empty() => (core, Some(pre)),
        Some((core, _)) => (core, None),
        None => (without_build, None),
    };

    let segments: Vec<&str> = core.split('.').collect();
    if segments.is_empty() || segments.len() > 3 {
        return None;
    }
    let mut nums = [0u64; 3];
    for (i, seg) in segments.iter().enumerate() {
        if seg.is_empty() || !seg.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        nums[i] = seg.parse().ok()?;
    }
    Some(((nums[0], nums[1], nums[2]), pre.is_some()))
}

pub fn is_newer(tag: &str, current: &str) -> bool {
    let Some((tag_core, tag_pre)) = parse_version_parts(tag) else {
        return false;
    };
    let Some((cur_core, cur_pre)) = parse_version_parts(current) else {
        return false;
    };

    if tag_core != cur_core {
        return tag_core > cur_core;
    }
    cur_pre && !tag_pre
}

pub fn parse_release_json(json: &str) -> anyhow::Result<ReleaseInfo> {
    let raw: GithubRelease = serde_json::from_str(json).context("parse GitHub release JSON")?;
    let tag = raw.tag_name;
    if tag.trim().is_empty() {
        bail!("release tag_name is empty");
    }

    let version = tag
        .trim()
        .strip_prefix('v')
        .or_else(|| tag.trim().strip_prefix('V'))
        .unwrap_or(tag.trim())
        .to_string();
    let name = raw
        .name
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| tag.clone());
    let notes = raw.body.unwrap_or_default();
    let html_url = raw
        .html_url
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("https://github.com/{GITHUB_REPO}/releases/tag/{tag}"));

    let is_exe = |name: &str| name.to_ascii_lowercase().ends_with(".exe");
    let is_setup_exe = |name: &str| {
        let lower = name.to_ascii_lowercase();
        lower.starts_with("codebuddybridge-setup-") && lower.ends_with(".exe")
    };
    let matches_tag = |name: &str| !version.is_empty() && name.contains(version.as_str());

    let asset = raw
        .assets
        .iter()
        .find(|a| is_setup_exe(&a.name) && matches_tag(&a.name))
        .or_else(|| raw.assets.iter().find(|a| is_setup_exe(&a.name)))
        .or_else(|| raw.assets.iter().find(|a| is_exe(&a.name)));

    let (asset_url, asset_name) = match asset {
        Some(a) => (Some(a.browser_download_url.clone()), Some(a.name.clone())),
        None => (None, None),
    };

    Ok(ReleaseInfo {
        version,
        tag,
        name,
        notes,
        html_url,
        asset_url,
        asset_name,
    })
}

fn user_agent() -> String {
    format!("codebuddy-bridge/{}", current_version())
}

async fn read_error_summary(resp: &mut reqwest::Response, max_bytes: usize) -> String {
    let mut buf = Vec::new();
    while buf.len() < max_bytes {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let remaining = max_bytes - buf.len();
                buf.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            }
            _ => break,
        }
    }
    let text = String::from_utf8_lossy(&buf);
    let compact = text.split_whitespace().collect::<Vec<_>>().join(" ");
    compact.chars().take(200).collect()
}

fn tag_from_location(location: &str) -> Option<&str> {
    let marker = "/releases/tag/";
    let idx = location.find(marker)?;
    let rest = &location[idx + marker.len()..];
    let end = rest.find(['?', '#', '/']).unwrap_or(rest.len());
    let tag = rest[..end].trim();
    if tag.is_empty() { None } else { Some(tag) }
}

fn pick_installer_from_expanded_assets(html: &str, tag: &str) -> Option<(String, String)> {
    let version = tag.trim().trim_start_matches(['v', 'V']);
    let mut candidates = Vec::new();
    for segment in html.split("href=\"").skip(1) {
        let Some(end) = segment.find('"') else {
            continue;
        };
        let href = &segment[..end];
        if !href.contains("/releases/download/") {
            continue;
        }
        let name = href.rsplit('/').next().unwrap_or("");
        if !name.to_ascii_lowercase().ends_with(".exe") {
            continue;
        }
        let url = if href.starts_with('/') {
            format!("https://github.com{href}")
        } else if href.starts_with("https://github.com/") {
            href.to_string()
        } else {
            continue;
        };
        let is_setup = name
            .to_ascii_lowercase()
            .starts_with("codebuddybridge-setup-");
        let matches_tag = !version.is_empty() && name.contains(version);
        candidates.push((matches_tag, is_setup, name.to_string(), url));
    }
    candidates.sort_by_key(|(matches_tag, is_setup, _, _)| {
        (
            std::cmp::Reverse(*matches_tag),
            std::cmp::Reverse(*is_setup),
        )
    });
    candidates
        .into_iter()
        .next()
        .map(|(_, _, name, url)| (name, url))
}

pub async fn fetch_latest_release(timeout: Duration) -> anyhow::Result<ReleaseInfo> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("build HTTP client")?;
    let latest_url = format!("https://github.com/{GITHUB_REPO}/releases/latest");
    let resp = client
        .get(&latest_url)
        .header(USER_AGENT, user_agent())
        .send()
        .await
        .context("request GitHub latest release page")?;

    let status = resp.status();
    if status.as_u16() == 404 {
        bail!("GitHub 仓库尚未发布任何 Release（HTTP 404）");
    }
    let location = resp
        .headers()
        .get(reqwest::header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    if !status.is_redirection() || location.is_empty() {
        bail!("解析 GitHub 最新 Release 重定向失败（HTTP {status}）");
    }
    let tag = tag_from_location(&location)
        .ok_or_else(|| anyhow::anyhow!("无法从 Location 解析版本号：{location}"))?
        .to_string();
    if parse_version_parts(&tag).is_none() {
        bail!("最新 Release 标签不是有效版本号：{tag}");
    }
    let html_url = if location.starts_with("https://github.com/") {
        location
    } else {
        format!("https://github.com/{GITHUB_REPO}/releases/tag/{tag}")
    };
    let version = tag
        .strip_prefix('v')
        .or_else(|| tag.strip_prefix('V'))
        .unwrap_or(&tag)
        .to_string();

    let asset = fetch_release_asset(&tag, timeout).await;

    let (asset_url, asset_name) = match asset {
        Some((name, url)) => (Some(url), Some(name)),
        None => (None, None),
    };

    Ok(ReleaseInfo {
        version,
        name: tag.clone(),
        tag,
        notes: String::new(),
        html_url,
        asset_url,
        asset_name,
    })
}

async fn fetch_release_asset(tag: &str, timeout: Duration) -> Option<(String, String)> {
    let client = reqwest::Client::builder()
        .timeout(timeout)
        .redirect(Policy::custom(|attempt| {
            if attempt.previous().len() >= 5 {
                return attempt.error("too many redirects");
            }
            if is_trusted_download_url(attempt.url()) {
                attempt.follow()
            } else {
                attempt.error("redirect to untrusted host")
            }
        }))
        .build()
        .ok()?;
    let url = format!("https://github.com/{GITHUB_REPO}/releases/expanded_assets/{tag}");
    let resp = client
        .get(&url)
        .header(USER_AGENT, user_agent())
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let html = resp.text().await.ok()?;
    pick_installer_from_expanded_assets(&html, tag)
}

async fn remove_if_exists(path: &Path) -> std::io::Result<()> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

fn part_path_for(dest: &Path) -> PathBuf {
    let name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "installer".to_string());
    dest.with_file_name(format!("{name}.{}.part", uuid::Uuid::new_v4().simple()))
}

/// Hosts the installer may be downloaded from. Anything else (including plain
/// HTTP) is rejected so a hijacked redirect cannot swap the executable.
fn is_trusted_download_url(url: &reqwest::Url) -> bool {
    if url.scheme() != "https" {
        return false;
    }
    let Some(host) = url.host_str() else {
        return false;
    };
    let host = host.to_ascii_lowercase();
    host == "github.com"
        || host.ends_with(".github.com")
        || host == "githubusercontent.com"
        || host.ends_with(".githubusercontent.com")
}

/// Build a collision-resistant installer path inside `dir` for `version`.
pub fn unique_installer_path(dir: &Path, version: &str) -> PathBuf {
    let safe: String = version
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '.' || *c == '-' || *c == '_')
        .collect();
    let safe = if safe.is_empty() {
        "unknown".to_string()
    } else {
        safe
    };
    dir.join(format!(
        "CodeBuddyBridge-Setup-{safe}-{}.exe",
        uuid::Uuid::new_v4().simple()
    ))
}

pub async fn download_installer(url: &str, dest: &Path) -> anyhow::Result<()> {
    if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("create directory {}", parent.display()))?;
    }

    let parsed = reqwest::Url::parse(url).with_context(|| format!("invalid download URL {url}"))?;
    if !is_trusted_download_url(&parsed) {
        bail!("refusing to download installer from untrusted URL {url}");
    }

    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(300))
        .redirect(Policy::custom(|attempt| {
            if attempt.previous().len() >= 5 {
                return attempt.error("too many redirects");
            }
            if is_trusted_download_url(attempt.url()) {
                attempt.follow()
            } else {
                attempt.error("redirect to untrusted download host")
            }
        }))
        .build()
        .context("build download HTTP client")?;
    let mut resp = client
        .get(parsed)
        .header(USER_AGENT, user_agent())
        .send()
        .await
        .with_context(|| format!("download installer from {url}"))?;

    let status = resp.status();
    if !status.is_success() {
        let summary = read_error_summary(&mut resp, 2048).await;
        bail!("download installer failed with HTTP {status}: {summary}");
    }

    let expected_len = resp.content_length();
    let part_path = part_path_for(dest);
    let result = async {
        // `create_new` fails instead of following a pre-planted symlink or
        // truncating an existing file at this path.
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&part_path)
            .await
            .with_context(|| format!("create temp file {}", part_path.display()))?;
        let mut written: u64 = 0;
        while let Some(chunk) = resp.chunk().await? {
            file.write_all(&chunk).await?;
            written += chunk.len() as u64;
        }
        file.flush().await?;
        drop(file);

        if let Some(expected) = expected_len
            && written != expected
        {
            bail!("downloaded {written} bytes but the server announced {expected}");
        }

        let mut head = [0u8; 2];
        tokio::fs::File::open(&part_path)
            .await
            .with_context(|| format!("reopen {}", part_path.display()))?
            .read_exact(&mut head)
            .await
            .context("read installer header")?;
        if &head != b"MZ" {
            bail!("downloaded file is not a Windows executable");
        }

        remove_if_exists(dest).await?;
        tokio::fs::rename(&part_path, dest)
            .await
            .with_context(|| format!("rename {} to {}", part_path.display(), dest.display()))?;
        anyhow::Ok(())
    }
    .await;

    if result.is_err() {
        let _ = remove_if_exists(&part_path).await;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_version_matches_package() {
        assert_eq!(current_version(), env!("CARGO_PKG_VERSION"));
    }

    #[test]
    fn parses_location_and_expanded_assets() {
        assert_eq!(
            tag_from_location("https://github.com/1045290202/codebuddy-bridge/releases/tag/v0.3.0"),
            Some("v0.3.0")
        );
        assert_eq!(
            tag_from_location("/releases/tag/v1.2.3?foo=1#bar"),
            Some("v1.2.3")
        );
        assert_eq!(tag_from_location("/releases"), None);

        let html = r##"
            <a href="/1045290202/codebuddy-bridge/archive/refs/tags/v0.3.0.zip">zip</a>
            <a href="/1045290202/codebuddy-bridge/releases/download/v0.3.0/CodeBuddyBridge-Setup-0.3.0.exe" rel="nofollow">setup</a>
            <a href="/1045290202/codebuddy-bridge/releases/download/v0.3.0/CodeBuddyBridge-Setup-0.3.0.exe.blockmap">map</a>
        "##;
        let (name, url) = pick_installer_from_expanded_assets(html, "v0.3.0").unwrap();
        assert_eq!(name, "CodeBuddyBridge-Setup-0.3.0.exe");
        assert_eq!(
            url,
            "https://github.com/1045290202/codebuddy-bridge/releases/download/v0.3.0/CodeBuddyBridge-Setup-0.3.0.exe"
        );
        assert!(pick_installer_from_expanded_assets("<html></html>", "v0.3.0").is_none());
    }

    #[test]
    fn expanded_assets_prefers_asset_matching_the_release_tag() {
        let html = r##"
            <a href="/1045290202/codebuddy-bridge/releases/download/v0.2.9/CodeBuddyBridge-Setup-0.2.9.exe">old</a>
            <a href="/1045290202/codebuddy-bridge/releases/download/v0.3.0/CodeBuddyBridge-Setup-0.3.0.exe">new</a>
        "##;
        let (name, _) = pick_installer_from_expanded_assets(html, "v0.3.0").unwrap();
        assert_eq!(name, "CodeBuddyBridge-Setup-0.3.0.exe");
    }

    #[test]
    fn rejects_untrusted_download_urls() {
        for bad in [
            "http://github.com/x/CodeBuddyBridge-Setup-0.3.0.exe",
            "https://evil.example.com/CodeBuddyBridge-Setup-0.3.0.exe",
            "https://github.com.evil.example.com/CodeBuddyBridge-Setup-0.3.0.exe",
            "file:///C:/tmp/setup.exe",
        ] {
            let url = reqwest::Url::parse(bad).unwrap();
            assert!(!is_trusted_download_url(&url), "{bad} must be rejected");
        }
        for good in [
            "https://github.com/x/releases/download/v1/CodeBuddyBridge-Setup-1.exe",
            "https://objects.githubusercontent.com/github-production-release-asset/x",
            "https://release-assets.githubusercontent.com/x",
        ] {
            let url = reqwest::Url::parse(good).unwrap();
            assert!(is_trusted_download_url(&url), "{good} must be allowed");
        }
    }

    #[test]
    fn unique_installer_paths_do_not_collide() {
        let dir = Path::new("C:/tmp");
        let a = unique_installer_path(dir, "0.3.1");
        let b = unique_installer_path(dir, "0.3.1");
        assert_ne!(a, b);
        assert!(a.to_string_lossy().contains("0.3.1"));
        assert_eq!(unique_installer_path(dir, "../evil").parent(), Some(dir));
    }

    #[tokio::test]
    #[ignore = "hits live GitHub"]
    async fn live_fetch_latest_release_smoke() {
        let info = fetch_latest_release(Duration::from_secs(20))
            .await
            .expect("fetch latest release from GitHub");
        assert!(!info.tag.trim().is_empty());
        assert!(info.html_url.starts_with("https://github.com/"));
        let asset_url = info
            .asset_url
            .clone()
            .expect("release should have setup exe");
        let dest = std::env::temp_dir().join("CodeBuddyBridge-LiveTest-Setup.exe");
        download_installer(&asset_url, &dest)
            .await
            .expect("download installer asset");
        let bytes = std::fs::read(&dest).expect("read downloaded installer");
        assert!(
            bytes.len() > 100_000,
            "installer too small: {}",
            bytes.len()
        );
        assert_eq!(&bytes[..2], b"MZ");
        let _ = std::fs::remove_file(&dest);
        eprintln!(
            "live check ok: tag={} asset={} bytes={}",
            info.tag,
            asset_url,
            bytes.len()
        );
    }

    #[test]
    fn is_newer_compares_numeric_tuples() {
        assert!(is_newer("v0.10.0", "0.9.9"));
        assert!(is_newer("v1.0.0", "0.99.99"));
        assert!(is_newer("1.2.1", "1.2.0"));
        assert!(!is_newer("v0.1.0", "0.2.0"));
        assert!(!is_newer("v0.2.0", "0.2.0"));
        assert!(!is_newer("0.2.0", "v0.2.0"));
        assert!(!is_newer("0.2.0", "0.2.1"));
    }

    #[test]
    fn is_newer_pads_missing_segments_and_trims() {
        assert!(is_newer("1.2", "1.1.9"));
        assert!(is_newer("2", "1.9.9"));
        assert!(!is_newer("1.2", "1.2.0"));
        assert!(!is_newer("0.2", "0.2.0"));
        assert!(is_newer("  V0.3.0  ", " 0.2.9 "));
    }

    #[test]
    fn is_newer_handles_prerelease_and_build_metadata() {
        assert!(!is_newer("v0.3.0-rc.1", "0.3.0"));
        assert!(is_newer("0.3.0", "0.3.0-rc.1"));
        assert!(is_newer("v0.3.0", "v0.3.0-rc.1"));
        assert!(!is_newer("0.3.0-rc.1", "0.3.0-rc.1"));
        assert!(!is_newer("0.3.0-rc.1", "0.3.0-rc.2"));
        assert!(!is_newer("0.2.9", "0.3.0-rc.1"));
        assert!(is_newer("0.3.0-rc.1", "0.2.9"));

        assert!(is_newer("1.2.3+build.5", "1.2.2"));
        assert!(!is_newer("1.2.3+build.5", "1.2.3"));
        assert!(is_newer("1.2.3+build", "1.2.3-rc.1+other"));
    }

    #[test]
    fn is_newer_rejects_invalid_versions() {
        for bad in [
            "", "   ", "v", "abc", "1.x.0", ".1.0", "1..2", "-rc.1", "1.2.3.4",
        ] {
            assert!(!is_newer(bad, "0.2.0"), "tag {bad:?} should be rejected");
            assert!(
                !is_newer("1.0.0", bad),
                "current {bad:?} should be rejected"
            );
        }
        assert!(!is_newer("+1.2", "0.2.0"));
    }

    #[test]
    fn parse_release_json_selects_setup_installer_first() {
        let json = r##"
        {
            "tag_name": "v0.3.0",
            "name": "CodeBuddy Bridge v0.3.0",
            "body": "Release notes\n- Bug fixes",
            "html_url": "https://github.com/1045290202/codebuddy-bridge/releases/tag/v0.3.0",
            "assets": [
                {
                    "name": "CodeBuddyBridge-0.3.0.exe",
                    "browser_download_url": "https://github.com/1045290202/codebuddy-bridge/releases/download/v0.3.0/CodeBuddyBridge-0.3.0.exe"
                },
                {
                    "name": "CodeBuddyBridge-Setup-0.3.0.exe",
                    "browser_download_url": "https://github.com/1045290202/codebuddy-bridge/releases/download/v0.3.0/CodeBuddyBridge-Setup-0.3.0.exe"
                },
                {
                    "name": "CodeBuddyBridge-Setup-0.3.0.exe.blockmap",
                    "browser_download_url": "https://github.com/1045290202/codebuddy-bridge/releases/download/v0.3.0/CodeBuddyBridge-Setup-0.3.0.exe.blockmap"
                }
            ]
        }
        "##;
        let info = parse_release_json(json).unwrap();
        assert_eq!(info.version, "0.3.0");
        assert_eq!(info.tag, "v0.3.0");
        assert_eq!(info.name, "CodeBuddy Bridge v0.3.0");
        assert_eq!(info.notes, "Release notes\n- Bug fixes");
        assert_eq!(
            info.html_url,
            "https://github.com/1045290202/codebuddy-bridge/releases/tag/v0.3.0"
        );
        assert_eq!(
            info.asset_name.as_deref(),
            Some("CodeBuddyBridge-Setup-0.3.0.exe")
        );
        assert_eq!(
            info.asset_url.as_deref(),
            Some(
                "https://github.com/1045290202/codebuddy-bridge/releases/download/v0.3.0/CodeBuddyBridge-Setup-0.3.0.exe"
            )
        );
    }

    #[test]
    fn parse_release_json_case_insensitive_setup_and_exe_fallback() {
        let case_insensitive = r#"
        {
            "tag_name": "V0.3.1",
            "assets": [
                {
                    "name": "codebuddybridge-setup-0.3.1.EXE",
                    "browser_download_url": "https://github.com/1045290202/codebuddy-bridge/releases/download/V0.3.1/setup.EXE"
                }
            ]
        }
        "#;
        let info = parse_release_json(case_insensitive).unwrap();
        assert_eq!(info.version, "0.3.1");
        assert_eq!(
            info.asset_name.as_deref(),
            Some("codebuddybridge-setup-0.3.1.EXE")
        );

        let fallback_exe = r#"
        {
            "tag_name": "v0.3.0",
            "assets": [
                {
                    "name": "CodeBuddyBridge-Setup-0.3.0.exe.sig",
                    "browser_download_url": "https://github.com/1045290202/codebuddy-bridge/releases/download/v0.3.0/sig"
                },
                {
                    "name": "codebuddy-bridge.exe",
                    "browser_download_url": "https://github.com/1045290202/codebuddy-bridge/releases/download/v0.3.0/codebuddy-bridge.exe"
                },
                {
                    "name": "app.msi",
                    "browser_download_url": "https://github.com/1045290202/codebuddy-bridge/releases/download/v0.3.0/app.msi"
                }
            ]
        }
        "#;
        let info = parse_release_json(fallback_exe).unwrap();
        assert_eq!(info.asset_name.as_deref(), Some("codebuddy-bridge.exe"));
    }

    #[test]
    fn parse_release_json_fallbacks_for_missing_fields() {
        let json = r#"
        {
            "tag_name": "v0.4.0",
            "name": "",
            "body": null,
            "html_url": null,
            "assets": []
        }
        "#;
        let info = parse_release_json(json).unwrap();
        assert_eq!(info.version, "0.4.0");
        assert_eq!(info.tag, "v0.4.0");
        assert_eq!(info.name, "v0.4.0");
        assert_eq!(info.notes, "");
        assert_eq!(
            info.html_url,
            "https://github.com/1045290202/codebuddy-bridge/releases/tag/v0.4.0"
        );
        assert_eq!(info.asset_url, None);
        assert_eq!(info.asset_name, None);
    }

    #[test]
    fn parse_release_json_omitted_optional_fields() {
        let json = r#"{"tag_name": "v1.0.0"}"#;
        let info = parse_release_json(json).unwrap();
        assert_eq!(info.version, "1.0.0");
        assert_eq!(info.name, "v1.0.0");
        assert!(info.notes.is_empty());
        assert!(info.asset_url.is_none());
        assert!(info.asset_name.is_none());
    }

    #[test]
    fn parse_release_json_rejects_bad_tag() {
        assert!(parse_release_json(r#"{"tag_name": ""}"#).is_err());
        assert!(parse_release_json(r#"{"tag_name": "  "}"#).is_err());
        assert!(parse_release_json(r#"{}"#).is_err());
        assert!(parse_release_json("not json").is_err());
    }

    #[test]
    fn part_path_is_unique_and_keeps_the_extension() {
        let dest = Path::new("C:/tmp/CodeBuddyBridge-Setup-0.3.0.exe");
        let first = part_path_for(dest);
        let second = part_path_for(dest);
        assert_ne!(first, second);
        assert_eq!(first.parent(), dest.parent());
        let name = first.file_name().unwrap().to_string_lossy().into_owned();
        assert!(name.starts_with("CodeBuddyBridge-Setup-0.3.0.exe."));
        assert!(name.ends_with(".part"));
    }
}

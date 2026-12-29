use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use codebuddy_bridge::backend::AgentBackend;
use codebuddy_bridge::backend::catalog::ModelCatalog;
use codebuddy_bridge::backend::codebuddy::{CodeBuddyBackend, CodeBuddyBackendConfig};
use codebuddy_bridge::backend::router::CodeBuddyRouter;
use codebuddy_bridge::config::Config;
use codebuddy_bridge::server::{AppState, HealthTarget, build_router};
use codebuddy_bridge::tools::ToolBridge;
use codebuddy_bridge::unix_now;
use codebuddy_bridge::upstream::acp::AcpClient;
use codebuddy_bridge::upstream::process::spawn_serve;
use tokio::net::TcpListener;

#[derive(Debug, Parser)]
#[command(
    name = "codebuddy-bridge",
    version,
    about = "OpenAI-compatible HTTP bridge backed by the CodeBuddy CLI"
)]
struct Cli {
    /// Path to a TOML config file (defaults to ./codebuddy-bridge.toml when present)
    #[arg(short, long, env = "CODEBUDDY_BRIDGE_CONFIG")]
    config: Option<PathBuf>,
    /// Override server.listen
    #[arg(long)]
    listen: Option<SocketAddr>,
    /// Connect to an existing `codebuddy --serve` instead of spawning one
    #[arg(long)]
    upstream_url: Option<String>,
    /// Override server.api_key
    #[arg(long, env = "CODEBUDDY_BRIDGE_API_KEY")]
    api_key: Option<String>,
}

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!("error: {err:#}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> anyhow::Result<()> {
    let cli = Cli::parse();
    init_tracing();

    let mut cfg = Config::load(cli.config.as_deref())?;
    if let Some(listen) = cli.listen {
        cfg.server.listen = listen;
    }
    if let Some(api_key) = cli.api_key {
        cfg.server.api_key = api_key;
    }
    if let Some(url) = cli.upstream_url {
        cfg.codebuddy.managed = false;
        cfg.codebuddy.base_url = url;
    }
    cfg.validate()?;

    cfg.codebuddy.prepare_dirs()?;
    let listener = TcpListener::bind(cfg.server.listen)
        .await
        .map_err(|e| anyhow::anyhow!("failed to bind {}: {e}", cfg.server.listen))?;
    let addr = listener.local_addr()?;
    let mcp_base_url = mcp_base_url_for(addr);
    let tool_bridge = Arc::new(ToolBridge::new());
    let upstream_base = cfg.upstream_base_url();
    let routed = cfg.codebuddy.routes_system_prompts();
    tracing::info!(
        listen = %cfg.server.listen,
        upstream = %upstream_base,
        managed = cfg.codebuddy.managed,
        routed_prompts = routed,
        "starting codebuddy-bridge"
    );

    let mut single_serve = None;
    let mut single_client: Option<Arc<AcpClient>> = None;
    let mut router: Option<Arc<CodeBuddyRouter>> = None;

    let (backend, health, model_catalog): (Arc<dyn AgentBackend>, HealthTarget, ModelCatalog) =
        if routed {
            let instance = Arc::new(CodeBuddyRouter::new(
                cfg.codebuddy.clone(),
                tool_bridge.clone(),
                mcp_base_url.clone(),
            )?);
            let catalog = ModelCatalog::live_router(instance.clone());
            router = Some(instance.clone());
            (
                instance.clone() as Arc<dyn AgentBackend>,
                HealthTarget::Router(instance),
                catalog,
            )
        } else {
            single_serve = if cfg.codebuddy.managed {
                Some(spawn_serve(&cfg.codebuddy).await?)
            } else {
                None
            };
            let client = Arc::new(AcpClient::new(
                upstream_base.clone(),
                if cfg.codebuddy.password.is_empty() {
                    None
                } else {
                    Some(cfg.codebuddy.password.clone())
                },
            )?);
            client.ensure_connected().await?;
            single_client = Some(client.clone());

            let cwd = cfg.codebuddy.resolved_cwd().to_string_lossy().into_owned();
            let catalog = ModelCatalog::live_single(client.clone(), cwd.clone());
            let backend = Arc::new(CodeBuddyBackend::new(
                client.clone(),
                tool_bridge.clone(),
                CodeBuddyBackendConfig {
                    cwd,
                    idle_timeout: Duration::from_secs(cfg.codebuddy.stream_idle_timeout_secs),
                    session_ttl: Duration::from_secs(cfg.codebuddy.session_ttl_secs),
                    max_sessions: cfg.codebuddy.max_sessions,
                    embed_system_prompt: true,
                    mcp_base_url: mcp_base_url.clone(),
                },
            ));
            (
                backend as Arc<dyn AgentBackend>,
                HealthTarget::Static(client),
                catalog,
            )
        };

    let state = Arc::new(AppState {
        backend,
        health,
        models: model_catalog,
        api_key: if cfg.server.api_key.is_empty() {
            None
        } else {
            Some(cfg.server.api_key.clone())
        },
        created: unix_now(),
        tool_bridge,
    });
    let auth_enabled = state.api_key.is_some();
    let app = build_router(state);

    println!("codebuddy-bridge v{}", env!("CARGO_PKG_VERSION"));
    println!("  OpenAI base URL : http://{addr}/v1");
    if routed {
        println!(
            "  Upstream        : on-demand codebuddy --serve from port {}",
            cfg.codebuddy.port
        );
    } else {
        println!("  Upstream        : {upstream_base}");
    }
    if cfg.codebuddy.managed && cfg.codebuddy.isolated_profile {
        println!(
            "  Profile         : {}",
            cfg.codebuddy.resolved_profile_dir().display()
        );
    }
    println!(
        "  Auth            : {}",
        if auth_enabled {
            "bearer api_key"
        } else {
            "disabled"
        }
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    if let Some(router) = &router {
        router.shutdown().await;
    }
    if let Some(client) = &single_client {
        client.close().await;
    }
    drop(single_serve);
    tracing::info!("shutdown complete");
    Ok(())
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutdown signal received");
}

fn mcp_base_url_for(addr: SocketAddr) -> String {
    let host = if addr.ip().is_unspecified() {
        if addr.is_ipv6() {
            "[::1]".to_string()
        } else {
            "127.0.0.1".to_string()
        }
    } else if addr.is_ipv6() {
        format!("[{}]", addr.ip())
    } else {
        addr.ip().to_string()
    };
    format!("http://{host}:{}", addr.port())
}

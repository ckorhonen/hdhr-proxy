use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tokio::net::UdpSocket;
use tokio::sync::Notify;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use hdhr_proxy::config::Config;
use hdhr_proxy::discovery::{parse_device_id_hex, run_udp_responder_with_auth};
use hdhr_proxy::lineup::LineupCache;
use hdhr_proxy::metrics::Metrics;
use hdhr_proxy::mux::TunerMux;
use hdhr_proxy::server::{bind_tuned_listener, build_router, AppState};

#[derive(Debug, Parser)]
#[command(
    name = "hdhr-proxy",
    version,
    about = "Formally verified, zero-copy Rust HDHomeRun virtual tuner & ring-buffer proxy"
)]
struct Cli {
    /// Path to TOML configuration file.
    #[arg(short, long, env = "HDHR_PROXY_CONFIG")]
    config: Option<PathBuf>,

    /// Upstream HDHomeRun base URL (overrides config).
    #[arg(long, env = "HDHR_PROXY_UPSTREAM")]
    upstream: Option<String>,

    /// Upstream HDHomeRun stream base URL (overrides config; defaults to :5004 when upstream has no port).
    #[arg(long, env = "HDHR_PROXY_UPSTREAM_STREAM")]
    upstream_stream_url: Option<String>,

    /// HTTP bind address (overrides config).
    #[arg(long, env = "HDHR_PROXY_BIND")]
    bind: Option<String>,

    /// Advertised host:port for /discover.json and /lineup.json (overrides config).
    #[arg(long, env = "HDHR_PROXY_ADVERTISE")]
    advertise: Option<String>,

    /// Maximum upstream physical tuners (overrides config).
    #[arg(long, env = "HDHR_PROXY_MAX_TUNERS")]
    max_tuners: Option<usize>,

    /// Filter out DRM-encrypted channels.
    #[arg(long)]
    hide_drm: bool,

    /// Disable UDP discovery responder on port 65001.
    #[arg(long)]
    no_udp: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let mut cfg = if let Some(ref path) = cli.config {
        Config::from_toml_file(path)?
    } else {
        Config::default()
    };

    if let Some(u) = cli.upstream {
        cfg.upstream_url = u;
    }
    if let Some(us) = cli.upstream_stream_url {
        cfg.upstream_stream_url = Some(us);
    }
    if let Some(b) = cli.bind {
        cfg.bind_addr = b;
    }
    if let Some(a) = cli.advertise {
        cfg.advertise_addr = a;
    }
    if let Some(m) = cli.max_tuners {
        cfg.max_tuners = m;
    }
    if cli.hide_drm {
        cfg.lineup.hide_drm = true;
    }
    if cli.no_udp {
        cfg.udp_discovery = false;
    }

    cfg.normalize();
    cfg.validate()?;

    let device_id = parse_device_id_hex(&cfg.device_id).expect("validated hex device id");
    let bind_addr: SocketAddr = cfg.bind_addr.parse()?;
    let drain_timeout = Duration::from_millis(cfg.shutdown_drain_ms);
    let config = Arc::new(cfg);

    let http = reqwest::Client::builder()
        .no_proxy()
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_millis(config.upstream_connect_timeout_ms))
        .pool_max_idle_per_host(8)
        .build()?;

    let metrics = Arc::new(Metrics::new());
    let mux = TunerMux::new(Arc::clone(&config), http.clone(), Arc::clone(&metrics));
    let lineup = LineupCache::new(Arc::clone(&config), http);

    // Prime upstream DeviceAuth in memory asynchronously without blocking startup.
    let lineup_prime = Arc::clone(&lineup);
    tokio::spawn(async move {
        let _ = lineup_prime.device_auth().await;
    });

    let udp_task = if config.udp_discovery {
        let udp_addr: SocketAddr = config.udp_bind_addr.parse()?;
        match UdpSocket::bind(udp_addr).await {
            Ok(sock) => {
                let base_url = config.base_url();
                let tuner_count = config.max_tuners.min(u8::MAX as usize) as u8;
                let m = Arc::clone(&metrics);
                let l = Arc::clone(&lineup);
                Some(tokio::spawn(run_udp_responder_with_auth(
                    sock,
                    device_id,
                    tuner_count,
                    base_url,
                    m,
                    Some(l),
                )))
            }
            Err(e) => {
                warn!(%udp_addr, "could not bind UDP discovery socket: {e}");
                None
            }
        }
    } else {
        None
    };

    let listener = bind_tuned_listener(bind_addr, config.tcp_sndbuf_bytes)?;
    info!(
        bind = %bind_addr,
        upstream = %config.upstream_url,
        advertise = %config.base_url(),
        max_tuners = config.max_tuners,
        ring_chunks = config.ring_capacity_chunks,
        grace_ms = config.grace_period_ms,
        "hdhr-proxy listening"
    );

    let app = build_router(AppState {
        config: Arc::clone(&config),
        mux: Arc::clone(&mux),
        lineup,
        metrics,
    });

    // Notify both axum's graceful shutdown and a bounded drain watchdog when SIGTERM/Ctrl-C fires.
    let shutdown_started = Arc::new(Notify::new());
    let shutdown_for_axum = Arc::clone(&shutdown_started);
    let mux_for_sig = Arc::clone(&mux);
    let udp_abort = udp_task.as_ref().map(|t| t.abort_handle());

    let mut serve_fut = std::pin::pin!(std::future::IntoFuture::into_future(
        axum::serve(listener, app).with_graceful_shutdown(async move {
            shutdown_signal().await;
            info!("shutdown signal received; closing active streams");
            if let Some(handle) = udp_abort {
                handle.abort();
            }
            mux_for_sig.shutdown();
            shutdown_for_axum.notify_waiters();
        })
    ));

    tokio::select! {
        res = &mut serve_fut => {
            res?;
        }
        _ = shutdown_started.notified() => {
            if tokio::time::timeout(drain_timeout, &mut serve_fut).await.is_err() {
                warn!(drain_ms = drain_timeout.as_millis(), "shutdown drain deadline reached; exiting");
            }
        }
    }

    if let Some(t) = udp_task {
        t.abort();
    }
    mux.shutdown();
    info!("hdhr-proxy shut down cleanly");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

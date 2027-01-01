use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bytes::Bytes;
use futures_util::stream::unfold;
use futures_util::StreamExt;
use tokio::net::{TcpListener, UdpSocket};

use hdhr_proxy::config::{Config, StreamFilterConfig};
use hdhr_proxy::discovery::{
    make_valid_device_id, run_udp_responder, DiscoveryPacket, DEVICE_ID_WILDCARD,
    DEVICE_TYPE_TUNER, HDHR_DISCOVER_RPY, TAG_DEVICE_ID,
};
use hdhr_proxy::lineup::LineupCache;
use hdhr_proxy::metrics::Metrics;
use hdhr_proxy::mux::TunerMux;
use hdhr_proxy::server::{bind_tuned_listener, build_router, AppState};
use hdhr_proxy::ts_framer::{TS_PACKET_SIZE, TS_SYNC_BYTE};

fn synthetic_ts_chunk(start_cc: u8, pkts: usize) -> Bytes {
    let mut buf = Vec::with_capacity(pkts * TS_PACKET_SIZE);
    for i in 0..pkts {
        let mut pkt = [0x55u8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x01; // PID 0x0100
        pkt[2] = 0x00;
        pkt[3] = 0x10 | ((start_cc.wrapping_add(i as u8)) & 0x0F);
        buf.extend_from_slice(&pkt);
    }
    Bytes::from(buf)
}

#[derive(Clone)]
struct MockUpstream {
    tunes: Arc<AtomicUsize>,
    lineup_hits: Arc<AtomicUsize>,
    drop_after_chunks: Option<usize>,
    stall_after_chunks: Option<usize>,
    lineup_status: StatusCode,
}

async fn mock_stream(State(state): State<MockUpstream>) -> Response {
    state.tunes.fetch_add(1, Ordering::SeqCst);
    let drop_after = state.drop_after_chunks;
    let stall_after = state.stall_after_chunks;
    let stream = unfold(
        (0u64, drop_after, stall_after),
        |(seq, drop_after, stall_after)| async move {
            if let Some(limit) = drop_after {
                if seq as usize >= limit {
                    return None;
                }
            }
            if let Some(stall) = stall_after {
                if seq as usize >= stall {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
            let chunk = synthetic_ts_chunk((seq.wrapping_mul(8) & 0x0F) as u8, 8);
            Some((
                Ok::<Bytes, std::io::Error>(chunk),
                (seq + 1, drop_after, stall_after),
            ))
        },
    );
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "video/mp2t")
        .body(Body::from_stream(stream))
        .unwrap()
}

async fn mock_lineup(State(state): State<MockUpstream>) -> Response {
    state.lineup_hits.fetch_add(1, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(30)).await;
    if !state.lineup_status.is_success() {
        return (state.lineup_status, "upstream down").into_response();
    }
    Json(serde_json::json!([
        {"GuideNumber":"2.1","GuideName":"CBS","VideoCodec":"MPEG2","AudioCodec":"AC3","HD":1,"Favorite":1,"DRM":0,"URL":"http://mock/auto/v2.1","DashStreamURL":"http://mock/auto/v2.1?format=dashstream"},
        {"GuideNumber":"102.1","GuideName":"CBS3","VideoCodec":"HEVC","AudioCodec":"AC4","HD":1,"Favorite":1,"DRM":1,"URL":"http://mock/auto/v102.1"}
    ])).into_response()
}

async fn spawn_mock_upstream_ex(
    drop_after_chunks: Option<usize>,
    stall_after_chunks: Option<usize>,
    lineup_status: StatusCode,
) -> (SocketAddr, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let tunes = Arc::new(AtomicUsize::new(0));
    let lineup_hits = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/auto/{ch}", get(mock_stream))
        .route("/lineup.json", get(mock_lineup))
        .with_state(MockUpstream {
            tunes: Arc::clone(&tunes),
            lineup_hits: Arc::clone(&lineup_hits),
            drop_after_chunks,
            stall_after_chunks,
            lineup_status,
        });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, tunes, lineup_hits)
}

async fn spawn_proxy_with_cfg(mut cfg: Config) -> (SocketAddr, Arc<TunerMux>, Arc<Metrics>) {
    let listener = bind_tuned_listener("127.0.0.1:0".parse().unwrap(), 262_144).unwrap();
    let addr = listener.local_addr().unwrap();
    cfg.bind_addr = addr.to_string();
    cfg.advertise_addr = addr.to_string();
    cfg.udp_discovery = false;
    let config = Arc::new(cfg);
    let http = reqwest::Client::builder()
        .no_proxy()
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_millis(config.upstream_connect_timeout_ms))
        .build()
        .unwrap();
    let metrics = Arc::new(Metrics::new());
    let mux = TunerMux::new(Arc::clone(&config), http.clone(), Arc::clone(&metrics));
    let lineup = LineupCache::new(Arc::clone(&config), http);
    let app = build_router(AppState {
        config,
        mux: Arc::clone(&mux),
        lineup,
        metrics: Arc::clone(&metrics),
    });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, mux, metrics)
}

fn base_cfg(upstream: SocketAddr, max_tuners: usize, grace_ms: u64) -> Config {
    let mut cfg = Config {
        upstream_url: format!("http://{upstream}"),
        max_tuners,
        ring_capacity_chunks: 32,
        read_chunk_packets: 8,
        prebuffer_chunks: 2,
        grace_period_ms: grace_ms,
        reconnect_initial_ms: 40,
        reconnect_max_ms: 120,
        reconnect_max_attempts: 3,
        upstream_connect_timeout_ms: 500,
        upstream_header_timeout_ms: 500,
        upstream_read_timeout_ms: 250,
        lineup_timeout_ms: 500,
        lineup_error_backoff_ms: 500,
        shutdown_drain_ms: 500,
        ..Config::default()
    };
    cfg.lineup.hide_drm = true;
    cfg
}

async fn read_stream_bytes(url: &str) -> (StatusCode, Vec<u8>) {
    let resp = reqwest::get(url).await.unwrap();
    let status = resp.status();
    if !status.is_success() {
        return (status, Vec::new());
    }
    let mut body = resp.bytes_stream();
    let mut buf = Vec::new();
    while let Some(chunk) = body.next().await {
        buf.extend_from_slice(&chunk.unwrap());
    }
    (status, buf)
}

#[tokio::test]
async fn shared_tuner_serves_four_clients_from_one_upstream_and_omits_dash() {
    let (up, tunes, _) = spawn_mock_upstream_ex(None, None, StatusCode::OK).await;
    let (proxy, _mux, _metrics) = spawn_proxy_with_cfg(base_cfg(up, 2, 2000)).await;

    let lineup: serde_json::Value = reqwest::get(format!("http://{proxy}/lineup.json"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lineup.as_array().unwrap().len(), 1);
    assert_eq!(lineup[0]["GuideNumber"], "2.1");
    assert!(lineup[0].get("DashStreamURL").is_none());

    // Invalid/overflowing duration returns 400 without allocating a tuner.
    let bad = reqwest::get(format!("http://{proxy}/auto/v2.1?duration=1e300"))
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    assert_eq!(tunes.load(Ordering::SeqCst), 0);

    let url = format!("http://{proxy}/auto/v2.1?duration=0.35");
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let u = url.clone();
            tokio::spawn(async move { read_stream_bytes(&u).await })
        })
        .collect();

    for h in handles {
        let (st, bytes) = h.await.unwrap();
        assert_eq!(st, StatusCode::OK);
        assert!(!bytes.is_empty());
        assert_eq!(bytes.len() % TS_PACKET_SIZE, 0);
        for pkt in bytes.chunks_exact(TS_PACKET_SIZE) {
            assert_eq!(pkt[0], TS_SYNC_BYTE);
        }
    }
    assert_eq!(
        tunes.load(Ordering::SeqCst),
        1,
        "must share single upstream tuner"
    );
}

#[tokio::test]
async fn grace_reuse_and_eviction_and_full_rejection() {
    let (up, tunes, _) = spawn_mock_upstream_ex(None, None, StatusCode::OK).await;
    let (proxy, _mux, metrics) = spawn_proxy_with_cfg(base_cfg(up, 2, 5000)).await;

    let (st, b) = read_stream_bytes(&format!("http://{proxy}/auto/v2.1?duration=0.12")).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!b.is_empty());
    assert_eq!(tunes.load(Ordering::SeqCst), 1);

    let (st2, _) = read_stream_bytes(&format!("http://{proxy}/auto/v2.1?duration=0.12")).await;
    assert_eq!(st2, StatusCode::OK);
    assert_eq!(tunes.load(Ordering::SeqCst), 1);
    assert!(metrics.grace_hits.load(Ordering::Relaxed) >= 1);

    let c4 = reqwest::get(format!("http://{proxy}/auto/v4.1?duration=0.6"))
        .await
        .unwrap();
    assert_eq!(c4.status(), StatusCode::OK);
    let c7 = reqwest::get(format!("http://{proxy}/auto/v7.1?duration=0.6"))
        .await
        .unwrap();
    assert_eq!(c7.status(), StatusCode::OK);
    assert!(metrics.grace_evictions.load(Ordering::Relaxed) >= 1);

    let c11 = reqwest::get(format!("http://{proxy}/auto/v11.1?duration=0.2"))
        .await
        .unwrap();
    assert_eq!(c11.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn auto_reconnects_on_upstream_eof() {
    let (up, tunes, _) = spawn_mock_upstream_ex(Some(3), None, StatusCode::OK).await;
    let (proxy, _mux, metrics) = spawn_proxy_with_cfg(base_cfg(up, 2, 1000)).await;

    let (st, bytes) = read_stream_bytes(&format!("http://{proxy}/auto/v2.1?duration=0.45")).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bytes.len() % TS_PACKET_SIZE, 0);
    assert!(
        tunes.load(Ordering::SeqCst) >= 2,
        "expected transparent upstream reconnect"
    );
    assert!(metrics.upstream_reconnects.load(Ordering::Relaxed) >= 1);
}

#[tokio::test]
async fn empty_200_eof_exhausts_retry_budget() {
    let (up, tunes, _) = spawn_mock_upstream_ex(Some(0), None, StatusCode::OK).await;
    let mut cfg = base_cfg(up, 2, 0);
    cfg.reconnect_max_attempts = 2;
    let (proxy, mux, _) = spawn_proxy_with_cfg(cfg).await;

    let (st, bytes) = tokio::time::timeout(
        Duration::from_secs(3),
        read_stream_bytes(&format!("http://{proxy}/auto/v2.1")),
    )
    .await
    .expect("empty 200+EOF must terminate after retry exhaustion");
    assert_eq!(st, StatusCode::OK);
    assert!(bytes.is_empty());
    // 1 initial attempt + 2 retries = 3 total tunes.
    assert_eq!(tunes.load(Ordering::SeqCst), 3);
    assert_eq!(mux.counts(), (0, 0));
}

#[tokio::test]
async fn stalled_upstream_body_triggers_read_timeout_and_reconnect() {
    let (up, tunes, _) = spawn_mock_upstream_ex(None, Some(2), StatusCode::OK).await;
    let mut cfg = base_cfg(up, 2, 500);
    cfg.upstream_read_timeout_ms = 150;
    let (proxy, _mux, metrics) = spawn_proxy_with_cfg(cfg).await;

    let (st, bytes) = read_stream_bytes(&format!("http://{proxy}/auto/v2.1?duration=0.6")).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!bytes.is_empty());
    assert!(tunes.load(Ordering::SeqCst) >= 2);
    assert!(metrics.upstream_reconnects.load(Ordering::Relaxed) >= 1);
}

#[tokio::test]
async fn lineup_singleflight_and_error_backoff() {
    let (up, _, hits) = spawn_mock_upstream_ex(None, None, StatusCode::OK).await;
    let (proxy, _mux, _) = spawn_proxy_with_cfg(base_cfg(up, 2, 1000)).await;

    let url = format!("http://{proxy}/lineup.json");
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let u = url.clone();
            tokio::spawn(async move {
                let r: serde_json::Value = reqwest::get(&u).await.unwrap().json().await.unwrap();
                r.as_array().unwrap().len()
            })
        })
        .collect();
    for t in tasks {
        assert_eq!(t.await.unwrap(), 1);
    }
    assert_eq!(hits.load(Ordering::SeqCst), 1, "must coalesce cold fetches");

    // Verify failure backoff suppresses repeated upstream hits on outage.
    let (up_err, _, err_hits) =
        spawn_mock_upstream_ex(None, None, StatusCode::SERVICE_UNAVAILABLE).await;
    let (proxy_err, _mux_err, _) = spawn_proxy_with_cfg(base_cfg(up_err, 2, 1000)).await;
    for _ in 0..4 {
        let r: serde_json::Value = reqwest::get(format!("http://{proxy_err}/lineup.json"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(r.as_array().unwrap().len(), 0);
    }
    assert_eq!(
        err_hits.load(Ordering::SeqCst),
        1,
        "backoff must suppress error storm"
    );
}

#[tokio::test]
async fn shutdown_clears_pool_closes_streams_and_rejects_new_clients() {
    let (up, _, _) = spawn_mock_upstream_ex(None, None, StatusCode::OK).await;
    let (proxy, mux, _) = spawn_proxy_with_cfg(base_cfg(up, 2, 5000)).await;

    let stream_task = tokio::spawn({
        let url = format!("http://{proxy}/auto/v2.1");
        async move { read_stream_bytes(&url).await }
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(mux.counts().0, 1);

    mux.shutdown();
    assert_eq!(mux.counts(), (0, 0));
    assert!(mux.is_shutting_down());

    let (st, _) = tokio::time::timeout(Duration::from_secs(2), stream_task)
        .await
        .expect("live stream must close immediately on shutdown")
        .unwrap();
    assert_eq!(st, StatusCode::OK);

    let rejected = reqwest::get(format!("http://{proxy}/auto/v4.1"))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[cfg(unix)]
#[tokio::test]
async fn filtered_stream_shuts_down_cleanly() {
    let pid_file = std::env::temp_dir().join(format!(
        "hdhr_proxy_filter_test_{}_{}.pid",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let script = format!("echo $$ > '{}'; exec cat", pid_file.display());
    let (up, _, _) = spawn_mock_upstream_ex(None, None, StatusCode::OK).await;
    let mut cfg = base_cfg(up, 2, 0);
    cfg.stream_filter = Some(StreamFilterConfig {
        program: "sh".to_string(),
        args: vec!["-c".to_string(), script],
    });
    let (proxy, mux, _) = spawn_proxy_with_cfg(cfg).await;

    let (st, bytes) = read_stream_bytes(&format!("http://{proxy}/auto/v2.1?duration=0.25")).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!bytes.is_empty());
    assert_eq!(bytes.len() % TS_PACKET_SIZE, 0);

    // Wait briefly and confirm the actual child PID exited (not detached/leaked).
    let child_pid: i32 = std::fs::read_to_string(&pid_file)
        .expect("filter script must record its PID")
        .trim()
        .parse()
        .expect("valid PID");
    let _ = std::fs::remove_file(&pid_file);

    let mut exited = false;
    for _ in 0..20 {
        let status = std::process::Command::new("kill")
            .args(["-0", &child_pid.to_string()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        if !status.success() {
            exited = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(exited, "filter child process PID {child_pid} leaked");
    assert_eq!(mux.counts(), (0, 0));
}

#[cfg(unix)]
#[tokio::test]
async fn silent_filter_hits_independent_stdout_timeout() {
    let (up, tunes, _) = spawn_mock_upstream_ex(None, None, StatusCode::OK).await;
    let mut cfg = base_cfg(up, 2, 0);
    cfg.upstream_read_timeout_ms = 180;
    cfg.reconnect_max_attempts = 1;
    cfg.stream_filter = Some(StreamFilterConfig {
        program: "sh".to_string(),
        args: vec!["-c".to_string(), "cat > /dev/null".to_string()],
    });
    let (proxy, mux, _) = spawn_proxy_with_cfg(cfg).await;

    let (st, bytes) = tokio::time::timeout(
        Duration::from_secs(4),
        read_stream_bytes(&format!("http://{proxy}/auto/v2.1")),
    )
    .await
    .expect("silent filter must time out on stdout even while upstream sends data");
    assert_eq!(st, StatusCode::OK);
    assert!(bytes.is_empty());
    assert_eq!(tunes.load(Ordering::SeqCst), 2);
    assert_eq!(mux.counts(), (0, 0));
}

#[cfg(unix)]
#[tokio::test]
async fn noisy_filter_cannot_starve_stalled_upstream_timeout() {
    // Upstream stalls immediately after headers; filter continuously floods stdout with zeros.
    let (up, tunes, _) = spawn_mock_upstream_ex(None, Some(0), StatusCode::OK).await;
    let mut cfg = base_cfg(up, 2, 0);
    cfg.upstream_read_timeout_ms = 180;
    cfg.reconnect_max_attempts = 1;
    cfg.stream_filter = Some(StreamFilterConfig {
        program: "sh".to_string(),
        args: vec!["-c".to_string(), "exec yes G".to_string()],
    });
    let (proxy, mux, _) = spawn_proxy_with_cfg(cfg).await;

    let (st, _) = tokio::time::timeout(
        Duration::from_secs(4),
        read_stream_bytes(&format!("http://{proxy}/auto/v2.1")),
    )
    .await
    .expect("continuously readable filter stdout must not starve upstream deadline");
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tunes.load(Ordering::SeqCst), 2);
    assert_eq!(mux.counts(), (0, 0));
}

#[cfg(unix)]
#[tokio::test]
async fn empty_200_eof_with_noisy_filter_exhausts_retries() {
    // Upstream returns 200 OK followed by immediate EOF; filter keeps producing stdout forever.
    let (up, tunes, _) = spawn_mock_upstream_ex(Some(0), None, StatusCode::OK).await;
    let mut cfg = base_cfg(up, 2, 0);
    cfg.upstream_read_timeout_ms = 180;
    cfg.reconnect_max_attempts = 1;
    cfg.stream_filter = Some(StreamFilterConfig {
        program: "sh".to_string(),
        args: vec!["-c".to_string(), "exec yes G".to_string()],
    });
    let (proxy, mux, _) = spawn_proxy_with_cfg(cfg).await;

    let (st, _) = tokio::time::timeout(
        Duration::from_secs(4),
        read_stream_bytes(&format!("http://{proxy}/auto/v2.1")),
    )
    .await
    .expect("drain deadline after upstream EOF must bound noisy filter and exhaust retries");
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tunes.load(Ordering::SeqCst), 2);
    assert_eq!(mux.counts(), (0, 0));
}

#[cfg(unix)]
#[tokio::test]
async fn broken_stdin_noisy_filter_cannot_reset_retries_with_nonempty_upstream() {
    // Upstream streams nonempty TS chunks; filter closes stdin immediately while flooding stdout.
    let (up, tunes, _) = spawn_mock_upstream_ex(None, None, StatusCode::OK).await;
    let mut cfg = base_cfg(up, 2, 0);
    cfg.upstream_read_timeout_ms = 180;
    cfg.reconnect_max_attempts = 1;
    cfg.stream_filter = Some(StreamFilterConfig {
        program: "sh".to_string(),
        args: vec!["-c".to_string(), "exec <&-; exec yes G".to_string()],
    });
    let (proxy, mux, _) = spawn_proxy_with_cfg(cfg).await;

    let (st, _) = tokio::time::timeout(
        Duration::from_secs(4),
        read_stream_bytes(&format!("http://{proxy}/auto/v2.1")),
    )
    .await
    .expect("broken stdin with noisy filter must exhaust retries even with nonempty upstream");
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tunes.load(Ordering::SeqCst), 2);
    assert_eq!(mux.counts(), (0, 0));
}

#[cfg(unix)]
#[tokio::test]
async fn filter_accepting_initial_input_then_stalling_stdin_exhausts_retries() {
    // Serve large 64 KiB+ aligned TS chunks so the child's stdin pipe fills immediately after
    // it consumes its initial read and stops draining stdin while flooding stdout.
    let tunes = Arc::new(AtomicUsize::new(0));
    let tunes_srv = Arc::clone(&tunes);
    let app = Router::new().route(
        "/auto/{ch}",
        get(move || {
            let tunes_srv = Arc::clone(&tunes_srv);
            async move {
                tunes_srv.fetch_add(1, Ordering::SeqCst);
                let stream = unfold(0u64, |seq| async move {
                    if seq > 0 {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    // 400 * 188 = 75,200 bytes (> 64 KiB pipe buffer).
                    let chunk = synthetic_ts_chunk((seq.wrapping_mul(8) & 0x0F) as u8, 400);
                    Some((Ok::<Bytes, std::io::Error>(chunk), seq + 1))
                });
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "video/mp2t")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut cfg = base_cfg(up, 2, 0);
    cfg.upstream_read_timeout_ms = 180;
    cfg.reconnect_max_attempts = 1;
    cfg.stream_filter = Some(StreamFilterConfig {
        program: "sh".to_string(),
        // Read 188 bytes (initial progress), then never read stdin again while flooding stdout.
        args: vec![
            "-c".to_string(),
            "dd bs=188 count=1 2>/dev/null; exec yes G".to_string(),
        ],
    });
    let (proxy, mux, _) = spawn_proxy_with_cfg(cfg).await;

    let (st, bytes) = tokio::time::timeout(
        Duration::from_secs(4),
        read_stream_bytes(&format!("http://{proxy}/auto/v2.1")),
    )
    .await
    .expect("filter that accepts initial input then stalls stdin must exhaust retries");
    assert_eq!(st, StatusCode::OK);
    assert!(!bytes.is_empty());
    assert_eq!(tunes.load(Ordering::SeqCst), 2);
    assert_eq!(mux.counts(), (0, 0));
}

#[cfg(unix)]
#[tokio::test]
async fn filter_exiting_nonzero_after_upstream_eof_exhausts_retries() {
    // Finite upstream sends 8 TS chunks then EOF; filter forwards input then exits 1.
    let (up, tunes, _) = spawn_mock_upstream_ex(Some(8), None, StatusCode::OK).await;
    let mut cfg = base_cfg(up, 2, 0);
    cfg.upstream_read_timeout_ms = 500;
    cfg.reconnect_max_attempts = 1;
    cfg.stream_filter = Some(StreamFilterConfig {
        program: "sh".to_string(),
        args: vec!["-c".to_string(), "cat; exit 1".to_string()],
    });
    let (proxy, mux, _) = spawn_proxy_with_cfg(cfg).await;

    let (st, bytes) = tokio::time::timeout(
        Duration::from_secs(4),
        read_stream_bytes(&format!("http://{proxy}/auto/v2.1")),
    )
    .await
    .expect("nonzero filter exit after upstream EOF must exhaust retries");
    assert_eq!(st, StatusCode::OK);
    assert!(!bytes.is_empty());
    assert_eq!(tunes.load(Ordering::SeqCst), 2);
    assert_eq!(mux.counts(), (0, 0));
}

#[cfg(unix)]
#[tokio::test]
async fn truncated_upstream_with_filter_does_not_reset_retries() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let tunes = Arc::new(AtomicUsize::new(0));
    let tunes_srv = Arc::clone(&tunes);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let tunes_srv = Arc::clone(&tunes_srv);
            tokio::spawn(async move {
                let mut req_buf = [0u8; 1024];
                let _ = sock.read(&mut req_buf).await;
                tunes_srv.fetch_add(1, Ordering::SeqCst);
                let body = synthetic_ts_chunk(0, 8);
                let hdr = "HTTP/1.1 200 OK\r\nContent-Type: video/mp2t\r\nContent-Length: 1000000\r\nConnection: close\r\n\r\n";
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&body).await;
                let _ = sock.flush().await;
                // Delay truncation close to the 250ms stdout inactivity deadline so a stale
                // out_sleep would kill the filter before its post-EOF flush finishes.
                tokio::time::sleep(Duration::from_millis(170)).await;
                drop(sock); // Truncate mid-body to trigger stream.next() -> Some(Err(_))
            });
        }
    });

    let mut cfg = base_cfg(up, 2, 0);
    cfg.upstream_read_timeout_ms = 250;
    cfg.reconnect_max_attempts = 1;
    cfg.stream_filter = Some(StreamFilterConfig {
        program: "sh".to_string(),
        // Buffer all stdin until EOF, pause 120ms (past the old out_sleep but inside the fresh
        // 250ms drain_sleep), then flush buffered output to stdout before exiting 0.
        args: vec![
            "-c".to_string(),
            "tmp=$(mktemp); cat > \"$tmp\"; sleep 0.12; cat \"$tmp\"; rc=$?; rm -f \"$tmp\"; exit $rc"
                .to_string(),
        ],
    });
    let (proxy, mux, _) = spawn_proxy_with_cfg(cfg).await;

    let (st, bytes) = tokio::time::timeout(
        Duration::from_secs(4),
        read_stream_bytes(&format!("http://{proxy}/auto/v2.1")),
    )
    .await
    .expect("truncated upstream response with filter must exhaust retries");
    assert_eq!(st, StatusCode::OK);
    assert!(bytes.len() >= 8 * TS_PACKET_SIZE);
    assert_eq!(tunes.load(Ordering::SeqCst), 2);
    assert_eq!(mux.counts(), (0, 0));
}

#[tokio::test]
async fn udp_discovery_round_trip() {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = sock.local_addr().unwrap();
    let dev_id = make_valid_device_id(0x10F0_0000);
    let metrics = Arc::new(Metrics::new());
    let task = tokio::spawn(run_udp_responder(
        sock,
        dev_id,
        4,
        "http://127.0.0.1:5004".to_string(),
        Arc::clone(&metrics),
    ));

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let req = DiscoveryPacket::build_discover_request(DEVICE_TYPE_TUNER, DEVICE_ID_WILDCARD)
        .encode()
        .unwrap();
    client.send_to(&req, server_addr).await.unwrap();

    let mut buf = [0u8; 1024];
    let (n, _) = tokio::time::timeout(Duration::from_secs(2), client.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let reply = DiscoveryPacket::decode(&buf[..n]).unwrap();
    assert_eq!(reply.packet_type, HDHR_DISCOVER_RPY);
    assert_eq!(reply.get_u32(TAG_DEVICE_ID), Some(dev_id));
    assert_eq!(metrics.udp_discoveries.load(Ordering::Relaxed), 1);
    task.abort();
}

#[tokio::test]
async fn lineup_scan_post_status_xml_and_device_auth_passthrough() {
    use axum::extract::RawQuery;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use std::sync::atomic::AtomicBool;

    let scanned = Arc::new(AtomicBool::new(false));
    let saw_headers = Arc::new(AtomicBool::new(false));
    let scanned_lineup = Arc::clone(&scanned);
    let scanned_status = Arc::clone(&scanned);
    let scanned_post = Arc::clone(&scanned);
    let saw_headers_post = Arc::clone(&saw_headers);

    let app = Router::new()
        .route(
            "/discover.json",
            get(|| async {
                Json(serde_json::json!({
                    "FriendlyName": "Upstream HDHR",
                    "DeviceID": "10800001",
                    "DeviceAuth": "test-auth-token"
                }))
            }),
        )
        .route(
            "/lineup_status.json",
            get(move || {
                let s = Arc::clone(&scanned_status);
                async move {
                    Json(serde_json::json!({
                        "ScanInProgress": if s.load(Ordering::SeqCst) { 1 } else { 0 },
                        "ScanPossible": 1,
                        "Source": "Antenna",
                        "SourceList": ["Antenna", "Cable"]
                    }))
                }
            }),
        )
        .route(
            "/lineup.json",
            get(move || {
                let s = Arc::clone(&scanned_lineup);
                async move {
                    if s.load(Ordering::SeqCst) {
                        Json(serde_json::json!([
                            {"GuideNumber":"2.1","GuideName":"CBS","VideoCodec":"MPEG2","AudioCodec":"AC3","HD":1,"Favorite":1,"DRM":0,"SignalStrength":87,"SignalQuality":77,"URL":"http://mock/auto/v2.1","DashStreamURL":"http://mock/auto/v2.1?format=dashstream"},
                            {"GuideNumber":"4.1","GuideName":"NBC","VideoCodec":"MPEG2","AudioCodec":"AC3","HD":1,"Favorite":1,"DRM":0,"SignalStrength":86,"SignalQuality":77,"URL":"http://mock/auto/v4.1"}
                        ]))
                    } else {
                        Json(serde_json::json!([
                            {"GuideNumber":"2.1","GuideName":"CBS","VideoCodec":"MPEG2","AudioCodec":"AC3","HD":1,"Favorite":1,"DRM":0,"SignalStrength":87,"SignalQuality":77,"URL":"http://mock/auto/v2.1","DashStreamURL":"http://mock/auto/v2.1?format=dashstream"}
                        ]))
                    }
                }
            }),
        )
        .route(
            "/lineup.post",
            post(move |headers: HeaderMap, RawQuery(q): RawQuery| {
                let s = Arc::clone(&scanned_post);
                let h = Arc::clone(&saw_headers_post);
                async move {
                    if headers.contains_key("origin") && headers.contains_key("referer") {
                        h.store(true, Ordering::SeqCst);
                    }
                    if q.as_deref().unwrap_or("").contains("scan=start") {
                        s.store(true, Ordering::SeqCst);
                    }
                    (StatusCode::OK, "ok")
                }
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut cfg = base_cfg(up, 2, 0);
    cfg.lineup_cache_ttl_secs = 60;
    let (proxy, _mux, _metrics) = spawn_proxy_with_cfg(cfg).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. discover.json exposes upstream DeviceAuth.
    let disc: serde_json::Value = client
        .get(format!("http://{proxy}/discover.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(disc["DeviceAuth"], "test-auth-token");

    // 2. lineup_status.json proxies ScanPossible=1.
    let st_json: serde_json::Value = client
        .get(format!("http://{proxy}/lineup_status.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(st_json["ScanPossible"], 1);
    assert_eq!(st_json["ScanInProgress"], 0);

    // 3. Initial lineup.json caches 1 channel with SignalStrength/SignalQuality preserved.
    let before: serde_json::Value = client
        .get(format!("http://{proxy}/lineup.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(before.as_array().unwrap().len(), 1);
    assert_eq!(before[0]["SignalStrength"], 87);
    assert_eq!(before[0]["SignalQuality"], 77);
    assert!(before[0].get("DashStreamURL").is_none());

    // 4. Unsupported query on lineup.post is rejected with 400.
    let bad = client
        .post(format!("http://{proxy}/lineup.post?bad=1"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

    // 5. Valid scan=start forwards Origin+Referer and invalidates LineupCache immediately.
    let ok = client
        .post(format!(
            "http://{proxy}/lineup.post?scan=start&source=Antenna"
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    assert!(saw_headers.load(Ordering::SeqCst));

    let after: serde_json::Value = client
        .get(format!("http://{proxy}/lineup.json"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(after.as_array().unwrap().len(), 2);

    // 6. lineup.xml includes both programs and omits DashStreamURL.
    let xml = client
        .get(format!("http://{proxy}/lineup.xml"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(xml.contains("<GuideNumber>2.1</GuideNumber>"));
    assert!(xml.contains("<GuideNumber>4.1</GuideNumber>"));
    assert!(!xml.contains("DashStreamURL"));
}

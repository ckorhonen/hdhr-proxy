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

use hdhr_proxy::config::Config;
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
    drop_after_chunks: Option<usize>,
}

async fn mock_stream(State(state): State<MockUpstream>) -> Response {
    state.tunes.fetch_add(1, Ordering::SeqCst);
    let drop_after = state.drop_after_chunks;
    let stream = unfold((0u64, drop_after), |(seq, drop_after)| async move {
        if let Some(limit) = drop_after {
            if seq as usize >= limit {
                return None;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        let chunk = synthetic_ts_chunk((seq.wrapping_mul(8) & 0x0F) as u8, 8);
        Some((Ok::<Bytes, std::io::Error>(chunk), (seq + 1, drop_after)))
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "video/mp2t")
        .body(Body::from_stream(stream))
        .unwrap()
}

async fn mock_lineup() -> impl IntoResponse {
    Json(serde_json::json!([
        {"GuideNumber":"2.1","GuideName":"CBS","VideoCodec":"MPEG2","AudioCodec":"AC3","HD":1,"Favorite":1,"DRM":0,"URL":"http://mock/auto/v2.1"},
        {"GuideNumber":"102.1","GuideName":"CBS3","VideoCodec":"HEVC","AudioCodec":"AC4","HD":1,"Favorite":1,"DRM":1,"URL":"http://mock/auto/v102.1"}
    ]))
}

async fn spawn_mock_upstream(drop_after_chunks: Option<usize>) -> (SocketAddr, Arc<AtomicUsize>) {
    let tunes = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/auto/{ch}", get(mock_stream))
        .route("/lineup.json", get(mock_lineup))
        .with_state(MockUpstream {
            tunes: Arc::clone(&tunes),
            drop_after_chunks,
        });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, tunes)
}

async fn spawn_proxy(
    upstream: SocketAddr,
    max_tuners: usize,
    grace_ms: u64,
) -> (SocketAddr, Arc<Metrics>) {
    let listener = bind_tuned_listener("127.0.0.1:0".parse().unwrap(), 262_144).unwrap();
    let addr = listener.local_addr().unwrap();
    let mut cfg = Config {
        upstream_url: format!("http://{upstream}"),
        bind_addr: addr.to_string(),
        advertise_addr: addr.to_string(),
        max_tuners,
        ring_capacity_chunks: 32,
        read_chunk_packets: 8,
        prebuffer_chunks: 2,
        grace_period_ms: grace_ms,
        reconnect_initial_ms: 50,
        reconnect_max_ms: 200,
        reconnect_max_attempts: 4,
        udp_discovery: false,
        ..Config::default()
    };
    cfg.lineup.hide_drm = true;
    let config = Arc::new(cfg);
    let http = reqwest::Client::builder()
        .tcp_nodelay(true)
        .build()
        .unwrap();
    let metrics = Arc::new(Metrics::new());
    let mux = TunerMux::new(Arc::clone(&config), http.clone(), Arc::clone(&metrics));
    let lineup = LineupCache::new(Arc::clone(&config), http);
    let app = build_router(AppState {
        config,
        mux,
        lineup,
        metrics: Arc::clone(&metrics),
    });
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, metrics)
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
async fn shared_tuner_serves_four_clients_from_one_upstream() {
    let (up, tunes) = spawn_mock_upstream(None).await;
    let (proxy, _metrics) = spawn_proxy(up, 2, 2000).await;

    // Verify DRM filtering on /lineup.json.
    let lineup: serde_json::Value = reqwest::get(format!("http://{proxy}/lineup.json"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(lineup.as_array().unwrap().len(), 1);
    assert_eq!(lineup[0]["GuideNumber"], "2.1");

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
    let (up, tunes) = spawn_mock_upstream(None).await;
    let (proxy, metrics) = spawn_proxy(up, 2, 5000).await;

    // 1. Tune 2.1 briefly, disconnect, reconnect within grace -> still 1 tune.
    let (st, b) = read_stream_bytes(&format!("http://{proxy}/auto/v2.1?duration=0.12")).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!b.is_empty());
    assert_eq!(tunes.load(Ordering::SeqCst), 1);

    let (st2, _) = read_stream_bytes(&format!("http://{proxy}/auto/v2.1?duration=0.12")).await;
    assert_eq!(st2, StatusCode::OK);
    assert_eq!(tunes.load(Ordering::SeqCst), 1);
    assert!(metrics.grace_hits.load(Ordering::Relaxed) >= 1);

    // 2. Now 2.1 is in grace. Tune 4.1 (slot 2), then 7.1 (evicts grace slot 2.1!).
    let c4 = reqwest::get(format!("http://{proxy}/auto/v4.1?duration=0.6"))
        .await
        .unwrap();
    assert_eq!(c4.status(), StatusCode::OK);
    let c7 = reqwest::get(format!("http://{proxy}/auto/v7.1?duration=0.6"))
        .await
        .unwrap();
    assert_eq!(c7.status(), StatusCode::OK);
    assert!(metrics.grace_evictions.load(Ordering::Relaxed) >= 1);

    // 3. Both slots are now ACTIVE (4.1 & 7.1). Requesting 11.1 must return 503.
    let c11 = reqwest::get(format!("http://{proxy}/auto/v11.1?duration=0.2"))
        .await
        .unwrap();
    assert_eq!(c11.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn auto_reconnects_on_upstream_eof() {
    let (up, tunes) = spawn_mock_upstream(Some(3)).await;
    let (proxy, metrics) = spawn_proxy(up, 2, 1000).await;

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

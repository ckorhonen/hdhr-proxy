use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Path, Query, RawQuery, State};
use axum::http::{header, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use futures_util::stream::unfold;
use serde::{Deserialize, Serialize};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::TcpListener;
use tracing::{info, warn};

use crate::config::Config;
use crate::lineup::{resolve_channel, LineupCache, LineupEntry};
use crate::metrics::{Metrics, MetricsSnapshot};
use crate::mux::TunerMux;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub mux: Arc<TunerMux>,
    pub lineup: Arc<LineupCache>,
    pub metrics: Arc<Metrics>,
}

#[derive(Debug, Serialize)]
struct DiscoverJson {
    #[serde(rename = "FriendlyName")]
    friendly_name: String,
    #[serde(rename = "ModelNumber")]
    model_number: String,
    #[serde(rename = "FirmwareName")]
    firmware_name: String,
    #[serde(rename = "FirmwareVersion")]
    firmware_version: String,
    #[serde(rename = "DeviceID")]
    device_id: String,
    #[serde(rename = "DeviceAuth", skip_serializing_if = "Option::is_none")]
    device_auth: Option<String>,
    #[serde(rename = "BaseURL")]
    base_url: String,
    #[serde(rename = "LineupURL")]
    lineup_url: String,
    #[serde(rename = "TunerCount")]
    tuner_count: usize,
}

#[derive(Debug, Serialize)]
struct StatsJson {
    active_tuners: usize,
    grace_tuners: usize,
    max_tuners: usize,
    metrics: MetricsSnapshot,
}

#[derive(Debug, Deserialize)]
struct StreamQuery {
    duration: Option<f64>,
}

pub fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

pub fn build_device_xml(base_url: &str, friendly_name: &str, device_id: &str) -> String {
    let base = xml_escape(base_url);
    let name = xml_escape(friendly_name);
    let id = xml_escape(device_id);
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion><major>1</major><minor>0</minor></specVersion>
  <URLBase>{base}</URLBase>
  <device>
    <deviceType>urn:schemas-upnp-org:device:MediaServer:1</deviceType>
    <friendlyName>{name}</friendlyName>
    <manufacturer>SiliconDust</manufacturer>
    <modelName>HDHR5-4K</modelName>
    <modelNumber>HDHR5-4K</modelNumber>
    <serialNumber>{id}</serialNumber>
    <UDN>uuid:{id}</UDN>
  </device>
</root>"#
    )
}

fn parse_deadline(duration_opt: Option<f64>) -> Result<Option<Instant>, &'static str> {
    let Some(d) = duration_opt else {
        return Ok(None);
    };
    if !d.is_finite() || d <= 0.0 {
        return Err("duration must be a positive finite number\n");
    }
    let dur = Duration::try_from_secs_f64(d).map_err(|_| "duration out of supported range\n")?;
    let deadline = Instant::now()
        .checked_add(dur)
        .ok_or("duration overflows clock range\n")?;
    Ok(Some(deadline))
}

pub fn build_lineup_xml(entries: &[LineupEntry]) -> String {
    let mut xml =
        String::from("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n<Lineup>");
    for e in entries {
        xml.push_str("<Program>");
        xml.push_str(&format!(
            "<GuideNumber>{}</GuideNumber><GuideName>{}</GuideName>",
            xml_escape(&e.guide_number),
            xml_escape(&e.guide_name)
        ));
        if let Some(ref vc) = e.video_codec {
            xml.push_str(&format!("<VideoCodec>{}</VideoCodec>", xml_escape(vc)));
        }
        if let Some(ref ac) = e.audio_codec {
            xml.push_str(&format!("<AudioCodec>{}</AudioCodec>", xml_escape(ac)));
        }
        if let Some(hd) = e.hd {
            xml.push_str(&format!("<HD>{hd}</HD>"));
        }
        if let Some(fav) = e.favorite {
            xml.push_str(&format!("<Favorite>{fav}</Favorite>"));
        }
        if let Some(drm) = e.drm {
            xml.push_str(&format!("<DRM>{drm}</DRM>"));
        }
        if let Some(ss) = e.signal_strength {
            xml.push_str(&format!("<SignalStrength>{ss}</SignalStrength>"));
        }
        if let Some(sq) = e.signal_quality {
            xml.push_str(&format!("<SignalQuality>{sq}</SignalQuality>"));
        }
        xml.push_str(&format!("<URL>{}</URL>", xml_escape(&e.url)));
        xml.push_str("</Program>\n");
    }
    xml.push_str("</Lineup>");
    xml
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/discover.json", get(discover_json))
        .route("/lineup.json", get(lineup_json))
        .route("/lineup.xml", get(lineup_xml))
        .route("/lineup_status.json", get(lineup_status_json))
        .route("/lineup.post", post(lineup_post))
        .route("/status.json", get(status_json))
        .route("/device.xml", get(device_xml))
        .route("/auto/{channel}", get(stream_channel))
        .route("/tuner/{channel}", get(stream_channel))
        .route("/healthz", get(healthz))
        .route("/api/stats", get(api_stats))
        .route("/metrics", get(prometheus_metrics))
        .fallback(unhandled_request)
        .with_state(state)
}

/// Binds a tuned TCP listener (`SO_REUSEADDR`, `TCP_NODELAY`, configurable `SO_SNDBUF`).
pub fn bind_tuned_listener(addr: SocketAddr, sndbuf_bytes: usize) -> std::io::Result<TcpListener> {
    let domain = if addr.is_ipv6() {
        Domain::IPV6
    } else {
        Domain::IPV4
    };
    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_reuse_address(true)?;
    sock.set_nodelay(true)?;
    if sndbuf_bytes > 0 {
        let _ = sock.set_send_buffer_size(sndbuf_bytes);
    }
    sock.bind(&addr.into())?;
    sock.listen(128)?;
    sock.set_nonblocking(true)?;
    let std_listener: std::net::TcpListener = sock.into();
    TcpListener::from_std(std_listener)
}

async fn discover_json(State(state): State<AppState>) -> Json<DiscoverJson> {
    let base = state.config.base_url();
    let device_auth = state.lineup.device_auth().await;
    info!(
        has_device_auth = device_auth.is_some(),
        "served discover.json"
    );
    Json(DiscoverJson {
        friendly_name: state.config.friendly_name.clone(),
        model_number: "HDHR5-4K".to_string(),
        firmware_name: "hdhr-proxy".to_string(),
        firmware_version: env!("CARGO_PKG_VERSION").to_string(),
        device_id: state.config.device_id.clone(),
        device_auth,
        lineup_url: format!("{base}/lineup.json"),
        base_url: base,
        tuner_count: state.config.max_tuners,
    })
}

async fn lineup_json(State(state): State<AppState>, uri: Uri) -> impl IntoResponse {
    let entries = state.lineup.get().await;
    info!(%uri, count = entries.len(), "served lineup.json");
    Json(entries)
}

async fn lineup_xml(State(state): State<AppState>) -> Response {
    let entries = state.lineup.get().await;
    info!(count = entries.len(), "served lineup.xml");
    let xml = build_lineup_xml(&entries);
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml; charset=utf-8")],
        xml,
    )
        .into_response()
}

async fn lineup_status_json(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.lineup.lineup_status().await)
}

async fn lineup_post(State(state): State<AppState>, RawQuery(raw_query): RawQuery) -> Response {
    let query = raw_query.unwrap_or_default();
    match state.lineup.post_lineup(&query).await {
        Ok((status_code, content_type, body)) => {
            info!(%query, status = status_code, "proxied lineup.post");
            let status = StatusCode::from_u16(status_code).unwrap_or(StatusCode::BAD_GATEWAY);
            (status, [(header::CONTENT_TYPE, content_type)], body).into_response()
        }
        Err((msg, status_code)) => {
            let status = StatusCode::from_u16(status_code).unwrap_or(StatusCode::BAD_REQUEST);
            warn!(%query, status = status_code, %msg, "rejected or failed lineup.post");
            (status, format!("{msg}\n")).into_response()
        }
    }
}

async fn unhandled_request(method: Method, uri: Uri) -> Response {
    warn!(%method, %uri, "unhandled HTTP request");
    (StatusCode::NOT_FOUND, "not found\n").into_response()
}

async fn status_json(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.mux.status_json())
}

async fn device_xml(State(state): State<AppState>) -> Response {
    let xml = build_device_xml(
        &state.config.base_url(),
        &state.config.friendly_name,
        &state.config.device_id,
    );
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml; charset=utf-8")],
        xml,
    )
        .into_response()
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, "ok\n")
}

async fn api_stats(State(state): State<AppState>) -> Json<StatsJson> {
    let (active_tuners, grace_tuners) = state.mux.counts();
    Json(StatsJson {
        active_tuners,
        grace_tuners,
        max_tuners: state.config.max_tuners,
        metrics: state.metrics.snapshot(),
    })
}

async fn prometheus_metrics(State(state): State<AppState>) -> Response {
    let (active, grace) = state.mux.counts();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.metrics.to_prometheus(active, grace),
    )
        .into_response()
}

async fn stream_channel(
    State(state): State<AppState>,
    Path(raw_channel): Path<String>,
    Query(query): Query<StreamQuery>,
) -> Response {
    let channel = resolve_channel(&raw_channel, &state.config.lineup);
    if channel.is_empty() || channel.len() > 16 {
        return (StatusCode::BAD_REQUEST, "invalid channel\n").into_response();
    }

    let deadline = match parse_deadline(query.duration) {
        Ok(dl) => dl,
        Err(msg) => return (StatusCode::BAD_REQUEST, msg).into_response(),
    };

    let Some(lease) = state.mux.subscribe(&channel) else {
        return (StatusCode::SERVICE_UNAVAILABLE, "all tuners busy\n").into_response();
    };

    let metrics = Arc::clone(&state.metrics);

    let stream = unfold(
        (lease, deadline, metrics),
        |(mut lease, deadline, metrics)| async move {
            if let Some(dl) = deadline {
                if Instant::now() >= dl {
                    return None;
                }
            }
            let next = if let Some(dl) = deadline {
                let rem = dl.saturating_duration_since(Instant::now());
                match tokio::time::timeout(rem, lease.reader.next_chunk()).await {
                    Ok(v) => v,
                    Err(_) => return None,
                }
            } else {
                lease.reader.next_chunk().await
            };

            let (chunk, overrun): (Bytes, bool) = next?;
            if overrun {
                metrics.client_overruns.fetch_add(1, Ordering::Relaxed);
            }
            metrics
                .bytes_out
                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
            Some((
                Ok::<Bytes, std::io::Error>(chunk),
                (lease, deadline, metrics),
            ))
        },
    );

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "video/mp2t")
        .header(header::CACHE_CONTROL, "no-cache")
        .header("Access-Control-Allow-Origin", "*")
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn device_xml_escapes_reserved_chars() {
        let xml = build_device_xml(
            "http://192.168.1.10:5004",
            "Living Room & Kitchen <\"A&B\">",
            "10F00005",
        );
        assert!(xml.contains("Living Room &amp; Kitchen &lt;&quot;A&amp;B&quot;&gt;"));
        assert!(!xml.contains("Living Room & Kitchen"));
    }

    #[test]
    fn parse_deadline_rejects_invalid_or_overflowing_values() {
        assert!(parse_deadline(None).unwrap().is_none());
        assert!(parse_deadline(Some(1.5)).unwrap().is_some());
        assert!(parse_deadline(Some(0.0)).is_err());
        assert!(parse_deadline(Some(-5.0)).is_err());
        assert!(parse_deadline(Some(f64::NAN)).is_err());
        assert!(parse_deadline(Some(f64::INFINITY)).is_err());
        assert!(parse_deadline(Some(1e300)).is_err());
    }
}

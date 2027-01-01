use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;

/// Lock-free runtime telemetry counters.
#[derive(Debug, Default)]
pub struct Metrics {
    pub bytes_in: AtomicU64,
    pub bytes_out: AtomicU64,
    pub ts_packets: AtomicU64,
    pub ts_tei_errors: AtomicU64,
    pub ts_cc_errors: AtomicU64,
    pub ts_sync_losses: AtomicU64,
    pub client_connects: AtomicU64,
    pub client_disconnects: AtomicU64,
    pub client_overruns: AtomicU64,
    pub upstream_tunes: AtomicU64,
    pub upstream_reconnects: AtomicU64,
    pub grace_hits: AtomicU64,
    pub grace_evictions: AtomicU64,
    pub tuner_rejections: AtomicU64,
    pub udp_discoveries: AtomicU64,
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricsSnapshot {
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub ts_packets: u64,
    pub ts_tei_errors: u64,
    pub ts_cc_errors: u64,
    pub ts_sync_losses: u64,
    pub client_connects: u64,
    pub client_disconnects: u64,
    pub client_overruns: u64,
    pub upstream_tunes: u64,
    pub upstream_reconnects: u64,
    pub grace_hits: u64,
    pub grace_evictions: u64,
    pub tuner_rejections: u64,
    pub udp_discoveries: u64,
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        let r = |c: &AtomicU64| c.load(Ordering::Relaxed);
        MetricsSnapshot {
            bytes_in: r(&self.bytes_in),
            bytes_out: r(&self.bytes_out),
            ts_packets: r(&self.ts_packets),
            ts_tei_errors: r(&self.ts_tei_errors),
            ts_cc_errors: r(&self.ts_cc_errors),
            ts_sync_losses: r(&self.ts_sync_losses),
            client_connects: r(&self.client_connects),
            client_disconnects: r(&self.client_disconnects),
            client_overruns: r(&self.client_overruns),
            upstream_tunes: r(&self.upstream_tunes),
            upstream_reconnects: r(&self.upstream_reconnects),
            grace_hits: r(&self.grace_hits),
            grace_evictions: r(&self.grace_evictions),
            tuner_rejections: r(&self.tuner_rejections),
            udp_discoveries: r(&self.udp_discoveries),
        }
    }

    pub fn to_prometheus(&self, active_tuners: usize, grace_tuners: usize) -> String {
        let s = self.snapshot();
        format!(
            concat!(
                "# TYPE hdhr_proxy_bytes_in_total counter\n",
                "hdhr_proxy_bytes_in_total {}\n",
                "# TYPE hdhr_proxy_bytes_out_total counter\n",
                "hdhr_proxy_bytes_out_total {}\n",
                "# TYPE hdhr_proxy_ts_packets_total counter\n",
                "hdhr_proxy_ts_packets_total {}\n",
                "# TYPE hdhr_proxy_ts_tei_errors_total counter\n",
                "hdhr_proxy_ts_tei_errors_total {}\n",
                "# TYPE hdhr_proxy_ts_cc_errors_total counter\n",
                "hdhr_proxy_ts_cc_errors_total {}\n",
                "# TYPE hdhr_proxy_ts_sync_losses_total counter\n",
                "hdhr_proxy_ts_sync_losses_total {}\n",
                "# TYPE hdhr_proxy_client_connects_total counter\n",
                "hdhr_proxy_client_connects_total {}\n",
                "# TYPE hdhr_proxy_client_disconnects_total counter\n",
                "hdhr_proxy_client_disconnects_total {}\n",
                "# TYPE hdhr_proxy_client_overruns_total counter\n",
                "hdhr_proxy_client_overruns_total {}\n",
                "# TYPE hdhr_proxy_upstream_tunes_total counter\n",
                "hdhr_proxy_upstream_tunes_total {}\n",
                "# TYPE hdhr_proxy_upstream_reconnects_total counter\n",
                "hdhr_proxy_upstream_reconnects_total {}\n",
                "# TYPE hdhr_proxy_grace_hits_total counter\n",
                "hdhr_proxy_grace_hits_total {}\n",
                "# TYPE hdhr_proxy_grace_evictions_total counter\n",
                "hdhr_proxy_grace_evictions_total {}\n",
                "# TYPE hdhr_proxy_tuner_rejections_total counter\n",
                "hdhr_proxy_tuner_rejections_total {}\n",
                "# TYPE hdhr_proxy_udp_discoveries_total counter\n",
                "hdhr_proxy_udp_discoveries_total {}\n",
                "# TYPE hdhr_proxy_active_tuners gauge\n",
                "hdhr_proxy_active_tuners {}\n",
                "# TYPE hdhr_proxy_grace_tuners gauge\n",
                "hdhr_proxy_grace_tuners {}\n",
            ),
            s.bytes_in,
            s.bytes_out,
            s.ts_packets,
            s.ts_tei_errors,
            s.ts_cc_errors,
            s.ts_sync_losses,
            s.client_connects,
            s.client_disconnects,
            s.client_overruns,
            s.upstream_tunes,
            s.upstream_reconnects,
            s.grace_hits,
            s.grace_evictions,
            s.tuner_rejections,
            s.udp_discoveries,
            active_tuners,
            grace_tuners,
        )
    }
}

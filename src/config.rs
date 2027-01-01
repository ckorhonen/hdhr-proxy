use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::discovery::{default_device_id_hex, validate_device_id_hex};

/// Exact MPEG-TS packet length in bytes.
pub const TS_PACKET_SIZE: usize = 188;

/// Default packets per chunk (`174 * 188 = 32,712` bytes, just under 32 KiB).
pub const DEFAULT_READ_CHUNK_PACKETS: usize = 174;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file: {0}")]
    Io(#[from] std::io::Error),
    #[error("failed to parse TOML config: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub upstream_url: String,
    #[serde(default)]
    pub upstream_stream_url: Option<String>,
    pub bind_addr: String,
    pub advertise_addr: String,
    pub device_id: String,
    pub friendly_name: String,
    pub max_tuners: usize,
    pub ring_capacity_chunks: usize,
    pub read_chunk_packets: usize,
    pub prebuffer_chunks: usize,
    pub grace_period_ms: u64,
    pub reconnect_initial_ms: u64,
    pub reconnect_max_ms: u64,
    pub reconnect_max_attempts: u32,
    pub upstream_connect_timeout_ms: u64,
    pub upstream_header_timeout_ms: u64,
    pub upstream_read_timeout_ms: u64,
    pub lineup_timeout_ms: u64,
    pub lineup_error_backoff_ms: u64,
    pub shutdown_drain_ms: u64,
    pub udp_discovery: bool,
    pub udp_bind_addr: String,
    pub tcp_sndbuf_bytes: usize,
    pub lineup_cache_ttl_secs: u64,
    pub lineup: LineupFilterConfig,
    pub stream_filter: Option<StreamFilterConfig>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct LineupFilterConfig {
    pub hide_drm: bool,
    pub favorites_only: bool,
    pub hide_channels: Vec<String>,
    pub allow_channels: Vec<String>,
    pub channel_aliases: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamFilterConfig {
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            upstream_url: "http://192.168.1.50".to_string(),
            upstream_stream_url: None,
            bind_addr: "0.0.0.0:5004".to_string(),
            advertise_addr: "127.0.0.1:5004".to_string(),
            device_id: default_device_id_hex(),
            friendly_name: "HDHomeRun Proxy".to_string(),
            max_tuners: 4,
            ring_capacity_chunks: 512,
            read_chunk_packets: DEFAULT_READ_CHUNK_PACKETS,
            prebuffer_chunks: 16,
            grace_period_ms: 5000,
            reconnect_initial_ms: 250,
            reconnect_max_ms: 2000,
            reconnect_max_attempts: 8,
            upstream_connect_timeout_ms: 5000,
            upstream_header_timeout_ms: 10_000,
            upstream_read_timeout_ms: 10_000,
            lineup_timeout_ms: 5000,
            lineup_error_backoff_ms: 5000,
            shutdown_drain_ms: 5000,
            udp_discovery: true,
            udp_bind_addr: "0.0.0.0:65001".to_string(),
            tcp_sndbuf_bytes: 524_288,
            lineup_cache_ttl_secs: 60,
            lineup: LineupFilterConfig::default(),
            stream_filter: None,
        }
    }
}

impl Config {
    pub fn from_toml_file(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path)?;
        let cfg: Self = toml::from_str(&text)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn normalize(&mut self) {
        self.upstream_url = self.upstream_url.trim_end_matches('/').to_string();
        if let Some(ref mut s) = self.upstream_stream_url {
            *s = s.trim_end_matches('/').to_string();
        }
        self.device_id = self.device_id.trim().to_ascii_uppercase();
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let url = self.upstream_url.trim();
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(ConfigError::Invalid(format!(
                "upstream_url must start with http:// or https://, got '{url}'"
            )));
        }
        if self.max_tuners == 0 || self.max_tuners > 64 {
            return Err(ConfigError::Invalid(format!(
                "max_tuners must be in 1..=64, got {}",
                self.max_tuners
            )));
        }
        if self.ring_capacity_chunks < 4 {
            return Err(ConfigError::Invalid(format!(
                "ring_capacity_chunks must be >= 4, got {}",
                self.ring_capacity_chunks
            )));
        }
        if self.read_chunk_packets == 0 {
            return Err(ConfigError::Invalid(
                "read_chunk_packets must be >= 1".to_string(),
            ));
        }
        if self.prebuffer_chunks > self.ring_capacity_chunks {
            return Err(ConfigError::Invalid(format!(
                "prebuffer_chunks ({}) cannot exceed ring_capacity_chunks ({})",
                self.prebuffer_chunks, self.ring_capacity_chunks
            )));
        }
        if self.reconnect_max_ms < self.reconnect_initial_ms {
            return Err(ConfigError::Invalid(format!(
                "reconnect_max_ms ({}) must be >= reconnect_initial_ms ({})",
                self.reconnect_max_ms, self.reconnect_initial_ms
            )));
        }
        for (name, val) in [
            (
                "upstream_connect_timeout_ms",
                self.upstream_connect_timeout_ms,
            ),
            (
                "upstream_header_timeout_ms",
                self.upstream_header_timeout_ms,
            ),
            ("upstream_read_timeout_ms", self.upstream_read_timeout_ms),
            ("lineup_timeout_ms", self.lineup_timeout_ms),
            ("lineup_error_backoff_ms", self.lineup_error_backoff_ms),
            ("shutdown_drain_ms", self.shutdown_drain_ms),
        ] {
            if val == 0 {
                return Err(ConfigError::Invalid(format!("{name} must be > 0")));
            }
        }
        if !validate_device_id_hex(&self.device_id) {
            return Err(ConfigError::Invalid(format!(
                "device_id '{}' must be 8 hex digits passing the HDHomeRun checksum",
                self.device_id
            )));
        }
        if let Some(ref f) = self.stream_filter {
            if f.program.trim().is_empty() {
                return Err(ConfigError::Invalid(
                    "stream_filter.program cannot be empty".to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Returns the base URL used for MPEG-TS streaming (`/auto/v<ch>`).
    /// Physical HDHomeRun units serve control JSON on port 80 and streams on port 5004.
    /// If `upstream_stream_url` is unset and `upstream_url` has no explicit port (e.g.
    /// `http://192.168.1.50`), port `5004` is appended automatically.
    pub fn upstream_stream_base(&self) -> String {
        if let Some(ref s) = self.upstream_stream_url {
            return s.trim_end_matches('/').to_string();
        }
        let u = self.upstream_url.trim_end_matches('/');
        if let Some((scheme, rest)) = u.split_once("://") {
            let authority = rest.split('/').next().unwrap_or(rest);
            let has_port = if authority.starts_with('[') {
                authority.contains("]:")
            } else {
                authority.contains(':')
            };
            if !has_port && scheme == "http" {
                return format!("{scheme}://{authority}:5004");
            }
        }
        u.to_string()
    }

    pub fn base_url(&self) -> String {
        let addr = self.advertise_addr.trim_end_matches('/');
        if addr.starts_with("http://") || addr.starts_with("https://") {
            addr.to_string()
        } else {
            format!("http://{addr}")
        }
    }

    pub fn stream_base_url(&self) -> String {
        self.base_url()
    }

    pub fn chunk_bytes(&self) -> usize {
        self.read_chunk_packets * TS_PACKET_SIZE
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        let cfg = Config::default();
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.chunk_bytes() % TS_PACKET_SIZE, 0);
    }

    #[test]
    fn example_toml_parses_and_validates() {
        let text = include_str!("../config.example.toml");
        let cfg: Config = toml::from_str(text).expect("example config must parse");
        cfg.validate().expect("example config must validate");
    }

    #[test]
    fn rejects_invalid_device_id() {
        let cfg = Config {
            device_id: "12345678".to_string(),
            ..Config::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn rejects_prebuffer_gt_capacity() {
        let cfg = Config {
            ring_capacity_chunks: 8,
            prebuffer_chunks: 9,
            ..Config::default()
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn derives_upstream_stream_port_5004() {
        let cfg = Config {
            upstream_url: "http://192.168.1.50".to_string(),
            upstream_stream_url: None,
            ..Config::default()
        };
        assert_eq!(cfg.upstream_stream_base(), "http://192.168.1.50:5004");

        let explicit = Config {
            upstream_url: "http://127.0.0.1:18080".to_string(),
            upstream_stream_url: None,
            ..Config::default()
        };
        assert_eq!(explicit.upstream_stream_base(), "http://127.0.0.1:18080");
    }
}

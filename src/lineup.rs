use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tracing::warn;

use crate::config::{Config, LineupFilterConfig};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LineupEntry {
    #[serde(rename = "GuideNumber")]
    pub guide_number: String,
    #[serde(rename = "GuideName")]
    pub guide_name: String,
    #[serde(rename = "VideoCodec", skip_serializing_if = "Option::is_none")]
    pub video_codec: Option<String>,
    #[serde(rename = "AudioCodec", skip_serializing_if = "Option::is_none")]
    pub audio_codec: Option<String>,
    #[serde(rename = "HD", skip_serializing_if = "Option::is_none")]
    pub hd: Option<u8>,
    #[serde(rename = "Favorite", skip_serializing_if = "Option::is_none")]
    pub favorite: Option<u8>,
    #[serde(rename = "DRM", skip_serializing_if = "Option::is_none")]
    pub drm: Option<u8>,
    #[serde(rename = "URL")]
    pub url: String,
    #[serde(rename = "DashStreamURL", skip_serializing_if = "Option::is_none")]
    pub dash_stream_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LineupStatus {
    #[serde(rename = "ScanInProgress")]
    pub scan_in_progress: u8,
    #[serde(rename = "ScanPossible")]
    pub scan_possible: u8,
    #[serde(rename = "Source")]
    pub source: String,
    #[serde(rename = "SourceList")]
    pub source_list: Vec<String>,
}

impl Default for LineupStatus {
    fn default() -> Self {
        Self {
            scan_in_progress: 0,
            scan_possible: 0,
            source: "Antenna".to_string(),
            source_list: vec!["Antenna".to_string()],
        }
    }
}

/// Applies lineup filtering and rewrites every channel URL to point at `stream_base_url`.
pub fn filter_lineup(
    raw: &[LineupEntry],
    filter: &LineupFilterConfig,
    stream_base_url: &str,
) -> Vec<LineupEntry> {
    let base = stream_base_url.trim_end_matches('/');
    let hide_set: BTreeSet<&str> = filter.hide_channels.iter().map(String::as_str).collect();
    let allow_set: BTreeSet<&str> = filter.allow_channels.iter().map(String::as_str).collect();

    let mut out = Vec::with_capacity(raw.len());
    for entry in raw {
        if filter.hide_drm && entry.drm == Some(1) {
            continue;
        }
        if filter.favorites_only && entry.favorite != Some(1) {
            continue;
        }
        if !allow_set.is_empty() && !allow_set.contains(entry.guide_number.as_str()) {
            continue;
        }
        if hide_set.contains(entry.guide_number.as_str()) {
            continue;
        }
        let mut cloned = entry.clone();
        cloned.url = format!("{base}/auto/v{}", entry.guide_number);
        cloned.dash_stream_url = cloned
            .dash_stream_url
            .as_ref()
            .map(|_| format!("{base}/auto/v{}?format=dashstream", entry.guide_number));
        out.push(cloned);
    }

    // If an alias maps a hidden/missing virtual channel, ensure it resolves cleanly.
    for (alias, target) in &filter.channel_aliases {
        if let Some(pos) = out.iter().position(|e| &e.guide_number == alias) {
            out[pos].url = format!("{base}/auto/v{alias}");
        } else if let Some(src) = raw.iter().find(|e| &e.guide_number == target) {
            let mut aliased = src.clone();
            aliased.guide_number = alias.clone();
            aliased.url = format!("{base}/auto/v{alias}");
            out.push(aliased);
        }
    }

    out
}

/// Resolves an incoming virtual channel path segment (e.g. `v2.1` or `2.1`) through aliases.
pub fn resolve_channel(raw_param: &str, filter: &LineupFilterConfig) -> String {
    let ch = raw_param.trim().trim_start_matches(['v', 'V']);
    filter
        .channel_aliases
        .get(ch)
        .cloned()
        .unwrap_or_else(|| ch.to_string())
}

struct CachedLineup {
    fetched_at: Instant,
    entries: Vec<LineupEntry>,
}

pub struct LineupCache {
    config: Arc<Config>,
    http: reqwest::Client,
    cache: RwLock<Option<CachedLineup>>,
}

impl LineupCache {
    pub fn new(config: Arc<Config>, http: reqwest::Client) -> Arc<Self> {
        Arc::new(Self {
            config,
            http,
            cache: RwLock::new(None),
        })
    }

    pub async fn get(&self) -> Vec<LineupEntry> {
        let ttl = Duration::from_secs(self.config.lineup_cache_ttl_secs);
        {
            let guard = self.cache.read().await;
            if let Some(ref c) = *guard {
                if c.fetched_at.elapsed() < ttl {
                    return c.entries.clone();
                }
            }
        }

        let url = format!("{}/lineup.json", self.config.upstream_url);
        match self.http.get(&url).send().await {
            Ok(resp) if resp.status().is_success() => match resp.json::<Vec<LineupEntry>>().await {
                Ok(raw) => {
                    let filtered =
                        filter_lineup(&raw, &self.config.lineup, &self.config.stream_base_url());
                    let mut guard = self.cache.write().await;
                    *guard = Some(CachedLineup {
                        fetched_at: Instant::now(),
                        entries: filtered.clone(),
                    });
                    return filtered;
                }
                Err(e) => warn!("failed to decode upstream lineup.json: {e}"),
            },
            Ok(resp) => warn!(status = %resp.status(), "upstream lineup.json HTTP error"),
            Err(e) => warn!(error = ?e, "failed to fetch upstream lineup.json"),
        }

        // Stale-on-error fallback.
        let guard = self.cache.read().await;
        guard
            .as_ref()
            .map(|c| c.entries.clone())
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Vec<LineupEntry> {
        vec![
            LineupEntry {
                guide_number: "2.1".into(),
                guide_name: "CBS".into(),
                video_codec: Some("MPEG2".into()),
                audio_codec: Some("AC3".into()),
                hd: Some(1),
                favorite: Some(1),
                drm: Some(0),
                url: "http://upstream:5004/auto/v2.1".into(),
                dash_stream_url: None,
            },
            LineupEntry {
                guide_number: "102.1".into(),
                guide_name: "CBS-3".into(),
                video_codec: Some("HEVC".into()),
                audio_codec: Some("AC4".into()),
                hd: Some(1),
                favorite: Some(1),
                drm: Some(1),
                url: "http://upstream:5004/auto/v102.1".into(),
                dash_stream_url: None,
            },
            LineupEntry {
                guide_number: "13.3".into(),
                guide_name: "World".into(),
                video_codec: Some("MPEG2".into()),
                audio_codec: Some("AC3".into()),
                hd: Some(0),
                favorite: Some(0),
                drm: Some(0),
                url: "http://upstream:5004/auto/v13.3".into(),
                dash_stream_url: None,
            },
        ]
    }

    #[test]
    fn filters_drm_favorites_and_rewrites_url() {
        let f = LineupFilterConfig {
            hide_drm: true,
            favorites_only: true,
            ..Default::default()
        };
        let out = filter_lineup(&sample(), &f, "http://192.168.1.10:5004");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].guide_number, "2.1");
        assert_eq!(out[0].url, "http://192.168.1.10:5004/auto/v2.1");
    }

    #[test]
    fn resolves_v_prefix_and_aliases() {
        let mut f = LineupFilterConfig::default();
        f.channel_aliases.insert("7.1".into(), "107.1".into());
        assert_eq!(resolve_channel("v7.1", &f), "107.1");
        assert_eq!(resolve_channel("2.1", &f), "2.1");
    }
}

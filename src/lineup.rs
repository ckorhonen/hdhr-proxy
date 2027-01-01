use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};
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

fn is_target_eligible(entry: &LineupEntry, filter: &LineupFilterConfig) -> bool {
    if filter.hide_drm && entry.drm == Some(1) {
        return false;
    }
    if filter.favorites_only && entry.favorite != Some(1) {
        return false;
    }
    true
}

fn is_explicitly_hidden(guide_number: &str, filter: &LineupFilterConfig) -> bool {
    filter.hide_channels.iter().any(|h| h == guide_number)
}

fn is_guide_allowed(guide_number: &str, filter: &LineupFilterConfig) -> bool {
    let allow_set: BTreeSet<&str> = filter.allow_channels.iter().map(String::as_str).collect();
    if !allow_set.is_empty() && !allow_set.contains(guide_number) {
        return false;
    }
    if is_explicitly_hidden(guide_number, filter) {
        return false;
    }
    true
}

/// Applies lineup filtering and rewrites every channel URL to point at `stream_base_url`.
///
/// Guarantees:
/// - `DashStreamURL` is omitted until native DASH streaming is supported (avoids serving
///   MPEG-TS for a URL advertised as DASH).
/// - Aliases never reintroduce targets excluded by `hide_drm` or `favorites_only`, and
///   always respect `allow_channels`/`hide_channels` on the exposed guide number.
/// - Colliding aliases take the metadata of their resolved target entry.
pub fn filter_lineup(
    raw: &[LineupEntry],
    filter: &LineupFilterConfig,
    stream_base_url: &str,
) -> Vec<LineupEntry> {
    let base = stream_base_url.trim_end_matches('/');
    let raw_by_guide: BTreeMap<&str, &LineupEntry> =
        raw.iter().map(|e| (e.guide_number.as_str(), e)).collect();

    let mut out = Vec::with_capacity(raw.len());
    let mut index_by_guide: BTreeMap<String, usize> = BTreeMap::new();

    for entry in raw {
        if !is_target_eligible(entry, filter) {
            continue;
        }
        if !is_guide_allowed(&entry.guide_number, filter) {
            continue;
        }
        // Skip entries whose guide number is shadowed by an alias; handled below with target metadata.
        if filter.channel_aliases.contains_key(&entry.guide_number) {
            continue;
        }
        let mut cloned = entry.clone();
        cloned.url = format!("{base}/auto/v{}", entry.guide_number);
        cloned.dash_stream_url = None;
        index_by_guide.insert(cloned.guide_number.clone(), out.len());
        out.push(cloned);
    }

    for (alias, target) in &filter.channel_aliases {
        if !is_guide_allowed(alias, filter) {
            continue;
        }
        let Some(src) = raw_by_guide.get(target.as_str()) else {
            continue;
        };
        if !is_target_eligible(src, filter) {
            continue;
        }
        // Explicit hide_channels on the target always blocks aliasing, even if the alias is allowlisted.
        if is_explicitly_hidden(&src.guide_number, filter) {
            continue;
        }
        if !is_guide_allowed(&src.guide_number, filter) && !filter.allow_channels.contains(alias) {
            continue;
        }
        let mut aliased = (*src).clone();
        aliased.guide_number = alias.clone();
        aliased.url = format!("{base}/auto/v{alias}");
        aliased.dash_stream_url = None;
        if let Some(&pos) = index_by_guide.get(alias) {
            out[pos] = aliased;
        } else {
            index_by_guide.insert(alias.clone(), out.len());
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
    fetched_at: Option<Instant>,
    last_error_at: Option<Instant>,
    entries: Vec<LineupEntry>,
}

pub struct LineupCache {
    config: Arc<Config>,
    http: reqwest::Client,
    cache: RwLock<CachedLineup>,
    refresh_lock: Mutex<()>,
}

impl LineupCache {
    pub fn new(config: Arc<Config>, http: reqwest::Client) -> Arc<Self> {
        Arc::new(Self {
            config,
            http,
            cache: RwLock::new(CachedLineup {
                fetched_at: None,
                last_error_at: None,
                entries: Vec::new(),
            }),
            refresh_lock: Mutex::new(()),
        })
    }

    fn is_fresh_or_backed_off(
        &self,
        c: &CachedLineup,
        ttl: Duration,
        err_backoff: Duration,
    ) -> bool {
        if let Some(fetched) = c.fetched_at {
            if fetched.elapsed() < ttl {
                return true;
            }
        }
        if let Some(err_at) = c.last_error_at {
            if err_at.elapsed() < err_backoff {
                return true;
            }
        }
        false
    }

    /// Returns the filtered lineup using singleflight refresh coalescing and failure backoff.
    pub async fn get(&self) -> Vec<LineupEntry> {
        let ttl = Duration::from_secs(self.config.lineup_cache_ttl_secs);
        let err_backoff = Duration::from_millis(self.config.lineup_error_backoff_ms);
        let req_timeout = Duration::from_millis(self.config.lineup_timeout_ms);

        {
            let guard = self.cache.read().await;
            if self.is_fresh_or_backed_off(&guard, ttl, err_backoff) {
                return guard.entries.clone();
            }
        }

        // Coalesce concurrent refreshes on cold/expired cache.
        let _refresh_guard = self.refresh_lock.lock().await;
        {
            let guard = self.cache.read().await;
            if self.is_fresh_or_backed_off(&guard, ttl, err_backoff) {
                return guard.entries.clone();
            }
        }

        let url = format!("{}/lineup.json", self.config.upstream_url);
        let fetch_res = self.http.get(&url).timeout(req_timeout).send().await;
        match fetch_res {
            Ok(resp) if resp.status().is_success() => {
                match tokio::time::timeout(req_timeout, resp.json::<Vec<LineupEntry>>()).await {
                    Ok(Ok(raw)) => {
                        let filtered = filter_lineup(
                            &raw,
                            &self.config.lineup,
                            &self.config.stream_base_url(),
                        );
                        let mut guard = self.cache.write().await;
                        guard.fetched_at = Some(Instant::now());
                        guard.last_error_at = None;
                        guard.entries = filtered.clone();
                        return filtered;
                    }
                    Ok(Err(e)) => warn!("failed to decode upstream lineup.json: {e}"),
                    Err(_) => warn!("timed out reading upstream lineup.json body"),
                }
            }
            Ok(resp) => warn!(status = %resp.status(), "upstream lineup.json HTTP error"),
            Err(e) => warn!(error = ?e, "failed to fetch upstream lineup.json"),
        }

        // Record failure backoff while keeping any stale entries.
        let mut guard = self.cache.write().await;
        guard.last_error_at = Some(Instant::now());
        guard.entries.clone()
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
                dash_stream_url: Some("http://upstream:5004/auto/v102.1?format=dashstream".into()),
            },
            LineupEntry {
                guide_number: "107.1".into(),
                guide_name: "ABC-3".into(),
                video_codec: Some("HEVC".into()),
                audio_codec: Some("AC4".into()),
                hd: Some(1),
                favorite: Some(1),
                drm: Some(0),
                url: "http://upstream:5004/auto/v107.1".into(),
                dash_stream_url: Some("http://upstream:5004/auto/v107.1?format=dashstream".into()),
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
    fn filters_drm_favorites_omits_dash_and_rewrites_url() {
        let f = LineupFilterConfig {
            hide_drm: true,
            favorites_only: true,
            ..Default::default()
        };
        let out = filter_lineup(&sample(), &f, "http://192.168.1.10:5004");
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].guide_number, "2.1");
        assert_eq!(out[0].url, "http://192.168.1.10:5004/auto/v2.1");
        assert_eq!(out[1].guide_number, "107.1");
        assert!(out[1].dash_stream_url.is_none());
    }

    #[test]
    fn aliases_respect_hide_drm_and_replace_colliding_metadata() {
        let mut f = LineupFilterConfig {
            hide_drm: true,
            ..Default::default()
        };
        f.channel_aliases.insert("2.1".into(), "107.1".into()); // collides with 2.1 -> must carry ABC-3 metadata
        f.channel_aliases.insert("9.1".into(), "102.1".into()); // targets DRM=1 -> must NOT appear
        let out = filter_lineup(&sample(), &f, "http://192.168.1.10:5004");
        assert!(out.iter().all(|e| e.drm != Some(1)));
        assert!(out.iter().all(|e| e.guide_number != "9.1"));
        let aliased = out.iter().find(|e| e.guide_number == "2.1").unwrap();
        assert_eq!(aliased.guide_name, "ABC-3");
        assert_eq!(aliased.video_codec.as_deref(), Some("HEVC"));
        assert_eq!(aliased.url, "http://192.168.1.10:5004/auto/v2.1");
        assert!(aliased.dash_stream_url.is_none());
    }

    #[test]
    fn allowlisted_alias_cannot_bypass_hidden_target() {
        let mut f = LineupFilterConfig {
            allow_channels: vec!["7.1".into()],
            hide_channels: vec!["107.1".into()],
            ..Default::default()
        };
        f.channel_aliases.insert("7.1".into(), "107.1".into());
        let out = filter_lineup(&sample(), &f, "http://192.168.1.10:5004");
        assert!(
            out.is_empty(),
            "hidden target must not be exposed via alias"
        );
    }

    #[test]
    fn resolves_v_prefix_and_aliases() {
        let mut f = LineupFilterConfig::default();
        f.channel_aliases.insert("7.1".into(), "107.1".into());
        assert_eq!(resolve_channel("v7.1", &f), "107.1");
        assert_eq!(resolve_channel("2.1", &f), "2.1");
    }
}

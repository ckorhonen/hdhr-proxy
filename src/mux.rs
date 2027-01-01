use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use parking_lot::Mutex;
use serde::Serialize;
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::config::Config;
use crate::metrics::Metrics;
use crate::pipeline::spawn_stream_filter;
use crate::ring_buffer::{RingBuffer, RingReader};
use crate::ts_framer::TsFramer;

/// Pure per-channel slot state inside [`PoolCore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotState {
    pub subscribers: usize,
    pub grace_deadline_ms: Option<u64>,
    pub generation: u64,
    pub last_activity_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubscribeDecision {
    ReuseActive {
        generation: u64,
        subscribers: usize,
    },
    ReuseGrace {
        generation: u64,
        subscribers: usize,
    },
    AllocateNew {
        generation: u64,
    },
    EvictGraceAndAllocate {
        evicted_channel: String,
        evicted_generation: u64,
        generation: u64,
    },
    Full,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnsubscribeDecision {
    StillActive { subscribers: usize },
    EnteredGrace { deadline_ms: u64, generation: u64 },
    RemoveImmediately { generation: u64 },
    NotFound,
}

/// Deterministic, side-effect-free tuner pool state machine.
///
/// Formally verified via Z3 SMT-LIB2 (`proofs/tuner_mux.smt2`) and exhaustive
/// BFS model checking (`tests/model_check.rs`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolCore {
    max_tuners: usize,
    next_generation: u64,
    slots: BTreeMap<String, SlotState>,
}

impl PoolCore {
    pub fn new(max_tuners: usize) -> Self {
        assert!(max_tuners >= 1, "max_tuners must be >= 1");
        Self {
            max_tuners,
            next_generation: 1,
            slots: BTreeMap::new(),
        }
    }

    pub fn max_tuners(&self) -> usize {
        self.max_tuners
    }

    pub fn slot_count(&self) -> usize {
        self.slots.len()
    }

    pub fn active_count(&self) -> usize {
        self.slots.values().filter(|s| s.subscribers > 0).count()
    }

    pub fn grace_count(&self) -> usize {
        self.slots.values().filter(|s| s.subscribers == 0).count()
    }

    pub fn slots(&self) -> &BTreeMap<String, SlotState> {
        &self.slots
    }

    pub fn subscribe(&mut self, channel: &str, now_ms: u64) -> SubscribeDecision {
        // Reclaim any expired grace slots first? Keeping expire_grace explicit ensures
        // every state transition is minimal and auditable; eviction handles full pools.
        if let Some(slot) = self.slots.get_mut(channel) {
            let was_grace = slot.subscribers == 0;
            slot.subscribers += 1;
            slot.grace_deadline_ms = None;
            slot.last_activity_ms = now_ms;
            return if was_grace {
                SubscribeDecision::ReuseGrace {
                    generation: slot.generation,
                    subscribers: slot.subscribers,
                }
            } else {
                SubscribeDecision::ReuseActive {
                    generation: slot.generation,
                    subscribers: slot.subscribers,
                }
            };
        }

        if self.slots.len() < self.max_tuners {
            let gen = self.alloc_gen();
            self.slots.insert(
                channel.to_string(),
                SlotState {
                    subscribers: 1,
                    grace_deadline_ms: None,
                    generation: gen,
                    last_activity_ms: now_ms,
                },
            );
            return SubscribeDecision::AllocateNew { generation: gen };
        }

        // Pool is full: evict oldest grace slot (deterministic tie-break by channel key).
        let candidate = self
            .slots
            .iter()
            .filter(|(_, s)| s.subscribers == 0)
            .min_by_key(|(ch, s)| (s.grace_deadline_ms.unwrap_or(u64::MAX), (*ch).clone()))
            .map(|(ch, s)| (ch.clone(), s.generation));

        if let Some((evicted_channel, evicted_generation)) = candidate {
            self.slots.remove(&evicted_channel);
            let gen = self.alloc_gen();
            self.slots.insert(
                channel.to_string(),
                SlotState {
                    subscribers: 1,
                    grace_deadline_ms: None,
                    generation: gen,
                    last_activity_ms: now_ms,
                },
            );
            SubscribeDecision::EvictGraceAndAllocate {
                evicted_channel,
                evicted_generation,
                generation: gen,
            }
        } else {
            SubscribeDecision::Full
        }
    }

    pub fn unsubscribe(
        &mut self,
        channel: &str,
        now_ms: u64,
        grace_period_ms: u64,
    ) -> UnsubscribeDecision {
        let Some(slot) = self.slots.get_mut(channel) else {
            return UnsubscribeDecision::NotFound;
        };

        if slot.subscribers > 1 {
            slot.subscribers -= 1;
            slot.last_activity_ms = now_ms;
            return UnsubscribeDecision::StillActive {
                subscribers: slot.subscribers,
            };
        }

        let generation = slot.generation;
        if grace_period_ms == 0 {
            self.slots.remove(channel);
            UnsubscribeDecision::RemoveImmediately { generation }
        } else {
            let deadline_ms = now_ms.saturating_add(grace_period_ms);
            slot.subscribers = 0;
            slot.grace_deadline_ms = Some(deadline_ms);
            slot.last_activity_ms = now_ms;
            UnsubscribeDecision::EnteredGrace {
                deadline_ms,
                generation,
            }
        }
    }

    pub fn expire_grace(&mut self, now_ms: u64) -> Vec<(String, u64)> {
        let expired: Vec<(String, u64)> = self
            .slots
            .iter()
            .filter_map(|(ch, s)| match (s.subscribers, s.grace_deadline_ms) {
                (0, Some(deadline)) if now_ms >= deadline => Some((ch.clone(), s.generation)),
                _ => None,
            })
            .collect();
        for (ch, _) in &expired {
            self.slots.remove(ch);
        }
        expired
    }

    pub fn upstream_failed(&mut self, channel: &str, generation: u64) -> bool {
        if let Some(slot) = self.slots.get(channel) {
            if slot.generation == generation {
                self.slots.remove(channel);
                return true;
            }
        }
        false
    }

    /// Checks every inductive invariant of the tuner pool state machine.
    pub fn check_invariants(&self) -> Result<(), String> {
        if self.slots.len() > self.max_tuners {
            return Err(format!(
                "M1 violated: slot count {} > max_tuners {}",
                self.slots.len(),
                self.max_tuners
            ));
        }
        let mut gens = std::collections::BTreeSet::new();
        for (ch, slot) in &self.slots {
            if ch.is_empty() {
                return Err("M2 violated: empty channel key".to_string());
            }
            if !gens.insert(slot.generation) {
                return Err(format!(
                    "M2 violated: duplicate generation {}",
                    slot.generation
                ));
            }
            if slot.generation == 0 || slot.generation >= self.next_generation {
                return Err(format!(
                    "M2 violated: generation {} out of range 1..{}",
                    slot.generation, self.next_generation
                ));
            }
            match (slot.subscribers, slot.grace_deadline_ms) {
                (0, Some(_)) => {}
                (n, None) if n > 0 => {}
                other => {
                    return Err(format!(
                        "M3 violated on channel {ch}: invalid (subscribers, grace) = {other:?}"
                    ));
                }
            }
        }
        Ok(())
    }

    fn alloc_gen(&mut self) -> u64 {
        let g = self.next_generation;
        self.next_generation += 1;
        g
    }
}

struct ActiveWorker {
    generation: u64,
    ring: Arc<RingBuffer>,
    cancel: Arc<AtomicBool>,
    handle: JoinHandle<()>,
}

struct MuxState {
    core: PoolCore,
    workers: BTreeMap<String, ActiveWorker>,
}

#[derive(Debug, Clone, Serialize)]
pub struct TunerSlotStatus {
    #[serde(rename = "Resource")]
    pub resource: String,
    #[serde(rename = "VctNumber", skip_serializing_if = "Option::is_none")]
    pub vct_number: Option<String>,
    #[serde(rename = "Subscribers", skip_serializing_if = "Option::is_none")]
    pub subscribers: Option<usize>,
    #[serde(rename = "State", skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
}

pub struct Lease {
    mux: Arc<TunerMux>,
    channel: String,
    generation: u64,
    pub reader: RingReader,
    released: bool,
}

impl Lease {
    pub fn channel(&self) -> &str {
        &self.channel
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if !self.released {
            self.released = true;
            self.mux.unsubscribe(&self.channel, self.generation);
        }
    }
}

/// Async orchestrator around [`PoolCore`], managing upstream HDHomeRun streams.
pub struct TunerMux {
    config: Arc<Config>,
    http: reqwest::Client,
    metrics: Arc<Metrics>,
    start_instant: Instant,
    state: Mutex<MuxState>,
}

impl TunerMux {
    pub fn new(config: Arc<Config>, http: reqwest::Client, metrics: Arc<Metrics>) -> Arc<Self> {
        let mux = Arc::new(Self {
            state: Mutex::new(MuxState {
                core: PoolCore::new(config.max_tuners),
                workers: BTreeMap::new(),
            }),
            config,
            http,
            metrics,
            start_instant: Instant::now(),
        });
        Self::spawn_reaper(Arc::clone(&mux));
        mux
    }

    fn now_ms(&self) -> u64 {
        self.start_instant.elapsed().as_millis() as u64
    }

    /// Subscribes a downstream client to `channel`, returning a RAII [`Lease`].
    pub fn subscribe(self: &Arc<Self>, channel: &str) -> Option<Lease> {
        let now_ms = self.now_ms();
        let (generation, ring) = {
            let mut st = self.state.lock();
            match st.core.subscribe(channel, now_ms) {
                SubscribeDecision::ReuseActive { generation, .. } => {
                    let ring = st.workers.get(channel)?.ring.clone();
                    (generation, ring)
                }
                SubscribeDecision::ReuseGrace { generation, .. } => {
                    self.metrics.grace_hits.fetch_add(1, Ordering::Relaxed);
                    let ring = st.workers.get(channel)?.ring.clone();
                    (generation, ring)
                }
                SubscribeDecision::AllocateNew { generation } => {
                    let ring = self.spawn_worker_locked(&mut st, channel, generation);
                    (generation, ring)
                }
                SubscribeDecision::EvictGraceAndAllocate {
                    evicted_channel,
                    generation,
                    ..
                } => {
                    self.metrics.grace_evictions.fetch_add(1, Ordering::Relaxed);
                    self.stop_worker_locked(&mut st, &evicted_channel);
                    info!(evicted = %evicted_channel, new = %channel, "evicted grace tuner slot");
                    let ring = self.spawn_worker_locked(&mut st, channel, generation);
                    (generation, ring)
                }
                SubscribeDecision::Full => {
                    self.metrics
                        .tuner_rejections
                        .fetch_add(1, Ordering::Relaxed);
                    return None;
                }
            }
        };

        self.metrics.client_connects.fetch_add(1, Ordering::Relaxed);
        let reader = ring.subscribe(self.config.prebuffer_chunks);
        Some(Lease {
            mux: Arc::clone(self),
            channel: channel.to_string(),
            generation,
            reader,
            released: false,
        })
    }

    fn unsubscribe(&self, channel: &str, generation: u64) {
        self.metrics
            .client_disconnects
            .fetch_add(1, Ordering::Relaxed);
        let now_ms = self.now_ms();
        let mut st = self.state.lock();
        // Only act if generation still matches the slot we leased.
        if let Some(slot) = st.core.slots().get(channel) {
            if slot.generation != generation {
                return;
            }
        } else {
            return;
        }
        match st
            .core
            .unsubscribe(channel, now_ms, self.config.grace_period_ms)
        {
            UnsubscribeDecision::RemoveImmediately { .. } => {
                self.stop_worker_locked(&mut st, channel);
                debug!(%channel, "released tuner immediately");
            }
            UnsubscribeDecision::EnteredGrace { deadline_ms, .. } => {
                debug!(%channel, deadline_ms, "tuner entered grace window");
            }
            UnsubscribeDecision::StillActive { subscribers } => {
                debug!(%channel, subscribers, "client left shared tuner");
            }
            UnsubscribeDecision::NotFound => {}
        }
    }

    fn spawn_worker_locked(
        self: &Arc<Self>,
        st: &mut MuxState,
        channel: &str,
        generation: u64,
    ) -> Arc<RingBuffer> {
        let ring = RingBuffer::new(self.config.ring_capacity_chunks);
        let cancel = Arc::new(AtomicBool::new(false));
        let ch = channel.to_string();
        let mux = Arc::clone(self);
        let ring_clone = Arc::clone(&ring);
        let cancel_clone = Arc::clone(&cancel);

        self.metrics.upstream_tunes.fetch_add(1, Ordering::Relaxed);
        let handle = tokio::spawn(async move {
            mux.run_upstream_loop(ch, generation, ring_clone, cancel_clone)
                .await;
        });

        st.workers.insert(
            channel.to_string(),
            ActiveWorker {
                generation,
                ring: Arc::clone(&ring),
                cancel,
                handle,
            },
        );
        ring
    }

    fn stop_worker_locked(&self, st: &mut MuxState, channel: &str) {
        if let Some(worker) = st.workers.remove(channel) {
            worker.cancel.store(true, Ordering::Release);
            worker.ring.close();
            worker.handle.abort();
        }
    }

    fn spawn_reaper(mux: Arc<Self>) {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(250));
            loop {
                interval.tick().await;
                let now_ms = mux.now_ms();
                let mut st = mux.state.lock();
                let expired = st.core.expire_grace(now_ms);
                for (ch, gen) in expired {
                    if let Some(w) = st.workers.get(&ch) {
                        if w.generation == gen {
                            mux.stop_worker_locked(&mut st, &ch);
                            debug!(channel = %ch, "expired grace tuner slot");
                        }
                    }
                }
            }
        });
    }

    async fn run_upstream_loop(
        self: Arc<Self>,
        channel: String,
        generation: u64,
        ring: Arc<RingBuffer>,
        cancel: Arc<AtomicBool>,
    ) {
        let url = format!("{}/auto/v{}", self.config.upstream_stream_base(), channel);
        let mut framer = TsFramer::new(self.config.read_chunk_packets);
        let mut attempt: u32 = 0;
        let mut backoff_ms = self.config.reconnect_initial_ms;

        loop {
            if cancel.load(Ordering::Acquire) {
                break;
            }
            if attempt > 0 {
                self.metrics
                    .upstream_reconnects
                    .fetch_add(1, Ordering::Relaxed);
                info!(%channel, attempt, backoff_ms, "reconnecting upstream stream");
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                backoff_ms = (backoff_ms.saturating_mul(2)).min(self.config.reconnect_max_ms);
                if cancel.load(Ordering::Acquire) {
                    break;
                }
            }

            info!(%channel, %url, "tuning upstream HDHomeRun");
            match self.http.get(&url).send().await {
                Ok(resp) if resp.status().is_success() => {
                    attempt = 0;
                    backoff_ms = self.config.reconnect_initial_ms;
                    framer.reset_for_reconnect();
                    self.pump_stream(resp, &mut framer, &ring, &cancel).await;
                }
                Ok(resp) => {
                    warn!(%channel, status = %resp.status(), "upstream HTTP error");
                    attempt += 1;
                }
                Err(e) => {
                    warn!(%channel, "upstream connect error: {e}");
                    attempt += 1;
                }
            }

            if cancel.load(Ordering::Acquire) {
                break;
            }

            // Reconnect only if clients are still attached.
            let has_subscribers = {
                let st = self.state.lock();
                st.core
                    .slots()
                    .get(&channel)
                    .is_some_and(|s| s.generation == generation && s.subscribers > 0)
            };
            if !has_subscribers {
                break;
            }

            attempt = attempt.max(1);
            if attempt > self.config.reconnect_max_attempts {
                warn!(%channel, "exceeded max upstream reconnect attempts; closing slot");
                break;
            }
        }

        if let Some(rem) = framer.flush() {
            ring.push(rem);
        }
        ring.close();

        let mut st = self.state.lock();
        if st.core.upstream_failed(&channel, generation) {
            if let Some(w) = st.workers.get(&channel) {
                if w.generation == generation {
                    st.workers.remove(&channel);
                }
            }
        }
    }

    async fn pump_stream(
        &self,
        resp: reqwest::Response,
        framer: &mut TsFramer,
        ring: &Arc<RingBuffer>,
        cancel: &Arc<AtomicBool>,
    ) {
        let mut stream = resp.bytes_stream();
        if let Some(ref filter_cfg) = self.config.stream_filter {
            match spawn_stream_filter(filter_cfg) {
                Ok((mut stdin, mut stdout, mut child)) => {
                    let cancel_in = Arc::clone(cancel);
                    let metrics_in = Arc::clone(&self.metrics);
                    let writer = tokio::spawn(async move {
                        use tokio::io::AsyncWriteExt;
                        while let Some(item) = stream.next().await {
                            if cancel_in.load(Ordering::Acquire) {
                                break;
                            }
                            match item {
                                Ok(chunk) => {
                                    metrics_in
                                        .bytes_in
                                        .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                                    if stdin.write_all(&chunk).await.is_err() {
                                        break;
                                    }
                                }
                                Err(_) => break,
                            }
                        }
                        let _ = stdin.shutdown().await;
                    });

                    use tokio::io::AsyncReadExt;
                    let mut buf = vec![0u8; self.config.chunk_bytes()];
                    while !cancel.load(Ordering::Acquire) {
                        match stdout.read(&mut buf).await {
                            Ok(0) => break,
                            Ok(n) => self.push_framed(&buf[..n], framer, ring),
                            Err(_) => break,
                        }
                    }
                    writer.abort();
                    let _ = child.kill().await;
                    return;
                }
                Err(e) => {
                    warn!("stream_filter spawn failed ({e}); falling back to direct passthrough");
                }
            }
        }

        while let Some(item) = stream.next().await {
            if cancel.load(Ordering::Acquire) {
                break;
            }
            match item {
                Ok(chunk) => {
                    self.metrics
                        .bytes_in
                        .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                    self.push_framed(&chunk, framer, ring);
                }
                Err(e) => {
                    debug!("upstream stream read error: {e}");
                    break;
                }
            }
        }
    }

    fn push_framed(&self, bytes: &[u8], framer: &mut TsFramer, ring: &Arc<RingBuffer>) {
        let (chunks, delta, priming_updated) = framer.push(bytes);
        if delta.packets > 0 {
            self.metrics
                .ts_packets
                .fetch_add(delta.packets, Ordering::Relaxed);
        }
        if delta.tei_errors > 0 {
            self.metrics
                .ts_tei_errors
                .fetch_add(delta.tei_errors, Ordering::Relaxed);
        }
        if delta.cc_errors > 0 {
            self.metrics
                .ts_cc_errors
                .fetch_add(delta.cc_errors, Ordering::Relaxed);
        }
        if delta.sync_losses > 0 {
            self.metrics
                .ts_sync_losses
                .fetch_add(delta.sync_losses, Ordering::Relaxed);
        }
        if priming_updated {
            if let Some(p) = framer.priming_bytes() {
                ring.set_priming(p);
            }
        }
        for c in chunks {
            ring.push(c);
        }
    }

    pub fn counts(&self) -> (usize, usize) {
        let st = self.state.lock();
        (st.core.active_count(), st.core.grace_count())
    }

    pub fn status_json(&self) -> Vec<TunerSlotStatus> {
        let st = self.state.lock();
        let mut out = Vec::with_capacity(st.core.max_tuners());
        for (ch, slot) in st.core.slots() {
            out.push(TunerSlotStatus {
                resource: format!("tuner{}", out.len()),
                vct_number: Some(ch.clone()),
                subscribers: Some(slot.subscribers),
                state: Some(if slot.subscribers > 0 {
                    "active".to_string()
                } else {
                    "grace".to_string()
                }),
            });
        }
        while out.len() < st.core.max_tuners() {
            out.push(TunerSlotStatus {
                resource: format!("tuner{}", out.len()),
                vct_number: None,
                subscribers: None,
                state: None,
            });
        }
        out
    }

    pub fn shutdown(&self) {
        let mut st = self.state.lock();
        let keys: Vec<String> = st.workers.keys().cloned().collect();
        for k in keys {
            self.stop_worker_locked(&mut st, &k);
        }
    }
}

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use parking_lot::Mutex;
use serde::Serialize;
use tokio::sync::Notify;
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

    pub fn clear(&mut self) {
        self.slots.clear();
    }

    pub fn subscribe(&mut self, channel: &str, now_ms: u64) -> SubscribeDecision {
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
    shutting_down: bool,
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
    shutdown_notify: Arc<Notify>,
    state: Mutex<MuxState>,
}

struct PumpOutcome {
    upstream_bytes_delivered: u64,
    framed_bytes: u64,
    filter_failed: bool,
}

impl TunerMux {
    pub fn new(config: Arc<Config>, http: reqwest::Client, metrics: Arc<Metrics>) -> Arc<Self> {
        let shutdown_notify = Arc::new(Notify::new());
        let mux = Arc::new(Self {
            state: Mutex::new(MuxState {
                core: PoolCore::new(config.max_tuners),
                workers: BTreeMap::new(),
                shutting_down: false,
            }),
            config,
            http,
            metrics,
            start_instant: Instant::now(),
            shutdown_notify,
        });
        Self::spawn_reaper(&mux);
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
            if st.shutting_down {
                return None;
            }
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
        if st.shutting_down {
            return;
        }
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

    fn spawn_reaper(mux: &Arc<Self>) {
        let weak = Arc::downgrade(mux);
        let notify = Arc::clone(&mux.shutdown_notify);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(250));
            loop {
                tokio::select! {
                    _ = notify.notified() => break,
                    _ = interval.tick() => {
                        let Some(mux) = weak.upgrade() else {
                            break;
                        };
                        let now_ms = mux.now_ms();
                        let mut st = mux.state.lock();
                        if st.shutting_down {
                            break;
                        }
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
                }
            }
        });
    }

    /// Atomically checks whether this worker should keep running or retire.
    /// If retiring, removes both the `PoolCore` slot and worker entry under the same lock
    /// so no concurrent `subscribe()` can ever attach to a retiring ring buffer.
    fn should_continue_or_retire(
        &self,
        channel: &str,
        generation: u64,
        cancel: &AtomicBool,
        exhausted: bool,
    ) -> bool {
        let mut st = self.state.lock();
        let active_match = !st.shutting_down
            && !cancel.load(Ordering::Acquire)
            && !exhausted
            && st
                .core
                .slots()
                .get(channel)
                .is_some_and(|s| s.generation == generation && s.subscribers > 0);

        if active_match {
            return true;
        }

        if st.core.upstream_failed(channel, generation) {
            if let Some(w) = st.workers.get(channel) {
                if w.generation == generation {
                    st.workers.remove(channel);
                }
            }
        }
        false
    }

    async fn run_upstream_loop(
        self: Arc<Self>,
        channel: String,
        generation: u64,
        ring: Arc<RingBuffer>,
        cancel: Arc<AtomicBool>,
    ) {
        let url = format!("{}/auto/v{}", self.config.upstream_stream_base(), channel);
        let header_timeout = Duration::from_millis(self.config.upstream_header_timeout_ms);
        let mut framer = TsFramer::new(self.config.read_chunk_packets);
        let mut attempt: u32 = 0;
        let mut backoff_ms = self.config.reconnect_initial_ms;

        loop {
            if cancel.load(Ordering::Acquire) {
                self.should_continue_or_retire(&channel, generation, &cancel, true);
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
                    self.should_continue_or_retire(&channel, generation, &cancel, true);
                    break;
                }
            }

            info!(%channel, %url, "tuning upstream HDHomeRun");
            let mut produced_bytes = 0u64;
            match tokio::time::timeout(header_timeout, self.http.get(&url).send()).await {
                Ok(Ok(resp)) if resp.status().is_success() => {
                    framer.reset_for_reconnect();
                    ring.clear_priming();
                    let outcome = self.pump_stream(resp, &mut framer, &ring, &cancel).await;
                    produced_bytes = outcome.framed_bytes;
                    let healthy_progress = outcome.upstream_bytes_delivered > 0
                        && outcome.framed_bytes > 0
                        && !outcome.filter_failed;
                    if healthy_progress {
                        // Reset failure budget only after upstream bytes were actually delivered
                        // (to the framer or filter stdin), produced framed TS output, and the
                        // filter exited cleanly without broken stdin, errors, or timeouts.
                        attempt = 0;
                        backoff_ms = self.config.reconnect_initial_ms;
                    } else {
                        warn!(
                            %channel,
                            upstream_bytes_delivered = outcome.upstream_bytes_delivered,
                            framed_bytes = outcome.framed_bytes,
                            filter_failed = outcome.filter_failed,
                            "upstream returned 200 OK without healthy TS progress"
                        );
                    }
                }
                Ok(Ok(resp)) => {
                    warn!(%channel, status = %resp.status(), "upstream HTTP error");
                }
                Ok(Err(e)) => {
                    warn!(%channel, "upstream connect error: {e}");
                }
                Err(_) => {
                    warn!(%channel, "timed out waiting for upstream HTTP response headers");
                }
            }

            let next_attempt = attempt.saturating_add(1);
            let exhausted = next_attempt > self.config.reconnect_max_attempts;
            if !self.should_continue_or_retire(&channel, generation, &cancel, exhausted) {
                if exhausted && produced_bytes == 0 {
                    warn!(%channel, "exceeded max upstream reconnect attempts; closing slot");
                } else if exhausted {
                    warn!(%channel, "exceeded max upstream reconnect attempts after stream drop");
                }
                break;
            }
            attempt = next_attempt;
        }

        if let Some(rem) = framer.flush() {
            ring.push(rem);
        }
        ring.close();
    }

    /// Pumps bytes from `resp` through `framer` into `ring`.
    /// Returns delivery/progress outcome so callers can reject broken filters or noisy stalls.
    async fn pump_stream(
        &self,
        resp: reqwest::Response,
        framer: &mut TsFramer,
        ring: &Arc<RingBuffer>,
        cancel: &Arc<AtomicBool>,
    ) -> PumpOutcome {
        let read_timeout = Duration::from_millis(self.config.upstream_read_timeout_ms);
        let mut stream = resp.bytes_stream();
        let mut upstream_bytes_delivered = 0u64;
        let mut total_framed_bytes = 0u64;
        let mut filter_failed = false;

        if let Some(ref filter_cfg) = self.config.stream_filter {
            match spawn_stream_filter(filter_cfg) {
                Ok((stdin, mut stdout, mut child)) => {
                    use std::task::Poll;
                    use tokio::io::{AsyncReadExt, AsyncWrite};

                    let mut stdin = Some(stdin);
                    let mut pending_write: Option<(bytes::Bytes, usize)> = None;
                    let mut buf = vec![0u8; self.config.chunk_bytes()];
                    let metrics_in = Arc::clone(&self.metrics);

                    // Independent deadlines reset only when their own direction makes progress.
                    let up_sleep = tokio::time::sleep(read_timeout);
                    let out_sleep = tokio::time::sleep(read_timeout);
                    let drain_sleep = tokio::time::sleep(read_timeout);
                    tokio::pin!(up_sleep);
                    tokio::pin!(out_sleep);
                    tokio::pin!(drain_sleep);
                    let mut upstream_open = true;

                    // Drive upstream reads, partial stdin writes, and stdout reads concurrently
                    // inside one task so:
                    // - full stdin/stdout pipes never deadlock;
                    // - upstream EOF drops stdin immediately to send pipe EOF to the child;
                    // - once stdin closes / upstream hits EOF, an absolute drain deadline caps
                    //   how long a noisy filter can keep emitting before we reap it;
                    // - aborting the worker drops `stream` and kills the child (`kill_on_drop`).
                    loop {
                        if cancel.load(Ordering::Acquire) {
                            break;
                        }
                        let now = tokio::time::Instant::now();
                        if upstream_open && now >= out_sleep.deadline() {
                            warn!("timed out reading from stream_filter stdout");
                            filter_failed = true;
                            break;
                        }
                        if upstream_open && now >= up_sleep.deadline() {
                            warn!("timed out reading upstream bytes (filtered)");
                            filter_failed = true;
                            break;
                        }
                        if !upstream_open && now >= drain_sleep.deadline() {
                            warn!("timed out draining stream_filter stdout after upstream closed");
                            filter_failed = true;
                            break;
                        }
                        let writing = stdin.is_some() && pending_write.is_some();
                        let reading_up =
                            upstream_open && stdin.is_some() && pending_write.is_none();

                        tokio::select! {
                            biased;
                            _ = &mut out_sleep, if upstream_open => {
                                warn!("timed out reading from stream_filter stdout");
                                filter_failed = true;
                                break;
                            }
                            _ = &mut up_sleep, if upstream_open => {
                                warn!("timed out reading upstream bytes (filtered)");
                                filter_failed = true;
                                break;
                            }
                            _ = &mut drain_sleep, if !upstream_open => {
                                warn!(
                                    "timed out draining stream_filter stdout after upstream closed"
                                );
                                filter_failed = true;
                                break;
                            }
                            read_res = stdout.read(&mut buf) => {
                                match read_res {
                                    Ok(0) => {
                                        if upstream_open {
                                            filter_failed = true;
                                        }
                                        break;
                                    }
                                    Ok(n) => {
                                        if upstream_open {
                                            out_sleep.as_mut().reset(tokio::time::Instant::now() + read_timeout);
                                        }
                                        total_framed_bytes += self.push_framed(&buf[..n], framer, ring);
                                    }
                                    Err(_) => {
                                        filter_failed = true;
                                        break;
                                    }
                                }
                            }
                            write_res = std::future::poll_fn(|cx| {
                                let Some(ref mut w) = stdin else {
                                    return Poll::Pending;
                                };
                                let Some((ref data, ref mut off)) = pending_write else {
                                    return Poll::Pending;
                                };
                                std::pin::Pin::new(w).poll_write(cx, &data[*off..])
                            }), if writing => {
                                match write_res {
                                    Ok(0) | Err(_) => {
                                        pending_write = None;
                                        drop(stdin.take());
                                        filter_failed = true;
                                        if upstream_open {
                                            upstream_open = false;
                                            drain_sleep
                                                .as_mut()
                                                .reset(tokio::time::Instant::now() + read_timeout);
                                        }
                                    }
                                    Ok(n) => {
                                        upstream_bytes_delivered += n as u64;
                                        if let Some((ref data, ref mut off)) = pending_write {
                                            *off += n;
                                            if *off >= data.len() {
                                                pending_write = None;
                                            }
                                        }
                                    }
                                }
                            }
                            up_res = stream.next(), if reading_up => {
                                match up_res {
                                    Some(Ok(chunk)) => {
                                        up_sleep.as_mut().reset(tokio::time::Instant::now() + read_timeout);
                                        metrics_in
                                            .bytes_in
                                            .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                                        if !chunk.is_empty() {
                                            pending_write = Some((chunk, 0));
                                        }
                                    }
                                    Some(Err(e)) => {
                                        debug!("upstream stream read error (filtered): {e}");
                                        drop(stdin.take());
                                        filter_failed = true;
                                        if upstream_open {
                                            upstream_open = false;
                                            drain_sleep
                                                .as_mut()
                                                .reset(tokio::time::Instant::now() + read_timeout);
                                        }
                                    }
                                    None => {
                                        // Drop stdin immediately so the OS sends EOF to the filter process.
                                        drop(stdin.take());
                                        if upstream_open {
                                            upstream_open = false;
                                            drain_sleep
                                                .as_mut()
                                                .reset(tokio::time::Instant::now() + read_timeout);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    drop(stdin);
                    if !filter_failed && !upstream_open && !cancel.load(Ordering::Acquire) {
                        let remaining = drain_sleep
                            .deadline()
                            .saturating_duration_since(tokio::time::Instant::now());
                        match tokio::time::timeout(remaining, child.wait()).await {
                            Ok(Ok(status)) => {
                                if !status.success() {
                                    warn!(%status, "stream_filter exited with non-zero status");
                                    filter_failed = true;
                                }
                            }
                            Ok(Err(e)) => {
                                warn!("failed waiting for stream_filter exit: {e}");
                                filter_failed = true;
                            }
                            Err(_) => {
                                warn!("timed out waiting for stream_filter exit after stdout EOF");
                                filter_failed = true;
                                let _ = child.kill().await;
                                let _ = child.wait().await;
                            }
                        }
                    } else {
                        let _ = child.kill().await;
                        let _ = child.wait().await;
                    }
                    return PumpOutcome {
                        upstream_bytes_delivered,
                        framed_bytes: total_framed_bytes,
                        filter_failed,
                    };
                }
                Err(e) => {
                    warn!("stream_filter spawn failed ({e}); falling back to direct passthrough");
                }
            }
        }

        loop {
            if cancel.load(Ordering::Acquire) {
                break;
            }
            match tokio::time::timeout(read_timeout, stream.next()).await {
                Ok(Some(Ok(chunk))) => {
                    upstream_bytes_delivered += chunk.len() as u64;
                    self.metrics
                        .bytes_in
                        .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                    total_framed_bytes += self.push_framed(&chunk, framer, ring);
                }
                Ok(Some(Err(e))) => {
                    debug!("upstream stream read error: {e}");
                    break;
                }
                Ok(None) => break,
                Err(_) => {
                    warn!("timed out reading upstream body chunk");
                    break;
                }
            }
        }
        PumpOutcome {
            upstream_bytes_delivered,
            framed_bytes: total_framed_bytes,
            filter_failed,
        }
    }

    fn push_framed(&self, bytes: &[u8], framer: &mut TsFramer, ring: &Arc<RingBuffer>) -> u64 {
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
            match framer.priming_bytes() {
                Some(p) => ring.set_priming(p),
                None => ring.clear_priming(),
            }
        }
        let mut pushed = 0u64;
        for c in chunks {
            pushed += c.len() as u64;
            ring.push(c);
        }
        pushed
    }

    pub fn counts(&self) -> (usize, usize) {
        let st = self.state.lock();
        (st.core.active_count(), st.core.grace_count())
    }

    pub fn is_shutting_down(&self) -> bool {
        self.state.lock().shutting_down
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

    /// Initiates clean shutdown: rejects future subscriptions, aborts all workers,
    /// clears pool state, closes all ring buffers, and stops the reaper task.
    pub fn shutdown(&self) {
        {
            let mut st = self.state.lock();
            st.shutting_down = true;
            let keys: Vec<String> = st.workers.keys().cloned().collect();
            for k in keys {
                self.stop_worker_locked(&mut st, &k);
            }
            st.core.clear();
        }
        self.shutdown_notify.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ts_framer::{TS_PACKET_SIZE, TS_SYNC_BYTE};

    fn test_psi_crc32(bytes: &[u8]) -> u32 {
        let mut crc = 0xFFFF_FFFFu32;
        for &b in bytes {
            crc ^= (b as u32) << 24;
            for _ in 0..8 {
                if (crc & 0x8000_0000) != 0 {
                    crc = (crc << 1) ^ 0x04C1_1DB7;
                } else {
                    crc <<= 1;
                }
            }
        }
        crc
    }

    fn make_pat(
        tsid: u16,
        cc: u8,
        sec_num: u8,
        last_sec: u8,
        prog: u16,
        pmt_pid: u16,
    ) -> [u8; 188] {
        let mut pkt = [0xFFu8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x40;
        pkt[2] = 0x00;
        pkt[3] = 0x10 | (cc & 0x0F);
        pkt[4] = 0x00;
        pkt[5..17].copy_from_slice(&[
            0x00,
            0xB0,
            0x0D,
            (tsid >> 8) as u8,
            (tsid & 0xFF) as u8,
            0xC1,
            sec_num,
            last_sec,
            (prog >> 8) as u8,
            (prog & 0xFF) as u8,
            0xE0 | (((pmt_pid >> 8) as u8) & 0x1F),
            (pmt_pid & 0xFF) as u8,
        ]);
        let crc = test_psi_crc32(&pkt[5..17]);
        pkt[17..21].copy_from_slice(&crc.to_be_bytes());
        pkt
    }

    fn make_pmt(pmt_pid: u16, prog: u16, cc: u8) -> [u8; 188] {
        let mut pkt = [0xFFu8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x40 | (((pmt_pid >> 8) as u8) & 0x1F);
        pkt[2] = (pmt_pid & 0xFF) as u8;
        pkt[3] = 0x10 | (cc & 0x0F);
        pkt[4] = 0x00;
        pkt[5..17].copy_from_slice(&[
            0x02,
            0xB0,
            0x0D,
            (prog >> 8) as u8,
            (prog & 0xFF) as u8,
            0xC1,
            0x00,
            0x00,
            0xE1,
            0x00,
            0xF0,
            0x00,
        ]);
        let crc = test_psi_crc32(&pkt[5..17]);
        pkt[17..21].copy_from_slice(&crc.to_be_bytes());
        pkt
    }

    fn make_media(pid: u16, cc: u8, fill: u8) -> [u8; 188] {
        let mut pkt = [fill; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = ((pid >> 8) as u8) & 0x1F;
        pkt[2] = (pid & 0xFF) as u8;
        pkt[3] = 0x10 | (cc & 0x0F);
        pkt
    }

    #[tokio::test]
    async fn tsid_change_with_incomplete_pat_clears_published_ring_priming() {
        let cfg = Arc::new(Config::default());
        let metrics = Arc::new(Metrics::new());
        let mux = TunerMux::new(cfg, reqwest::Client::new(), metrics);
        let ring = RingBuffer::new(16);
        let mut framer = TsFramer::new(1);

        // Publish complete PAT + PMT for tsid = 1.
        let mut first = Vec::new();
        first.extend_from_slice(&make_pat(1, 0, 0, 0, 1, 0x0101));
        first.extend_from_slice(&make_pmt(0x0101, 1, 0));
        first.extend_from_slice(&make_media(0x0200, 0, 0xAA));
        mux.push_framed(&first, &mut framer, &ring);

        let mut sub_before = ring.subscribe(0);
        let media_after_first = make_media(0x0200, 1, 0xBB);
        mux.push_framed(&media_after_first, &mut framer, &ring);
        let (first_chunk, _) = sub_before.try_next().expect("expected tsid=1 priming");
        assert_eq!(first_chunk.len(), 2 * TS_PACKET_SIZE);

        // Start a multi-section PAT for tsid = 2 (section 0 of 2 only).
        let mut second = Vec::new();
        second.extend_from_slice(&make_pat(2, 1, 0, 1, 2, 0x0102));
        second.extend_from_slice(&make_media(0x0200, 2, 0xCC));
        mux.push_framed(&second, &mut framer, &ring);

        // A subscriber joining between sections of tsid=2 MUST NOT get stale tsid=1 priming.
        let mut sub_mid = ring.subscribe(0);
        let media_after_mid = make_media(0x0200, 3, 0xDD);
        mux.push_framed(&media_after_mid, &mut framer, &ring);
        let (next_chunk, _) = sub_mid.try_next().expect("expected live media chunk");
        assert_eq!(&next_chunk[..], &media_after_mid[..]);
        mux.shutdown();
    }
}

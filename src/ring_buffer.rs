use std::sync::Arc;

use bytes::Bytes;
use parking_lot::RwLock;
use tokio::sync::Notify;

struct RingState {
    slots: Vec<Option<(u64, Bytes)>>,
    capacity: usize,
    write_seq: u64,
    closed: bool,
    priming: Option<Bytes>,
}

/// Zero-copy `Bytes` circular ring buffer for 1-to-N MPEG-TS broadcast fan-out.
///
/// Writers never block on slow readers; readers that fall behind `capacity`
/// chunks detect the overrun, skip forward cleanly, and resume in sync.
pub struct RingBuffer {
    state: RwLock<RingState>,
    notify: Notify,
}

impl RingBuffer {
    pub fn new(capacity: usize) -> Arc<Self> {
        let cap = capacity.max(1);
        Arc::new(Self {
            state: RwLock::new(RingState {
                slots: vec![None; cap],
                capacity: cap,
                write_seq: 0,
                closed: false,
                priming: None,
            }),
            notify: Notify::new(),
        })
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.state.read().capacity
    }

    #[inline]
    pub fn write_seq(&self) -> u64 {
        self.state.read().write_seq
    }

    #[inline]
    pub fn is_closed(&self) -> bool {
        self.state.read().closed
    }

    /// Updates cached PAT/PMT priming packets served to late-joining readers.
    pub fn set_priming(&self, priming: Bytes) {
        self.state.write().priming = Some(priming);
    }

    /// Clears cached PAT/PMT priming packets (e.g., on upstream reconnect).
    pub fn clear_priming(&self) {
        self.state.write().priming = None;
    }

    /// Appends one chunk (zero-copy `Bytes` move) and wakes waiting readers.
    pub fn push(&self, chunk: Bytes) -> u64 {
        let seq = {
            let mut st = self.state.write();
            let seq = st.write_seq;
            let idx = (seq % (st.capacity as u64)) as usize;
            st.slots[idx] = Some((seq, chunk));
            st.write_seq = seq + 1;
            seq
        };
        self.notify.notify_waiters();
        seq
    }

    /// Marks the ring closed (no further pushes) and wakes all waiting readers.
    pub fn close(&self) {
        {
            let mut st = self.state.write();
            st.closed = true;
        }
        self.notify.notify_waiters();
    }

    /// Creates a reader positioned up to `prebuffer_chunks` behind `write_seq`.
    pub fn subscribe(self: &Arc<Self>, prebuffer_chunks: usize) -> RingReader {
        let st = self.state.read();
        let back = prebuffer_chunks.min(st.capacity) as u64;
        let start_seq = st.write_seq.saturating_sub(back);
        let priming = if start_seq > 0 {
            st.priming.clone()
        } else {
            None
        };
        RingReader {
            ring: Arc::clone(self),
            read_seq: start_seq,
            prebuffer_chunks: prebuffer_chunks.min(st.capacity),
            pending_priming: priming,
            overruns: 0,
        }
    }
}

/// Non-blocking single-consumer cursor over a shared [`RingBuffer`].
pub struct RingReader {
    ring: Arc<RingBuffer>,
    read_seq: u64,
    prebuffer_chunks: usize,
    pending_priming: Option<Bytes>,
    overruns: u64,
}

impl RingReader {
    #[inline]
    pub fn overruns(&self) -> u64 {
        self.overruns
    }

    #[inline]
    pub fn read_seq(&self) -> u64 {
        self.read_seq
    }

    /// Synchronous non-blocking poll used by unit tests, property tests, and benchmarks.
    /// Returns `Some((chunk, overrun_occurred))`, or `None` if caught up / closed.
    pub fn try_next(&mut self) -> Option<(Bytes, bool)> {
        if let Some(p) = self.pending_priming.take() {
            return Some((p, false));
        }

        let st = self.ring.state.read();
        let w = st.write_seq;
        let cap = st.capacity as u64;

        if self.read_seq >= w {
            return None;
        }

        let mut overrun = false;
        let oldest = w.saturating_sub(cap);
        if self.read_seq < oldest {
            overrun = true;
            self.overruns += 1;
            let back = (self.prebuffer_chunks as u64).max(1).min(cap);
            self.read_seq = w.saturating_sub(back).max(oldest);
        }

        let seq = self.read_seq;
        let idx = (seq % (st.capacity as u64)) as usize;
        // Take reference (O(1) Arc bump on Bytes) without copying payload.
        let chunk = match st.slots[idx].as_ref() {
            Some((stored_seq, bytes)) if *stored_seq == seq => bytes.clone(),
            _ => {
                // Defensive resync if slot invariant were ever disturbed.
                self.overruns += 1;
                self.read_seq = w;
                return None;
            }
        };
        self.read_seq = seq + 1;
        Some((chunk, overrun))
    }

    /// Awaits the next chunk (or returns `None` once closed and drained).
    /// Returns `(chunk, overrun_occurred)`.
    pub async fn next_chunk(&mut self) -> Option<(Bytes, bool)> {
        if let Some(p) = self.pending_priming.take() {
            return Some((p, false));
        }

        loop {
            let notified = self.ring.notify.notified();
            {
                let st = self.ring.state.read();
                let w = st.write_seq;
                if self.read_seq < w {
                    let cap = st.capacity as u64;
                    let oldest = w.saturating_sub(cap);
                    let mut overrun = false;
                    if self.read_seq < oldest {
                        overrun = true;
                        self.overruns += 1;
                        let back = (self.prebuffer_chunks as u64).max(1).min(cap);
                        self.read_seq = w.saturating_sub(back).max(oldest);
                    }
                    let seq = self.read_seq;
                    let idx = (seq % (st.capacity as u64)) as usize;
                    if let Some((stored_seq, bytes)) = st.slots[idx].as_ref() {
                        if *stored_seq == seq {
                            let out = bytes.clone();
                            self.read_seq = seq + 1;
                            return Some((out, overrun));
                        }
                    }
                    // Writer raced ahead between check and read: loop and resync.
                    continue;
                }
                if st.closed {
                    return None;
                }
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_copy_fanout_and_overrun_recovery() {
        let ring = RingBuffer::new(4);
        let mut r_fast = ring.subscribe(4);
        let mut r_slow = ring.subscribe(4);

        for i in 0..4u8 {
            ring.push(Bytes::from(vec![i; 188]));
        }
        for i in 0..4u8 {
            let (b, ov) = r_fast.try_next().unwrap();
            assert!(!ov);
            assert_eq!(b[0], i);
        }

        // Push 6 more so r_slow falls behind by > capacity (4).
        for i in 4..10u8 {
            ring.push(Bytes::from(vec![i; 188]));
        }
        let (b, ov) = r_slow.try_next().unwrap();
        assert!(ov);
        assert_eq!(b[0], 6); // oldest surviving entry = write_seq(10) - cap(4)
        assert_eq!(r_slow.overruns(), 1);
    }

    #[test]
    fn priming_sent_once_to_late_joiner() {
        let ring = RingBuffer::new(8);
        ring.set_priming(Bytes::from_static(&[0x47; 188]));
        ring.push(Bytes::from_static(&[0x47; 188]));
        ring.push(Bytes::from_static(&[0x47; 188]));
        let mut r = ring.subscribe(1); // start_seq = 1 > 0 (late joiner)
        let (first, ov) = r.try_next().unwrap();
        assert!(!ov);
        assert_eq!(first.len(), 188);
        let (second, ov2) = r.try_next().unwrap();
        assert!(!ov2);
        assert_eq!(second.len(), 188);
        assert!(r.try_next().is_none());
    }
}

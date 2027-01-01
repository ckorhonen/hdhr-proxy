use std::collections::BTreeMap;

use bytes::{Bytes, BytesMut};

pub const TS_PACKET_SIZE: usize = 188;
pub const TS_SYNC_BYTE: u8 = 0x47;
pub const PAT_PID: u16 = 0x0000;
pub const NULL_PID: u16 = 0x1FFF;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TsStats {
    pub packets: u64,
    pub tei_errors: u64,
    pub cc_errors: u64,
    pub sync_losses: u64,
    pub bytes_dropped: u64,
}

/// Stateful 188-byte MPEG-TS packet framer with TEI/CC inspection and PAT/PMT caching.
///
/// Invariants:
/// - Every emitted chunk has length equal to an exact multiple of 188 bytes.
/// - Every 188-byte packet in every emitted chunk begins with `0x47`.
/// - When `synced == true`, `carry.len() < 188`.
/// - When `synced == false`, after draining input, `carry.len() < 376`.
pub struct TsFramer {
    chunk_bytes: usize,
    carry: Vec<u8>,
    synced: bool,
    last_cc: [u8; 8192],
    has_cc: [bool; 8192],
    stats: TsStats,
    pat_packet: Option<[u8; TS_PACKET_SIZE]>,
    pmt_pids: Vec<u16>,
    pmt_packets: BTreeMap<u16, [u8; TS_PACKET_SIZE]>,
    pending_out: BytesMut,
}

impl TsFramer {
    pub fn new(chunk_packets: usize) -> Self {
        let packets = chunk_packets.max(1);
        let chunk_bytes = packets * TS_PACKET_SIZE;
        Self {
            chunk_bytes,
            carry: Vec::with_capacity(TS_PACKET_SIZE * 2),
            synced: false,
            last_cc: [0; 8192],
            has_cc: [false; 8192],
            stats: TsStats::default(),
            pat_packet: None,
            pmt_pids: Vec::new(),
            pmt_packets: BTreeMap::new(),
            pending_out: BytesMut::with_capacity(chunk_bytes),
        }
    }

    #[inline]
    pub fn stats(&self) -> TsStats {
        self.stats
    }

    #[inline]
    pub fn is_synced(&self) -> bool {
        self.synced
    }

    #[inline]
    pub fn carry_len(&self) -> usize {
        self.carry.len()
    }

    /// Returns a contiguous priming buffer containing the cached PAT and PMT packet(s), if seen.
    pub fn priming_bytes(&self) -> Option<Bytes> {
        let pat = self.pat_packet.as_ref()?;
        let mut out = BytesMut::with_capacity(TS_PACKET_SIZE * (1 + self.pmt_packets.len()));
        out.extend_from_slice(pat);
        for pkt in self.pmt_packets.values() {
            out.extend_from_slice(pkt);
        }
        Some(out.freeze())
    }

    /// Feeds arbitrary upstream bytes and emits zero or more aligned `Bytes` chunks.
    /// Returns `(emitted_chunks, delta_stats, priming_updated)`.
    pub fn push(&mut self, input: &[u8]) -> (Vec<Bytes>, TsStats, bool) {
        let before = self.stats;
        let mut priming_updated = false;
        let mut out_chunks = Vec::new();

        self.carry.extend_from_slice(input);
        let mut pos = 0usize;
        let len = self.carry.len();

        while pos + TS_PACKET_SIZE <= len {
            if !self.synced {
                // Need two consecutive sync bytes separated by 188 bytes to confirm lock.
                if self.carry[pos] == TS_SYNC_BYTE {
                    if pos + TS_PACKET_SIZE < len {
                        if self.carry[pos + TS_PACKET_SIZE] == TS_SYNC_BYTE {
                            self.synced = true;
                        } else {
                            pos += 1;
                            self.stats.bytes_dropped += 1;
                            continue;
                        }
                    } else {
                        // Wait for one more byte before confirming sync.
                        break;
                    }
                } else if let Some(rel) =
                    self.carry[pos..len].iter().position(|&b| b == TS_SYNC_BYTE)
                {
                    pos += rel;
                    self.stats.bytes_dropped += rel as u64;
                    continue;
                } else {
                    self.stats.bytes_dropped += (len - pos) as u64;
                    pos = len;
                    break;
                }
            }

            if self.carry[pos] != TS_SYNC_BYTE {
                self.stats.sync_losses += 1;
                self.synced = false;
                continue;
            }

            let mut pkt_copy = [0u8; TS_PACKET_SIZE];
            pkt_copy.copy_from_slice(&self.carry[pos..pos + TS_PACKET_SIZE]);
            if self.inspect_packet(&pkt_copy) {
                priming_updated = true;
            }
            self.pending_out.extend_from_slice(&pkt_copy);
            if self.pending_out.len() >= self.chunk_bytes {
                let full = self.pending_out.split_to(self.chunk_bytes).freeze();
                out_chunks.push(full);
            }
            pos += TS_PACKET_SIZE;
        }

        if pos > 0 {
            self.carry.drain(..pos);
        }

        // Enforce strict upper bound on carry while unsynced with trailing garbage.
        if !self.synced && self.carry.len() >= TS_PACKET_SIZE * 2 {
            let excess = self.carry.len() - (TS_PACKET_SIZE * 2 - 1);
            self.carry.drain(..excess);
            self.stats.bytes_dropped += excess as u64;
        }

        let delta = TsStats {
            packets: self.stats.packets - before.packets,
            tei_errors: self.stats.tei_errors - before.tei_errors,
            cc_errors: self.stats.cc_errors - before.cc_errors,
            sync_losses: self.stats.sync_losses - before.sync_losses,
            bytes_dropped: self.stats.bytes_dropped - before.bytes_dropped,
        };

        (out_chunks, delta, priming_updated)
    }

    /// Flushes any complete aligned packets held in `pending_out` (e.g., on upstream EOF).
    pub fn flush(&mut self) -> Option<Bytes> {
        if self.pending_out.is_empty() {
            None
        } else {
            let len = self.pending_out.len();
            Some(self.pending_out.split_to(len).freeze())
        }
    }

    /// Clears sync/carry state between upstream reconnects while preserving PAT/PMT cache.
    pub fn reset_for_reconnect(&mut self) {
        self.carry.clear();
        self.synced = false;
        self.has_cc.fill(false);
    }

    fn inspect_packet(&mut self, pkt: &[u8]) -> bool {
        let b1 = pkt[1];
        let b2 = pkt[2];
        let b3 = pkt[3];
        let pid = (((b1 & 0x1F) as u16) << 8) | (b2 as u16);
        let tei = (b1 & 0x80) != 0;
        let pusi = (b1 & 0x40) != 0;
        let afc = (b3 >> 4) & 0x03;
        let cc = b3 & 0x0F;

        self.stats.packets += 1;
        if tei {
            self.stats.tei_errors += 1;
            return false;
        }

        let mut discont = false;
        let mut payload_off = 4usize;
        if afc == 2 || afc == 3 {
            let af_len = pkt[4] as usize;
            if af_len >= 1 && 5 < TS_PACKET_SIZE {
                discont = (pkt[5] & 0x80) != 0;
            }
            payload_off = 5usize.saturating_add(af_len);
        }

        let has_payload = (afc & 0x01) != 0;
        if pid != NULL_PID && has_payload {
            let idx = pid as usize;
            if self.has_cc[idx] && !discont {
                let prev = self.last_cc[idx];
                if cc != prev && cc != ((prev + 1) & 0x0F) {
                    self.stats.cc_errors += 1;
                }
            }
            self.last_cc[idx] = cc;
            self.has_cc[idx] = true;
        }

        if has_payload && pusi && payload_off < TS_PACKET_SIZE {
            if pid == PAT_PID {
                let mut copy = [0u8; TS_PACKET_SIZE];
                copy.copy_from_slice(pkt);
                let changed = self.pat_packet.as_ref() != Some(&copy);
                self.pat_packet = Some(copy);
                self.parse_pat_pmt_pids(&pkt[payload_off..]);
                return changed;
            }
            if self.pmt_pids.contains(&pid) {
                let mut copy = [0u8; TS_PACKET_SIZE];
                copy.copy_from_slice(pkt);
                let prev = self.pmt_packets.insert(pid, copy);
                return prev.as_ref() != Some(&copy);
            }
        }
        false
    }

    fn parse_pat_pmt_pids(&mut self, payload: &[u8]) {
        if payload.is_empty() {
            return;
        }
        let pointer = payload[0] as usize;
        let start = 1usize.saturating_add(pointer);
        if start + 8 > payload.len() {
            return;
        }
        let sec = &payload[start..];
        if sec[0] != 0x00 {
            return;
        }
        let sec_len = (((sec[1] & 0x0F) as usize) << 8) | (sec[2] as usize);
        let end = (3 + sec_len).min(sec.len());
        if end < 12 {
            return;
        }
        // Program entries run from offset 8 to end - 4 (CRC32).
        let mut p = 8;
        let mut found = Vec::new();
        while p + 4 <= end - 4 {
            let prog_num = ((sec[p] as u16) << 8) | (sec[p + 1] as u16);
            let pmt_pid = (((sec[p + 2] & 0x1F) as u16) << 8) | (sec[p + 3] as u16);
            if prog_num != 0 && pmt_pid != 0 && pmt_pid != NULL_PID && !found.contains(&pmt_pid) {
                found.push(pmt_pid);
            }
            p += 4;
        }
        if !found.is_empty() {
            self.pmt_pids = found;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_pkt(pid: u16, cc: u8, payload: u8) -> [u8; TS_PACKET_SIZE] {
        let mut pkt = [payload; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = ((pid >> 8) as u8) & 0x1F;
        pkt[2] = (pid & 0xFF) as u8;
        pkt[3] = 0x10 | (cc & 0x0F);
        pkt
    }

    #[test]
    fn resyncs_past_garbage_and_preserves_alignment() {
        let mut framer = TsFramer::new(2);
        let mut raw = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x47, 0x11, 0x22];
        for i in 0..4u8 {
            raw.extend_from_slice(&make_pkt(0x0100, i, i));
        }
        let (chunks, delta, _) = framer.push(&raw);
        assert_eq!(delta.packets, 4);
        assert_eq!(delta.cc_errors, 0);
        assert_eq!(chunks.len(), 2);
        for c in &chunks {
            assert_eq!(c.len(), 2 * TS_PACKET_SIZE);
            assert_eq!(c[0], TS_SYNC_BYTE);
            assert_eq!(c[TS_PACKET_SIZE], TS_SYNC_BYTE);
        }
        assert!(framer.is_synced());
        assert!(framer.carry_len() < TS_PACKET_SIZE);
    }

    #[test]
    fn detects_tei_and_cc_errors() {
        let mut framer = TsFramer::new(1);
        let mut raw = Vec::new();
        raw.extend_from_slice(&make_pkt(0x0100, 0, 1));
        raw.extend_from_slice(&make_pkt(0x0100, 3, 2)); // jump 0 -> 3
        let mut tei_pkt = make_pkt(0x0100, 4, 3);
        tei_pkt[1] |= 0x80;
        raw.extend_from_slice(&tei_pkt);

        let (_, delta, _) = framer.push(&raw);
        assert_eq!(delta.packets, 3);
        assert_eq!(delta.cc_errors, 1);
        assert_eq!(delta.tei_errors, 1);
    }
}

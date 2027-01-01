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

#[derive(Debug, Clone, Default)]
struct SectionAssembler {
    payload: Vec<u8>,
    expected_total_len: Option<usize>,
    last_cc: Option<u8>,
    started_pat_id: Option<(u16, u8)>,
}

impl SectionAssembler {
    fn reset(&mut self) {
        self.payload.clear();
        self.expected_total_len = None;
        self.last_cc = None;
        self.started_pat_id = None;
    }

    fn append_and_check(&mut self, bytes: &[u8]) -> Option<Vec<u8>> {
        self.payload.extend_from_slice(bytes);
        if self.expected_total_len.is_none() && self.payload.len() >= 3 {
            let sec_len = (((self.payload[1] & 0x0F) as usize) << 8) | (self.payload[2] as usize);
            let total = 3usize.saturating_add(sec_len);
            if !(12..=1024).contains(&total) {
                self.reset();
                return None;
            }
            self.expected_total_len = Some(total);
        }
        if let Some(total) = self.expected_total_len {
            if self.payload.len() >= total {
                let section = self.payload[..total].to_vec();
                self.reset();
                return Some(section);
            }
        }
        None
    }

    /// Feeds one TS packet belonging to a PSI table PID and returns completed raw sections.
    /// When `pusi` is set with a nonzero `pointer_field`, completes any outstanding
    /// section from the pointer prefix before parsing packed section(s).
    fn feed(
        &mut self,
        pkt: &[u8; TS_PACKET_SIZE],
        pusi: bool,
        cc: u8,
        payload_off: usize,
        expected_table_id: u8,
        pat_table_id: Option<(u16, u8)>,
    ) -> Vec<Vec<u8>> {
        let mut completed = Vec::new();
        if payload_off >= TS_PACKET_SIZE {
            return completed;
        }
        let body = &pkt[payload_off..];

        if pusi {
            if body.is_empty() {
                self.reset();
                return completed;
            }
            let pointer = body[0] as usize;
            let start = 1usize.saturating_add(pointer);
            if start > body.len() {
                self.reset();
                return completed;
            }

            // Finish any outstanding section using the pointer prefix before resetting.
            if pointer > 0 {
                if let Some(prev) = self.last_cc {
                    if cc == ((prev + 1) & 0x0F) && !self.payload.is_empty() {
                        if let Some(done) = self.append_and_check(&body[1..start]) {
                            completed.push(done);
                        }
                    }
                }
            }

            // Parse one or more packed PSI sections starting at `start` (stopping on 0xFF stuffing).
            self.reset();
            let mut rem = &body[start..];
            while !rem.is_empty() && rem[0] != 0xFF {
                if rem[0] != expected_table_id {
                    break;
                }
                if rem.len() >= 3 {
                    let sec_len = (((rem[1] & 0x0F) as usize) << 8) | (rem[2] as usize);
                    let total = 3usize.saturating_add(sec_len);
                    if !(12..=1024).contains(&total) {
                        break;
                    }
                    if rem.len() >= total {
                        completed.push(rem[..total].to_vec());
                        rem = &rem[total..];
                        continue;
                    }
                }
                // Trailing partial section carried into subsequent continuation packet(s).
                self.last_cc = Some(cc);
                self.started_pat_id = pat_table_id;
                self.append_and_check(rem);
                break;
            }
        } else {
            let Some(prev) = self.last_cc else {
                return completed;
            };
            if cc != ((prev + 1) & 0x0F) || self.payload.len() >= 1024 {
                self.reset();
                return completed;
            }
            self.last_cc = Some(cc);
            if let Some(done) = self.append_and_check(body) {
                completed.push(done);
            }
        }

        completed
    }
}

/// ISO/IEC 13818-1 CRC-32/MPEG-2 (polynomial 0x04C11DB7, init 0xFFFFFFFF, no reflect/xorout).
fn psi_crc32_mpeg2(bytes: &[u8]) -> u32 {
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

#[inline]
fn psi_section_crc_valid(section: &[u8]) -> bool {
    section.len() >= 12 && psi_crc32_mpeg2(section) == 0
}

#[derive(Debug, Clone)]
struct PatSection {
    program_pmts: Vec<(u16, u16)>,
    raw_section: Vec<u8>,
}

fn compute_pid_programs(sections: &BTreeMap<u8, PatSection>) -> BTreeMap<u16, Vec<u16>> {
    let mut map: BTreeMap<u16, Vec<u16>> = BTreeMap::new();
    for s in sections.values() {
        for &(prog_num, pmt_pid) in &s.program_pmts {
            let progs = map.entry(pmt_pid).or_default();
            if !progs.contains(&prog_num) {
                progs.push(prog_num);
            }
        }
    }
    for progs in map.values_mut() {
        progs.sort_unstable();
    }
    map
}

/// Packetizes accepted PSI sections into clean, minimal 188-byte MPEG-TS packets with
/// `0xFF` stuffing and ISO/IEC 13818-1 `pointer_field` framing. Because only validated
/// sections enter priming, rejected, stale, or duplicate sections from packed source
/// packets can never leak into priming output.
fn packetize_psi_sections(pid: u16, sections: &[&[u8]], out: &mut BytesMut) {
    if sections.is_empty() {
        return;
    }
    let mut cc = 0u8;
    let mut sec_idx = 0usize;
    let mut sec_off = 0usize;

    while sec_idx < sections.len() {
        let mut pkt = [0xFFu8; TS_PACKET_SIZE];
        let continuing = sec_off > 0;
        let remaining_cur = sections[sec_idx].len() - sec_off;
        // Set PUSI whenever a new section begins in this packet.
        let starts_new = !continuing || (remaining_cur < 183 && sec_idx + 1 < sections.len());

        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = if starts_new { 0x40 } else { 0x00 } | (((pid >> 8) as u8) & 0x1F);
        pkt[2] = (pid & 0xFF) as u8;
        pkt[3] = 0x10 | (cc & 0x0F);
        cc = (cc + 1) & 0x0F;

        let mut pos = if starts_new {
            pkt[4] = if continuing {
                remaining_cur as u8
            } else {
                0x00
            };
            5
        } else {
            4
        };

        let mut finished_cur = false;
        while pos < TS_PACKET_SIZE && sec_idx < sections.len() {
            if finished_cur && !starts_new {
                break;
            }
            let src = &sections[sec_idx][sec_off..];
            let n = src.len().min(TS_PACKET_SIZE - pos);
            pkt[pos..pos + n].copy_from_slice(&src[..n]);
            pos += n;
            sec_off += n;
            if sec_off == sections[sec_idx].len() {
                sec_idx += 1;
                sec_off = 0;
                finished_cur = true;
            }
        }

        out.extend_from_slice(&pkt);
    }
}

/// Stateful 188-byte MPEG-TS packet framer with TEI/CC inspection and complete PSI PAT/PMT caching.
///
/// Invariants:
/// - Every emitted chunk and pending buffer has length equal to an exact multiple of 188 bytes.
/// - Every 188-byte packet in every emitted chunk begins with `0x47`.
/// - When `synced == true`, `carry.len() < 188`.
/// - When `synced == false`, after draining input, `carry.len() < 376`.
/// - Exact byte conservation across every call:
///   `carry_in + pending_in + input_len == emitted_bytes + pending_out + dropped + carry_out`.
pub struct TsFramer {
    chunk_bytes: usize,
    carry: Vec<u8>,
    synced: bool,
    last_cc: [u8; 8192],
    has_cc: [bool; 8192],
    stats: TsStats,
    pat_asm: SectionAssembler,
    pat_table_id: Option<(u16, u8)>, // (transport_stream_id, version_number)
    pat_last_section: Option<u8>,
    pat_sections: BTreeMap<u8, PatSection>,
    pat_pid_programs: BTreeMap<u16, Vec<u16>>,
    active_pmt_programs: BTreeMap<u16, Vec<u16>>,
    pmt_asms: BTreeMap<u16, SectionAssembler>,
    pmt_sections: BTreeMap<(u16, u16), Vec<u8>>, // (pmt_pid, program_number) -> raw section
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
            pat_asm: SectionAssembler::default(),
            pat_table_id: None,
            pat_last_section: None,
            pat_sections: BTreeMap::new(),
            pat_pid_programs: BTreeMap::new(),
            active_pmt_programs: BTreeMap::new(),
            pmt_asms: BTreeMap::new(),
            pmt_sections: BTreeMap::new(),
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

    #[inline]
    pub fn pending_len(&self) -> usize {
        self.pending_out.len()
    }

    fn pat_is_complete(&self) -> bool {
        let Some(last_sec) = self.pat_last_section else {
            return false;
        };
        (0..=last_sec).all(|n| self.pat_sections.contains_key(&n))
    }

    /// Rebuilds a contiguous priming buffer solely from validated sections of the latest
    /// complete PAT followed by validated active PMT sections grouped per PID.
    pub fn priming_bytes(&self) -> Option<Bytes> {
        if !self.pat_is_complete() {
            return None;
        }
        let mut out = BytesMut::new();
        let pat_secs: Vec<&[u8]> = self
            .pat_sections
            .values()
            .map(|s| s.raw_section.as_slice())
            .collect();
        packetize_psi_sections(PAT_PID, &pat_secs, &mut out);

        let mut per_pid: BTreeMap<u16, Vec<&[u8]>> = BTreeMap::new();
        for (&(pid, _prog), sec) in &self.pmt_sections {
            per_pid.entry(pid).or_default().push(sec.as_slice());
        }
        for (pid, secs) in per_pid {
            packetize_psi_sections(pid, &secs, &mut out);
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

    /// Clears sync, carry, CC tracking, and partial/stale PSI tables between upstream reconnects.
    pub fn reset_for_reconnect(&mut self) {
        self.carry.clear();
        self.synced = false;
        self.has_cc.fill(false);
        self.pat_asm.reset();
        self.pat_table_id = None;
        self.pat_last_section = None;
        self.pat_sections.clear();
        self.pat_pid_programs.clear();
        self.active_pmt_programs.clear();
        self.pmt_asms.clear();
        self.pmt_sections.clear();
    }

    fn inspect_packet(&mut self, pkt: &[u8; TS_PACKET_SIZE]) -> bool {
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
            if pid == PAT_PID {
                self.pat_asm.reset();
            } else if let Some(asm) = self.pmt_asms.get_mut(&pid) {
                asm.reset();
            }
            return false;
        }

        let mut discont = false;
        let mut payload_off = 4usize;
        if afc == 2 || afc == 3 {
            let af_len = pkt[4] as usize;
            if af_len >= 1 {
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

        let mut updated = false;
        if has_payload && payload_off < TS_PACKET_SIZE {
            let pat_incomplete = !self.pat_is_complete();
            let pmt_eligible = self.pat_pid_programs.contains_key(&pid)
                || (pat_incomplete && self.active_pmt_programs.contains_key(&pid));
            if pid == PAT_PID {
                for section in
                    self.pat_asm
                        .feed(pkt, pusi, cc, payload_off, 0x00, self.pat_table_id)
                {
                    if self.apply_pat_section(section) {
                        updated = true;
                    }
                }
            } else if pmt_eligible {
                let pat_id = self.pat_table_id;
                let asm = self.pmt_asms.entry(pid).or_default();
                for section in asm.feed(pkt, pusi, cc, payload_off, 0x02, pat_id) {
                    // Reject "next" (future) PMT sections, structurally short PMTs, and bad CRCs.
                    // Minimal valid ISO/IEC 13818-1 PMT is 3 + 13 = 16 bytes.
                    if section.len() < 16
                        || (section[5] & 0x01) == 0
                        || !psi_section_crc_valid(&section)
                    {
                        continue;
                    }
                    // Validate program_number against the collected (or active, while PAT is
                    // incomplete) mapping for this PID.
                    let prog_num = ((section[3] as u16) << 8) | (section[4] as u16);
                    let valid_prog = self
                        .pat_pid_programs
                        .get(&pid)
                        .is_some_and(|progs| progs.contains(&prog_num))
                        || (pat_incomplete
                            && self
                                .active_pmt_programs
                                .get(&pid)
                                .is_some_and(|progs| progs.contains(&prog_num)));
                    if !valid_prog {
                        continue;
                    }
                    let key = (pid, prog_num);
                    let changed = self.pmt_sections.get(&key) != Some(&section);
                    self.pmt_sections.insert(key, section);
                    if self.pat_is_complete() && changed {
                        updated = true;
                    }
                }
            }
        }
        updated
    }

    /// Incorporates one completed PAT section keyed by `(transport_stream_id, version_number)`.
    /// Retires obsolete or reassigned PMTs once ALL sections `0..=last_section_number` are present.
    fn apply_pat_section(&mut self, sec: Vec<u8>) -> bool {
        if !psi_section_crc_valid(&sec) || sec[0] != 0x00 {
            return false;
        }
        let sec_len = (((sec[1] & 0x0F) as usize) << 8) | (sec[2] as usize);
        let end = (3usize.saturating_add(sec_len)).min(sec.len());
        if end < 12 {
            return false;
        }
        let tsid = ((sec[3] as u16) << 8) | (sec[4] as u16);
        let version = (sec[5] >> 1) & 0x1F;
        let current_next = (sec[5] & 0x01) != 0;
        if !current_next {
            return false;
        }
        let section_number = sec[6];
        let last_section_number = sec[7];
        if section_number > last_section_number {
            return false;
        }

        let id = (tsid, version);
        let tsid_changed = self
            .pat_table_id
            .is_some_and(|(prev_tsid, _)| prev_tsid != tsid);
        if self.pat_table_id != Some(id) || self.pat_last_section != Some(last_section_number) {
            self.pat_table_id = Some(id);
            self.pat_last_section = Some(last_section_number);
            self.pat_sections.clear();
            if tsid_changed {
                self.pat_pid_programs.clear();
                self.active_pmt_programs.clear();
                self.pmt_asms.clear();
                self.pmt_sections.clear();
            }
        }

        let mut sec_program_pmts = Vec::new();
        let mut p = 8;
        while p + 4 <= end - 4 {
            let prog_num = ((sec[p] as u16) << 8) | (sec[p + 1] as u16);
            let pmt_pid = (((sec[p + 2] & 0x1F) as u16) << 8) | (sec[p + 3] as u16);
            if prog_num != 0 && pmt_pid != 0 && pmt_pid != NULL_PID {
                let pair = (prog_num, pmt_pid);
                if !sec_program_pmts.contains(&pair) {
                    sec_program_pmts.push(pair);
                }
            }
            p += 4;
        }

        let changed = self
            .pat_sections
            .get(&section_number)
            .is_none_or(|prev| prev.raw_section != sec);
        self.pat_sections.insert(
            section_number,
            PatSection {
                program_pmts: sec_program_pmts,
                raw_section: sec,
            },
        );

        // Merge known PID -> program mappings across collected sections; only retire
        // removed/reassigned PMTs once the PAT table is complete.
        let new_pid_programs = compute_pid_programs(&self.pat_sections);
        self.pat_pid_programs = new_pid_programs.clone();

        if self.pat_is_complete() {
            let prev_len = self.pmt_sections.len();
            let prev_active = &self.active_pmt_programs;
            let cur_pat_id = self.pat_table_id;
            self.pmt_sections.retain(|&(pid, prog), _| {
                new_pid_programs
                    .get(&pid)
                    .is_some_and(|progs| progs.contains(&prog))
            });
            self.pmt_asms.retain(|pid, asm| {
                new_pid_programs.get(pid).is_some_and(|new_progs| {
                    // Keep assemblies started under this PAT version (even if multi-section
                    // transition altered the PID's mapping) or PIDs whose mapping didn't change.
                    asm.started_pat_id == cur_pat_id
                        || prev_active
                            .get(pid)
                            .is_some_and(|old_progs| old_progs == new_progs)
                })
            });
            let mapping_changed = self.active_pmt_programs != new_pid_programs;
            self.active_pmt_programs = new_pid_programs;
            return changed || mapping_changed || self.pmt_sections.len() != prev_len;
        }
        tsid_changed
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

    fn finalize_psi_crc(sec: &mut [u8]) {
        let n = sec.len();
        let crc = psi_crc32_mpeg2(&sec[..n - 4]);
        sec[n - 4..].copy_from_slice(&crc.to_be_bytes());
    }

    fn make_pat_pkt(
        cc: u8,
        version: u8,
        sec_num: u8,
        last_sec: u8,
        prog_num: u16,
        pmt_pid: u16,
    ) -> [u8; TS_PACKET_SIZE] {
        let mut pkt = [0xFFu8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x40; // PUSI, PID 0
        pkt[2] = 0x00;
        pkt[3] = 0x10 | (cc & 0x0F);
        pkt[4] = 0x00; // pointer_field
        let sec_len: u16 = 5 + 4 + 4; // 13
        pkt[5] = 0x00; // table_id PAT
        pkt[6] = 0xB0 | ((sec_len >> 8) as u8);
        pkt[7] = (sec_len & 0xFF) as u8;
        pkt[8] = 0x00;
        pkt[9] = 0x01; // tsid = 1
        pkt[10] = 0xC0 | ((version & 0x1F) << 1) | 0x01;
        pkt[11] = sec_num;
        pkt[12] = last_sec;
        pkt[13] = (prog_num >> 8) as u8;
        pkt[14] = (prog_num & 0xFF) as u8;
        pkt[15] = 0xE0 | (((pmt_pid >> 8) as u8) & 0x1F);
        pkt[16] = (pmt_pid & 0xFF) as u8;
        finalize_psi_crc(&mut pkt[5..21]);
        pkt
    }

    fn make_split_pmt_pkts(
        pmt_pid: u16,
        prog_num: u16,
        cc0: u8,
    ) -> ([u8; TS_PACKET_SIZE], [u8; TS_PACKET_SIZE]) {
        let sec_len: u16 = 220;
        let total = 3 + sec_len as usize; // 223 bytes
        let mut sec = vec![0xAAu8; total];
        sec[0] = 0x02; // table_id PMT
        sec[1] = 0xB0 | ((sec_len >> 8) as u8);
        sec[2] = (sec_len & 0xFF) as u8;
        sec[3] = (prog_num >> 8) as u8;
        sec[4] = (prog_num & 0xFF) as u8;
        sec[5] = 0xC1; // version 0, current_next_indicator = 1
        sec[6] = 0x00; // section_number = 0
        sec[7] = 0x00; // last_section_number = 0
        sec[8] = 0xE1; // PCR_PID = 0x0100
        sec[9] = 0x00;
        sec[10] = 0xF0; // program_info_length = 0
        sec[11] = 0x00;
        // One elementary stream entry: MPEG-2 video on PID 0x0100 with a 202-byte ES info loop
        // containing a 200-byte private descriptor (0x80) whose payload spans sec[19..219].
        sec[12..17].copy_from_slice(&[0x02, 0xE1, 0x00, 0xF0, 202]);
        sec[17..19].copy_from_slice(&[0x80, 200]);
        finalize_psi_crc(&mut sec);

        let mut p0 = [0xFFu8; TS_PACKET_SIZE];
        p0[0] = TS_SYNC_BYTE;
        p0[1] = 0x40 | (((pmt_pid >> 8) as u8) & 0x1F);
        p0[2] = (pmt_pid & 0xFF) as u8;
        p0[3] = 0x10 | (cc0 & 0x0F);
        p0[4] = 0x00; // pointer_field
        p0[5..188].copy_from_slice(&sec[..183]);

        let mut p1 = [0xFFu8; TS_PACKET_SIZE];
        p1[0] = TS_SYNC_BYTE;
        p1[1] = ((pmt_pid >> 8) as u8) & 0x1F;
        p1[2] = (pmt_pid & 0xFF) as u8;
        p1[3] = 0x10 | ((cc0 + 1) & 0x0F);
        p1[4..4 + 40].copy_from_slice(&sec[183..223]);
        (p0, p1)
    }

    fn make_pmt_pkt(pmt_pid: u16, prog_num: u16, cc: u8, version: u8) -> [u8; TS_PACKET_SIZE] {
        let mut pkt = [0xFFu8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x40 | (((pmt_pid >> 8) as u8) & 0x1F);
        pkt[2] = (pmt_pid & 0xFF) as u8;
        pkt[3] = 0x10 | (cc & 0x0F);
        pkt[4] = 0x00;
        // Minimal valid ISO/IEC 13818-1 PMT: 3-byte header + 13-byte body/CRC = 16 bytes.
        pkt[5..21].copy_from_slice(&[
            0x02,
            0xB0,
            0x0D,
            (prog_num >> 8) as u8,
            (prog_num & 0xFF) as u8,
            0xC0 | ((version & 0x1F) << 1) | 0x01,
            0x00,
            0x00,
            0xE1,
            0x00,
            0xF0,
            0x00,
            0x00,
            0x00,
            0x00,
            0x00,
        ]);
        finalize_psi_crc(&mut pkt[5..21]);
        pkt
    }

    fn extract_priming_pmt_programs(priming: &[u8]) -> Vec<(u16, u16)> {
        let mut checker = TsFramer::new(1);
        let (_, delta, _) = checker.push(priming);
        assert_eq!(delta.cc_errors, 0);
        assert_eq!(delta.tei_errors, 0);
        assert_eq!(delta.sync_losses, 0);
        checker.pmt_sections.keys().copied().collect()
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

    #[test]
    fn assembles_split_pmt_and_retires_obsolete_pmts() {
        let mut framer = TsFramer::new(1);
        let pat1 = make_pat_pkt(0, 1, 0, 0, 1, 0x0101);
        let (pmt1_a, pmt1_b) = make_split_pmt_pkts(0x0101, 1, 0);
        let mut first = Vec::new();
        first.extend_from_slice(&pat1);
        first.extend_from_slice(&pmt1_a);
        first.extend_from_slice(&make_pkt(0x0200, 0, 0));
        framer.push(&first);
        assert_eq!(framer.priming_bytes().unwrap().len(), TS_PACKET_SIZE);

        let mut second = Vec::new();
        second.extend_from_slice(&pmt1_b);
        second.extend_from_slice(&make_pkt(0x0200, 1, 0));
        let (_, _, updated) = framer.push(&second);
        assert!(updated);
        let priming = framer.priming_bytes().unwrap();
        assert_eq!(priming.len(), 3 * TS_PACKET_SIZE);
        assert_eq!(extract_priming_pmt_programs(&priming), vec![(0x0101, 1)]);

        let pat2 = make_pat_pkt(1, 2, 0, 0, 1, 0x0102);
        let mut third = Vec::new();
        third.extend_from_slice(&pat2);
        third.extend_from_slice(&make_pkt(0x0200, 2, 0));
        let (_, _, updated2) = framer.push(&third);
        assert!(updated2);
        assert_eq!(framer.priming_bytes().unwrap().len(), TS_PACKET_SIZE);
    }

    #[test]
    fn multi_section_pat_keeps_both_sections_and_finishes_pointer_prefix() {
        let mut framer = TsFramer::new(1);
        let pat_s0 = make_pat_pkt(0, 1, 0, 1, 1, 0x0101);
        let pat_s1 = make_pat_pkt(1, 1, 1, 1, 2, 0x0102);

        let mut raw = Vec::new();
        raw.extend_from_slice(&pat_s0);
        raw.extend_from_slice(&make_pkt(0x0200, 0, 0));
        framer.push(&raw);
        // Incomplete multi-section PAT must not be published yet.
        assert!(framer.priming_bytes().is_none());

        let mut raw2 = Vec::new();
        raw2.extend_from_slice(&pat_s1);
        raw2.extend_from_slice(&make_pkt(0x0200, 1, 0));
        let (_, _, updated) = framer.push(&raw2);
        assert!(updated);
        let pat_priming = framer.priming_bytes().unwrap();
        // Both 16-byte PAT sections pack cleanly into one TS packet.
        assert_eq!(pat_priming.len(), TS_PACKET_SIZE);

        // Split PMT whose final continuation bytes live in a PUSI packet with nonzero pointer_field.
        let (pmt_a, pmt_b_raw) = make_split_pmt_pkts(0x0101, 1, 0);
        let mut pmt_b = [0xFFu8; TS_PACKET_SIZE];
        pmt_b[0] = pmt_b_raw[0];
        pmt_b[1] = pmt_b_raw[1] | 0x40; // PUSI = 1
        pmt_b[2] = pmt_b_raw[2];
        pmt_b[3] = pmt_b_raw[3];
        pmt_b[4] = 40; // pointer_field completes remaining 40 bytes of section 220 (223 - 183 = 40)
        pmt_b[5..45].copy_from_slice(&pmt_b_raw[4..44]);
        // Start a conforming PSI section (valid-CRC next PMT) right at the pointer boundary.
        let mut next_pmt = make_pmt_pkt(0x0101, 1, 0, 1);
        next_pmt[10] = 0xC2; // version 1, current_next_indicator = 0
        finalize_psi_crc(&mut next_pmt[5..21]);
        pmt_b[45..61].copy_from_slice(&next_pmt[5..21]);
        let mut raw3 = Vec::new();
        raw3.extend_from_slice(&pmt_a);
        raw3.extend_from_slice(&pmt_b);
        raw3.extend_from_slice(&make_pkt(0x0200, 2, 0));
        let (_, _, updated3) = framer.push(&raw3);
        assert!(updated3);
        let priming = framer.priming_bytes().unwrap();
        assert_eq!(priming.len(), 3 * TS_PACKET_SIZE);
        assert_eq!(extract_priming_pmt_programs(&priming), vec![(0x0101, 1)]);
    }

    #[test]
    fn parses_multiple_packed_pat_sections_and_rejects_future_pmt() {
        let mut framer = TsFramer::new(1);
        let mut packed = [0xFFu8; TS_PACKET_SIZE];
        packed[0] = TS_SYNC_BYTE;
        packed[1] = 0x40;
        packed[2] = 0x00;
        packed[3] = 0x10;
        packed[4] = 0x00;
        let mut sec0 = [
            0x00, 0xB0, 0x0D, 0x00, 0x01, 0xC3, 0x00, 0x01, 0x00, 0x01, 0xE1, 0x01, 0x00, 0x00,
            0x00, 0x00,
        ];
        let mut sec1 = [
            0x00, 0xB0, 0x0D, 0x00, 0x01, 0xC3, 0x01, 0x01, 0x00, 0x02, 0xE1, 0x02, 0x00, 0x00,
            0x00, 0x00,
        ];
        finalize_psi_crc(&mut sec0);
        finalize_psi_crc(&mut sec1);
        packed[5..21].copy_from_slice(&sec0);
        packed[21..37].copy_from_slice(&sec1);

        let mut raw = Vec::new();
        raw.extend_from_slice(&packed);
        raw.extend_from_slice(&make_pkt(0x0200, 0, 0));
        let (_, _, updated) = framer.push(&raw);
        assert!(updated);
        let pat_priming = framer.priming_bytes().unwrap();
        assert_eq!(pat_priming.len(), TS_PACKET_SIZE);
        assert_eq!(&pat_priming[..], &packed[..]);

        // Active PMT on 0x0101 (current_next_indicator = 1).
        let pmt_cur = make_pmt_pkt(0x0101, 1, 0, 1);
        let mut raw2 = Vec::new();
        raw2.extend_from_slice(&pmt_cur);
        raw2.extend_from_slice(&make_pkt(0x0200, 1, 0));
        framer.push(&raw2);
        let active_priming = framer.priming_bytes().unwrap();
        assert_eq!(active_priming.len(), 2 * TS_PACKET_SIZE);

        // Future PMT on 0x0101 (current_next_indicator = 0, valid CRC) must NOT replace priming.
        let mut pmt_future = pmt_cur;
        pmt_future[3] = 0x11;
        pmt_future[10] = 0xC4; // version 2, current_next_indicator = 0
        finalize_psi_crc(&mut pmt_future[5..21]);
        assert!(psi_section_crc_valid(&pmt_future[5..21]));
        let mut raw3 = Vec::new();
        raw3.extend_from_slice(&pmt_future);
        raw3.extend_from_slice(&make_pkt(0x0200, 2, 0));
        let (_, _, updated_future) = framer.push(&raw3);
        assert!(!updated_future);
        assert_eq!(framer.priming_bytes().unwrap(), active_priming);
    }

    #[test]
    fn pat_pointer_prefix_boundary_packet_is_not_duplicated() {
        let mut framer = TsFramer::new(1);
        let sec0_len: u16 = 181; // total = 184 bytes (183 in pkt0 payload, 1 byte in pkt1 pointer prefix)
        let mut sec0 = vec![0u8; 3 + sec0_len as usize];
        sec0[0] = 0x00;
        sec0[1] = 0xB0 | ((sec0_len >> 8) as u8);
        sec0[2] = (sec0_len & 0xFF) as u8;
        sec0[3] = 0x00;
        sec0[4] = 0x01;
        sec0[5] = 0xC3;
        sec0[6] = 0x00;
        sec0[7] = 0x01;
        // Populate 43 valid 4-byte program entries (sec0[8..180]).
        for i in 0..43u16 {
            let off = 8 + (i as usize) * 4;
            let prog = 1 + i;
            let pid = 0x0101 + i;
            sec0[off] = (prog >> 8) as u8;
            sec0[off + 1] = (prog & 0xFF) as u8;
            sec0[off + 2] = 0xE0 | (((pid >> 8) as u8) & 0x1F);
            sec0[off + 3] = (pid & 0xFF) as u8;
        }
        finalize_psi_crc(&mut sec0);

        let mut p0 = [0xFFu8; TS_PACKET_SIZE];
        p0[0] = TS_SYNC_BYTE;
        p0[1] = 0x40;
        p0[2] = 0x00;
        p0[3] = 0x10;
        p0[4] = 0x00;
        p0[5..188].copy_from_slice(&sec0[..183]);

        let mut p1 = [0xFFu8; TS_PACKET_SIZE];
        p1[0] = TS_SYNC_BYTE;
        p1[1] = 0x40;
        p1[2] = 0x00;
        p1[3] = 0x11;
        p1[4] = 0x01;
        p1[5] = sec0[183];
        let mut sec1 = [
            0x00, 0xB0, 0x0D, 0x00, 0x01, 0xC3, 0x01, 0x01, 0x00, 0x2C, 0xE1, 0x2C, 0x00, 0x00,
            0x00, 0x00,
        ];
        finalize_psi_crc(&mut sec1);
        p1[6..22].copy_from_slice(&sec1);

        let mut raw = Vec::new();
        raw.extend_from_slice(&p0);
        raw.extend_from_slice(&p1);
        raw.extend_from_slice(&make_pkt(0x0200, 0, 0));
        let (_, _, updated) = framer.push(&raw);
        assert!(updated);
        let priming = framer.priming_bytes().unwrap();
        assert_eq!(priming.len(), 2 * TS_PACKET_SIZE);
        assert_eq!(&priming[..TS_PACKET_SIZE], &p0[..]);
        assert_eq!(&priming[TS_PACKET_SIZE..], &p1[..]);
    }

    #[test]
    fn pat_reassignment_invalidates_cached_pmt_and_partial_assembler() {
        let mut framer = TsFramer::new(1);
        let pat1 = make_pat_pkt(0, 1, 0, 0, 1, 0x0101);
        let (pmt1_a, pmt1_b) = make_split_pmt_pkts(0x0101, 1, 0);
        let mut first = Vec::new();
        first.extend_from_slice(&pat1);
        first.extend_from_slice(&pmt1_a);
        first.extend_from_slice(&pmt1_b);
        first.extend_from_slice(&make_pkt(0x0200, 0, 0));
        framer.push(&first);
        assert_eq!(framer.priming_bytes().unwrap().len(), 3 * TS_PACKET_SIZE);

        // Start a partial split PMT on 0x0101 (first half only, prog 1) before reassignment.
        let (partial_a, partial_b) = make_split_pmt_pkts(0x0101, 1, 2);
        let mut second = Vec::new();
        second.extend_from_slice(&partial_a);
        second.extend_from_slice(&make_pkt(0x0200, 1, 0));
        framer.push(&second);

        // PAT v2 reassigns the SAME PID 0x0101 from program 1 to program 2.
        let pat2 = make_pat_pkt(1, 2, 0, 0, 2, 0x0101);
        let mut third = Vec::new();
        third.extend_from_slice(&pat2);
        third.extend_from_slice(&make_pkt(0x0200, 2, 0));
        let (_, _, updated) = framer.push(&third);
        assert!(updated);
        let pat2_priming = framer.priming_bytes().unwrap();
        assert_eq!(pat2_priming.len(), TS_PACKET_SIZE);
        assert_eq!(&pat2_priming[4..], &pat2[4..]);
        assert!(extract_priming_pmt_programs(&pat2_priming).is_empty());

        // Continuation packet from the old partial assembler must NOT complete a stale PMT.
        let mut fourth = Vec::new();
        fourth.extend_from_slice(&partial_b);
        fourth.extend_from_slice(&make_pkt(0x0200, 3, 0));
        let (_, _, updated_stale) = framer.push(&fourth);
        assert!(!updated_stale);
        assert_eq!(framer.priming_bytes().unwrap().len(), TS_PACKET_SIZE);

        // A delayed COMPLETE current PMT for the old program 1 must also be rejected.
        let stale_complete_pmt = make_pmt_pkt(0x0101, 1, 4, 2);
        let mut fifth = Vec::new();
        fifth.extend_from_slice(&stale_complete_pmt);
        fifth.extend_from_slice(&make_pkt(0x0200, 4, 0));
        let (_, _, updated_stale_full) = framer.push(&fifth);
        assert!(!updated_stale_full);
        assert_eq!(framer.priming_bytes().unwrap().len(), TS_PACKET_SIZE);

        // A complete current PMT for the new program 2 on 0x0101 IS accepted.
        let valid_pmt = make_pmt_pkt(0x0101, 2, 5, 2);
        let mut sixth = Vec::new();
        sixth.extend_from_slice(&valid_pmt);
        sixth.extend_from_slice(&make_pkt(0x0200, 5, 0));
        let (_, _, updated_valid) = framer.push(&sixth);
        assert!(updated_valid);
        let priming = framer.priming_bytes().unwrap();
        assert_eq!(priming.len(), 2 * TS_PACKET_SIZE);
        assert_eq!(&priming[4..TS_PACKET_SIZE], &pat2[4..]);
        assert_eq!(&priming[TS_PACKET_SIZE + 4..], &valid_pmt[4..]);
        assert_eq!(extract_priming_pmt_programs(&priming), vec![(0x0101, 2)]);
    }

    #[test]
    fn packed_pmt_excludes_rejected_and_removed_programs() {
        let mut framer = TsFramer::new(1);
        // PAT v1 maps both program 1 and program 2 to shared PID 0x0101.
        let mut pat1 = [0xFFu8; TS_PACKET_SIZE];
        pat1[0] = TS_SYNC_BYTE;
        pat1[1] = 0x40;
        pat1[2] = 0x00;
        pat1[3] = 0x10;
        pat1[4] = 0x00;
        let sec_len: u16 = 5 + 8 + 4; // 17
        pat1[5] = 0x00;
        pat1[6] = 0xB0 | ((sec_len >> 8) as u8);
        pat1[7] = (sec_len & 0xFF) as u8;
        pat1[8..13].copy_from_slice(&[0x00, 0x01, 0xC1, 0x00, 0x00]);
        pat1[13..17].copy_from_slice(&[0x00, 0x01, 0xE1, 0x01]);
        pat1[17..21].copy_from_slice(&[0x00, 0x02, 0xE1, 0x01]);
        finalize_psi_crc(&mut pat1[5..25]);

        let pmt_prog1 = make_pmt_pkt(0x0101, 1, 0, 1);
        let pmt_prog2 = make_pmt_pkt(0x0101, 2, 1, 1);
        let pmt_bogus = make_pmt_pkt(0x0101, 99, 2, 1);

        // Single packed TS packet holds prog 1, prog 2, and unmapped prog 99.
        let mut packed = [0xFFu8; TS_PACKET_SIZE];
        packed[0] = TS_SYNC_BYTE;
        packed[1] = 0x41;
        packed[2] = 0x01;
        packed[3] = 0x10;
        packed[4] = 0x00;
        packed[5..21].copy_from_slice(&pmt_prog1[5..21]);
        packed[21..37].copy_from_slice(&pmt_prog2[5..21]);
        packed[37..53].copy_from_slice(&pmt_bogus[5..21]);

        let mut raw = Vec::new();
        raw.extend_from_slice(&pat1);
        raw.extend_from_slice(&packed);
        raw.extend_from_slice(&make_pkt(0x0200, 0, 0));
        let (_, _, updated) = framer.push(&raw);
        assert!(updated);
        let priming = framer.priming_bytes().unwrap();
        assert_eq!(priming.len(), 2 * TS_PACKET_SIZE);
        assert_eq!(
            extract_priming_pmt_programs(&priming),
            vec![(0x0101, 1), (0x0101, 2)]
        );
        // Bogus program 99 bytes must not appear in rebuilt priming.
        assert!(
            !priming[TS_PACKET_SIZE..]
                .windows(16)
                .any(|w| w == &pmt_bogus[5..21]),
            "rejected program 99 leaked into priming bytes"
        );

        // PAT v2 removes program 1, keeping only program 2 on 0x0101.
        let pat2 = make_pat_pkt(1, 2, 0, 0, 2, 0x0101);
        let mut raw2 = Vec::new();
        raw2.extend_from_slice(&pat2);
        raw2.extend_from_slice(&make_pkt(0x0200, 1, 0));
        let (_, _, updated2) = framer.push(&raw2);
        assert!(updated2);
        let priming2 = framer.priming_bytes().unwrap();
        assert_eq!(priming2.len(), 2 * TS_PACKET_SIZE);
        assert_eq!(extract_priming_pmt_programs(&priming2), vec![(0x0101, 2)]);
        // Removed program 1 bytes must not remain reachable through program 2's entry.
        assert!(
            !priming2[TS_PACKET_SIZE..]
                .windows(16)
                .any(|w| w == &pmt_prog1[5..21]),
            "removed program 1 leaked into priming bytes"
        );
    }

    #[test]
    fn multi_section_pat_preserves_valid_partial_pmt_started_mid_transition() {
        let mut framer = TsFramer::new(1);
        // PAT v1 maps prog 1 -> 0x0101.
        let pat1 = make_pat_pkt(0, 1, 0, 0, 1, 0x0101);
        let mut raw1 = Vec::new();
        raw1.extend_from_slice(&pat1);
        raw1.extend_from_slice(&make_pkt(0x0200, 0, 0));
        framer.push(&raw1);

        // PAT v2 (2 sections): sec 0 reassigns 0x0101 from prog 1 -> prog 2.
        let pat2_s0 = make_pat_pkt(1, 2, 0, 1, 2, 0x0101);
        let (pmt2_a, pmt2_b) = make_split_pmt_pkts(0x0101, 2, 0);
        let mut raw2 = Vec::new();
        raw2.extend_from_slice(&pat2_s0);
        raw2.extend_from_slice(&pmt2_a);
        raw2.extend_from_slice(&make_pkt(0x0200, 1, 0));
        framer.push(&raw2);
        assert!(framer.priming_bytes().is_none());

        // PAT v2 sec 1 completes the table (unrelated prog 3 -> 0x0102).
        let pat2_s1 = make_pat_pkt(2, 2, 1, 1, 3, 0x0102);
        let mut raw3 = Vec::new();
        raw3.extend_from_slice(&pat2_s1);
        raw3.extend_from_slice(&make_pkt(0x0200, 2, 0));
        framer.push(&raw3);
        assert_eq!(framer.priming_bytes().unwrap().len(), TS_PACKET_SIZE);

        // Continuation of prog 2 PMT started during PAT v2 transition MUST be preserved.
        let mut raw4 = Vec::new();
        raw4.extend_from_slice(&pmt2_b);
        raw4.extend_from_slice(&make_pkt(0x0200, 3, 0));
        let (_, _, updated) = framer.push(&raw4);
        assert!(updated);
        let priming = framer.priming_bytes().unwrap();
        assert_eq!(priming.len(), 3 * TS_PACKET_SIZE);
        assert_eq!(extract_priming_pmt_programs(&priming), vec![(0x0101, 2)]);
    }

    #[test]
    fn rejects_tei_and_corrupted_crc_psi_sections() {
        let mut framer = TsFramer::new(1);
        let pat1 = make_pat_pkt(0, 1, 0, 0, 1, 0x0101);
        let pmt1 = make_pmt_pkt(0x0101, 1, 0, 1);
        let mut init = Vec::new();
        init.extend_from_slice(&pat1);
        init.extend_from_slice(&pmt1);
        init.extend_from_slice(&make_pkt(0x0200, 0, 0));
        framer.push(&init);
        let baseline = framer.priming_bytes().unwrap();

        // Corrupted complete PAT (bad CRC).
        let mut bad_pat = make_pat_pkt(1, 2, 0, 0, 1, 0x0102);
        bad_pat[18] ^= 0x01;
        let mut raw_bad_pat = Vec::new();
        raw_bad_pat.extend_from_slice(&bad_pat);
        raw_bad_pat.extend_from_slice(&make_pkt(0x0200, 1, 0));
        let (_, _, upd1) = framer.push(&raw_bad_pat);
        assert!(!upd1);
        assert_eq!(framer.priming_bytes().unwrap(), baseline);

        // Corrupted complete PMT (bad CRC).
        let mut bad_pmt = make_pmt_pkt(0x0101, 1, 1, 2);
        bad_pmt[14] ^= 0x01;
        let mut raw_bad_pmt = Vec::new();
        raw_bad_pmt.extend_from_slice(&bad_pmt);
        raw_bad_pmt.extend_from_slice(&make_pkt(0x0200, 2, 0));
        let (_, _, upd2) = framer.push(&raw_bad_pmt);
        assert!(!upd2);
        assert_eq!(framer.priming_bytes().unwrap(), baseline);

        // Split PMT with corrupted CRC must leave baseline untouched.
        let (split_a, mut split_b) = make_split_pmt_pkts(0x0101, 1, 2);
        split_b[10] ^= 0x80;
        let mut raw_bad_split = Vec::new();
        raw_bad_split.extend_from_slice(&split_a);
        raw_bad_split.extend_from_slice(&split_b);
        raw_bad_split.extend_from_slice(&make_pkt(0x0200, 3, 0));
        let (_, _, upd3) = framer.push(&raw_bad_split);
        assert!(!upd3);
        assert_eq!(framer.priming_bytes().unwrap(), baseline);

        // Split PMT interrupted by a TEI-marked packet on the same PID must invalidate assembly.
        let (tei_a, tei_b) = make_split_pmt_pkts(0x0101, 1, 4);
        let mut tei_mid = tei_a;
        tei_mid[1] |= 0x80; // TEI
        tei_mid[3] = 0x10 | 5;
        let mut raw_tei = Vec::new();
        raw_tei.extend_from_slice(&tei_a);
        raw_tei.extend_from_slice(&tei_mid);
        raw_tei.extend_from_slice(&tei_b);
        raw_tei.extend_from_slice(&make_pkt(0x0200, 4, 0));
        let (_, delta, upd4) = framer.push(&raw_tei);
        assert_eq!(delta.tei_errors, 1);
        assert!(!upd4);
        assert_eq!(framer.priming_bytes().unwrap(), baseline);
    }

    #[test]
    fn multi_section_pat_keeps_pmt_started_for_pid_in_later_section() {
        let mut framer = TsFramer::new(1);
        // PAT v1 maps prog 1 -> 0x0101.
        let pat1 = make_pat_pkt(0, 1, 0, 0, 1, 0x0101);
        let mut raw1 = Vec::new();
        raw1.extend_from_slice(&pat1);
        raw1.extend_from_slice(&make_pkt(0x0200, 0, 0));
        framer.push(&raw1);

        // PAT v2 (2 sections): sec 0 announces unrelated prog 2 -> 0x0102.
        // PID 0x0101 is not yet listed in sec 0, only in sec 1 below.
        let pat2_s0 = make_pat_pkt(1, 2, 0, 1, 2, 0x0102);
        let (pmt1_a, pmt1_b) = make_split_pmt_pkts(0x0101, 1, 0);
        let mut raw2 = Vec::new();
        raw2.extend_from_slice(&pat2_s0);
        raw2.extend_from_slice(&pmt1_a);
        raw2.extend_from_slice(&make_pkt(0x0200, 1, 0));
        framer.push(&raw2);
        assert!(framer.priming_bytes().is_none());

        // PAT v2 sec 1 confirms prog 1 -> 0x0101 is still active.
        let pat2_s1 = make_pat_pkt(2, 2, 1, 1, 1, 0x0101);
        let mut raw3 = Vec::new();
        raw3.extend_from_slice(&pat2_s1);
        raw3.extend_from_slice(&make_pkt(0x0200, 2, 0));
        framer.push(&raw3);
        assert_eq!(framer.priming_bytes().unwrap().len(), TS_PACKET_SIZE);

        // Continuation of prog 1 PMT started after sec 0 MUST complete and publish immediately.
        let mut raw4 = Vec::new();
        raw4.extend_from_slice(&pmt1_b);
        raw4.extend_from_slice(&make_pkt(0x0200, 3, 0));
        let (_, _, updated) = framer.push(&raw4);
        assert!(updated);
        let priming = framer.priming_bytes().unwrap();
        assert_eq!(priming.len(), 3 * TS_PACKET_SIZE);
        assert_eq!(extract_priming_pmt_programs(&priming), vec![(0x0101, 1)]);
    }

    #[test]
    fn tsid_change_invalidates_previous_transport_pmts() {
        let mut framer = TsFramer::new(1);
        let pat_ts1 = make_pat_pkt(0, 1, 0, 0, 1, 0x0101);
        let pmt_ts1 = make_pmt_pkt(0x0101, 1, 0, 1);
        let mut raw1 = Vec::new();
        raw1.extend_from_slice(&pat_ts1);
        raw1.extend_from_slice(&pmt_ts1);
        raw1.extend_from_slice(&make_pkt(0x0200, 0, 0));
        framer.push(&raw1);
        assert_eq!(framer.priming_bytes().unwrap().len(), 2 * TS_PACKET_SIZE);

        // New transport stream (tsid = 2) reuses the exact same PID 0x0101 and program 1.
        let mut pat_ts2 = make_pat_pkt(1, 1, 0, 0, 1, 0x0101);
        pat_ts2[9] = 0x02; // tsid = 2
        finalize_psi_crc(&mut pat_ts2[5..21]);
        let mut raw2 = Vec::new();
        raw2.extend_from_slice(&pat_ts2);
        raw2.extend_from_slice(&make_pkt(0x0200, 1, 0));
        let (_, _, updated) = framer.push(&raw2);
        assert!(updated);
        let priming = framer.priming_bytes().unwrap();
        // Old TS's PMT must be cleared even though PID & program_number match.
        assert_eq!(priming.len(), TS_PACKET_SIZE);
        assert!(extract_priming_pmt_programs(&priming).is_empty());
    }
}

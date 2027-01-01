use bytes::Bytes;
use hdhr_proxy::config::LineupFilterConfig;
use hdhr_proxy::discovery::{
    make_valid_device_id, validate_device_id, DiscoveryError, DiscoveryPacket, Tlv,
};
use hdhr_proxy::lineup::{filter_lineup, LineupEntry};
use hdhr_proxy::ring_buffer::RingBuffer;
use hdhr_proxy::ts_framer::{TsFramer, TS_PACKET_SIZE, TS_SYNC_BYTE};
use proptest::prelude::*;

fn make_ts_stream(packet_count: usize, pid: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(packet_count * TS_PACKET_SIZE);
    for i in 0..packet_count {
        let mut pkt = [0xAAu8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = ((pid >> 8) as u8) & 0x1F;
        pkt[2] = (pid & 0xFF) as u8;
        pkt[3] = 0x10 | ((i as u8) & 0x0F);
        out.extend_from_slice(&pkt);
    }
    out
}

proptest! {
    #[test]
    fn ts_framer_output_always_aligned_and_carry_bounded(
        garbage in proptest::collection::vec(any::<u8>(), 0..256),
        n_pkts in 0usize..12,
        split in 1usize..200,
    ) {
        let mut framer = TsFramer::new(3);
        let mut raw = garbage;
        raw.extend_from_slice(&make_ts_stream(n_pkts, 0x0100));

        let mut fed_total = 0usize;
        let mut emitted_total = 0usize;
        for slice in raw.chunks(split) {
            fed_total += slice.len();
            let (chunks, _, _) = framer.push(slice);
            for chunk in chunks {
                prop_assert_eq!(chunk.len() % TS_PACKET_SIZE, 0);
                for pkt in chunk.chunks_exact(TS_PACKET_SIZE) {
                    prop_assert_eq!(pkt[0], TS_SYNC_BYTE);
                }
                emitted_total += chunk.len();
            }
            if framer.is_synced() {
                prop_assert!(framer.carry_len() < TS_PACKET_SIZE);
            } else {
                prop_assert!(framer.carry_len() < TS_PACKET_SIZE * 2);
            }
            // Exact byte conservation (T3) after every push():
            prop_assert_eq!(framer.pending_len() % TS_PACKET_SIZE, 0);
            prop_assert_eq!(
                fed_total,
                emitted_total
                    + framer.pending_len()
                    + framer.stats().bytes_dropped as usize
                    + framer.carry_len()
            );
        }
        if let Some(tail) = framer.flush() {
            prop_assert_eq!(tail.len() % TS_PACKET_SIZE, 0);
            for pkt in tail.chunks_exact(TS_PACKET_SIZE) {
                prop_assert_eq!(pkt[0], TS_SYNC_BYTE);
            }
            emitted_total += tail.len();
        }
        prop_assert_eq!(framer.pending_len(), 0);
        prop_assert_eq!(
            raw.len(),
            emitted_total + framer.stats().bytes_dropped as usize + framer.carry_len()
        );
    }

    #[test]
    fn ring_buffer_preserves_order_and_recovers_from_lag(
        cap in 4usize..32,
        prebuf in 0usize..32,
        ops in proptest::collection::vec(0u8..3, 1..200),
    ) {
        let ring = RingBuffer::new(cap);
        let pre = prebuf.min(cap);
        let mut reader = ring.subscribe(pre);
        let mut next_val: u64 = 0;
        let mut last_seen: Option<u64> = None;

        for op in ops {
            match op {
                0 | 1 => {
                    let b = Bytes::from(next_val.to_le_bytes().to_vec());
                    ring.push(b);
                    next_val += 1;
                }
                _ => {
                    if let Some((b, ov)) = reader.try_next() {
                        let v = u64::from_le_bytes(b[..8].try_into().unwrap());
                        if let Some(prev) = last_seen {
                            if ov {
                                prop_assert!(v > prev);
                            } else {
                                prop_assert_eq!(v, prev + 1);
                            }
                        }
                        last_seen = Some(v);
                    }
                }
            }
        }
    }

    #[test]
    fn discovery_packet_round_trips_and_rejects_bitflips(
        packet_type in any::<u16>(),
        tag in any::<u8>(),
        value in proptest::collection::vec(any::<u8>(), 0..300),
        flip_idx in any::<usize>(),
    ) {
        let pkt = DiscoveryPacket {
            packet_type,
            tlvs: vec![Tlv { tag, value }],
        };
        let encoded = pkt.encode().unwrap();
        let decoded = DiscoveryPacket::decode(&encoded).unwrap();
        prop_assert_eq!(decoded, pkt);

        let idx = flip_idx % encoded.len();
        let mut corrupted = encoded;
        corrupted[idx] ^= 0x01;
        let is_crc_err = matches!(
            DiscoveryPacket::decode(&corrupted),
            Err(DiscoveryError::CrcMismatch { .. })
        );
        prop_assert!(is_crc_err);
    }

    #[test]
    fn generated_device_ids_always_pass_checksum(seed in any::<u32>()) {
        let id = make_valid_device_id(seed);
        prop_assert!(validate_device_id(id));
    }

    #[test]
    fn lineup_filter_never_leaks_drm_or_dash_even_with_aliases(
        entries in proptest::collection::vec(
            (1u16..20, any::<bool>(), any::<bool>()),
            0..20
        ),
        aliases in proptest::collection::vec((1u16..20, 1u16..20), 0..10),
    ) {
        let raw: Vec<LineupEntry> = entries
            .into_iter()
            .map(|(n, fav, drm)| LineupEntry {
                guide_number: format!("{n}.1"),
                guide_name: format!("CH{n}"),
                video_codec: Some("MPEG2".into()),
                audio_codec: Some("AC3".into()),
                hd: Some(1),
                favorite: Some(u8::from(fav)),
                drm: Some(u8::from(drm)),
                signal_strength: None,
                signal_quality: None,
                enabled: None,
                tags: None,
                url: format!("http://upstream:5004/auto/v{n}.1"),
                dash_stream_url: Some(format!("http://upstream:5004/auto/v{n}.1?format=dashstream")),
            })
            .collect();
        let mut filter = LineupFilterConfig {
            hide_drm: true,
            ..Default::default()
        };
        for (a, t) in aliases {
            filter.channel_aliases.insert(format!("{a}.1"), format!("{t}.1"));
        }
        let out = filter_lineup(&raw, &filter, "http://192.168.1.10:5004");
        for e in out {
            prop_assert_ne!(e.drm, Some(1));
            prop_assert!(e.dash_stream_url.is_none());
            prop_assert!(e.url.starts_with("http://192.168.1.10:5004/auto/v"));
        }
    }
}

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use thiserror::Error;
use tokio::net::UdpSocket;
use tracing::{debug, info, warn};

use crate::lineup::LineupCache;
use crate::metrics::Metrics;

pub const HDHR_DISCOVER_REQ: u16 = 0x0002;
pub const HDHR_DISCOVER_RPY: u16 = 0x0003;

pub const TAG_DEVICE_TYPE: u8 = 0x01;
pub const TAG_DEVICE_ID: u8 = 0x02;
pub const TAG_TUNER_COUNT: u8 = 0x10;
pub const TAG_LINEUP_URL: u8 = 0x27;
pub const TAG_BASE_URL: u8 = 0x2A;
pub const TAG_DEVICE_AUTH: u8 = 0x2B;

pub const DEVICE_TYPE_WILDCARD: u32 = 0xFFFF_FFFF;
pub const DEVICE_TYPE_TUNER: u32 = 0x0000_0001;
pub const DEVICE_ID_WILDCARD: u32 = 0xFFFF_FFFF;

const CHECKSUM_LOOKUP: [u8; 16] = [
    0xA, 0x5, 0xF, 0x6, 0x7, 0xC, 0x1, 0xB, 0x9, 0x2, 0x8, 0xD, 0x4, 0x3, 0xE, 0x0,
];

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DiscoveryError {
    #[error("packet too short ({0} bytes)")]
    TooShort(usize),
    #[error("CRC-32 mismatch (expected {expected:#010x}, got {actual:#010x})")]
    CrcMismatch { expected: u32, actual: u32 },
    #[error("declared payload length {declared} exceeds buffer length {available}")]
    LengthOverflow { declared: usize, available: usize },
    #[error("truncated TLV field")]
    TruncatedTlv,
    #[error("TLV value length {0} exceeds protocol maximum 16383")]
    TlvTooLong(usize),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tlv {
    pub tag: u8,
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryPacket {
    pub packet_type: u16,
    pub tlvs: Vec<Tlv>,
}

/// Validates a 32-bit HDHomeRun Device ID using SiliconDust's nibble checksum.
pub fn validate_device_id(id: u32) -> bool {
    let mut c: u8 = 0;
    c ^= CHECKSUM_LOOKUP[((id >> 28) & 0x0F) as usize];
    c ^= ((id >> 24) & 0x0F) as u8;
    c ^= CHECKSUM_LOOKUP[((id >> 20) & 0x0F) as usize];
    c ^= ((id >> 16) & 0x0F) as u8;
    c ^= CHECKSUM_LOOKUP[((id >> 12) & 0x0F) as usize];
    c ^= ((id >> 8) & 0x0F) as u8;
    c ^= CHECKSUM_LOOKUP[((id >> 4) & 0x0F) as usize];
    c ^= (id & 0x0F) as u8;
    c == 0
}

/// Computes a valid 8-hex-digit Device ID by adjusting the low nibble checksum.
pub const fn make_valid_device_id(base: u32) -> u32 {
    let prefix = base & 0xFFFF_FFF0;
    let mut c: u8 = 0;
    c ^= CHECKSUM_LOOKUP[((prefix >> 28) & 0x0F) as usize];
    c ^= ((prefix >> 24) & 0x0F) as u8;
    c ^= CHECKSUM_LOOKUP[((prefix >> 20) & 0x0F) as usize];
    c ^= ((prefix >> 16) & 0x0F) as u8;
    c ^= CHECKSUM_LOOKUP[((prefix >> 12) & 0x0F) as usize];
    c ^= ((prefix >> 8) & 0x0F) as u8;
    c ^= CHECKSUM_LOOKUP[((prefix >> 4) & 0x0F) as usize];
    prefix | (c as u32)
}

pub fn default_device_id_hex() -> String {
    format!("{:08X}", make_valid_device_id(0x10F0_0000))
}

pub fn parse_device_id_hex(s: &str) -> Option<u32> {
    let trimmed = s.trim();
    if trimmed.len() != 8 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u32::from_str_radix(trimmed, 16).ok()
}

pub fn validate_device_id_hex(s: &str) -> bool {
    parse_device_id_hex(s).is_some_and(validate_device_id)
}

impl DiscoveryPacket {
    pub fn decode(bytes: &[u8]) -> Result<Self, DiscoveryError> {
        if bytes.len() < 8 {
            return Err(DiscoveryError::TooShort(bytes.len()));
        }
        let body_end = bytes.len() - 4;
        let expected_crc = crc32fast::hash(&bytes[..body_end]);
        let actual_crc = u32::from_le_bytes(
            bytes[body_end..]
                .try_into()
                .expect("slice length checked to be 4"),
        );
        if expected_crc != actual_crc {
            return Err(DiscoveryError::CrcMismatch {
                expected: expected_crc,
                actual: actual_crc,
            });
        }

        let packet_type = u16::from_be_bytes([bytes[0], bytes[1]]);
        let payload_len = u16::from_be_bytes([bytes[2], bytes[3]]) as usize;
        let available = body_end - 4;
        if payload_len > available {
            return Err(DiscoveryError::LengthOverflow {
                declared: payload_len,
                available,
            });
        }

        let mut pos = 4;
        let end = 4 + payload_len;
        let mut tlvs = Vec::new();
        while pos < end {
            let tag = bytes[pos];
            pos += 1;
            if pos >= end {
                return Err(DiscoveryError::TruncatedTlv);
            }
            let b0 = bytes[pos] as usize;
            pos += 1;
            let len = if (b0 & 0x80) != 0 {
                if pos >= end {
                    return Err(DiscoveryError::TruncatedTlv);
                }
                let b1 = bytes[pos] as usize;
                pos += 1;
                (b0 & 0x7F) | (b1 << 7)
            } else {
                b0
            };
            if pos + len > end {
                return Err(DiscoveryError::TruncatedTlv);
            }
            tlvs.push(Tlv {
                tag,
                value: bytes[pos..pos + len].to_vec(),
            });
            pos += len;
        }

        Ok(Self { packet_type, tlvs })
    }

    pub fn encode(&self) -> Result<Vec<u8>, DiscoveryError> {
        let mut payload = Vec::with_capacity(64);
        for tlv in &self.tlvs {
            let len = tlv.value.len();
            if len > 16383 {
                return Err(DiscoveryError::TlvTooLong(len));
            }
            payload.push(tlv.tag);
            if len <= 127 {
                payload.push(len as u8);
            } else {
                payload.push(((len & 0x7F) as u8) | 0x80);
                payload.push((len >> 7) as u8);
            }
            payload.extend_from_slice(&tlv.value);
        }

        let mut out = Vec::with_capacity(4 + payload.len() + 4);
        out.extend_from_slice(&self.packet_type.to_be_bytes());
        out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        out.extend_from_slice(&payload);
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out)
    }

    pub fn get_u32(&self, tag: u8) -> Option<u32> {
        self.tlvs.iter().find(|t| t.tag == tag).and_then(|t| {
            if t.value.len() == 4 {
                Some(u32::from_be_bytes([
                    t.value[0], t.value[1], t.value[2], t.value[3],
                ]))
            } else {
                None
            }
        })
    }

    pub fn build_discover_request(device_type: u32, device_id: u32) -> Self {
        Self {
            packet_type: HDHR_DISCOVER_REQ,
            tlvs: vec![
                Tlv {
                    tag: TAG_DEVICE_TYPE,
                    value: device_type.to_be_bytes().to_vec(),
                },
                Tlv {
                    tag: TAG_DEVICE_ID,
                    value: device_id.to_be_bytes().to_vec(),
                },
            ],
        }
    }

    pub fn build_discover_reply(device_id: u32, tuner_count: u8, base_url: &str) -> Self {
        let lineup_url = format!("{}/lineup.json", base_url.trim_end_matches('/'));
        Self {
            packet_type: HDHR_DISCOVER_RPY,
            tlvs: vec![
                Tlv {
                    tag: TAG_DEVICE_TYPE,
                    value: DEVICE_TYPE_TUNER.to_be_bytes().to_vec(),
                },
                Tlv {
                    tag: TAG_DEVICE_ID,
                    value: device_id.to_be_bytes().to_vec(),
                },
                Tlv {
                    tag: TAG_TUNER_COUNT,
                    value: vec![tuner_count],
                },
                Tlv {
                    tag: TAG_BASE_URL,
                    value: base_url.trim_end_matches('/').as_bytes().to_vec(),
                },
                Tlv {
                    tag: TAG_LINEUP_URL,
                    value: lineup_url.into_bytes(),
                },
            ],
        }
    }

    pub fn with_device_auth(mut self, auth: &str) -> Self {
        self.tlvs.retain(|t| t.tag != TAG_DEVICE_AUTH);
        self.tlvs.push(Tlv {
            tag: TAG_DEVICE_AUTH,
            value: auth.as_bytes().to_vec(),
        });
        self
    }

    pub fn matches_tuner_request(&self, our_device_id: u32) -> bool {
        if self.packet_type != HDHR_DISCOVER_REQ {
            return false;
        }
        let req_type = self
            .get_u32(TAG_DEVICE_TYPE)
            .unwrap_or(DEVICE_TYPE_WILDCARD);
        let req_id = self.get_u32(TAG_DEVICE_ID).unwrap_or(DEVICE_ID_WILDCARD);
        let type_ok = req_type == DEVICE_TYPE_WILDCARD || req_type == DEVICE_TYPE_TUNER;
        let id_ok = req_id == DEVICE_ID_WILDCARD || req_id == our_device_id;
        type_ok && id_ok
    }
}

/// Runs the HDHomeRun UDP discovery responder loop until cancelled.
pub async fn run_udp_responder(
    socket: UdpSocket,
    device_id: u32,
    tuner_count: u8,
    base_url: String,
    metrics: Arc<Metrics>,
) {
    run_udp_responder_with_auth(socket, device_id, tuner_count, base_url, metrics, None).await;
}

/// Runs the HDHomeRun UDP discovery responder loop, attaching upstream `DeviceAuth` (tag `0x2B`)
/// whenever cached in `lineup_cache`. Never logs the credential value.
pub async fn run_udp_responder_with_auth(
    socket: UdpSocket,
    device_id: u32,
    tuner_count: u8,
    base_url: String,
    metrics: Arc<Metrics>,
    lineup_cache: Option<Arc<LineupCache>>,
) {
    let base_reply = DiscoveryPacket::build_discover_reply(device_id, tuner_count, &base_url);
    let static_reply_bytes = match base_reply.encode() {
        Ok(b) => b,
        Err(e) => {
            warn!("failed to encode static discovery reply: {e}");
            return;
        }
    };
    let mut cached_auth: Option<(String, Vec<u8>)> = None;

    let local_addr: Result<SocketAddr, _> = socket.local_addr();
    info!(
        addr = ?local_addr,
        device_id = format!("{device_id:08X}"),
        base_url = %base_url,
        "UDP discovery responder active"
    );

    let mut buf = [0u8; 2048];
    loop {
        match socket.recv_from(&mut buf).await {
            Ok((n, peer)) => {
                if let Ok(pkt) = DiscoveryPacket::decode(&buf[..n]) {
                    if pkt.matches_tuner_request(device_id) {
                        metrics.udp_discoveries.fetch_add(1, Ordering::Relaxed);
                        let bytes = if let Some(auth) = lineup_cache
                            .as_ref()
                            .and_then(|c| c.cached_device_auth())
                            .filter(|s| !s.is_empty())
                        {
                            let need_rebuild = cached_auth.as_ref().is_none_or(|(k, _)| k != &auth);
                            if need_rebuild {
                                if let Ok(enc) = base_reply.clone().with_device_auth(&auth).encode()
                                {
                                    cached_auth = Some((auth, enc));
                                }
                            }
                            cached_auth
                                .as_ref()
                                .map(|(_, b)| b.as_slice())
                                .unwrap_or(&static_reply_bytes)
                        } else {
                            &static_reply_bytes
                        };
                        if let Err(e) = socket.send_to(bytes, peer).await {
                            debug!(%peer, "failed to send discovery reply: {e}");
                        }
                    }
                }
            }
            Err(e) => {
                warn!("UDP discovery recv error: {e}");
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_device_id_passes_checksum() {
        let hex = default_device_id_hex();
        assert!(validate_device_id_hex(&hex), "generated id {hex} must pass");
    }

    #[test]
    fn discover_round_trip_and_crc_check() {
        let id = make_valid_device_id(0x10F0_0000);
        let reply = DiscoveryPacket::build_discover_reply(id, 4, "http://192.168.1.10:5004");
        let encoded = reply.encode().unwrap();
        let decoded = DiscoveryPacket::decode(&encoded).unwrap();
        assert_eq!(decoded, reply);

        let mut bad = encoded.clone();
        bad[5] ^= 0x01;
        assert!(matches!(
            DiscoveryPacket::decode(&bad),
            Err(DiscoveryError::CrcMismatch { .. })
        ));
    }

    #[test]
    fn matches_wildcard_and_specific_id() {
        let id = make_valid_device_id(0x10F0_0000);
        let wild = DiscoveryPacket::build_discover_request(DEVICE_TYPE_TUNER, DEVICE_ID_WILDCARD);
        assert!(wild.matches_tuner_request(id));

        let exact = DiscoveryPacket::build_discover_request(DEVICE_TYPE_TUNER, id);
        assert!(exact.matches_tuner_request(id));

        let other = DiscoveryPacket::build_discover_request(DEVICE_TYPE_TUNER, id ^ 0x100);
        assert!(!other.matches_tuner_request(id));
    }
}

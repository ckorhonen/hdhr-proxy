use bytes::Bytes;
use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use hdhr_proxy::discovery::{
    make_valid_device_id, DiscoveryPacket, DEVICE_ID_WILDCARD, DEVICE_TYPE_TUNER,
};
use hdhr_proxy::ring_buffer::RingBuffer;
use hdhr_proxy::ts_framer::{TsFramer, TS_PACKET_SIZE, TS_SYNC_BYTE};

fn make_aligned_chunk(packets: usize) -> Vec<u8> {
    let mut buf = Vec::with_capacity(packets * TS_PACKET_SIZE);
    for i in 0..packets {
        let mut pkt = [0x42u8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x01;
        pkt[2] = 0x00;
        pkt[3] = 0x10 | ((i as u8) & 0x0F);
        buf.extend_from_slice(&pkt);
    }
    buf
}

fn bench_ring_fanout(c: &mut Criterion) {
    let chunk_packets = 174; // 32,712 bytes
    let chunk = Bytes::from(make_aligned_chunk(chunk_packets));
    let n_chunks = 64usize;

    let mut group = c.benchmark_group("ring_fanout");
    for readers in [1usize, 4, 16] {
        group.throughput(Throughput::Bytes((chunk.len() * n_chunks * readers) as u64));
        group.bench_with_input(BenchmarkId::from_parameter(readers), &readers, |b, &n| {
            b.iter(|| {
                let ring = RingBuffer::new(128);
                let mut cursors: Vec<_> = (0..n).map(|_| ring.subscribe(0)).collect();
                for _ in 0..n_chunks {
                    ring.push(black_box(chunk.clone()));
                    for r in &mut cursors {
                        let (out, _) = r.try_next().expect("chunk available");
                        black_box(out);
                    }
                }
            });
        });
    }
    group.finish();
}

fn bench_ts_framer(c: &mut Criterion) {
    let aligned = make_aligned_chunk(174 * 32); // ~1 MiB
    let mut noisy = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x47, 0x00, 0x01];
    noisy.extend_from_slice(&aligned);

    let mut group = c.benchmark_group("ts_framer");
    group.throughput(Throughput::Bytes(aligned.len() as u64));
    group.bench_function("aligned_1MiB", |b| {
        b.iter(|| {
            let mut f = TsFramer::new(174);
            let (chunks, stats, _) = f.push(black_box(&aligned));
            black_box((chunks.len(), stats.packets));
        });
    });
    group.bench_function("resync_1MiB", |b| {
        b.iter(|| {
            let mut f = TsFramer::new(174);
            let (chunks, stats, _) = f.push(black_box(&noisy));
            black_box((chunks.len(), stats.packets));
        });
    });
    group.finish();
}

fn bench_discovery(c: &mut Criterion) {
    let id = make_valid_device_id(0x10F0_0000);
    let req = DiscoveryPacket::build_discover_request(DEVICE_TYPE_TUNER, DEVICE_ID_WILDCARD)
        .encode()
        .unwrap();
    c.bench_function("discovery_parse_and_reply", |b| {
        b.iter(|| {
            let pkt = DiscoveryPacket::decode(black_box(&req)).unwrap();
            if pkt.matches_tuner_request(id) {
                let rpy = DiscoveryPacket::build_discover_reply(id, 4, "http://192.168.1.10:5004")
                    .encode()
                    .unwrap();
                black_box(rpy);
            }
        });
    });
}

criterion_group!(benches, bench_ring_fanout, bench_ts_framer, bench_discovery);
criterion_main!(benches);

#![cfg(feature = "crdt")]

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use delta_stream::crdt::{
    decode_crdt_envelope, encode_crdt_envelope, Crdt, CrdtDecodeConfig, CrdtEnvelope, CrdtPayload,
    GCounter, LwwRegister, OrMap, OrSet, PNCounter, ReplicaId,
};

#[cfg(feature = "zstd-compression")]
use delta_stream::crdt::{encode_crdt_envelope_with_config, CrdtCompression, CrdtEncodeConfig};

fn id(index: usize) -> ReplicaId {
    ReplicaId::new(format!("replica-{index:03}")).unwrap()
}

fn gcounter_with_replicas(count: usize) -> GCounter {
    let mut counter = GCounter::new();
    for index in 0..count {
        counter.increment(&id(index), index as u64 + 1).unwrap();
    }
    counter
}

fn pncounter_with_replicas(count: usize) -> PNCounter {
    let mut counter = PNCounter::new();
    for index in 0..count {
        let replica = id(index);
        counter.increment(&replica, index as u64 + 1).unwrap();
        counter.decrement(&replica, (index % 3) as u64).unwrap();
    }
    counter
}

fn orset_with_values(count: usize) -> OrSet<String> {
    let mut set = OrSet::new();
    let replica = id(0);
    for index in 0..count {
        set.add(&replica, format!("value-{index:05}")).unwrap();
    }
    set
}

fn ormap_with_values(count: usize) -> OrMap<String, PNCounter> {
    let mut map = OrMap::new();
    let replica = id(1);
    for index in 0..count {
        let key = format!("key-{index:05}");
        let mut value = PNCounter::new();
        value.increment(&replica, index as u64 + 1).unwrap();
        map.insert(&replica, key, value).unwrap();
    }
    map
}

fn crdt_benchmarks(c: &mut Criterion) {
    c.bench_function("crdt/gcounter_increment", |b| {
        let replica = id(1);
        b.iter(|| {
            let mut counter = GCounter::new();
            counter.increment(black_box(&replica), 1).unwrap();
            black_box(counter);
        });
    });

    c.bench_function("crdt/orset_add", |b| {
        let replica = id(1);
        b.iter(|| {
            let mut set = OrSet::new();
            set.add(black_box(&replica), black_box("value".to_string()))
                .unwrap();
            black_box(set);
        });
    });

    c.bench_function("crdt/orset_remove", |b| {
        let replica = id(1);
        b.iter(|| {
            let mut set = OrSet::new();
            set.add(&replica, "value".to_string()).unwrap();
            black_box(set.remove(black_box(&"value".to_string())));
        });
    });

    let mut group = c.benchmark_group("crdt/merge");
    for count in [3_usize, 16, 64, 256] {
        group.bench_with_input(BenchmarkId::new("gcounter", count), &count, |b, count| {
            let remote = gcounter_with_replicas(*count);
            b.iter(|| {
                let mut local = GCounter::new();
                black_box(local.merge(black_box(&remote)));
            });
        });

        group.bench_with_input(BenchmarkId::new("pncounter", count), &count, |b, count| {
            let remote = pncounter_with_replicas(*count);
            b.iter(|| {
                let mut local = PNCounter::new();
                black_box(local.merge(black_box(&remote)));
            });
        });

        group.bench_with_input(BenchmarkId::new("orset", count), &count, |b, count| {
            let remote = orset_with_values(*count);
            b.iter(|| {
                let mut local = OrSet::new();
                black_box(local.merge(black_box(&remote)));
            });
        });

        group.bench_with_input(BenchmarkId::new("ormap", count), &count, |b, count| {
            let remote = ormap_with_values(*count);
            b.iter(|| {
                let mut local: OrMap<String, PNCounter> = OrMap::new();
                black_box(local.merge(black_box(&remote)));
            });
        });
    }
    group.finish();

    c.bench_function("crdt/lww_register_merge", |b| {
        let remote = LwwRegister::new("remote".to_string(), 42, id(2));
        b.iter(|| {
            let mut local = LwwRegister::new("local".to_string(), 41, id(1));
            black_box(local.merge(black_box(&remote)));
        });
    });

    c.bench_function("crdt/nested_crdt_merge", |b| {
        let remote = ormap_with_values(64);
        b.iter(|| {
            let mut local: OrMap<String, PNCounter> = OrMap::new();
            black_box(local.merge(black_box(&remote)));
        });
    });

    c.bench_function("crdt/envelope_encode", |b| {
        let envelope = CrdtEnvelope {
            source: id(1),
            message_id: 1,
            payload: CrdtPayload::FullState(ormap_with_values(64)),
        };
        b.iter(|| black_box(encode_crdt_envelope(black_box(&envelope)).unwrap()));
    });

    c.bench_function("crdt/envelope_decode", |b| {
        let envelope = CrdtEnvelope {
            source: id(1),
            message_id: 1,
            payload: CrdtPayload::FullState(ormap_with_values(64)),
        };
        let bytes = encode_crdt_envelope(&envelope).unwrap();
        b.iter(|| {
            black_box(
                decode_crdt_envelope::<OrMap<String, PNCounter>>(
                    black_box(&bytes),
                    CrdtDecodeConfig::default(),
                )
                .unwrap(),
            )
        });
    });

    #[cfg(feature = "zstd-compression")]
    c.bench_function("crdt/envelope_encode_zstd", |b| {
        let envelope = CrdtEnvelope {
            source: id(1),
            message_id: 1,
            payload: CrdtPayload::FullState(ormap_with_values(128)),
        };
        b.iter(|| {
            black_box(
                encode_crdt_envelope_with_config(
                    black_box(&envelope),
                    CrdtEncodeConfig {
                        compression: CrdtCompression::Zstd { level: 1 },
                    },
                )
                .unwrap(),
            )
        });
    });

    c.bench_function("crdt/three_replica_convergence_simulation", |b| {
        b.iter(|| {
            let mut a = ormap_with_values(16);
            let mut b = ormap_with_values(16);
            let mut c = ormap_with_values(16);
            let messages = [
                c.clone(),
                a.clone(),
                c.clone(),
                b.clone(),
                a.clone(),
                b.clone(),
            ];
            for message in &messages {
                a.merge(message);
            }
            for message in messages.iter().rev() {
                b.merge(message);
            }
            for message in [&messages[1], &messages[3], &messages[0], &messages[3]] {
                c.merge(message);
            }
            black_box((a, b, c));
        });
    });
}

criterion_group!(benches, crdt_benchmarks);
criterion_main!(benches);

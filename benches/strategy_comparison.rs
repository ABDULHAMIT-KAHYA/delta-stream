use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use delta_stream::{smart_delta, ByteStateEncoder};
use delta_stream::{ChangeProfile, SmartDeltaKind, SmartDeltaPolicy, StrategyAdvisor};

fn state(size: usize) -> Vec<u8> {
    let mut x = 0x123456789abcdef0u64;

    (0..size)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

fn bench_smart_delta(c: &mut Criterion) {
    let mut group = c.benchmark_group("v25 smart delta");

    for size in [1024usize, 16 * 1024, 100 * 1024] {
        let previous = state(size);
        let mut current = previous.clone();

        for i in (0..size).step_by(100) {
            current[i] ^= 0x5a;
        }

        group.bench_with_input(
            BenchmarkId::new("candidate generation", size),
            &size,
            |b, _| {
                b.iter(|| {
                    smart_delta::encode_candidates(
                        black_box(&previous),
                        black_box(&current),
                        Default::default(),
                    )
                    .unwrap()
                })
            },
        );

        let candidates =
            smart_delta::encode_candidates(&previous, &current, Default::default()).unwrap();

        for candidate in candidates {
            let name = format!("apply {:?}", candidate.kind);

            group.bench_with_input(BenchmarkId::new(name, size), &size, |b, _| {
                b.iter(|| {
                    smart_delta::apply(black_box(&previous), black_box(&candidate.payload)).unwrap()
                })
            });
        }
    }

    group.finish();
}

fn bench_v25_encoder(c: &mut Criterion) {
    let previous = state(100 * 1024);
    let mut current = previous.clone();

    for i in (0..current.len()).step_by(100) {
        current[i] ^= 0x11;
    }

    c.bench_function("v25 100KiB 1pct encode", |b| {
        b.iter_batched(
            || {
                let mut enc = ByteStateEncoder::new("criterion/v25");

                let _ = enc.encode(&previous).unwrap();

                enc
            },
            |mut enc| enc.encode(black_box(&current)).unwrap(),
            criterion::BatchSize::SmallInput,
        )
    });
}

fn bench_v30_components(c: &mut Criterion) {
    let mut group = c.benchmark_group("v30 components");

    let size = 100 * 1024;
    let previous = state(size);
    let mut current = previous.clone();

    for n in 0..1024usize {
        let i = (97 + n * 7919) % size;
        current[i] ^= 0x5a;
    }

    let policy = SmartDeltaPolicy::default();
    let profile = ChangeProfile::analyze(&previous, &current);

    println!(
        "state={} changed={} runs={} ratio={:.4}%",
        size,
        profile.changed_bytes,
        profile.changed_runs,
        profile.change_ratio() * 100.0,
    );

    group.bench_function("state hash", |b| {
        b.iter(|| black_box(delta_stream::sync::fnv1a64(black_box(&current))));
    });

    group.bench_function("change profile", |b| {
        b.iter(|| {
            black_box(ChangeProfile::analyze(
                black_box(&previous),
                black_box(&current),
            ))
        });
    });

    let cold_advisor = StrategyAdvisor::default();

    group.bench_function("selector cold", |b| {
        b.iter(|| black_box(cold_advisor.shortlist(black_box(profile))));
    });

    let mut warm_advisor = StrategyAdvisor::default();

    for _ in 0..63 {
        warm_advisor.observe_winner(SmartDeltaKind::Sparse);
    }

    group.bench_function("selector warm", |b| {
        b.iter(|| black_box(warm_advisor.shortlist(black_box(profile))));
    });

    for kind in [
        SmartDeltaKind::Sparse,
        SmartDeltaKind::Ranges,
        SmartDeltaKind::Xor,
        SmartDeltaKind::Splice,
        SmartDeltaKind::Chunks,
    ] {
        let candidate = smart_delta::encode_candidate(kind, &previous, &current, policy).unwrap();

        assert_eq!(
            smart_delta::apply(&previous, &candidate.payload).unwrap(),
            current,
        );

        let compressed = zstd::bulk::compress(&candidate.payload, 1).unwrap();

        println!(
            "kind={:?} raw={} compressed={} savings={:.2}%",
            kind,
            candidate.payload.len(),
            compressed.len(),
            100.0 * (1.0 - compressed.len() as f64 / candidate.payload.len() as f64),
        );

        group.bench_function(BenchmarkId::new("generate", format!("{kind:?}")), |b| {
            b.iter(|| {
                black_box(
                    smart_delta::encode_candidate(
                        kind,
                        black_box(&previous),
                        black_box(&current),
                        policy,
                    )
                    .unwrap(),
                )
            });
        });

        group.bench_function(BenchmarkId::new("compress", format!("{kind:?}")), |b| {
            b.iter(|| black_box(zstd::bulk::compress(black_box(&candidate.payload), 1).unwrap()));
        });
    }

    group.finish();
}

fn bench_mutation_density(c: &mut Criterion) {
    let mut group = c.benchmark_group("mutation density");

    let size = 100 * 1024;
    let previous = state(size);

    for percent in [0usize, 1, 5, 10, 25, 50, 100] {
        let mut current = previous.clone();

        for n in 0..(size * percent / 100) {
            let index = (n * 7919) % size;
            current[index] ^= 0x5a;
        }

        group.bench_function(BenchmarkId::new("profile", percent), |b| {
            b.iter(|| {
                black_box(ChangeProfile::analyze(
                    black_box(&previous),
                    black_box(&current),
                ))
            });
        });

        for kind in [SmartDeltaKind::Sparse, SmartDeltaKind::Ranges] {
            group.bench_function(BenchmarkId::new(format!("{kind:?}"), percent), |b| {
                b.iter(|| {
                    black_box(
                        smart_delta::encode_candidate(
                            kind,
                            black_box(&previous),
                            black_box(&current),
                            SmartDeltaPolicy::default(),
                        )
                        .unwrap(),
                    )
                });
            });
        }
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_smart_delta,
    bench_v25_encoder,
    bench_v30_components,
    bench_mutation_density
);

criterion_main!(benches);

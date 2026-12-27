use criterion::{
    black_box, criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, Throughput,
};
use delta_stream::{
    CodecApplyResult, CodecPublisher, CodecSubscriber, JsonCodec, Packet, StateCodec,
};
use serde::{Deserialize, Serialize};

#[cfg(feature = "codec-cbor")]
use delta_stream::CborCodec;

#[cfg(feature = "codec-msgpack")]
use delta_stream::MessagePackCodec;

const SCHEMA: &str = "benchmark/serialization/v1";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Entity {
    id: u64,
    x: i32,
    y: i32,
    health: u16,
    active: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct WorldState {
    tick: u64,
    entities: Vec<Entity>,
}

fn make_states(count: usize) -> (WorldState, WorldState) {
    let previous = WorldState {
        tick: 1,
        entities: (0..count)
            .map(|i| Entity {
                id: i as u64,
                x: (i * 17) as i32,
                y: (i * 31) as i32,
                health: 100,
                active: true,
            })
            .collect(),
    };

    let mut current = previous.clone();
    current.tick += 1;

    for entity in current.entities.iter_mut().step_by(100) {
        entity.x += 1;
        entity.health -= 1;
    }

    (previous, current)
}

fn publisher<C: StateCodec<WorldState>>(
    codec: C,
    compression: bool,
) -> CodecPublisher<WorldState, C> {
    CodecPublisher::builder(SCHEMA, codec)
        .compression(compression)
        .build()
        .unwrap()
}

fn benchmark_codec<C>(c: &mut Criterion, name: &str, codec: C)
where
    C: StateCodec<WorldState> + Copy + 'static,
{
    let mut group = c.benchmark_group(format!("serialization/{name}"));

    for count in [16usize, 256, 2048] {
        let (previous, current) = make_states(count);

        let serialized = codec.encode(&current).unwrap();

        assert_eq!(codec.decode(&serialized).unwrap(), current);

        group.throughput(Throughput::Elements(count as u64));

        group.bench_function(BenchmarkId::new("serialize", count), |b| {
            b.iter(|| black_box(codec.encode(black_box(&current)).unwrap()));
        });

        group.bench_function(BenchmarkId::new("deserialize", count), |b| {
            b.iter(|| black_box(codec.decode(black_box(&serialized)).unwrap()));
        });

        for compression in [false, true] {
            let mode = if compression { "zstd" } else { "raw" };

            let mut reference = publisher(codec, compression);

            let first = reference.encode(&previous).unwrap();
            let second = reference.encode(&current).unwrap();

            let packet = Packet::from_bytes(&second).unwrap();

            let mut subscriber = CodecSubscriber::new(SCHEMA, codec);

            assert_eq!(
                subscriber.receive(&first).unwrap(),
                CodecApplyResult::Applied { sequence: 1 }
            );

            assert_eq!(
                subscriber.receive(&second).unwrap(),
                CodecApplyResult::Applied { sequence: 2 }
            );

            assert_eq!(subscriber.state(), Some(&current));

            println!(
                "codec={name} entities={count} mode={mode} \
                 serialized={} snapshot={} update={} \
                 kind={:?} compressed={}",
                serialized.len(),
                first.len(),
                second.len(),
                packet.kind,
                packet.is_compressed(),
            );

            group.bench_function(BenchmarkId::new(format!("snapshot/{mode}"), count), |b| {
                b.iter_batched(
                    || publisher(codec, compression),
                    |mut publisher| black_box(publisher.encode(black_box(&previous)).unwrap()),
                    BatchSize::SmallInput,
                );
            });

            group.bench_function(BenchmarkId::new(format!("update/{mode}"), count), |b| {
                b.iter_batched(
                    || {
                        let mut publisher = publisher(codec, compression);

                        publisher.encode(&previous).unwrap();
                        publisher
                    },
                    |mut publisher| black_box(publisher.encode(black_box(&current)).unwrap()),
                    BatchSize::SmallInput,
                );
            });

            group.bench_function(BenchmarkId::new(format!("receive/{mode}"), count), |b| {
                b.iter_batched(
                    || {
                        let mut subscriber = CodecSubscriber::new(SCHEMA, codec);

                        subscriber.receive(&first).unwrap();
                        subscriber
                    },
                    |mut subscriber| {
                        black_box(subscriber.receive(black_box(&second)).unwrap());
                    },
                    BatchSize::SmallInput,
                );
            });
        }
    }

    group.finish();
}

fn serialization_benchmarks(c: &mut Criterion) {
    benchmark_codec(c, "json", JsonCodec);

    #[cfg(feature = "codec-cbor")]
    benchmark_codec(c, "cbor", CborCodec);

    #[cfg(feature = "codec-msgpack")]
    benchmark_codec(c, "msgpack", MessagePackCodec);
}

criterion_group!(benches, serialization_benchmarks);
criterion_main!(benches);

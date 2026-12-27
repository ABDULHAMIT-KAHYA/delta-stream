use delta_stream::{smart_delta, SmartDeltaKind, SmartDeltaPolicy};
use proptest::prelude::*;

fn put_var(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn reference_sparse(previous: &[u8], current: &[u8]) -> Vec<u8> {
    let changes: Vec<_> = previous
        .iter()
        .zip(current)
        .enumerate()
        .filter_map(|(i, (&a, &b))| (a != b).then_some((i, b)))
        .collect();

    let mut out = vec![1];

    put_var(&mut out, current.len() as u64);
    put_var(&mut out, changes.len() as u64);

    let mut previous_index = 0;

    for (index, value) in changes {
        put_var(&mut out, (index - previous_index) as u64);
        out.push(value);
        previous_index = index;
    }

    out
}

fn reference_ranges(previous: &[u8], current: &[u8], max_gap: usize) -> Vec<u8> {
    let mut ranges = Vec::new();
    let mut i = 0;

    while i < current.len() {
        if previous[i] == current[i] {
            i += 1;
            continue;
        }

        let start = i;
        let mut last_changed = i;

        i += 1;

        while i < current.len() {
            if previous[i] != current[i] {
                last_changed = i;
            } else if i.saturating_sub(last_changed) > max_gap {
                break;
            }

            i += 1;
        }

        ranges.push((start, last_changed + 1));
        i = last_changed + 1;
    }

    let mut out = vec![2];

    put_var(&mut out, current.len() as u64);
    put_var(&mut out, ranges.len() as u64);

    let mut previous_end = 0;

    for (start, end) in ranges {
        put_var(&mut out, (start - previous_end) as u64);
        put_var(&mut out, (end - start) as u64);

        out.extend_from_slice(&current[start..end]);

        previous_end = end;
    }

    out
}

fn assert_equivalent(previous: &[u8], current: &[u8]) {
    let sparse = smart_delta::encode_candidate(
        SmartDeltaKind::Sparse,
        previous,
        current,
        SmartDeltaPolicy::default(),
    )
    .unwrap();

    assert_eq!(sparse.payload, reference_sparse(previous, current));

    for max_gap in [0, 1, 2, 7, 31, 32, 33, 64, 128, usize::MAX] {
        let policy = SmartDeltaPolicy {
            max_range_gap: max_gap,
            ..Default::default()
        };

        let ranges =
            smart_delta::encode_candidate(SmartDeltaKind::Ranges, previous, current, policy)
                .unwrap();

        assert_eq!(
            ranges.payload,
            reference_ranges(previous, current, max_gap),
            "max_gap={max_gap}"
        );
    }
}

#[test]
fn block_boundaries_and_gaps() {
    for size in [0, 1, 31, 32, 33, 63, 64, 65, 127, 128, 129, 257] {
        let previous = vec![0u8; size];

        assert_equivalent(&previous, &previous);
        assert_equivalent(&previous, &vec![1u8; size]);

        for start in 0..size {
            let mut current = previous.clone();

            current[start] = 1;

            if start + 33 < size {
                current[start + 33] = 2;
            }

            assert_equivalent(&previous, &current);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn sparse_payload_equivalence(
        previous in prop::collection::vec(any::<u8>(), 1..4096),
        mutations in prop::collection::vec(
            (any::<usize>(), any::<u8>()),
            0..128
        ),
    ) {
        let mut current = previous.clone();

        for (index, value) in mutations {
            let index = index % current.len();
            current[index] = value;
        }

        assert_equivalent(&previous, &current);
    }

    #[test]
    fn dense_payload_equivalence(
        pairs in prop::collection::vec(
            (any::<u8>(), any::<u8>()),
            0..2048
        ),
    ) {
        let (previous, current): (Vec<u8>, Vec<u8>) =
            pairs.into_iter().unzip();

        assert_equivalent(&previous, &current);
    }
}

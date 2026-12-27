use delta_stream::ChangeProfile;
use proptest::prelude::*;

fn reference_profile(previous: &[u8], current: &[u8]) -> ChangeProfile {
    let common = previous.len().min(current.len());
    let mut changed_bytes = previous.len().abs_diff(current.len());
    let mut changed_runs = 0usize;
    let mut in_run = false;

    for i in 0..common {
        let changed = previous[i] != current[i];

        if changed {
            changed_bytes += 1;

            if !in_run {
                changed_runs += 1;
            }
        }

        in_run = changed;
    }

    let mut prefix = 0usize;

    while prefix < common && previous[prefix] == current[prefix] {
        prefix += 1;
    }

    let mut suffix = 0usize;
    let suffix_limit = common.saturating_sub(prefix);

    while suffix < suffix_limit
        && previous[previous.len() - 1 - suffix] == current[current.len() - 1 - suffix]
    {
        suffix += 1;
    }

    ChangeProfile {
        previous_len: previous.len(),
        current_len: current.len(),
        changed_bytes,
        changed_runs,
        common_prefix: prefix,
        common_suffix: suffix,
    }
}

#[test]
fn block_boundary_equivalence() {
    for size in [0, 1, 31, 32, 33, 63, 64, 65, 1024] {
        let previous = vec![0u8; size];

        for start in 0..=size {
            let mut current = previous.clone();
            let end = (start + 35).min(size);

            current[start..end].fill(1);

            assert_eq!(
                ChangeProfile::analyze(&previous, &current),
                reference_profile(&previous, &current),
                "size={size}, start={start}"
            );
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn arbitrary_states_match_reference(
        previous in prop::collection::vec(any::<u8>(), 0..2048),
        current in prop::collection::vec(any::<u8>(), 0..2048),
    ) {
        prop_assert_eq!(
            ChangeProfile::analyze(&previous, &current),
            reference_profile(&previous, &current),
        );
    }

    #[test]
    fn sparse_mutations_match_reference(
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

        prop_assert_eq!(
            ChangeProfile::analyze(&previous, &current),
            reference_profile(&previous, &current),
        );
    }
}

#![cfg(feature = "crdt")]

use delta_stream::crdt::{
    decode_crdt, encode_crdt, Crdt, CrdtDecodeConfig, CrdtError, GCounter, LwwRegister, PNCounter,
    ReplicaId,
};

fn id(value: &str) -> ReplicaId {
    ReplicaId::new(value).unwrap()
}

#[test]
fn replica_id_accepts_valid_identifiers() {
    let replica = ReplicaId::new("replica-a").unwrap();
    assert_eq!(replica.as_str(), "replica-a");
    assert_eq!(replica.to_string(), "replica-a");
}

#[test]
fn replica_id_rejects_empty_identifier() {
    assert!(matches!(ReplicaId::new(""), Err(CrdtError::EmptyReplicaId)));
}

#[test]
fn replica_id_has_deterministic_ordering() {
    assert!(id("a") < id("b"));
}

#[test]
fn replica_id_serialization_round_trip() {
    let replica = id("replica-a");
    let bytes = encode_crdt(&replica).unwrap();
    assert_eq!(
        decode_crdt::<ReplicaId>(&bytes, CrdtDecodeConfig::default()).unwrap(),
        replica
    );
}

#[test]
fn gcounter_starts_at_zero() {
    assert_eq!(GCounter::new().value().unwrap(), 0);
}

#[test]
fn gcounter_increment_updates_only_the_correct_component() {
    let a = id("a");
    let b = id("b");
    let mut counter = GCounter::new();
    counter.increment(&a, 4).unwrap();
    assert_eq!(counter.component(&a), 4);
    assert_eq!(counter.component(&b), 0);
}

#[test]
fn gcounter_multiple_replicas_sum_correctly() {
    let mut counter = GCounter::new();
    counter.increment(&id("a"), 4).unwrap();
    counter.increment(&id("b"), 5).unwrap();
    assert_eq!(counter.value().unwrap(), 9);
}

#[test]
fn gcounter_merge_takes_component_wise_maximum() {
    let a = id("a");
    let b = id("b");
    let mut left = GCounter::new();
    let mut right = GCounter::new();
    left.increment(&a, 5).unwrap();
    left.increment(&b, 1).unwrap();
    right.increment(&a, 2).unwrap();
    right.increment(&b, 7).unwrap();

    assert!(left.merge(&right));
    assert_eq!(left.component(&a), 5);
    assert_eq!(left.component(&b), 7);
}

#[test]
fn gcounter_duplicate_merge_is_idempotent() {
    let mut left = GCounter::new();
    let mut right = GCounter::new();
    right.increment(&id("b"), 7).unwrap();
    assert!(left.merge(&right));
    assert!(!left.merge(&right));
}

#[test]
fn gcounter_merge_reports_whether_state_changed() {
    let mut left = GCounter::new();
    let mut right = GCounter::new();
    let replica = id("a");
    left.increment(&replica, 3).unwrap();
    right.increment(&replica, 2).unwrap();
    assert!(!left.merge(&right));
    right.increment(&replica, 2).unwrap();
    assert!(left.merge(&right));
}

#[test]
fn gcounter_increment_overflow_returns_error() {
    let replica = id("a");
    let mut counter = GCounter::new();
    counter.increment(&replica, u64::MAX).unwrap();
    assert!(matches!(
        counter.increment(&replica, 1),
        Err(CrdtError::CounterOverflow)
    ));
}

#[test]
fn gcounter_total_overflow_returns_error() {
    let mut counter = GCounter::new();
    counter.increment(&id("a"), u64::MAX).unwrap();
    counter.increment(&id("b"), 1).unwrap();
    assert!(matches!(counter.value(), Err(CrdtError::ValueOverflow)));
}

#[test]
fn gcounter_serialization_round_trip() {
    let mut counter = GCounter::new();
    counter.increment(&id("a"), 2).unwrap();
    let bytes = encode_crdt(&counter).unwrap();
    assert_eq!(
        decode_crdt::<GCounter>(&bytes, CrdtDecodeConfig::default()).unwrap(),
        counter
    );
}

#[test]
fn gcounter_two_replicas_converge() {
    let mut left = GCounter::new();
    let mut right = GCounter::new();
    left.increment(&id("a"), 2).unwrap();
    right.increment(&id("b"), 3).unwrap();
    let left_state = left.clone();
    let right_state = right.clone();
    left.merge(&right_state);
    right.merge(&left_state);
    assert_eq!(left, right);
}

#[test]
fn pncounter_starts_at_zero() {
    assert_eq!(PNCounter::new().value().unwrap(), 0);
}

#[test]
fn pncounter_increments_and_decrements() {
    let replica = id("a");
    let mut counter = PNCounter::new();
    counter.increment(&replica, 10).unwrap();
    counter.decrement(&replica, 3).unwrap();
    assert_eq!(counter.value().unwrap(), 7);
}

#[test]
fn pncounter_supports_negative_values() {
    let mut counter = PNCounter::new();
    counter.decrement(&id("a"), 5).unwrap();
    assert_eq!(counter.value().unwrap(), -5);
}

#[test]
fn pncounter_independent_replicas_merge_sides() {
    let mut left = PNCounter::new();
    let mut right = PNCounter::new();
    left.increment(&id("a"), 10).unwrap();
    right.decrement(&id("b"), 4).unwrap();
    assert!(left.merge(&right));
    assert_eq!(left.value().unwrap(), 6);
}

#[test]
fn pncounter_duplicate_merge_is_idempotent() {
    let mut left = PNCounter::new();
    let mut right = PNCounter::new();
    right.decrement(&id("b"), 4).unwrap();
    assert!(left.merge(&right));
    assert!(!left.merge(&right));
}

#[test]
fn pncounter_overflow_handling() {
    let mut counter = PNCounter::new();
    counter.increment(&id("a"), u64::MAX).unwrap();
    counter.increment(&id("b"), 1).unwrap();
    assert!(matches!(counter.value(), Err(CrdtError::ValueOverflow)));
}

#[test]
fn pncounter_serialization_round_trip() {
    let mut counter = PNCounter::new();
    counter.increment(&id("a"), 2).unwrap();
    counter.decrement(&id("b"), 1).unwrap();
    let bytes = encode_crdt(&counter).unwrap();
    assert_eq!(
        decode_crdt::<PNCounter>(&bytes, CrdtDecodeConfig::default()).unwrap(),
        counter
    );
}

#[test]
fn pncounter_converges_after_opposite_delivery_orders() {
    let mut a = PNCounter::new();
    let mut b = PNCounter::new();
    let mut c = PNCounter::new();
    a.increment(&id("a"), 5).unwrap();
    b.decrement(&id("b"), 2).unwrap();
    c.increment(&id("c"), 3).unwrap();

    let states = [a.clone(), b.clone(), c.clone()];
    for state in &states {
        a.merge(state);
    }
    for state in states.iter().rev() {
        b.merge(state);
    }
    c.merge(&states[1]);
    c.merge(&states[0]);

    assert_eq!(a, b);
    assert_eq!(b, c);
    assert_eq!(a.value().unwrap(), 6);
}

#[test]
fn lww_register_newer_timestamp_wins() {
    let mut register = LwwRegister::new("old", 1, id("a"));
    assert!(register.assign("new", 2, id("a")));
    assert_eq!(register.value(), &"new");
}

#[test]
fn lww_register_older_timestamp_loses() {
    let mut register = LwwRegister::new("new", 2, id("a"));
    assert!(!register.assign("old", 1, id("b")));
    assert_eq!(register.value(), &"new");
}

#[test]
fn lww_register_equal_timestamp_uses_replica_id_tie_break() {
    let mut register = LwwRegister::new("a", 7, id("a"));
    assert!(register.assign("b", 7, id("b")));
    assert_eq!(register.value(), &"b");
}

#[test]
fn lww_register_duplicate_merge_is_idempotent() {
    let mut left = LwwRegister::new("a", 1, id("a"));
    let right = LwwRegister::new("b", 2, id("b"));
    assert!(left.merge(&right));
    assert!(!left.merge(&right));
}

#[test]
fn lww_register_merge_order_does_not_alter_result() {
    let a = LwwRegister::new("a", 1, id("a"));
    let b = LwwRegister::new("b", 1, id("b"));
    let mut left = a.clone();
    let mut right = b.clone();
    left.merge(&b);
    right.merge(&a);
    assert_eq!(left, right);
}

#[test]
fn lww_register_exact_same_metadata_does_not_change_state() {
    let mut register = LwwRegister::new("a", 1, id("a"));
    assert!(!register.assign("ignored", 1, id("a")));
    assert_eq!(register.value(), &"a");
}

#[test]
fn lww_register_serialization_round_trip() {
    let register = LwwRegister::new("value".to_string(), 3, id("a"));
    let bytes = encode_crdt(&register).unwrap();
    assert_eq!(
        decode_crdt::<LwwRegister<String>>(&bytes, CrdtDecodeConfig::default()).unwrap(),
        register
    );
}

#[test]
fn crdt_decode_rejects_oversized_input() {
    let bytes = encode_crdt(&GCounter::new()).unwrap();
    assert!(matches!(
        decode_crdt::<GCounter>(
            &bytes,
            CrdtDecodeConfig {
                max_encoded_bytes: bytes.len() - 1
            }
        ),
        Err(CrdtError::EncodedValueTooLarge { .. })
    ));
}

use delta_stream::crdt::{
    decode_crdt_envelope, encode_crdt_envelope, CrdtEnvelope, CrdtPayload, CrdtReplica, Dot, OrMap,
    OrSet,
};

#[cfg(feature = "zstd-compression")]
use delta_stream::crdt::{encode_crdt_envelope_with_config, CrdtCompression, CrdtEncodeConfig};

#[test]
fn dot_has_deterministic_order_and_identity() {
    let a1 = Dot::new(id("a"), 1);
    let a2 = Dot::new(id("a"), 2);
    let b1 = Dot::new(id("b"), 1);
    assert!(a1 < a2);
    assert!(a2 < b1);
    assert_eq!(a1.replica_id, id("a"));
    assert_eq!(a1.counter, 1);
}

#[test]
fn dot_serialization_round_trip() {
    let dot = Dot::new(id("replica-a"), 9);
    let bytes = encode_crdt(&dot).unwrap();
    assert_eq!(
        decode_crdt::<Dot>(&bytes, CrdtDecodeConfig::default()).unwrap(),
        dot
    );
}

#[test]
fn orset_empty_add_duplicate_add_and_values() {
    let a = id("a");
    let mut set = OrSet::new();
    assert!(set.is_empty());
    assert!(set.add(&a, "rust".to_string()).unwrap());
    assert!(set.add(&a, "rust".to_string()).unwrap());
    assert!(set.contains(&"rust".to_string()));
    assert_eq!(set.len(), 1);
    assert_eq!(
        set.values().cloned().collect::<Vec<_>>(),
        vec!["rust".to_string()]
    );
}

#[test]
fn orset_independent_additions_and_observed_remove() {
    let mut a = OrSet::new();
    let mut b = OrSet::new();
    a.add(&id("a"), "rust".to_string()).unwrap();
    b.add(&id("b"), "pubnub".to_string()).unwrap();
    a.merge(&b);
    assert!(a.remove(&"rust".to_string()));
    b.merge(&a);
    assert!(!b.contains(&"rust".to_string()));
    assert!(b.contains(&"pubnub".to_string()));
}

#[test]
fn orset_concurrent_add_survives_unrelated_remove() {
    let mut a = OrSet::new();
    let mut b = OrSet::new();
    a.add(&id("a"), "rust".to_string()).unwrap();
    b.merge(&a);
    a.remove(&"rust".to_string());
    b.add(&id("b"), "rust".to_string()).unwrap();
    a.merge(&b);
    b.merge(&a);
    assert!(a.contains(&"rust".to_string()));
    assert_eq!(a, b);
}

#[test]
fn orset_remove_then_readd_duplicate_merge_and_change_reporting() {
    let mut a = OrSet::new();
    a.add(&id("a"), "rust".to_string()).unwrap();
    assert!(a.remove(&"rust".to_string()));
    assert!(!a.contains(&"rust".to_string()));
    a.add(&id("a"), "rust".to_string()).unwrap();
    assert!(a.contains(&"rust".to_string()));

    let mut b = OrSet::new();
    assert!(b.merge(&a));
    assert!(!b.merge(&a));
    assert_eq!(a, b);
}

#[test]
fn orset_serialization_round_trip_and_counter_overflow() {
    let mut set = OrSet::new();
    set.add(&id("a"), "rust".to_string()).unwrap();
    let bytes = encode_crdt(&set).unwrap();
    assert_eq!(
        decode_crdt::<OrSet<String>>(&bytes, CrdtDecodeConfig::default()).unwrap(),
        set
    );

    let json = br#"{"entries":{},"tombstones":[],"counters":{"a":18446744073709551615}}"#;
    let mut overflow = decode_crdt::<OrSet<String>>(json, CrdtDecodeConfig::default()).unwrap();
    assert!(matches!(
        overflow.add(&id("a"), "x".to_string()),
        Err(CrdtError::CounterOverflow)
    ));
}

#[test]
fn orset_three_replicas_converge() {
    let mut a = OrSet::new();
    let mut b = OrSet::new();
    let mut c = OrSet::new();
    a.add(&id("a"), "rust".to_string()).unwrap();
    b.add(&id("b"), "pubnub".to_string()).unwrap();
    c.add(&id("c"), "crdt".to_string()).unwrap();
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
    assert_eq!(a, b);
    assert_eq!(b, c);
    assert_eq!(a.len(), 3);
}

#[test]
fn ormap_empty_and_independent_key_insertions() {
    let mut a: OrMap<String, PNCounter> = OrMap::new();
    let mut b: OrMap<String, PNCounter> = OrMap::new();
    assert!(a.is_empty());
    let mut visits = PNCounter::new();
    visits.increment(&id("a"), 2).unwrap();
    a.insert(&id("a"), "visits".to_string(), visits).unwrap();
    let mut errors = PNCounter::new();
    errors.decrement(&id("b"), 1).unwrap();
    b.insert(&id("b"), "errors".to_string(), errors).unwrap();
    a.merge(&b);
    assert_eq!(a.len(), 2);
    assert!(a.contains_key(&"visits".to_string()));
    assert!(a.contains_key(&"errors".to_string()));
}

#[test]
fn ormap_concurrent_same_key_and_nested_counter_merges() {
    let mut a: OrMap<String, PNCounter> = OrMap::new();
    let mut b: OrMap<String, PNCounter> = OrMap::new();
    let mut av = PNCounter::new();
    av.increment(&id("a"), 3).unwrap();
    let mut bv = PNCounter::new();
    bv.decrement(&id("b"), 1).unwrap();
    a.insert(&id("a"), "score".to_string(), av).unwrap();
    b.insert(&id("b"), "score".to_string(), bv).unwrap();
    a.merge(&b);
    b.merge(&a);
    assert_eq!(a, b);
    assert_eq!(a.get(&"score".to_string()).unwrap().value().unwrap(), 2);
}

#[test]
fn ormap_observed_remove_concurrent_update_remove_then_readd() {
    let mut a: OrMap<String, PNCounter> = OrMap::new();
    let mut b: OrMap<String, PNCounter> = OrMap::new();
    let key = "score".to_string();
    a.insert(&id("a"), key.clone(), PNCounter::new()).unwrap();
    b.merge(&a);
    a.remove(&key);
    b.get_mut(&key).unwrap().increment(&id("b"), 5).unwrap();
    a.merge(&b);
    b.merge(&a);
    assert!(!a.contains_key(&key));
    assert_eq!(a, b);

    let mut readd = PNCounter::new();
    readd.increment(&id("a"), 1).unwrap();
    a.insert(&id("a"), key.clone(), readd).unwrap();
    b.merge(&a);
    assert_eq!(b.get(&key).unwrap().value().unwrap(), 1);
}

#[test]
fn ormap_nested_gcounter_and_lww_register_merge() {
    let mut ga: OrMap<String, GCounter> = OrMap::new();
    let mut gb: OrMap<String, GCounter> = OrMap::new();
    let mut left = GCounter::new();
    left.increment(&id("a"), 2).unwrap();
    let mut right = GCounter::new();
    right.increment(&id("b"), 3).unwrap();
    ga.insert(&id("a"), "count".to_string(), left).unwrap();
    gb.insert(&id("b"), "count".to_string(), right).unwrap();
    ga.merge(&gb);
    assert_eq!(ga.get(&"count".to_string()).unwrap().value().unwrap(), 5);

    let mut ra = OrMap::new();
    let mut rb = OrMap::new();
    ra.insert(
        &id("a"),
        "name".to_string(),
        LwwRegister::new("a".to_string(), 1, id("a")),
    )
    .unwrap();
    rb.insert(
        &id("b"),
        "name".to_string(),
        LwwRegister::new("b".to_string(), 1, id("b")),
    )
    .unwrap();
    ra.merge(&rb);
    assert_eq!(ra.get(&"name".to_string()).unwrap().value(), "b");
}

#[test]
fn ormap_duplicate_merge_serialization_three_replica_convergence_and_overflow() {
    let mut a: OrMap<String, PNCounter> = OrMap::new();
    let mut b: OrMap<String, PNCounter> = OrMap::new();
    let mut c: OrMap<String, PNCounter> = OrMap::new();
    a.insert(&id("a"), "a".to_string(), PNCounter::new())
        .unwrap();
    b.insert(&id("b"), "b".to_string(), PNCounter::new())
        .unwrap();
    c.insert(&id("c"), "c".to_string(), PNCounter::new())
        .unwrap();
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
    assert!(!a.merge(&messages[0]));
    for message in messages.iter().rev() {
        b.merge(message);
    }
    for message in [&messages[1], &messages[3], &messages[0], &messages[3]] {
        c.merge(message);
    }
    assert_eq!(a, b);
    assert_eq!(b, c);
    let bytes = encode_crdt(&a).unwrap();
    assert_eq!(
        decode_crdt::<OrMap<String, PNCounter>>(&bytes, CrdtDecodeConfig::default()).unwrap(),
        a
    );

    let json = br#"{"entries":{},"tombstones":[],"counters":{"a":18446744073709551615}}"#;
    let mut overflow =
        decode_crdt::<OrMap<String, PNCounter>>(json, CrdtDecodeConfig::default()).unwrap();
    assert!(matches!(
        overflow.insert(&id("a"), "x".to_string(), PNCounter::new()),
        Err(CrdtError::CounterOverflow)
    ));
}

#[test]
fn crdt_envelope_round_trip_preserves_source_and_message_id() {
    let envelope = CrdtEnvelope {
        source: id("a"),
        message_id: 42,
        payload: CrdtPayload::FullState(GCounter::new()),
    };
    let bytes = encode_crdt_envelope(&envelope).unwrap();
    let decoded = decode_crdt_envelope::<GCounter>(&bytes, CrdtDecodeConfig::default()).unwrap();
    assert_eq!(decoded, envelope);
    assert_eq!(decoded.source, id("a"));
    assert_eq!(decoded.message_id, 42);
}

#[test]
fn crdt_envelope_rejects_bounded_and_malformed_input() {
    let envelope = CrdtEnvelope {
        source: id("a"),
        message_id: 1,
        payload: CrdtPayload::FullState(GCounter::new()),
    };
    let bytes = encode_crdt_envelope(&envelope).unwrap();
    assert!(matches!(
        decode_crdt_envelope::<GCounter>(
            &bytes,
            CrdtDecodeConfig {
                max_encoded_bytes: bytes.len() - 1
            }
        ),
        Err(CrdtError::EncodedValueTooLarge { .. })
    ));
    assert!(matches!(
        decode_crdt_envelope::<GCounter>(b"bad", CrdtDecodeConfig::default()),
        Err(CrdtError::InvalidEnvelope(_))
    ));
    let mut corrupted = bytes.clone();
    corrupted[12] = corrupted[12].wrapping_add(1);
    assert!(decode_crdt_envelope::<GCounter>(&corrupted, CrdtDecodeConfig::default()).is_err());
}

#[cfg(feature = "zstd-compression")]
#[test]
fn crdt_envelope_compressed_round_trip_and_oversized_rejection() {
    let mut state = OrSet::new();
    for index in 0..128 {
        state.add(&id("a"), format!("value-{index:03}")).unwrap();
    }
    let envelope = CrdtEnvelope {
        source: id("a"),
        message_id: 7,
        payload: CrdtPayload::FullState(state),
    };
    let bytes = encode_crdt_envelope_with_config(
        &envelope,
        CrdtEncodeConfig {
            compression: CrdtCompression::Zstd { level: 1 },
        },
    )
    .unwrap();
    let decoded =
        decode_crdt_envelope::<OrSet<String>>(&bytes, CrdtDecodeConfig::default()).unwrap();
    assert_eq!(decoded, envelope);
    assert!(matches!(
        decode_crdt_envelope::<OrSet<String>>(
            &bytes,
            CrdtDecodeConfig {
                max_encoded_bytes: bytes.len()
            }
        ),
        Err(CrdtError::Compression(_))
    ));
}

#[cfg(feature = "zstd-compression")]
#[test]
fn crdt_envelope_rejects_malformed_compressed_input() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"DSC");
    bytes.push(1);
    bytes.push(1);
    bytes.extend_from_slice(&4_u64.to_le_bytes());
    bytes.extend_from_slice(b"nope");
    assert!(matches!(
        decode_crdt_envelope::<GCounter>(&bytes, CrdtDecodeConfig::default()),
        Err(CrdtError::Compression(_))
    ));
}

#[test]
fn crdt_replica_envelope_workflow_and_convergence() {
    let mut a = CrdtReplica::new(id("a"), GCounter::new());
    let mut b = CrdtReplica::new(id("b"), GCounter::new());
    a.state_mut().increment(&id("a"), 2).unwrap();
    b.state_mut().increment(&id("b"), 3).unwrap();
    let a1 = a.make_envelope().unwrap();
    let a2 = a.make_envelope().unwrap();
    assert_eq!(a1.message_id, 0);
    assert_eq!(a2.message_id, 1);
    let b1 = b.make_envelope().unwrap();
    assert!(a.merge_envelope(&b1).unwrap());
    assert!(!a.merge_envelope(&b1).unwrap());
    assert!(b.merge_envelope(&a2).unwrap());
    assert!(!a.merge_envelope(&a1).unwrap());
    assert_eq!(a.state(), b.state());
    assert_eq!(a.state().value().unwrap(), 5);
}

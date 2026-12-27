use delta_stream::{
    packet::KNOWN_FLAGS,
    reorder::ReorderDecoder,
    sync::{agent_schema_hash, fnv1a64},
    AgentState, ByteStateDecoder, DeltaError, Encoder, Packet,
};

#[test]
fn snapshot_rejects_nonzero_base_sequence() {
    let mut packet = Packet::snapshot(1, 0, 0, vec![1]);
    packet.base_sequence = 1;

    assert!(matches!(packet.encode(), Err(DeltaError::InvalidPacket(_))));
}

#[test]
fn delta_rejects_invalid_sequence_order() {
    for (sequence, base_sequence) in [(1, 1), (1, 2), (0, 0)] {
        let packet = Packet::delta(sequence, base_sequence, 0, 0, vec![1]);

        assert!(matches!(packet.encode(), Err(DeltaError::InvalidPacket(_))));
    }
}

#[test]
fn wire_decoder_rejects_invalid_snapshot_metadata() {
    let packet = Packet::snapshot(1, 0, 0, vec![1]);
    let mut bytes = packet.encode().unwrap();

    bytes[14..22].copy_from_slice(&1u64.to_le_bytes());

    assert!(matches!(
        Packet::decode(&bytes),
        Err(DeltaError::InvalidPacket(_))
    ));
}

#[test]
fn wire_decoder_rejects_invalid_delta_metadata() {
    let packet = Packet::delta(2, 1, 0, 0, vec![1]);
    let mut bytes = packet.encode().unwrap();

    bytes[14..22].copy_from_slice(&2u64.to_le_bytes());

    assert!(matches!(
        Packet::decode(&bytes),
        Err(DeltaError::InvalidPacket(_))
    ));
}

#[test]
fn wire_decoder_rejects_unknown_flags() {
    let packet = Packet::snapshot(1, 0, 0, vec![1]);
    let mut bytes = packet.encode().unwrap();

    bytes[4..6].copy_from_slice(&(!KNOWN_FLAGS).to_le_bytes());

    assert!(matches!(
        Packet::decode(&bytes),
        Err(DeltaError::InvalidPacket(_))
    ));
}

#[test]
fn wire_decoder_rejects_corrupted_payload() {
    let packet = Packet::snapshot(1, 0, 0, vec![1, 2, 3]);
    let mut bytes = packet.encode().unwrap();

    *bytes.last_mut().unwrap() ^= 0xff;

    assert!(matches!(
        Packet::decode(&bytes),
        Err(DeltaError::ChecksumMismatch { .. })
    ));
}

#[test]
fn direct_application_rejects_invalid_metadata_without_mutation() {
    let schema = "protocol/bytes";
    let schema_hash = fnv1a64(schema.as_bytes());
    let base = vec![1, 2, 3];

    let mut decoder = ByteStateDecoder::with_decode_config(schema, Default::default());

    decoder
        .apply(Packet::snapshot(
            1,
            fnv1a64(&base),
            schema_hash,
            base.clone(),
        ))
        .unwrap();

    let mut invalid_flags = Packet::snapshot(2, 0, schema_hash, vec![4]);
    invalid_flags.flags = !KNOWN_FLAGS;

    let mut invalid_snapshot = Packet::snapshot(2, 0, schema_hash, vec![4]);
    invalid_snapshot.base_sequence = 1;

    let invalid_delta = Packet::delta(2, 2, 0, schema_hash, vec![4]);

    for packet in [invalid_flags, invalid_snapshot, invalid_delta] {
        assert!(matches!(
            decoder.apply(packet),
            Err(DeltaError::InvalidPacket(_))
        ));

        assert_eq!(decoder.sequence(), Some(1));
        assert_eq!(decoder.state(), Some(base.as_slice()));
    }

    let next = vec![4, 5, 6];

    decoder
        .apply(Packet::snapshot(
            2,
            fnv1a64(&next),
            schema_hash,
            next.clone(),
        ))
        .unwrap();

    assert_eq!(decoder.sequence(), Some(2));
    assert_eq!(decoder.state(), Some(next.as_slice()));
}

#[test]
fn sequence_zero_recovery_snapshot_remains_valid() {
    let encoder = Encoder::default();
    let state = AgentState::demo();

    let packet = encoder.recovery_snapshot(&state).unwrap();

    assert_eq!(packet.sequence, 0);
    assert_eq!(packet.base_sequence, 0);

    let bytes = packet.encode().unwrap();
    let decoded = Packet::decode(&bytes).unwrap();

    assert_eq!(decoded, packet);

    let mut decoder = delta_stream::Decoder::default();
    decoder.apply_packet(decoded).unwrap();

    assert_eq!(decoder.sequence(), Some(0));
    assert_eq!(decoder.state(), Some(&state));
}

#[test]
fn reorder_buffer_rejects_invalid_metadata_before_buffering() {
    let state = AgentState::demo();
    let mut encoder = Encoder::default();
    let mut decoder = ReorderDecoder::default();

    decoder.apply(encoder.encode(&state).unwrap()).unwrap();

    let invalid = Packet::delta(3, 3, 0, agent_schema_hash(), vec![1]);

    assert!(matches!(
        decoder.apply(invalid),
        Err(DeltaError::InvalidPacket(_))
    ));

    assert_eq!(decoder.pending_len(), 0);
    assert_eq!(decoder.sequence(), Some(1));
    assert_eq!(decoder.state(), Some(&state));
}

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
#[test]
fn all_supported_wire_versions_roundtrip() {
    let packet = Packet::delta(10, 9, 123, 456, vec![1, 2, 3, 4]);

    for version in [2, 3, 4] {
        let wire = packet.encode_with_version(version).unwrap();

        assert_eq!(wire[2], version);
        assert_eq!(wire.len(), packet.encoded_len());
        assert_eq!(Packet::decode(&wire).unwrap(), packet);
    }
}

#[test]
fn default_encoding_remains_v3() {
    let packet = Packet::snapshot(1, 123, 456, vec![1, 2, 3]);

    assert_eq!(packet.encode().unwrap()[2], 3);
    assert_eq!(packet.to_bytes().unwrap()[2], 3);
}

#[test]
fn v4_rejects_corrupted_header_metadata() {
    let packet = Packet::delta(10, 9, 123, 456, vec![1, 2, 3]);

    for offset in [4usize, 6, 14, 22, 30] {
        let mut wire = packet.encode_with_version(4).unwrap();

        wire[offset] ^= 1;

        assert!(
            matches!(
                Packet::decode(&wire),
                Err(DeltaError::ChecksumMismatch { .. })
            ),
            "corruption at offset {offset} was not detected"
        );
    }
}

#[test]
fn v4_rejects_corrupted_payload() {
    let packet = Packet::snapshot(1, 123, 456, vec![1, 2, 3]);
    let mut wire = packet.encode_with_version(4).unwrap();

    let last = wire.len() - 1;
    wire[last] ^= 1;

    assert!(matches!(
        Packet::decode(&wire),
        Err(DeltaError::ChecksumMismatch { .. })
    ));
}

#[test]
fn v4_rejects_corrupted_checksum() {
    let packet = Packet::snapshot(1, 123, 456, vec![1, 2, 3]);
    let mut wire = packet.encode_with_version(4).unwrap();

    wire[38] ^= 1;

    assert!(matches!(
        Packet::decode(&wire),
        Err(DeltaError::ChecksumMismatch { .. })
    ));
}

#[test]
fn unsupported_wire_versions_are_rejected() {
    let packet = Packet::snapshot(1, 123, 456, vec![1, 2, 3]);

    for version in [0, 1, 6, 255] {
        assert!(matches!(
            packet.encode_with_version(version),
            Err(DeltaError::ProtocolVersionRange { .. })
        ));
    }
}

#[test]
fn v4_compressed_packet_roundtrips() {
    let packet = Packet::snapshot(1, 123, 456, vec![42; 4096]);
    let compressed = packet.zstd_candidate(1, 16).unwrap();

    assert!(compressed.is_compressed());

    let wire = compressed.encode_with_version(4).unwrap();
    let decoded = Packet::decode(&wire).unwrap();

    assert_eq!(decoded, compressed);
    assert_eq!(decoded.logical_payload().unwrap(), packet.payload);
}

#[test]
fn v5_wire_roundtrip() {
    let packet = Packet::delta(10, 9, 123, 456, vec![1, 2, 3]).with_target_hash(789);

    let wire = packet.encode().unwrap();

    assert_eq!(wire[2], 5);
    assert_eq!(wire.len(), 54 + packet.payload.len());
    assert_eq!(wire.len(), packet.encoded_len());
    assert_eq!(Packet::decode(&wire).unwrap(), packet);
}

#[test]
fn v5_rejects_corrupted_target_hash() {
    let packet = Packet::delta(10, 9, 123, 456, vec![1, 2, 3]).with_target_hash(789);

    for offset in 46..54 {
        let mut wire = packet.encode().unwrap();
        wire[offset] ^= 1;

        assert!(matches!(
            Packet::decode(&wire),
            Err(DeltaError::ChecksumMismatch { .. })
        ));
    }
}

#[test]
fn v5_requires_target_hash() {
    let packet = Packet::delta(2, 1, 123, 456, vec![1]);

    assert!(matches!(
        packet.encode_with_version(5),
        Err(DeltaError::InvalidPacket(_))
    ));
}

#[test]
fn v5_prevents_silent_integrity_downgrade() {
    let packet = Packet::delta(2, 1, 123, 456, vec![1]).with_target_hash(789);

    for version in [2, 3, 4] {
        assert!(matches!(
            packet.encode_with_version(version),
            Err(DeltaError::InvalidPacket(_))
        ));
    }
}

#[test]
fn v5_snapshot_rejects_inconsistent_target_hash() {
    let packet = Packet::snapshot(1, 123, 456, vec![1]).with_target_hash(789);

    assert!(matches!(packet.encode(), Err(DeltaError::InvalidPacket(_))));
}

#[test]
fn v5_zero_target_hash_is_valid_metadata() {
    let packet = Packet::delta(2, 1, 123, 456, vec![1]).with_target_hash(0);

    let wire = packet.encode().unwrap();

    assert_eq!(Packet::decode(&wire).unwrap(), packet);
}

#[test]
fn v5_compressed_packet_preserves_target_hash() {
    let payload = vec![42; 4096];
    let hash = fnv1a64(&payload);

    let packet = Packet::snapshot(1, hash, 456, payload.clone()).with_target_hash(hash);

    let compressed = packet.zstd_candidate(1, 16).unwrap();

    assert!(compressed.is_compressed());
    assert_eq!(compressed.target_hash, Some(hash));

    let wire = compressed.encode().unwrap();
    let decoded = Packet::decode(&wire).unwrap();

    assert_eq!(wire[2], 5);
    assert_eq!(decoded, compressed);
    assert_eq!(decoded.logical_payload().unwrap(), payload);
}
#[test]
fn v5_agent_decoder_rejects_wrong_target_without_mutation() {
    let mut encoder = Encoder::default().with_wire_version(5).unwrap();

    let mut decoder = delta_stream::Decoder::default();

    let initial = AgentState::demo();
    let next = initial.advance();

    let snapshot = encoder.encode(&initial).unwrap();
    assert_eq!(snapshot.wire_version(), 5);

    decoder.apply_packet(snapshot).unwrap();

    let valid = encoder.encode(&next).unwrap();

    assert_eq!(valid.kind, delta_stream::packet::PacketKind::Delta);

    let expected = valid.target_hash.unwrap();
    let invalid = valid.clone().with_target_hash(expected ^ 1);

    // Valid wire checksum, incorrect reconstructed-state hash.
    let wire = invalid.encode().unwrap();
    let invalid = Packet::decode(&wire).unwrap();

    assert!(matches!(
        decoder.apply_packet(invalid),
        Err(DeltaError::TargetHashMismatch { .. })
    ));

    assert_eq!(decoder.sequence(), Some(1));
    assert_eq!(decoder.state(), Some(&initial));

    // Rejection must not poison the replay window.
    decoder.apply_packet(valid).unwrap();

    assert_eq!(decoder.sequence(), Some(2));
    assert_eq!(decoder.state(), Some(&next));
}

#[test]
fn v5_agent_recovery_preserves_integrity_and_sequence() {
    let mut encoder = Encoder::default().with_wire_version(5).unwrap();

    let state = AgentState::demo();

    encoder.encode(&state).unwrap();

    let before = encoder.sequence();
    let recovery = encoder.recovery_snapshot(&state).unwrap();

    assert_eq!(encoder.sequence(), before);
    assert_eq!(recovery.sequence, before);
    assert_eq!(recovery.wire_version(), 5);
    assert_eq!(recovery.target_hash, Some(recovery.base_hash));

    let wire = recovery.encode().unwrap();

    let mut decoder = delta_stream::Decoder::default();
    decoder
        .apply_packet(Packet::decode(&wire).unwrap())
        .unwrap();

    assert_eq!(decoder.state(), Some(&state));
    assert_eq!(decoder.sequence(), Some(before));
}
#[test]
fn v5_byte_encoders_preserve_target_integrity() {
    use delta_stream::{packet::PacketKind, ByteStateEncoder, FastByteStateEncoder};

    let schema = "protocol/v5/bytes";

    let initial: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();

    let mut next = initial.clone();
    next[1024] ^= 1;

    let mut standard = ByteStateEncoder::new(schema).with_wire_version(5).unwrap();

    let mut fast = FastByteStateEncoder::new(schema)
        .with_wire_version(5)
        .unwrap();

    let streams = [
        (
            standard.encode(&initial).unwrap(),
            standard.encode(&next).unwrap(),
            standard.recovery_snapshot(&next).unwrap(),
        ),
        (
            fast.encode(&initial).unwrap(),
            fast.encode(&next).unwrap(),
            fast.recovery_snapshot(&next).unwrap(),
        ),
    ];

    for (snapshot, valid, recovery) in streams {
        let mut decoder = ByteStateDecoder::new(schema);

        assert_eq!(snapshot.wire_version(), 5);
        assert_eq!(snapshot.target_hash, Some(fnv1a64(&initial)));

        decoder.apply(snapshot).unwrap();

        assert_eq!(valid.kind, PacketKind::Delta);
        assert_eq!(valid.wire_version(), 5);
        assert_eq!(valid.target_hash, Some(fnv1a64(&next)));

        let invalid = valid.clone().with_target_hash(fnv1a64(&next) ^ 1);

        let wire = invalid.encode().unwrap();

        assert!(matches!(
            decoder.apply(Packet::decode(&wire).unwrap()),
            Err(DeltaError::TargetHashMismatch { .. })
        ));

        assert_eq!(decoder.sequence(), Some(1));
        assert_eq!(decoder.state(), Some(initial.as_slice()));

        decoder.apply(valid).unwrap();

        assert_eq!(decoder.sequence(), Some(2));
        assert_eq!(decoder.state(), Some(next.as_slice()));

        assert_eq!(recovery.kind, PacketKind::Snapshot);
        assert_eq!(recovery.sequence, 2);
        assert_eq!(recovery.wire_version(), 5);
        assert_eq!(recovery.target_hash, Some(fnv1a64(&next)));

        let mut recovered = ByteStateDecoder::new(schema);
        recovered.apply(recovery).unwrap();

        assert_eq!(recovered.state(), Some(next.as_slice()));
    }

    assert_eq!(standard.sequence(), 2);
    assert_eq!(fast.sequence(), 2);
}

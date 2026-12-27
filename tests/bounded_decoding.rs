use delta_stream::{
    binary::{decode_agent_delta, AgentDelta, FIELD_TOKENS},
    smart_delta,
    sync::fnv1a64,
    AgentState, ByteStateDecoder, DecodeConfig, DeltaError, Packet, PartialRepair, SmartDeltaKind,
};

#[test]
fn chunk_output_limit_is_checked_before_reconstruction() {
    let payload = [5, 9, 1, 0];
    assert!(matches!(
        smart_delta::apply_with_limit(&[], &payload, 8),
        Err(DeltaError::ResourceLimit(_))
    ));
}

#[test]
fn chunk_default_limit_rejects_oversized_output() {
    // 64 MiB + 1 encoded as an unsigned varint.
    let payload = [5, 0x81, 0x80, 0x80, 0x20, 1, 0];
    assert!(matches!(
        smart_delta::apply(&[], &payload),
        Err(DeltaError::ResourceLimit(_))
    ));
}

#[test]
fn smart_delta_rejects_overflow_in_final_varint_byte() {
    let mut payload = vec![1];
    payload.extend_from_slice(&[0x80; 9]);
    payload.extend_from_slice(&[2, 0]);
    assert!(matches!(
        smart_delta::apply(&[], &payload),
        Err(DeltaError::InvalidPacket(_))
    ));
}

#[test]
fn smart_delta_rejects_integer_that_cannot_fit_wasm32() {
    // Sparse target length = 2^32 + 1; zero changes.
    let payload = [1, 0x81, 0x80, 0x80, 0x80, 0x10, 0];
    assert!(smart_delta::apply(&[7], &payload).is_err());
}

#[test]
fn valid_chunk_resize_still_roundtrips() {
    let base = b"hello world";
    let target = b"hello";
    let candidate =
        smart_delta::encode_candidate(SmartDeltaKind::Chunks, base, target, Default::default())
            .unwrap();
    assert_eq!(
        smart_delta::apply_with_limit(base, &candidate.payload, 32)
            .unwrap()
            .as_slice(),
        target
    );
}

#[test]
fn byte_decoder_rejects_oversized_reconstruction_without_mutation() {
    let schema = "bounded/bytes";
    let base = [1, 2, 3, 4];
    let schema_hash = fnv1a64(schema.as_bytes());
    let mut decoder = ByteStateDecoder::with_decode_config(
        schema,
        DecodeConfig {
            max_packet_bytes: 1024,
            max_decompressed_bytes: 8,
        },
    );
    decoder
        .apply(Packet::snapshot(
            1,
            fnv1a64(&base),
            schema_hash,
            base.to_vec(),
        ))
        .unwrap();

    let oversized = Packet::delta(2, 1, fnv1a64(&base), schema_hash, vec![5, 9, 1, 0]);
    assert!(matches!(
        decoder.apply(oversized),
        Err(DeltaError::ResourceLimit(_))
    ));
    assert_eq!(decoder.sequence(), Some(1));
    assert_eq!(decoder.state(), Some(base.as_slice()));

    let new = [1, 2, 3, 5];
    let candidate =
        smart_delta::encode_candidate(SmartDeltaKind::Sparse, &base, &new, Default::default())
            .unwrap();
    decoder
        .apply(Packet::delta(
            2,
            1,
            fnv1a64(&base),
            schema_hash,
            candidate.payload,
        ))
        .unwrap();
    assert_eq!(decoder.state(), Some(new.as_slice()));
    assert_eq!(decoder.sequence(), Some(2));
}

#[test]
fn byte_decoder_enforces_wire_limit_for_direct_packet_application() {
    let mut decoder = ByteStateDecoder::with_decode_config(
        "bounded/wire",
        DecodeConfig {
            max_packet_bytes: 46,
            max_decompressed_bytes: 8,
        },
    );
    let packet = Packet::snapshot(1, fnv1a64(&[1]), fnv1a64(b"bounded/wire"), vec![1]);
    assert!(matches!(
        decoder.apply(packet),
        Err(DeltaError::PacketTooLarge { .. })
    ));
    assert_eq!(decoder.sequence(), None);
}

#[test]
fn partial_repair_rejects_oversized_output_and_zero_chunk_size() {
    let mut repair = PartialRepair::build(&[], &[0; 9], 1);
    assert!(matches!(
        repair.apply_with_limit(&[], 8),
        Err(DeltaError::ResourceLimit(_))
    ));
    repair.chunk_size = 0;
    assert!(matches!(
        repair.apply(&[]),
        Err(DeltaError::InvalidPacket(_))
    ));
}

#[test]
fn agent_delta_rejects_overflow_in_final_u128_varint_byte() {
    let mut payload = FIELD_TOKENS.to_le_bytes().to_vec();
    payload.extend_from_slice(&[0x80; 18]);
    payload.push(4);
    assert!(matches!(
        decode_agent_delta(&payload),
        Err(DeltaError::InvalidPacket(_))
    ));
}

#[test]
fn agent_delta_rejects_signed_arithmetic_overflow() {
    let mut base = AgentState::demo();
    base.tokens = 1;
    let delta = AgentDelta {
        mask: FIELD_TOKENS,
        tokens_delta: Some(i128::MAX),
        ..Default::default()
    };
    assert!(matches!(
        delta.apply(&base),
        Err(DeltaError::InvalidPacket(_))
    ));
}

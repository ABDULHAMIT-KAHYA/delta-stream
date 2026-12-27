use delta_stream::crdt::{
    decode_crdt_envelope, encode_crdt_envelope, CrdtDecodeConfig, CrdtReplica, OrMap, PNCounter,
    ReplicaId,
};

type Cart = OrMap<String, PNCounter>;

fn id(value: &str) -> ReplicaId {
    ReplicaId::new(value).unwrap()
}

fn main() -> Result<(), delta_stream::crdt::CrdtError> {
    let mut a = CrdtReplica::new(id("replica-a"), Cart::new());
    let mut b = CrdtReplica::new(id("replica-b"), Cart::new());
    let mut c = CrdtReplica::new(id("replica-c"), Cart::new());

    a.state_mut()
        .insert(&id("replica-a"), "apples".to_string(), PNCounter::new())?;
    a.state_mut()
        .get_mut(&"apples".to_string())
        .unwrap()
        .increment(&id("replica-a"), 2)?;

    b.state_mut()
        .insert(&id("replica-b"), "bananas".to_string(), PNCounter::new())?;
    b.state_mut()
        .get_mut(&"bananas".to_string())
        .unwrap()
        .increment(&id("replica-b"), 4)?;

    c.state_mut()
        .insert(&id("replica-c"), "cherries".to_string(), PNCounter::new())?;
    c.state_mut()
        .get_mut(&"cherries".to_string())
        .unwrap()
        .decrement(&id("replica-c"), 1)?;

    let a1 = encode_crdt_envelope(&a.make_envelope()?)?;
    let b1 = encode_crdt_envelope(&b.make_envelope()?)?;

    for bytes in [&b1, &a1, &b1] {
        let envelope = decode_crdt_envelope(bytes, CrdtDecodeConfig::default())?;
        a.merge_envelope(&envelope)?;
        b.merge_envelope(&envelope)?;
    }

    let c_partitioned = encode_crdt_envelope(&c.make_envelope()?)?;
    a.state_mut()
        .get_mut(&"apples".to_string())
        .unwrap()
        .increment(&id("replica-a"), 3)?;
    b.state_mut()
        .get_mut(&"bananas".to_string())
        .unwrap()
        .decrement(&id("replica-b"), 1)?;

    let delayed = [
        encode_crdt_envelope(&a.make_envelope()?)?,
        c_partitioned.clone(),
        encode_crdt_envelope(&b.make_envelope()?)?,
        c_partitioned,
    ];

    for bytes in &delayed {
        let envelope = decode_crdt_envelope(bytes, CrdtDecodeConfig::default())?;
        a.merge_envelope(&envelope)?;
    }
    for bytes in delayed.iter().rev() {
        let envelope = decode_crdt_envelope(bytes, CrdtDecodeConfig::default())?;
        b.merge_envelope(&envelope)?;
    }
    for bytes in [&delayed[0], &delayed[2], &delayed[1], &delayed[2]] {
        let envelope = decode_crdt_envelope(bytes, CrdtDecodeConfig::default())?;
        c.merge_envelope(&envelope)?;
    }

    assert_eq!(a.state(), b.state());
    assert_eq!(b.state(), c.state());

    println!(
        "final apples={}, bananas={}, cherries={}",
        a.state().get(&"apples".to_string()).unwrap().value()?,
        a.state().get(&"bananas".to_string()).unwrap().value()?,
        a.state().get(&"cherries".to_string()).unwrap().value()?
    );
    println!("PASS");
    Ok(())
}

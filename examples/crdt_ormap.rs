use delta_stream::crdt::{Crdt, OrMap, PNCounter, ReplicaId};

fn main() -> Result<(), delta_stream::crdt::CrdtError> {
    let replica_a = ReplicaId::new("replica-a")?;
    let replica_b = ReplicaId::new("replica-b")?;

    let mut a: OrMap<String, PNCounter> = OrMap::new();
    let mut b: OrMap<String, PNCounter> = OrMap::new();

    a.insert(&replica_a, "views".to_string(), PNCounter::new())?;
    b.insert(&replica_b, "likes".to_string(), PNCounter::new())?;
    a.get_mut(&"views".to_string())
        .unwrap()
        .increment(&replica_a, 10)?;
    b.get_mut(&"likes".to_string())
        .unwrap()
        .increment(&replica_b, 3)?;

    a.insert(&replica_a, "score".to_string(), PNCounter::new())?;
    b.insert(&replica_b, "score".to_string(), PNCounter::new())?;
    a.get_mut(&"score".to_string())
        .unwrap()
        .increment(&replica_a, 5)?;
    b.get_mut(&"score".to_string())
        .unwrap()
        .decrement(&replica_b, 2)?;

    a.merge(&b);
    b.merge(&a);

    assert_eq!(a, b);
    assert_eq!(a.get(&"score".to_string()).unwrap().value()?, 3);

    println!(
        "OR-Map converged: views={}, likes={}, score={}",
        a.get(&"views".to_string()).unwrap().value()?,
        a.get(&"likes".to_string()).unwrap().value()?,
        a.get(&"score".to_string()).unwrap().value()?
    );
    Ok(())
}

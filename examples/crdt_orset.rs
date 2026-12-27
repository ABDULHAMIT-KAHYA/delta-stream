use delta_stream::crdt::{Crdt, OrSet, ReplicaId};

fn main() -> Result<(), delta_stream::crdt::CrdtError> {
    let replica_a = ReplicaId::new("replica-a")?;
    let replica_b = ReplicaId::new("replica-b")?;

    let mut a = OrSet::new();
    let mut b = OrSet::new();

    a.add(&replica_a, "rust".to_string())?;
    b.add(&replica_b, "pubnub".to_string())?;

    a.merge(&b);
    b.merge(&a);

    a.remove(&"rust".to_string());
    b.add(&replica_b, "rust".to_string())?;

    a.merge(&b);
    b.merge(&a);

    assert_eq!(a, b);
    assert!(a.contains(&"rust".to_string()));
    assert!(a.contains(&"pubnub".to_string()));

    println!("OR-Set converged on {:?}", a.values().collect::<Vec<_>>());
    Ok(())
}

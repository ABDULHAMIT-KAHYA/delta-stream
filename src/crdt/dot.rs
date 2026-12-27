use serde::{Deserialize, Serialize};

use super::ReplicaId;

/// Unique observed-remove tag for a CRDT update.
///
/// A dot identifies one mutation from one replica. OR-Set and OR-Map use dots
/// to distinguish concurrent adds from removals observed locally.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct Dot {
    pub replica_id: ReplicaId,
    pub counter: u64,
}

impl Dot {
    /// Creates a dot from a replica identifier and its monotonically increasing counter.
    pub fn new(replica_id: ReplicaId, counter: u64) -> Self {
        Self {
            replica_id,
            counter,
        }
    }
}

use serde::{de::DeserializeOwned, Serialize};

use super::{Crdt, CrdtEnvelope, CrdtError, CrdtPayload, ReplicaId};

/// Local state holder that creates and consumes CRDT envelopes.
///
/// This type contains no networking logic. The common flow is: mutate `state_mut`,
/// call `make_envelope`, encode the envelope, deliver bytes with any transport,
/// decode on another replica, then call `merge_envelope`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CrdtReplica<T> {
    replica_id: ReplicaId,
    state: T,
    next_message_id: u64,
}

impl<T> CrdtReplica<T>
where
    T: Crdt + Clone,
{
    /// Creates a replica with caller-supplied initial state.
    pub fn new(replica_id: ReplicaId, initial_state: T) -> Self {
        Self {
            replica_id,
            state: initial_state,
            next_message_id: 0,
        }
    }

    /// Returns this replica's identity.
    pub fn replica_id(&self) -> &ReplicaId {
        &self.replica_id
    }

    /// Returns the local CRDT state.
    pub fn state(&self) -> &T {
        &self.state
    }

    /// Returns mutable access to the local CRDT state.
    pub fn state_mut(&mut self) -> &mut T {
        &mut self.state
    }

    /// Creates a complete-state envelope and advances the message id.
    pub fn make_envelope(&mut self) -> Result<CrdtEnvelope<T>, CrdtError> {
        let message_id = self.next_message_id;
        self.next_message_id = self
            .next_message_id
            .checked_add(1)
            .ok_or(CrdtError::CounterOverflow)?;
        Ok(CrdtEnvelope {
            source: self.replica_id.clone(),
            message_id,
            payload: CrdtPayload::FullState(self.state.clone()),
        })
    }

    /// Merges remote complete state into this replica.
    pub fn merge_state(&mut self, remote: &T) -> bool {
        self.state.merge(remote)
    }

    /// Merges a decoded CRDT envelope.
    pub fn merge_envelope(&mut self, envelope: &CrdtEnvelope<T>) -> Result<bool, CrdtError> {
        match &envelope.payload {
            CrdtPayload::FullState(state) => Ok(self.merge_state(state)),
        }
    }
}

impl<T> CrdtReplica<T>
where
    T: Crdt + Clone + Serialize + DeserializeOwned,
{
    /// Convenience helper for decoding and merging an encoded envelope.
    pub fn merge_encoded_envelope(
        &mut self,
        bytes: &[u8],
        config: super::CrdtDecodeConfig,
    ) -> Result<bool, CrdtError> {
        let envelope = super::decode_crdt_envelope(bytes, config)?;
        self.merge_envelope(&envelope)
    }
}

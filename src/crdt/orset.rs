use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::{Crdt, CrdtError, Dot, ReplicaId};

/// Observed-remove set CRDT.
///
/// Every successful add creates a unique [`Dot`]. A remove records only the dots
/// observed locally for that value, so concurrent unobserved additions survive.
/// Tombstones are retained to keep duplicate and reordered state merges safe.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "T: Ord + Serialize",
    deserialize = "T: Ord + Deserialize<'de>"
))]
pub struct OrSet<T> {
    entries: BTreeMap<T, BTreeSet<Dot>>,
    tombstones: BTreeSet<Dot>,
    counters: BTreeMap<ReplicaId, u64>,
}

impl<T> Default for OrSet<T>
where
    T: Clone + Ord,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<T> OrSet<T>
where
    T: Clone + Ord,
{
    /// Creates an empty OR-Set.
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            tombstones: BTreeSet::new(),
            counters: BTreeMap::new(),
        }
    }

    /// Adds a value with a fresh per-replica dot.
    pub fn add(&mut self, replica: &ReplicaId, value: T) -> Result<bool, CrdtError> {
        let dot = self.next_dot(replica)?;
        self.entries.entry(value).or_default().insert(dot);
        Ok(true)
    }

    /// Removes the value additions observed by this replica.
    pub fn remove(&mut self, value: &T) -> bool {
        let Some(dots) = self.entries.remove(value) else {
            return false;
        };
        let mut changed = false;
        for dot in dots {
            changed |= self.tombstones.insert(dot);
        }
        changed
    }

    /// Returns whether the value currently has at least one live add dot.
    pub fn contains(&self, value: &T) -> bool {
        self.entries.contains_key(value)
    }

    /// Returns the number of currently present values.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether the set contains no live values.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Iterates over live values in deterministic order.
    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.entries.keys()
    }

    fn next_dot(&mut self, replica: &ReplicaId) -> Result<Dot, CrdtError> {
        let counter = self.counters.entry(replica.clone()).or_insert(0);
        *counter = counter.checked_add(1).ok_or(CrdtError::CounterOverflow)?;
        Ok(Dot::new(replica.clone(), *counter))
    }

    fn prune_tombstoned_entries(&mut self) -> bool {
        let mut changed = false;
        self.entries.retain(|_, dots| {
            let before = dots.len();
            dots.retain(|dot| !self.tombstones.contains(dot));
            changed |= dots.len() != before;
            !dots.is_empty()
        });
        changed
    }
}

impl<T> Crdt for OrSet<T>
where
    T: Clone + Ord,
{
    fn merge(&mut self, other: &Self) -> bool {
        let mut changed = false;

        for dot in &other.tombstones {
            changed |= self.tombstones.insert(dot.clone());
        }

        for (replica, remote_counter) in &other.counters {
            let local_counter = self.counters.entry(replica.clone()).or_insert(0);
            if *remote_counter > *local_counter {
                *local_counter = *remote_counter;
                changed = true;
            }
        }

        for (value, remote_dots) in &other.entries {
            let local_dots = self.entries.entry(value.clone()).or_default();
            for dot in remote_dots {
                if !self.tombstones.contains(dot) {
                    changed |= local_dots.insert(dot.clone());
                }
            }
        }

        changed | self.prune_tombstoned_entries()
    }
}

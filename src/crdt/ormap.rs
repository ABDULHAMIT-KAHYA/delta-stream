use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::{Crdt, CrdtError, Dot, ReplicaId};

/// Observed-remove map whose values are nested CRDTs.
///
/// Key presence uses the same dot-and-tombstone semantics as [`crate::crdt::OrSet`].
/// Concurrent inserts of the same key keep the key present and merge the nested value.
/// Removing a key tombstones the presence dots observed locally; concurrent inserts with
/// unobserved dots survive. Updates to an already-observed key do not create new
/// presence dots, so a concurrent remove of that observed presence removes the key.
///
/// Tombstones are retained for duplicate and reordered state delivery, so state grows
/// with the number of removed presence dots until an application-level compaction scheme
/// is introduced.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(bound(
    serialize = "K: Ord + Serialize, V: Serialize",
    deserialize = "K: Ord + Deserialize<'de>, V: Deserialize<'de>"
))]
pub struct OrMap<K, V> {
    entries: BTreeMap<K, MapEntry<V>>,
    tombstones: BTreeSet<Dot>,
    counters: BTreeMap<ReplicaId, u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct MapEntry<V> {
    dots: BTreeSet<Dot>,
    value: V,
}

impl<K, V> Default for OrMap<K, V>
where
    K: Clone + Ord,
    V: Crdt + Clone,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> OrMap<K, V>
where
    K: Clone + Ord,
    V: Crdt + Clone,
{
    /// Creates an empty OR-Map.
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            tombstones: BTreeSet::new(),
            counters: BTreeMap::new(),
        }
    }

    /// Inserts a key with a fresh presence dot and merges the nested value if present.
    pub fn insert(&mut self, replica: &ReplicaId, key: K, value: V) -> Result<bool, CrdtError> {
        if let Some(entry) = self.entries.get_mut(&key) {
            return Ok(entry.value.merge(&value));
        }

        let dot = self.next_dot(replica)?;
        self.entries.insert(
            key,
            MapEntry {
                dots: BTreeSet::from([dot]),
                value,
            },
        );

        Ok(true)
    }

    /// Removes the key presence dots observed locally.
    pub fn remove(&mut self, key: &K) -> bool {
        let Some(entry) = self.entries.remove(key) else {
            return false;
        };
        let mut changed = false;
        for dot in entry.dots {
            changed |= self.tombstones.insert(dot);
        }
        changed
    }

    /// Returns the nested CRDT for a present key.
    pub fn get(&self, key: &K) -> Option<&V> {
        self.entries.get(key).map(|entry| &entry.value)
    }

    /// Returns a mutable nested CRDT for a present key.
    pub fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.entries.get_mut(key).map(|entry| &mut entry.value)
    }

    /// Returns whether the key currently has at least one live presence dot.
    pub fn contains_key(&self, key: &K) -> bool {
        self.entries.contains_key(key)
    }

    /// Returns the number of currently present keys.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether the map contains no live keys.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn next_dot(&mut self, replica: &ReplicaId) -> Result<Dot, CrdtError> {
        let counter = self.counters.entry(replica.clone()).or_insert(0);
        *counter = counter.checked_add(1).ok_or(CrdtError::CounterOverflow)?;
        Ok(Dot::new(replica.clone(), *counter))
    }

    fn prune_tombstoned_entries(&mut self) -> bool {
        let mut changed = false;
        self.entries.retain(|_, entry| {
            let before = entry.dots.len();
            entry.dots.retain(|dot| !self.tombstones.contains(dot));
            changed |= entry.dots.len() != before;
            !entry.dots.is_empty()
        });
        changed
    }
}

impl<K, V> Crdt for OrMap<K, V>
where
    K: Clone + Ord,
    V: Crdt + Clone,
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

        for (key, remote_entry) in &other.entries {
            let live_remote_dots: BTreeSet<_> = remote_entry
                .dots
                .iter()
                .filter(|dot| !self.tombstones.contains(*dot))
                .cloned()
                .collect();
            if live_remote_dots.is_empty() {
                continue;
            }

            match self.entries.get_mut(key) {
                Some(local_entry) => {
                    for dot in live_remote_dots {
                        changed |= local_entry.dots.insert(dot);
                    }
                    changed |= local_entry.value.merge(&remote_entry.value);
                }
                None => {
                    self.entries.insert(
                        key.clone(),
                        MapEntry {
                            dots: live_remote_dots,
                            value: remote_entry.value.clone(),
                        },
                    );
                    changed = true;
                }
            }
        }

        changed | self.prune_tombstoned_entries()
    }
}

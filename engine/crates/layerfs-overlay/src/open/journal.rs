//! Undo only touched open-state entries; never copy the resident map.
use crate::{OverlayError, OverlayResult};
use std::collections::BTreeMap;
use std::ops::RangeBounds;

pub(crate) struct JournalMap<K, V> {
    pub rows: BTreeMap<K, V>,
    undo: Vec<(K, Option<V>)>,
}
impl<K, V> Default for JournalMap<K, V> {
    fn default() -> Self {
        Self {
            rows: BTreeMap::new(),
            undo: Vec::new(),
        }
    }
}
impl<K: Ord + Clone, V> JournalMap<K, V> {
    pub fn put(&mut self, key: K, value: V) {
        let before = self.rows.insert(key.clone(), value);
        self.undo.push((key, before));
    }
    pub fn remove(&mut self, key: K) {
        if let Some(before) = self.rows.remove(&key) {
            self.undo.push((key, Some(before)));
        }
    }
    pub fn commit(&mut self) {
        self.undo.clear();
    }
    pub fn rollback(&mut self) {
        for (key, before) in self.undo.drain(..).rev() {
            match before {
                Some(value) => {
                    self.rows.insert(key, value);
                }
                None => {
                    self.rows.remove(&key);
                }
            }
        }
    }
}
/// Values held by a minted owner, each found again by the exact caller
/// request that created it; both indexes journal together.
pub(crate) struct OwnerTable<R, V> {
    owners: JournalMap<u64, (V, R)>,
    requests: JournalMap<R, u64>,
}
impl<R, V> Default for OwnerTable<R, V> {
    fn default() -> Self {
        Self {
            owners: JournalMap::default(),
            requests: JournalMap::default(),
        }
    }
}
impl<R: Ord + Copy, V: Copy> OwnerTable<R, V> {
    pub fn insert(
        &mut self,
        owner: u64,
        request: R,
        value: V,
        duplicate: &'static str,
    ) -> OverlayResult<()> {
        if self.requests.rows.contains_key(&request) {
            return Err(OverlayError::Invalid(duplicate));
        }
        self.owners.put(owner, (value, request));
        self.requests.put(request, owner);
        Ok(())
    }
    pub fn get(&self, owner: u64) -> Option<(V, R)> {
        self.owners.rows.get(&owner).copied()
    }
    pub fn retained(&self, request: R) -> Option<V> {
        let owner = self.requests.rows.get(&request)?;
        self.owners.rows.get(owner).map(|(value, _)| *value)
    }
    pub fn any_request(&self, range: impl RangeBounds<R>) -> bool {
        self.requests.rows.range(range).next().is_some()
    }
    pub fn update(&mut self, owner: u64, value: V) -> OverlayResult<()> {
        let (_, request) = self.get(owner).ok_or(OverlayError::Stale)?;
        self.owners.put(owner, (value, request));
        Ok(())
    }
    /// Removes the owner's value if `exact` accepts it and returns its request.
    pub fn remove(&mut self, owner: u64, exact: impl FnOnce(&V) -> bool) -> OverlayResult<R> {
        let (held, request) = self.get(owner).ok_or(OverlayError::Stale)?;
        if !exact(&held) {
            return Err(OverlayError::Stale);
        }
        self.owners.remove(owner);
        self.requests.remove(request);
        Ok(request)
    }
    pub fn len(&self) -> usize {
        self.owners.rows.len()
    }
    /// Every held value with its request, in owner order.
    pub fn values(&self) -> impl Iterator<Item = &(V, R)> {
        self.owners.rows.values()
    }
    pub fn commit(&mut self) {
        self.owners.commit();
        self.requests.commit();
    }
    pub fn rollback(&mut self) {
        self.owners.rollback();
        self.requests.rollback();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_map_put_remove_commit_and_rollback_lifo() {
        let mut map = JournalMap::<u64, &'static str>::default();
        map.put(1, "a");
        map.put(2, "b");
        map.commit();
        assert_eq!(map.rows.get(&1), Some(&"a"));
        assert_eq!(map.rows.get(&2), Some(&"b"));

        // Overwrite existing, insert new, overwrite new, remove existing, remove absent.
        map.put(1, "a2");
        map.put(1, "a3");
        map.put(3, "c");
        map.remove(2);
        map.remove(99);
        assert_eq!(map.rows.get(&1), Some(&"a3"));
        assert_eq!(map.rows.get(&2), None);
        assert_eq!(map.rows.get(&3), Some(&"c"));

        // Rollback restores committed snapshot in exact reverse order.
        map.rollback();
        assert_eq!(map.rows.get(&1), Some(&"a"));
        assert_eq!(map.rows.get(&2), Some(&"b"));
        assert_eq!(map.rows.get(&3), None);

        // Subsequent rollback after commit is a no-op.
        map.put(4, "d");
        map.commit();
        map.rollback();
        assert_eq!(map.rows.get(&4), Some(&"d"));
    }

    #[test]
    fn owner_table_insert_update_remove_and_rollback() {
        let mut table = OwnerTable::<u64, u32>::default();
        table.insert(10, 100, 1, "dup").unwrap();
        table.insert(20, 200, 2, "dup").unwrap();
        table.commit();

        // Duplicate request is refused without mutating state.
        assert!(matches!(
            table.insert(30, 100, 3, "dup"),
            Err(OverlayError::Invalid("dup"))
        ));
        assert_eq!(table.len(), 2);
        assert_eq!(table.get(10), Some((1, 100)));
        assert_eq!(table.retained(200), Some(2));
        assert!(table.any_request(150..=250));
        assert!(!table.any_request(300..=400));

        // Update and remove with exact predicate.
        table.update(10, 11).unwrap();
        assert_eq!(table.retained(100), Some(11));
        assert!(matches!(table.update(999, 0), Err(OverlayError::Stale)));
        assert!(matches!(
            table.remove(20, |v| *v == 999),
            Err(OverlayError::Stale)
        ));
        assert_eq!(table.remove(20, |v| *v == 2).unwrap(), 200);
        assert_eq!(table.len(), 1);
        assert_eq!(table.retained(200), None);
        assert_eq!(table.values().copied().collect::<Vec<_>>(), vec![(11, 100)]);

        // Rollback reverts both owner and request indexes together.
        table.rollback();
        assert_eq!(table.len(), 2);
        assert_eq!(table.get(10), Some((1, 100)));
        assert_eq!(table.get(20), Some((2, 200)));
        assert_eq!(table.retained(100), Some(1));
        assert_eq!(table.retained(200), Some(2));
    }
}

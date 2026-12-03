use std::collections::BTreeMap;
use std::ops::Bound;

use crate::batch::{Op, WriteBatch};

const ENTRY_OVERHEAD: usize = 32;

#[derive(Default)]
pub struct MemTable {
    map: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    size: usize,
}

impl MemTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply(&mut self, batch: &WriteBatch) {
        for op in batch.ops() {
            match op {
                Op::Put { key, value } => self.insert(key.clone(), Some(value.clone())),
                Op::Delete { key } => self.insert(key.clone(), None),
            }
        }
    }

    fn insert(&mut self, key: Vec<u8>, value: Option<Vec<u8>>) {
        let key_len = key.len();
        let new_cost = key_len + value.as_ref().map_or(0, Vec::len) + ENTRY_OVERHEAD;
        match self.map.insert(key, value) {
            Some(old) => {
                let old_cost = key_len + old.map_or(0, |v| v.len()) + ENTRY_OVERHEAD;
                self.size = self.size + new_cost - old_cost;
            }
            None => self.size += new_cost,
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        self.map.get(key)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &Option<Vec<u8>>)> {
        self.map.iter()
    }

    pub fn range_from<'a>(
        &'a self,
        start: &[u8],
    ) -> impl Iterator<Item = (&'a Vec<u8>, &'a Option<Vec<u8>>)> + 'a {
        self.map
            .range::<[u8], _>((Bound::Included(start), Bound::Unbounded))
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn size(&self) -> usize {
        self.size
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_latest_value_and_size() {
        let mut memtable = MemTable::new();
        let mut batch = WriteBatch::new();
        batch.put("a", "1").put("a", "22").delete("b");
        memtable.apply(&batch);
        assert_eq!(memtable.get(b"a"), Some(&Some(b"22".to_vec())));
        assert_eq!(memtable.get(b"b"), Some(&None));
        assert_eq!(memtable.get(b"c"), None);
        assert_eq!(memtable.len(), 2);
        assert_eq!(memtable.size(), (1 + 2 + ENTRY_OVERHEAD) + (1 + ENTRY_OVERHEAD));
    }
}

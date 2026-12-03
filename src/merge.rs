use std::cmp::Reverse;
use std::collections::BinaryHeap;

use crate::error::{Error, Result};
use crate::sstable::Entry;

pub type Source<'a> = Box<dyn Iterator<Item = Result<Entry>> + 'a>;

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct HeapItem {
    key: Vec<u8>,
    source: usize,
    value: Option<Vec<u8>>,
}

pub struct MergeIter<'a> {
    sources: Vec<Source<'a>>,
    heap: BinaryHeap<Reverse<HeapItem>>,
    pending_error: Option<Error>,
    failed: bool,
}

impl<'a> MergeIter<'a> {
    pub fn new(sources: Vec<Source<'a>>) -> Self {
        let mut merge = Self {
            heap: BinaryHeap::with_capacity(sources.len()),
            sources,
            pending_error: None,
            failed: false,
        };
        for source in 0..merge.sources.len() {
            merge.advance(source);
        }
        merge
    }

    fn advance(&mut self, source: usize) {
        match self.sources[source].next() {
            Some(Ok((key, value))) => self.heap.push(Reverse(HeapItem { key, source, value })),
            Some(Err(error)) => {
                if self.pending_error.is_none() {
                    self.pending_error = Some(error);
                }
            }
            None => {}
        }
    }

    fn take_error(&mut self) -> Option<Error> {
        let error = self.pending_error.take()?;
        self.failed = true;
        Some(error)
    }
}

impl Iterator for MergeIter<'_> {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if let Some(error) = self.take_error() {
            return Some(Err(error));
        }
        let Reverse(top) = self.heap.pop()?;
        self.advance(top.source);
        while self
            .heap
            .peek()
            .is_some_and(|Reverse(item)| item.key == top.key)
        {
            if let Some(Reverse(older)) = self.heap.pop() {
                self.advance(older.source);
            }
        }
        if let Some(error) = self.take_error() {
            return Some(Err(error));
        }
        Some(Ok((top.key, top.value)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(key: &str, value: Option<&str>) -> Entry {
        (key.as_bytes().to_vec(), value.map(|v| v.as_bytes().to_vec()))
    }

    #[test]
    fn newest_source_wins_and_keys_are_sorted() {
        let newer: Vec<Result<Entry>> = vec![Ok(entry("b", Some("new"))), Ok(entry("d", None))];
        let older: Vec<Result<Entry>> = vec![
            Ok(entry("a", Some("1"))),
            Ok(entry("b", Some("old"))),
            Ok(entry("d", Some("4"))),
            Ok(entry("e", Some("5"))),
        ];
        let merged = MergeIter::new(vec![Box::new(newer.into_iter()), Box::new(older.into_iter())])
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            merged,
            vec![
                entry("a", Some("1")),
                entry("b", Some("new")),
                entry("d", None),
                entry("e", Some("5")),
            ]
        );
    }

    #[test]
    fn propagates_source_errors() {
        let failing: Vec<Result<Entry>> = vec![Err(Error::Corruption("boom".into()))];
        let mut merge = MergeIter::new(vec![Box::new(failing.into_iter())]);
        assert!(matches!(merge.next(), Some(Err(Error::Corruption(_)))));
        assert!(merge.next().is_none());
    }
}

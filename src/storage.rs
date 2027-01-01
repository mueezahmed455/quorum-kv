use std::collections::BTreeMap;
use std::path::Path;

use crate::bloom::BloomFilter;
use crate::wal::{Wal, WalError, WalRecord};

/// Immutable sorted SSTable with a Bloom filter guarding point lookups.
#[derive(Debug, Clone)]
pub struct SsTable {
    generation: u64,
    entries: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    bloom: BloomFilter,
}

impl SsTable {
    pub fn from_sorted(generation: u64, entries: Vec<(Vec<u8>, Option<Vec<u8>>)>) -> Self {
        let mut bloom = BloomFilter::new(entries.len(), 10);
        for (k, _) in &entries {
            bloom.insert(k);
        }
        Self {
            generation,
            entries,
            bloom,
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn may_contain(&self, key: &[u8]) -> bool {
        self.bloom.may_contain(key)
    }

    /// Returns `None` if absent (or filtered by Bloom), `Some(None)` for a tombstone,
    /// and `Some(Some(val))` for a live value.
    pub fn get(&self, key: &[u8]) -> Option<&Option<Vec<u8>>> {
        if !self.bloom.may_contain(key) {
            return None;
        }
        self.entries
            .binary_search_by(|(k, _)| k.as_slice().cmp(key))
            .ok()
            .map(|idx| &self.entries[idx].1)
    }

    pub fn range(&self, start: &[u8], end: &[u8]) -> &[(Vec<u8>, Option<Vec<u8>>)] {
        if start >= end {
            return &[];
        }
        let lo = self.entries.partition_point(|(k, _)| k.as_slice() < start);
        let hi = self.entries.partition_point(|(k, _)| k.as_slice() < end);
        &self.entries[lo..hi]
    }
}

/// LSM-style key-value store: BTreeMap memtable, tombstone deletes, immutable
/// in-memory SSTables with Bloom filters, optional file-backed WAL, and full compaction.
pub struct KvStore {
    memtable: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    sstables: Vec<SsTable>, // ordered oldest to newest
    next_gen: u64,
    wal: Option<Wal>,
}

impl Default for KvStore {
    fn default() -> Self {
        Self::new()
    }
}

impl KvStore {
    pub fn new() -> Self {
        Self {
            memtable: BTreeMap::new(),
            sstables: Vec::new(),
            next_gen: 1,
            wal: None,
        }
    }

    /// Opens a store backed by an on-disk WAL, replaying valid records into the memtable.
    pub fn open_wal(path: impl AsRef<Path>) -> Result<(Self, usize), WalError> {
        let (wal, replay) = Wal::open(path)?;
        let mut store = Self::new();
        for rec in replay.records {
            match rec {
                WalRecord::Put { key, value } => {
                    store.memtable.insert(key, Some(value));
                }
                WalRecord::Delete { key } => {
                    store.memtable.insert(key, None);
                }
            }
        }
        store.wal = Some(wal);
        Ok((store, replay.truncated_bytes))
    }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Result<(), WalError> {
        let key = key.into();
        let value = value.into();
        if let Some(wal) = &mut self.wal {
            wal.append(&WalRecord::Put {
                key: key.clone(),
                value: value.clone(),
            })?;
        }
        self.memtable.insert(key, Some(value));
        Ok(())
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> Result<(), WalError> {
        let key = key.into();
        if let Some(wal) = &mut self.wal {
            wal.append(&WalRecord::Delete { key: key.clone() })?;
        }
        self.memtable.insert(key, None);
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        if let Some(entry) = self.memtable.get(key) {
            return entry.as_deref();
        }
        for table in self.sstables.iter().rev() {
            if let Some(entry) = table.get(key) {
                return entry.as_deref();
            }
        }
        None
    }

    /// Half-open sorted range query `[start, end)`, merging newest-to-oldest visibility
    /// and omitting deleted keys.
    pub fn range(&self, start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        if start >= end {
            return Vec::new();
        }
        let mut merged: BTreeMap<&[u8], Option<&[u8]>> = BTreeMap::new();
        for table in &self.sstables {
            for (k, v) in table.range(start, end) {
                merged.insert(k.as_slice(), v.as_deref());
            }
        }
        for (k, v) in self.memtable.range(start.to_vec()..end.to_vec()) {
            merged.insert(k.as_slice(), v.as_deref());
        }
        merged
            .into_iter()
            .filter_map(|(k, v)| v.map(|val| (k.to_vec(), val.to_vec())))
            .collect()
    }

    pub fn flush(&mut self) -> Option<u64> {
        if self.memtable.is_empty() {
            return None;
        }
        let entries: Vec<(Vec<u8>, Option<Vec<u8>>)> =
            std::mem::take(&mut self.memtable).into_iter().collect();
        let generation = self.next_gen;
        self.next_gen += 1;
        self.sstables.push(SsTable::from_sorted(generation, entries));
        Some(generation)
    }

    /// Full compaction: merges all SSTables oldest-to-newest and drops obsolete tombstones.
    /// Returns the number of tombstones removed.
    pub fn compact(&mut self) -> usize {
        if self.sstables.is_empty() {
            return 0;
        }
        let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
        for table in self.sstables.drain(..) {
            for (k, v) in table.entries {
                merged.insert(k, v);
            }
        }
        let before = merged.len();
        let live: Vec<(Vec<u8>, Option<Vec<u8>>)> = merged
            .into_iter()
            .filter(|(_, v)| v.is_some())
            .collect();
        let dropped = before - live.len();
        if !live.is_empty() {
            let generation = self.next_gen;
            self.next_gen += 1;
            self.sstables.push(SsTable::from_sorted(generation, live));
        }
        dropped
    }

    pub fn sstable_count(&self) -> usize {
        self.sstables.len()
    }

    pub fn sstables(&self) -> &[SsTable] {
        &self.sstables
    }

    pub fn memtable_len(&self) -> usize {
        self.memtable.len()
    }
}

#[cfg(test)]
mod tests {
    use super::KvStore;

    #[test]
    fn sstable_flush_tombstone_shadowing_and_compaction() {
        let mut db = KvStore::new();
        db.put(b"a", b"1").unwrap();
        db.put(b"b", b"2").unwrap();
        db.put(b"c", b"3").unwrap();
        assert_eq!(db.flush(), Some(1));

        // Update "b" and delete "a" in a newer SSTable.
        db.put(b"b", b"20").unwrap();
        db.delete(b"a").unwrap();
        assert_eq!(db.flush(), Some(2));

        assert_eq!(db.sstable_count(), 2);
        assert_eq!(db.get(b"a"), None);
        assert_eq!(db.get(b"b"), Some(&b"20"[..]));
        assert_eq!(db.get(b"c"), Some(&b"3"[..]));
        assert_eq!(
            db.range(b"a", b"z"),
            vec![
                (b"b".to_vec(), b"20".to_vec()),
                (b"c".to_vec(), b"3".to_vec()),
            ]
        );

        let dropped = db.compact();
        assert_eq!(dropped, 1);
        assert_eq!(db.sstable_count(), 1);
        assert_eq!(db.sstables()[0].len(), 2);
        assert_eq!(db.get(b"a"), None);
        assert_eq!(db.get(b"b"), Some(&b"20"[..]));
        assert_eq!(db.get(b"c"), Some(&b"3"[..]));
    }

    #[test]
    fn memtable_overrides_sstables_including_tombstones() {
        let mut db = KvStore::new();
        db.put(b"k1", b"old").unwrap();
        db.put(b"k2", b"stay").unwrap();
        db.flush();

        db.delete(b"k1").unwrap();
        db.put(b"k3", b"fresh").unwrap();
        assert_eq!(db.get(b"k1"), None);
        assert_eq!(db.get(b"k2"), Some(&b"stay"[..]));
        assert_eq!(db.get(b"k3"), Some(&b"fresh"[..]));
        assert_eq!(
            db.range(b"k0", b"k9"),
            vec![
                (b"k2".to_vec(), b"stay".to_vec()),
                (b"k3".to_vec(), b"fresh".to_vec()),
            ]
        );
    }

    #[test]
    fn compact_does_not_drop_memtable_tombstone_shadowing_live_sstable() {
        let mut db = KvStore::new();
        db.put(b"x", b"v1").unwrap();
        db.flush();
        db.delete(b"x").unwrap();
        assert_eq!(db.compact(), 0);
        assert_eq!(db.get(b"x"), None);
        db.flush();
        assert_eq!(db.compact(), 1);
        assert_eq!(db.sstable_count(), 0);
        assert_eq!(db.get(b"x"), None);
    }
}

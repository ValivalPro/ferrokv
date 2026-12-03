use std::fs;
use std::mem;
use std::path::{Path, PathBuf};

use crate::batch::WriteBatch;
use crate::error::Result;
use crate::manifest::Manifest;
use crate::memtable::MemTable;
use crate::merge::{MergeIter, Source};
use crate::sstable::{table_path, Entry, SsTable, SsTableWriter};
use crate::wal::Wal;

const WAL_FILE: &str = "wal.log";

#[derive(Debug, Clone)]
pub struct Options {
    pub memtable_size: usize,
    pub compaction_threshold: usize,
    pub sync_writes: bool,
    pub bloom_bits_per_key: usize,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            memtable_size: 4 * 1024 * 1024,
            compaction_threshold: 4,
            sync_writes: false,
            bloom_bits_per_key: 10,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stats {
    pub memtable_entries: usize,
    pub memtable_bytes: usize,
    pub wal_bytes: u64,
    pub sstables: usize,
    pub sstable_entries: u64,
    pub sstable_bytes: u64,
    pub flushes: u64,
    pub compactions: u64,
}

pub struct Db {
    dir: PathBuf,
    options: Options,
    wal: Wal,
    memtable: MemTable,
    tables: Vec<SsTable>,
    next_id: u64,
    flushes: u64,
    compactions: u64,
}

impl Db {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(dir, Options::default())
    }

    pub fn open_with(dir: impl AsRef<Path>, options: Options) -> Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let manifest = Manifest::load(&dir)?;
        remove_orphans(&dir, &manifest.tables)?;
        let tables = manifest
            .tables
            .iter()
            .map(|&id| SsTable::open(&table_path(&dir, id), id))
            .collect::<Result<Vec<_>>>()?;
        let (wal, batches) = Wal::open(&dir.join(WAL_FILE), options.sync_writes)?;
        let mut memtable = MemTable::new();
        for batch in &batches {
            memtable.apply(batch);
        }
        let mut db = Self {
            dir,
            options,
            wal,
            memtable,
            tables,
            next_id: manifest.next_id,
            flushes: 0,
            compactions: 0,
        };
        if db.memtable.size() >= db.options.memtable_size {
            db.flush()?;
        }
        Ok(db)
    }

    pub fn path(&self) -> &Path {
        &self.dir
    }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.put(key, value);
        self.write(&batch)
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.delete(key);
        self.write(&batch)
    }

    pub fn write(&mut self, batch: &WriteBatch) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        self.wal.append(batch)?;
        self.memtable.apply(batch);
        if self.memtable.size() >= self.options.memtable_size {
            self.flush()?;
        }
        Ok(())
    }

    pub fn get(&self, key: impl AsRef<[u8]>) -> Result<Option<Vec<u8>>> {
        let key = key.as_ref();
        if let Some(value) = self.memtable.get(key) {
            return Ok(value.clone());
        }
        for table in &self.tables {
            if let Some(value) = table.get(key)? {
                return Ok(value);
            }
        }
        Ok(None)
    }

    pub fn scan(
        &self,
        start: impl AsRef<[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut results = Vec::new();
        if limit == 0 {
            return Ok(results);
        }
        let start = start.as_ref();
        let mut sources: Vec<Source<'_>> = Vec::with_capacity(self.tables.len() + 1);
        sources.push(Box::new(self.memtable.range_from(start).map(
            |(key, value)| -> Result<Entry> { Ok((key.clone(), value.clone())) },
        )));
        for table in &self.tables {
            sources.push(Box::new(table.iter_from(Some(start))?));
        }
        for item in MergeIter::new(sources) {
            let (key, value) = item?;
            if end.is_some_and(|end| key.as_slice() >= end) {
                break;
            }
            if let Some(value) = value {
                results.push((key, value));
                if results.len() >= limit {
                    break;
                }
            }
        }
        Ok(results)
    }

    pub fn flush(&mut self) -> Result<()> {
        if self.memtable.is_empty() {
            return Ok(());
        }
        let id = self.allocate_id();
        let mut writer = SsTableWriter::create(&self.dir, id, self.options.bloom_bits_per_key)?;
        for (key, value) in self.memtable.iter() {
            writer.add(key, value.as_deref())?;
        }
        let table = writer.finish()?;
        self.tables.insert(0, table);
        self.save_manifest()?;
        self.wal.reset()?;
        self.memtable = MemTable::new();
        self.flushes += 1;
        if self.tables.len() >= self.options.compaction_threshold.max(2) {
            self.compact()?;
        }
        Ok(())
    }

    pub fn compact(&mut self) -> Result<()> {
        if self.tables.is_empty() {
            return Ok(());
        }
        let id = self.allocate_id();
        let mut writer = SsTableWriter::create(&self.dir, id, self.options.bloom_bits_per_key)?;
        {
            let sources = self
                .tables
                .iter()
                .map(|table| table.iter_from(None).map(|iter| Box::new(iter) as Source<'_>))
                .collect::<Result<Vec<_>>>()?;
            for item in MergeIter::new(sources) {
                let (key, value) = item?;
                if let Some(value) = value {
                    writer.add(&key, Some(&value))?;
                }
            }
        }
        let new_tables = if writer.is_empty() {
            writer.abort()?;
            Vec::new()
        } else {
            vec![writer.finish()?]
        };
        let old_tables = mem::replace(&mut self.tables, new_tables);
        self.save_manifest()?;
        for table in old_tables {
            let path = table.path().to_path_buf();
            drop(table);
            let _ = fs::remove_file(path);
        }
        self.compactions += 1;
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        self.wal.sync()
    }

    pub fn stats(&self) -> Stats {
        Stats {
            memtable_entries: self.memtable.len(),
            memtable_bytes: self.memtable.size(),
            wal_bytes: self.wal.size(),
            sstables: self.tables.len(),
            sstable_entries: self.tables.iter().map(SsTable::count).sum(),
            sstable_bytes: self.tables.iter().map(SsTable::file_size).sum(),
            flushes: self.flushes,
            compactions: self.compactions,
        }
    }

    fn allocate_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn save_manifest(&self) -> Result<()> {
        Manifest {
            next_id: self.next_id,
            tables: self.tables.iter().map(SsTable::id).collect(),
        }
        .save(&self.dir)
    }
}

fn remove_orphans(dir: &Path, live: &[u64]) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let orphan = if name.ends_with(".tmp") {
            true
        } else if let Some(stem) = name.strip_suffix(".sst") {
            stem.parse::<u64>().is_ok_and(|id| !live.contains(&id))
        } else {
            false
        };
        if orphan {
            fs::remove_file(&path)?;
        }
    }
    Ok(())
}

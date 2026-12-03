use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use ferrokv::{Db, Options, WriteBatch};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ferrokv-{name}-{}-{n}-{nanos}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn small(memtable_size: usize, compaction_threshold: usize) -> Options {
    Options {
        memtable_size,
        compaction_threshold,
        ..Options::default()
    }
}

fn value_of(db: &Db, key: &str) -> Option<String> {
    db.get(key)
        .unwrap()
        .map(|value| String::from_utf8(value).unwrap())
}

#[test]
fn put_get_delete() {
    let dir = TempDir::new("basic");
    let mut db = Db::open(dir.path()).unwrap();
    db.put("a", "1").unwrap();
    assert_eq!(value_of(&db, "a").as_deref(), Some("1"));
    db.put("a", "2").unwrap();
    assert_eq!(value_of(&db, "a").as_deref(), Some("2"));
    db.delete("a").unwrap();
    assert_eq!(value_of(&db, "a"), None);
    assert_eq!(value_of(&db, "missing"), None);
}

#[test]
fn recovers_from_wal_after_restart() {
    let dir = TempDir::new("wal");
    {
        let mut db = Db::open(dir.path()).unwrap();
        for i in 0..100 {
            db.put(format!("key{i}"), format!("value{i}")).unwrap();
        }
        db.delete("key7").unwrap();
    }
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(db.stats().sstables, 0);
    for i in 0..100 {
        let expected = (i != 7).then(|| format!("value{i}"));
        assert_eq!(value_of(&db, &format!("key{i}")), expected);
    }
}

#[test]
fn ignores_a_torn_wal_tail() {
    let dir = TempDir::new("torn");
    {
        let mut db = Db::open(dir.path()).unwrap();
        db.put("a", "1").unwrap();
        db.put("b", "2").unwrap();
    }
    {
        let mut wal = OpenOptions::new()
            .append(true)
            .open(dir.path().join("wal.log"))
            .unwrap();
        wal.write_all(&[0x12, 0x34, 0x56, 0x78, 0xff, 0x00, 0x00, 0x00, 0x01])
            .unwrap();
    }
    {
        let mut db = Db::open(dir.path()).unwrap();
        assert_eq!(value_of(&db, "a").as_deref(), Some("1"));
        assert_eq!(value_of(&db, "b").as_deref(), Some("2"));
        db.put("c", "3").unwrap();
    }
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(value_of(&db, "a").as_deref(), Some("1"));
    assert_eq!(value_of(&db, "c").as_deref(), Some("3"));
}

#[test]
fn flushes_to_sstables_and_reads_back() {
    let dir = TempDir::new("flush");
    let options = small(4 * 1024, 100);
    {
        let mut db = Db::open_with(dir.path(), options.clone()).unwrap();
        for i in 0..2000 {
            db.put(format!("key{i:05}"), format!("value-{i}-{}", "x".repeat(40)))
                .unwrap();
        }
        let stats = db.stats();
        assert!(stats.flushes > 0);
        assert!(stats.sstables > 1);
        for i in (0..2000).step_by(7) {
            assert!(value_of(&db, &format!("key{i:05}")).is_some());
        }
    }
    let db = Db::open_with(dir.path(), options).unwrap();
    for i in 0..2000 {
        let expected = format!("value-{i}-{}", "x".repeat(40));
        assert_eq!(value_of(&db, &format!("key{i:05}")), Some(expected));
    }
}

#[test]
fn compaction_purges_deleted_and_overwritten_keys() {
    let dir = TempDir::new("compact");
    let options = small(1024, 1000);
    let expected = |i: usize| -> Option<String> {
        if i % 3 == 0 {
            None
        } else if i % 2 == 0 {
            Some(format!("v2-{i}"))
        } else {
            Some(format!("v1-{i}"))
        }
    };
    {
        let mut db = Db::open_with(dir.path(), options.clone()).unwrap();
        for i in 0..500 {
            db.put(format!("k{i:04}"), format!("v1-{i}")).unwrap();
        }
        db.flush().unwrap();
        for i in (0..500).step_by(2) {
            db.put(format!("k{i:04}"), format!("v2-{i}")).unwrap();
        }
        db.flush().unwrap();
        for i in (0..500).step_by(3) {
            db.delete(format!("k{i:04}")).unwrap();
        }
        db.flush().unwrap();
        assert!(db.stats().sstables > 1);

        db.compact().unwrap();
        let stats = db.stats();
        let live = (0..500).filter(|i| i % 3 != 0).count() as u64;
        assert_eq!(stats.sstables, 1);
        assert_eq!(stats.sstable_entries, live);
        for i in 0..500 {
            assert_eq!(value_of(&db, &format!("k{i:04}")), expected(i));
        }
    }
    let db = Db::open_with(dir.path(), options).unwrap();
    for i in 0..500 {
        assert_eq!(value_of(&db, &format!("k{i:04}")), expected(i));
    }
    let leftover_tables = fs::read_dir(dir.path())
        .unwrap()
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "sst")
        })
        .count();
    assert_eq!(leftover_tables, 1);
}

#[test]
fn compacting_only_tombstones_leaves_no_tables() {
    let dir = TempDir::new("empty-compact");
    let mut db = Db::open_with(dir.path(), small(1024 * 1024, 1000)).unwrap();
    db.put("a", "1").unwrap();
    db.flush().unwrap();
    db.delete("a").unwrap();
    db.flush().unwrap();
    db.compact().unwrap();
    assert_eq!(db.stats().sstables, 0);
    assert_eq!(value_of(&db, "a"), None);
}

#[test]
fn scan_merges_memtable_and_sstables() {
    let dir = TempDir::new("scan");
    let mut db = Db::open_with(dir.path(), small(2048, 3)).unwrap();
    for i in 0..300 {
        db.put(format!("k{i:03}"), format!("v{i}")).unwrap();
    }
    for i in 10..20 {
        db.delete(format!("k{i:03}")).unwrap();
    }
    db.put("k050", "new").unwrap();

    let all = db.scan("", None, usize::MAX).unwrap();
    assert_eq!(all.len(), 290);
    assert!(all.windows(2).all(|pair| pair[0].0 < pair[1].0));
    assert!(all.iter().any(|(k, v)| k == b"k050" && v == b"new"));
    assert!(all.iter().all(|(k, _)| k.as_slice() != b"k015"));

    let range = db.scan("k100", Some(&b"k110"[..]), 100).unwrap();
    let keys: Vec<String> = range
        .iter()
        .map(|(k, _)| String::from_utf8(k.clone()).unwrap())
        .collect();
    let expected: Vec<String> = (100..110).map(|i| format!("k{i:03}")).collect();
    assert_eq!(keys, expected);

    assert_eq!(db.scan("", None, 5).unwrap().len(), 5);
    assert!(db.scan("z", None, 10).unwrap().is_empty());
}

#[test]
fn write_batch_is_applied_atomically() {
    let dir = TempDir::new("batch");
    {
        let mut db = Db::open(dir.path()).unwrap();
        let mut batch = WriteBatch::new();
        batch.put("x", "1").put("y", "2").delete("x");
        db.write(&batch).unwrap();
        assert_eq!(value_of(&db, "x"), None);
        assert_eq!(value_of(&db, "y").as_deref(), Some("2"));
    }
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(value_of(&db, "x"), None);
    assert_eq!(value_of(&db, "y").as_deref(), Some("2"));
}

#[test]
fn randomized_operations_match_a_model() {
    let dir = TempDir::new("model");
    let options = small(2048, 3);
    let mut db = Db::open_with(dir.path(), options.clone()).unwrap();
    let mut model: BTreeMap<String, String> = BTreeMap::new();
    let mut state: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    for i in 0..6000 {
        let key = format!("key{:03}", next() % 300);
        if next() % 10 < 7 {
            let value = format!("value{i}");
            db.put(key.clone(), value.clone()).unwrap();
            model.insert(key, value);
        } else {
            db.delete(key.clone()).unwrap();
            model.remove(&key);
        }
        if i % 1500 == 1499 {
            drop(db);
            db = Db::open_with(dir.path(), options.clone()).unwrap();
        }
    }

    for i in 0..300 {
        let key = format!("key{i:03}");
        assert_eq!(value_of(&db, &key), model.get(&key).cloned(), "{key}");
    }
    let scanned: Vec<(String, String)> = db
        .scan("", None, usize::MAX)
        .unwrap()
        .into_iter()
        .map(|(k, v)| (String::from_utf8(k).unwrap(), String::from_utf8(v).unwrap()))
        .collect();
    let expected: Vec<(String, String)> = model.into_iter().collect();
    assert_eq!(scanned, expected);
}

use std::sync::{PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use ferrokv::{Db, Op, Stats, WriteBatch};

const SCAN_LIMIT: usize = 1000;
const NIL: &str = "(nil)";

pub const HELP: &str = "commands:
  SET <key> <value>      store a value
  GET <key>              read a value
  DEL <key>              delete a key
  SCAN [start] [end]     list keys in [start, end)
  BEGIN                  start a transaction
  COMMIT                 apply the transaction atomically
  ROLLBACK               discard the transaction
  FLUSH                  write the memtable to an sstable
  COMPACT                merge every sstable into one
  STATS                  show storage statistics
  PING                   check the connection
  QUIT                   close the session";

pub enum Reply {
    Text(String),
    Quit,
}

#[derive(Default)]
pub struct Session {
    transaction: Option<WriteBatch>,
}

type CommandResult = Result<String, String>;

impl Session {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn execute(&mut self, db: &RwLock<Db>, line: &str) -> Reply {
        let line = line.trim();
        if line.is_empty() {
            return Reply::Text(String::new());
        }
        let (command, args) = split_word(line);
        let result = match command.to_ascii_uppercase().as_str() {
            "QUIT" | "EXIT" => return Reply::Quit,
            "PING" => Ok("PONG".to_string()),
            "HELP" => Ok(HELP.to_string()),
            "SET" => self.set(db, args),
            "GET" => self.get(db, args),
            "DEL" => self.delete(db, args),
            "SCAN" => scan(db, args),
            "BEGIN" => self.begin(),
            "COMMIT" => self.commit(db),
            "ROLLBACK" => self.rollback(),
            "FLUSH" => write_lock(db).flush().map(|()| "OK".to_string()).map_err(|e| e.to_string()),
            "COMPACT" => write_lock(db).compact().map(|()| "OK".to_string()).map_err(|e| e.to_string()),
            "STATS" => Ok(format_stats(&read_lock(db).stats())),
            _ => Err(format!("unknown command '{command}', type HELP")),
        };
        Reply::Text(result.unwrap_or_else(|error| format!("ERR {error}")))
    }

    fn set(&mut self, db: &RwLock<Db>, args: &str) -> CommandResult {
        let (key, value) = split_word(args);
        if key.is_empty() || value.is_empty() {
            return Err("usage: SET <key> <value>".into());
        }
        if let Some(batch) = &mut self.transaction {
            batch.put(key, value);
            return Ok("QUEUED".into());
        }
        write_lock(db).put(key, value).map_err(|e| e.to_string())?;
        Ok("OK".into())
    }

    fn get(&self, db: &RwLock<Db>, args: &str) -> CommandResult {
        let key = single_key(args, "usage: GET <key>")?;
        if let Some(batch) = &self.transaction {
            if let Some(op) = batch.ops().iter().rev().find(|op| op.key() == key.as_bytes()) {
                return Ok(match op {
                    Op::Put { value, .. } => lossy(value),
                    Op::Delete { .. } => NIL.to_string(),
                });
            }
        }
        let value = read_lock(db).get(key).map_err(|e| e.to_string())?;
        Ok(value.map_or_else(|| NIL.to_string(), |value| lossy(&value)))
    }

    fn delete(&mut self, db: &RwLock<Db>, args: &str) -> CommandResult {
        let key = single_key(args, "usage: DEL <key>")?;
        if let Some(batch) = &mut self.transaction {
            batch.delete(key);
            return Ok("QUEUED".into());
        }
        write_lock(db).delete(key).map_err(|e| e.to_string())?;
        Ok("OK".into())
    }

    fn begin(&mut self) -> CommandResult {
        if self.transaction.is_some() {
            return Err("a transaction is already open".into());
        }
        self.transaction = Some(WriteBatch::new());
        Ok("OK".into())
    }

    fn commit(&mut self, db: &RwLock<Db>) -> CommandResult {
        let batch = self.transaction.take().ok_or("no transaction is open")?;
        write_lock(db).write(&batch).map_err(|e| e.to_string())?;
        Ok(format!("OK ({} operations)", batch.len()))
    }

    fn rollback(&mut self) -> CommandResult {
        self.transaction.take().ok_or("no transaction is open")?;
        Ok("OK".into())
    }
}

fn scan(db: &RwLock<Db>, args: &str) -> CommandResult {
    let mut parts = args.split_whitespace();
    let start = parts.next().unwrap_or("");
    let end = parts.next();
    if parts.next().is_some() {
        return Err("usage: SCAN [start] [end]".into());
    }
    let entries = read_lock(db)
        .scan(start, end.map(str::as_bytes), SCAN_LIMIT)
        .map_err(|e| e.to_string())?;
    if entries.is_empty() {
        return Ok("(empty)".into());
    }
    Ok(entries
        .iter()
        .enumerate()
        .map(|(i, (key, value))| format!("{}) {} = {}", i + 1, lossy(key), lossy(value)))
        .collect::<Vec<_>>()
        .join("\n"))
}

fn format_stats(stats: &Stats) -> String {
    format!(
        "memtable: {} entries, {} bytes\nwal: {} bytes\nsstables: {} files, {} entries, {} bytes\nflushes: {}\ncompactions: {}",
        stats.memtable_entries,
        stats.memtable_bytes,
        stats.wal_bytes,
        stats.sstables,
        stats.sstable_entries,
        stats.sstable_bytes,
        stats.flushes,
        stats.compactions
    )
}

fn split_word(input: &str) -> (&str, &str) {
    match input.find(char::is_whitespace) {
        Some(index) => (&input[..index], input[index..].trim_start()),
        None => (input, ""),
    }
}

fn single_key<'a>(args: &'a str, usage: &str) -> Result<&'a str, String> {
    let (key, rest) = split_word(args);
    if key.is_empty() || !rest.is_empty() {
        return Err(usage.to_string());
    }
    Ok(key)
}

fn lossy(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn read_lock(db: &RwLock<Db>) -> RwLockReadGuard<'_, Db> {
    db.read().unwrap_or_else(PoisonError::into_inner)
}

fn write_lock(db: &RwLock<Db>) -> RwLockWriteGuard<'_, Db> {
    db.write().unwrap_or_else(PoisonError::into_inner)
}

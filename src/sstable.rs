use std::cmp::Ordering;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use crate::bloom::{hash_key, BloomFilter};
use crate::codec::{
    crc32, put_bytes, put_u32, put_u64, read_u32, read_u8, read_vec, sync_dir, Cursor,
};
use crate::error::{Error, Result};

const MAGIC: u64 = 0x3156_4B4F_5252_4546;
const FOOTER_SIZE: u64 = 56;
const INDEX_INTERVAL: u64 = 16;
const FLAG_TOMBSTONE: u8 = 0;
const FLAG_VALUE: u8 = 1;

pub type Entry = (Vec<u8>, Option<Vec<u8>>);

pub fn table_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:010}.sst"))
}

fn corrupt(path: &Path, message: &str) -> Error {
    Error::Corruption(format!("{}: {message}", path.display()))
}

pub struct SsTableWriter {
    id: u64,
    dir: PathBuf,
    tmp_path: PathBuf,
    writer: BufWriter<File>,
    offset: u64,
    count: u64,
    index: Vec<(Vec<u8>, u64)>,
    hashes: Vec<(u64, u64)>,
    last_key: Option<Vec<u8>>,
    bits_per_key: usize,
}

impl SsTableWriter {
    pub fn create(dir: &Path, id: u64, bits_per_key: usize) -> Result<Self> {
        let tmp_path = dir.join(format!("{id:010}.sst.tmp"));
        let file = File::create(&tmp_path)?;
        Ok(Self {
            id,
            dir: dir.to_path_buf(),
            tmp_path,
            writer: BufWriter::with_capacity(256 * 1024, file),
            offset: 0,
            count: 0,
            index: Vec::new(),
            hashes: Vec::new(),
            last_key: None,
            bits_per_key,
        })
    }

    pub fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        if let Some(last) = &self.last_key {
            if last.as_slice() >= key {
                return Err(Error::Corruption(
                    "sstable keys must be strictly increasing".into(),
                ));
            }
        }
        if self.count % INDEX_INTERVAL == 0 {
            self.index.push((key.to_vec(), self.offset));
        }
        let mut buf = Vec::with_capacity(key.len() + value.map_or(0, <[u8]>::len) + 9);
        put_bytes(&mut buf, key);
        match value {
            Some(value) => {
                buf.push(FLAG_VALUE);
                put_bytes(&mut buf, value);
            }
            None => buf.push(FLAG_TOMBSTONE),
        }
        self.writer.write_all(&buf)?;
        self.offset += buf.len() as u64;
        self.count += 1;
        self.hashes.push(hash_key(key));
        match &mut self.last_key {
            Some(last) => {
                last.clear();
                last.extend_from_slice(key);
            }
            None => self.last_key = Some(key.to_vec()),
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn finish(mut self) -> Result<SsTable> {
        let index_offset = self.offset;
        let mut meta = Vec::new();
        put_u32(&mut meta, self.index.len() as u32);
        for (key, offset) in &self.index {
            put_bytes(&mut meta, key);
            put_u64(&mut meta, *offset);
        }
        let index_len = meta.len() as u64;

        let mut bloom = BloomFilter::new(self.hashes.len(), self.bits_per_key);
        for hash in &self.hashes {
            bloom.insert_hash(*hash);
        }
        let bloom_block = bloom.encode();
        let bloom_len = bloom_block.len() as u64;
        meta.extend_from_slice(&bloom_block);

        let mut footer = Vec::with_capacity(FOOTER_SIZE as usize);
        put_u64(&mut footer, index_offset);
        put_u64(&mut footer, index_len);
        put_u64(&mut footer, index_offset + index_len);
        put_u64(&mut footer, bloom_len);
        put_u64(&mut footer, self.count);
        put_u64(&mut footer, crc32(&meta) as u64);
        put_u64(&mut footer, MAGIC);

        self.writer.write_all(&meta)?;
        self.writer.write_all(&footer)?;
        self.writer.flush()?;
        self.writer.get_ref().sync_all()?;

        let final_path = table_path(&self.dir, self.id);
        fs::rename(&self.tmp_path, &final_path)?;
        sync_dir(&self.dir);
        SsTable::open(&final_path, self.id)
    }

    pub fn abort(self) -> Result<()> {
        let Self {
            tmp_path, writer, ..
        } = self;
        drop(writer);
        fs::remove_file(tmp_path)?;
        Ok(())
    }
}

pub struct SsTable {
    id: u64,
    path: PathBuf,
    file: Mutex<File>,
    index: Vec<(Vec<u8>, u64)>,
    bloom: BloomFilter,
    data_end: u64,
    count: u64,
    file_size: u64,
}

impl SsTable {
    pub fn open(path: &Path, id: u64) -> Result<Self> {
        let mut file = File::open(path)?;
        let file_size = file.metadata()?.len();
        if file_size < FOOTER_SIZE {
            return Err(corrupt(path, "file too small"));
        }
        file.seek(SeekFrom::Start(file_size - FOOTER_SIZE))?;
        let footer = read_vec(&mut file, FOOTER_SIZE as usize)?;
        let fields: Vec<u64> = footer
            .chunks_exact(8)
            .map(|chunk| {
                let mut bytes = [0u8; 8];
                bytes.copy_from_slice(chunk);
                u64::from_le_bytes(bytes)
            })
            .collect();
        let [index_offset, index_len, bloom_offset, bloom_len, count, checksum, magic] = fields[..]
        else {
            return Err(corrupt(path, "invalid footer"));
        };
        if magic != MAGIC {
            return Err(corrupt(path, "bad magic number"));
        }
        if index_offset.checked_add(index_len) != Some(bloom_offset)
            || bloom_offset.checked_add(bloom_len) != Some(file_size - FOOTER_SIZE)
        {
            return Err(corrupt(path, "invalid block layout"));
        }

        file.seek(SeekFrom::Start(index_offset))?;
        let meta = read_vec(&mut file, (index_len + bloom_len) as usize)?;
        if crc32(&meta) as u64 != checksum {
            return Err(corrupt(path, "metadata checksum mismatch"));
        }
        let (index_bytes, bloom_bytes) = meta.split_at(index_len as usize);
        let index = parse_index(index_bytes).ok_or_else(|| corrupt(path, "invalid index"))?;
        let bloom =
            BloomFilter::decode(bloom_bytes).ok_or_else(|| corrupt(path, "invalid bloom filter"))?;

        Ok(Self {
            id,
            path: path.to_path_buf(),
            file: Mutex::new(file),
            index,
            bloom,
            data_end: index_offset,
            count,
            file_size,
        })
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    fn block_containing(&self, key: &[u8]) -> usize {
        self.index.partition_point(|(k, _)| k.as_slice() <= key)
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Option<Vec<u8>>>> {
        if !self.bloom.may_contain(key) {
            return Ok(None);
        }
        let block = self.block_containing(key);
        if block == 0 {
            return Ok(None);
        }
        let start = self.index[block - 1].1;
        let end = self.index.get(block).map_or(self.data_end, |(_, offset)| *offset);
        let data = self.read_range(start, end)?;
        let mut cursor = Cursor::new(&data);
        while !cursor.is_empty() {
            let (entry_key, value) =
                decode_entry(&mut cursor).ok_or_else(|| corrupt(&self.path, "invalid entry"))?;
            match entry_key.cmp(key) {
                Ordering::Less => continue,
                Ordering::Equal => return Ok(Some(value.map(<[u8]>::to_vec))),
                Ordering::Greater => break,
            }
        }
        Ok(None)
    }

    fn read_range(&self, start: u64, end: u64) -> Result<Vec<u8>> {
        if end < start || end > self.data_end {
            return Err(corrupt(&self.path, "index offset out of bounds"));
        }
        let mut file = self.file.lock().unwrap_or_else(PoisonError::into_inner);
        file.seek(SeekFrom::Start(start))?;
        Ok(read_vec(&mut *file, (end - start) as usize)?)
    }

    pub fn iter_from(&self, start: Option<&[u8]>) -> Result<SsTableIter> {
        let offset = match start {
            Some(key) => match self.block_containing(key) {
                0 => 0,
                block => self.index[block - 1].1,
            },
            None => 0,
        };
        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(offset))?;
        Ok(SsTableIter {
            reader: BufReader::with_capacity(64 * 1024, file),
            pos: offset,
            end: self.data_end,
            start: start.map(<[u8]>::to_vec),
            path: self.path.clone(),
            done: false,
        })
    }
}

fn parse_index(data: &[u8]) -> Option<Vec<(Vec<u8>, u64)>> {
    let mut cursor = Cursor::new(data);
    let count = cursor.u32()? as usize;
    let mut index = Vec::with_capacity(count.min(1 << 20));
    for _ in 0..count {
        let key = cursor.bytes()?.to_vec();
        let offset = cursor.u64()?;
        index.push((key, offset));
    }
    if cursor.is_empty() {
        Some(index)
    } else {
        None
    }
}

fn decode_entry<'a>(cursor: &mut Cursor<'a>) -> Option<(&'a [u8], Option<&'a [u8]>)> {
    let key = cursor.bytes()?;
    let value = match cursor.u8()? {
        FLAG_VALUE => Some(cursor.bytes()?),
        FLAG_TOMBSTONE => None,
        _ => return None,
    };
    Some((key, value))
}

pub struct SsTableIter {
    reader: BufReader<File>,
    pos: u64,
    end: u64,
    start: Option<Vec<u8>>,
    path: PathBuf,
    done: bool,
}

impl SsTableIter {
    fn read_entry(&mut self) -> Result<Entry> {
        let remaining = self.end - self.pos;
        let key_len = read_u32(&mut self.reader)? as u64;
        let mut consumed = 4 + key_len + 1;
        if consumed > remaining {
            return Err(corrupt(&self.path, "entry out of bounds"));
        }
        let key = read_vec(&mut self.reader, key_len as usize)?;
        let value = match read_u8(&mut self.reader)? {
            FLAG_VALUE => {
                let value_len = read_u32(&mut self.reader)? as u64;
                consumed += 4 + value_len;
                if consumed > remaining {
                    return Err(corrupt(&self.path, "entry out of bounds"));
                }
                Some(read_vec(&mut self.reader, value_len as usize)?)
            }
            FLAG_TOMBSTONE => None,
            _ => return Err(corrupt(&self.path, "invalid entry flag")),
        };
        self.pos += consumed;
        Ok((key, value))
    }
}

impl Iterator for SsTableIter {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        while !self.done && self.pos < self.end {
            match self.read_entry() {
                Ok((key, value)) => {
                    if self
                        .start
                        .as_deref()
                        .is_some_and(|start| key.as_slice() < start)
                    {
                        continue;
                    }
                    self.start = None;
                    return Some(Ok((key, value)));
                }
                Err(error) => {
                    self.done = true;
                    return Some(Err(error));
                }
            }
        }
        None
    }
}

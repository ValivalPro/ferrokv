use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, ErrorKind, Write};
use std::path::Path;

use crate::batch::WriteBatch;
use crate::codec::{crc32, put_u32, Cursor};
use crate::error::Result;

const HEADER_SIZE: usize = 8;

pub struct Wal {
    writer: BufWriter<File>,
    sync: bool,
    size: u64,
}

impl Wal {
    pub fn open(path: &Path, sync: bool) -> Result<(Self, Vec<WriteBatch>)> {
        let data = match fs::read(path) {
            Ok(data) => data,
            Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        let (batches, valid_len) = decode_records(&data);
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        if valid_len < data.len() {
            file.set_len(valid_len as u64)?;
            file.sync_all()?;
        }
        let wal = Self {
            writer: BufWriter::new(file),
            sync,
            size: valid_len as u64,
        };
        Ok((wal, batches))
    }

    pub fn append(&mut self, batch: &WriteBatch) -> Result<()> {
        let payload = batch.encode();
        let mut record = Vec::with_capacity(HEADER_SIZE + payload.len());
        put_u32(&mut record, crc32(&payload));
        put_u32(&mut record, payload.len() as u32);
        record.extend_from_slice(&payload);
        self.writer.write_all(&record)?;
        self.writer.flush()?;
        if self.sync {
            self.writer.get_ref().sync_data()?;
        }
        self.size += record.len() as u64;
        Ok(())
    }

    pub fn reset(&mut self) -> Result<()> {
        self.writer.flush()?;
        self.writer.get_ref().set_len(0)?;
        self.writer.get_ref().sync_all()?;
        self.size = 0;
        Ok(())
    }

    pub fn sync(&mut self) -> Result<()> {
        self.writer.flush()?;
        self.writer.get_ref().sync_data()?;
        Ok(())
    }

    pub fn size(&self) -> u64 {
        self.size
    }
}

fn decode_records(data: &[u8]) -> (Vec<WriteBatch>, usize) {
    let mut batches = Vec::new();
    let mut pos = 0;
    while pos + HEADER_SIZE <= data.len() {
        let mut header = Cursor::new(&data[pos..pos + HEADER_SIZE]);
        let (Some(checksum), Some(len)) = (header.u32(), header.u32()) else {
            break;
        };
        let start = pos + HEADER_SIZE;
        let Some(end) = start.checked_add(len as usize) else {
            break;
        };
        if end > data.len() {
            break;
        }
        let payload = &data[start..end];
        if crc32(payload) != checksum {
            break;
        }
        let Some(batch) = WriteBatch::decode(payload) else {
            break;
        };
        batches.push(batch);
        pos = end;
    }
    (batches, pos)
}

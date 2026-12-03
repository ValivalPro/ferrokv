use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::Path;

use crate::codec::sync_dir;
use crate::error::{Error, Result};

const MANIFEST_FILE: &str = "MANIFEST";
const MANIFEST_TMP: &str = "MANIFEST.tmp";
const HEADER: &str = "FERROKV-MANIFEST 1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub next_id: u64,
    pub tables: Vec<u64>,
}

impl Manifest {
    pub fn load(dir: &Path) -> Result<Self> {
        let text = match fs::read_to_string(dir.join(MANIFEST_FILE)) {
            Ok(text) => text,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Ok(Self {
                    next_id: 1,
                    tables: Vec::new(),
                })
            }
            Err(error) => return Err(error.into()),
        };
        let mut lines = text.lines();
        if lines.next() != Some(HEADER) {
            return Err(Error::Corruption("invalid manifest header".into()));
        }
        let mut manifest = Self {
            next_id: 1,
            tables: Vec::new(),
        };
        for line in lines {
            let mut parts = line.split_whitespace();
            match parts.next() {
                Some("next_id") => manifest.next_id = parse_number(parts.next())?,
                Some("tables") => {
                    manifest.tables = parts
                        .map(|part| parse_number(Some(part)))
                        .collect::<Result<_>>()?
                }
                Some(other) => {
                    return Err(Error::Corruption(format!(
                        "unknown manifest entry: {other}"
                    )))
                }
                None => {}
            }
        }
        let highest = manifest.tables.iter().copied().max().unwrap_or(0);
        manifest.next_id = manifest.next_id.max(highest + 1);
        Ok(manifest)
    }

    pub fn save(&self, dir: &Path) -> Result<()> {
        let mut text = format!("{HEADER}\nnext_id {}\ntables", self.next_id);
        for id in &self.tables {
            text.push(' ');
            text.push_str(&id.to_string());
        }
        text.push('\n');
        let tmp_path = dir.join(MANIFEST_TMP);
        let mut file = File::create(&tmp_path)?;
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        fs::rename(&tmp_path, dir.join(MANIFEST_FILE))?;
        sync_dir(dir);
        Ok(())
    }
}

fn parse_number(value: Option<&str>) -> Result<u64> {
    value
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| Error::Corruption("invalid number in manifest".into()))
}

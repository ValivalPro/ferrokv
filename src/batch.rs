use crate::codec::{put_bytes, put_u32, Cursor};

const TAG_PUT: u8 = 1;
const TAG_DELETE: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Put { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

impl Op {
    pub fn key(&self) -> &[u8] {
        match self {
            Op::Put { key, .. } | Op::Delete { key } => key,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteBatch {
    ops: Vec<Op>,
}

impl WriteBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> &mut Self {
        self.ops.push(Op::Put {
            key: key.into(),
            value: value.into(),
        });
        self
    }

    pub fn delete(&mut self, key: impl Into<Vec<u8>>) -> &mut Self {
        self.ops.push(Op::Delete { key: key.into() });
        self
    }

    pub fn ops(&self) -> &[Op] {
        &self.ops
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        put_u32(&mut buf, self.ops.len() as u32);
        for op in &self.ops {
            match op {
                Op::Put { key, value } => {
                    buf.push(TAG_PUT);
                    put_bytes(&mut buf, key);
                    put_bytes(&mut buf, value);
                }
                Op::Delete { key } => {
                    buf.push(TAG_DELETE);
                    put_bytes(&mut buf, key);
                }
            }
        }
        buf
    }

    pub(crate) fn decode(data: &[u8]) -> Option<Self> {
        let mut cursor = Cursor::new(data);
        let count = cursor.u32()? as usize;
        let mut ops = Vec::with_capacity(count.min(1024));
        for _ in 0..count {
            let op = match cursor.u8()? {
                TAG_PUT => {
                    let key = cursor.bytes()?.to_vec();
                    let value = cursor.bytes()?.to_vec();
                    Op::Put { key, value }
                }
                TAG_DELETE => Op::Delete {
                    key: cursor.bytes()?.to_vec(),
                },
                _ => return None,
            };
            ops.push(op);
        }
        if cursor.is_empty() {
            Some(Self { ops })
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_roundtrip() {
        let mut batch = WriteBatch::new();
        batch.put("a", "1").delete("b").put("c", Vec::new());
        let decoded = WriteBatch::decode(&batch.encode()).unwrap();
        assert_eq!(decoded, batch);
    }

    #[test]
    fn decode_rejects_trailing_or_truncated_data() {
        let mut batch = WriteBatch::new();
        batch.put("key", "value");
        let mut encoded = batch.encode();
        encoded.push(0);
        assert!(WriteBatch::decode(&encoded).is_none());
        encoded.truncate(encoded.len() - 3);
        assert!(WriteBatch::decode(&encoded).is_none());
    }
}

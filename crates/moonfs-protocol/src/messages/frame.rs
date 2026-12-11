use crc32fast::Hasher;
use serde::{Deserialize, Serialize};

const MAGIC_BYTES: u16 = 0xBEEF;

#[derive(Serialize, Deserialize)]
pub struct Header {
    magic: u16,
    payload_size: u64,
    checksum: u32, 
}

fn comnpute_checksum(payload: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(payload);
    hasher.finalize()
}

impl Header {
    pub fn new(payload: &[u8]) -> Self {
        Self {
            magic: MAGIC_BYTES,
            payload_size: payload.len() as u64,
            checksum: comnpute_checksum(payload),
        }
    }
}

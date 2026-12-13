use std::{io::Write, net::TcpStream};
use std::mem::size_of;

use crc32fast::Hasher;
use serde::{Deserialize, Serialize};

fn send_frame(tcp_stream: &mut TcpStream, payload: &[u8]) -> std::io::Result<()> {
    tcp_stream.write_all(payload)?;
    tcp_stream.flush()?;
    Ok(())
}

const MAGIC_BYTES: u16 = 0xBEEF;

#[derive(Serialize, Deserialize)]
pub struct Header {
    magic: u16,
    payload_size: u64,
    checksum: u32, 
}

const fn size_of_field<T>(_: &T) -> usize {
    size_of::<T>()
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

    pub const BYTE_LEN: usize = {
        let dummy = Self { magic: 0, payload_size: 0, checksum: 0 };
        size_of_field(&dummy.magic)
            + size_of_field(&dummy.payload_size)
            + size_of_field(&dummy.checksum)
    };

    pub fn to_bytes(&self) -> [u8; Self::BYTE_LEN] {
        let mut buf = [0u8; Self::BYTE_LEN];
        let mut offset = 0;

        // Uhhh macro for correct write, I lwk didnt write this (ye AI did)
        // but read good enough to me
        macro_rules! write_field {
            ($field:expr) => {{
                let bytes = $field.to_be_bytes();
                buf[offset..offset + bytes.len()].copy_from_slice(&bytes);
                offset += bytes.len();
            }};
        }

        write_field!(self.magic);
        write_field!(self.payload_size);
        write_field!(self.checksum);

        debug_assert_eq!(offset, Self::BYTE_LEN);

        buf
    }

}

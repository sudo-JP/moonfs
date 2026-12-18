use thiserror::Error;
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpStream};
use std::mem::size_of;

use crc32fast::Hasher;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Header {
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

enum HeaderError {
    InvalidMagic { found: u16 },
}

impl Header {
    const MAGIC_BYTES: u16 = 0xFEED;

    fn new(payload: &[u8]) -> Self {
        Self {
            magic: Self::MAGIC_BYTES,
            payload_size: payload.len() as u64,
            checksum: comnpute_checksum(payload),
        }
    }

    const fn create_dummy() -> Self {
        Self { magic: 0, payload_size: 0, checksum: 0 }
    }

    // Fixed byte length
    const BYTE_LEN: usize = {
        let dummy = Self::create_dummy();
        size_of_field(&dummy.magic)
            + size_of_field(&dummy.payload_size)
            + size_of_field(&dummy.checksum)
    };

    fn to_bytes(&self) -> [u8; Self::BYTE_LEN] {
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

    fn from_bytes(bytes: &[u8; Self::BYTE_LEN]) -> Result<Self, HeaderError> {
        let mut rest = &bytes[..];

        let mut next_bytes = |len: usize| {
            let (head, tail) = rest.split_at(len);
            rest = tail;
            head
        };

        let magic = u16::from_be_bytes(next_bytes(size_of::<u16>()).try_into().unwrap());
        if magic != Self::MAGIC_BYTES {
            return Err(HeaderError::InvalidMagic { found: magic });
        }

        let payload_size = u64::from_be_bytes(next_bytes(size_of::<u64>()).try_into().unwrap());
        let checksum = u32::from_be_bytes(next_bytes(size_of::<u32>()).try_into().unwrap());

        debug_assert!(rest.is_empty());

        Ok(Self {
            magic,
            payload_size,
            checksum,
        })
    }

}

#[derive(Error, Debug)]
pub enum FrameError {
    #[error("failed to read from stream")]
    Io(#[from] std::io::Error),

    #[error("decode error")]
    Decode(#[from] postcard::Error),

    #[error("not matching magic")]
    InvalidMagic { found: u16 },

    #[error("not matching checksum")]
    InvalidChecksum { expected: u32, found: u32 },
}

pub async fn send_frame(stream: &mut TcpStream, payload: &[u8]) -> Result<(), FrameError> {
    let header = Header::new(payload);
    stream.write_all(&header.to_bytes()).await?;
    stream.write_all(payload).await?;
    stream.flush().await?;
    Ok(())
}


pub async fn receive_frame(stream: &mut TcpStream) -> Result<Vec<u8>, FrameError> {
    let mut header_buf = [0u8; Header::BYTE_LEN];
    stream.read_exact(&mut header_buf).await?;
    
    let header = Header::from_bytes(&header_buf)
        .map_err(|e| match e {
            HeaderError::InvalidMagic { found } => FrameError::InvalidMagic { found }
        })?;


    // Verify checksum
    let mut payload_buf = vec![0u8; header.payload_size as usize];
    stream.read_exact(&mut payload_buf).await?;

    let payload_checksum = comnpute_checksum(&payload_buf);
    if payload_checksum != header.checksum {
        return Err(FrameError::InvalidChecksum { expected: header.checksum, found: payload_checksum });
    }
    Ok(payload_buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn one_byte_round_trip() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let got = receive_frame(&mut stream).await.unwrap();
            send_frame(&mut stream, &got).await.unwrap();
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        send_frame(&mut client, &[42]).await.unwrap();
        let echoed = receive_frame(&mut client).await.unwrap();

        assert_eq!(echoed, vec![42]);
        server.await.unwrap();
    }
}


use serde::{Deserialize, Serialize};
use tokio::io;

#[derive(Serialize, Deserialize)]
pub enum ChunkserverRequest<'a> {
    WriteChunk{
        handle: u64,
        content: &'a [u8]
    },
    DeleteChunk {
        handle: u64 
    },
    GetChunk {
        handle: u64
    },
}

#[derive(Serialize, Deserialize, Debug)]
pub enum ChunkserverError {
    ChunkNotFound,
    StorageFailure,
}

impl From<io::Error> for ChunkserverError {
    fn from(value: io::Error) -> Self {
        match value.kind() {
            io::ErrorKind::NotFound => Self::ChunkNotFound,
            _ => Self::StorageFailure,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub enum ChunkserverResponse {
    ChunkDeleted {
        handle: u64,
    },
    ChunkRead {
        content: Vec<u8>,
    },
    ChunkWritten {
        handle: u64,
    },
    Error(ChunkserverError)
}


use serde::{Deserialize, Serialize};
use tokio::io;

#[derive(Serialize, Deserialize)]
pub enum ChunkserverRequest {
    WriteChunk{
        id: u64,
        content: Vec<u8>
    },
    DeleteChunk(u64),
    GetChunk(u64),
}

#[derive(Serialize, Deserialize, Debug)]
pub enum ChunkserverError {
    IdNotFound,
    StorageFailure,
}

impl From<io::Error> for ChunkserverError {
    fn from(value: io::Error) -> Self {
        match value.kind() {
            io::ErrorKind::NotFound => Self::IdNotFound,
            _ => Self::StorageFailure,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub enum ChunkserverResponse {
    ChunkDeleted {
        id: u64,
    },
    ChunkRead {
        content: Vec<u8>,
    },
    ChunkWritten {
        id: u64,
    },
    Error(ChunkserverError)
}


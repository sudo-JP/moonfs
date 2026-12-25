use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub enum ChunkserverRequest {
    WriteChunk{
        id: u64,
        content: Vec<u8>
    },
    DeleteChunk(u64),
    GetChunk(u64),
}

#[derive(Serialize, Deserialize)]
pub enum ChunkserverError {
    IdNotFound,
}

#[derive(Serialize, Deserialize)]
pub enum ChunkserverResponse {
    DeletedChunk {
        id: u64,
    },
    GetChunk {
        content: Vec<u8>,
    },
    WroteChunk {
        id: u64,
    },
    Error(ChunkserverError)
}


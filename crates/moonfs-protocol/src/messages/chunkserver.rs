use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub enum ChunkserverRequest {
    WriteChunk{
        id: u64,
        data: Vec<u8>
    },
    DeleteChunk(u64),
    GetChunk(u64),
}

#[derive(Serialize, Deserialize)]
pub enum ChunkserverResponse {
    GetChunk(Vec<u8>),
}


use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub enum ChunkserverRequest {
    WriteChunk{
        id: usize,
        data: Vec<u8>
    },
    DeleteChunk(usize),
    GetChunk(usize),
}

#[derive(Serialize, Deserialize)]
pub enum ChunkserverResponse {
    GetChunk(Vec<u8>),
}


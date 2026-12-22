use std::{net::SocketAddr, path::PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub enum MasterRequest {
    GetChunkLocations {
        path: PathBuf, 
        idx: usize,
    },
    CreateFile {
        path: PathBuf,
        file_size: usize,
    },
}

#[derive(Serialize, Deserialize, Debug)]
pub enum MasterError {
    PathNotFound,
    InvalidChunkIndex,
    NotEnoughChunkservers,
    FileAlreadyExists,
    IsADirectory,
    NotADirectory,
}

#[derive(Serialize, Deserialize)]
pub struct ChunkLocation {
    pub handle: u64,
    pub replicas: [SocketAddr; 3],
}

#[derive(Serialize, Deserialize)]
pub enum MasterResponse {
    ChunkLocations(ChunkLocation),
    CreateFileSucessful(Vec<ChunkLocation>),
    Error(MasterError),
}


use std::{net::SocketAddr, path::PathBuf};

use serde::{Deserialize, Serialize};

use crate::REPLICATION_FACTOR;

#[derive(Serialize, Deserialize)]
pub enum MasterRequest {
    GetChunkLocations {
        path: PathBuf, 
        idx: usize,
    },
    CreateFile {
        path: PathBuf,
        file_size: u64,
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
    pub replicas: [SocketAddr; REPLICATION_FACTOR],
}

#[derive(Serialize, Deserialize)]
pub enum MasterResponse {
    ChunkLocation(ChunkLocation),
    FileCreated(Vec<ChunkLocation>),
    Error(MasterError),
}


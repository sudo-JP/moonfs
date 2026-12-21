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
pub enum MasterResponse {
    ChunkLocations([SocketAddr; 3]),
    CreateFileSucessful(Vec<[SocketAddr; 3]>),
    Error(MasterError),
}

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
}

#[derive(Serialize, Deserialize)]
pub enum MasterResponse {
    ChunkLocations([SocketAddr; 3]),
    CreateFileSucessful {
        path: PathBuf,
        file_size: usize,
    },
    Error(MasterError),
}

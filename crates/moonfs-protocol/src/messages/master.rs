use std::{net::IpAddr, path::PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub enum MasterRequest {
    GetChunkLocations {
        path: PathBuf, 
        idx: usize,
    },
}

#[derive(Serialize, Deserialize)]
pub enum MasterError {
    MissingChunkserver, 
    PathNotFound,
    InvalidChunkIndex,
}

#[derive(Serialize, Deserialize)]
pub enum MasterResponse {
    ChunkLocations(Result<Vec<[IpAddr; 3]>, MasterError>)
}

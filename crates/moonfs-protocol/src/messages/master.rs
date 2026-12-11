use std::{net::IpAddr, path::PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub enum MasterRequest {
    GetChunkLocations(PathBuf, usize),
}

pub enum MasterError {
    MissingChunkserver, 
    PathNotFound,
    InvalidChunkIndex,
}

pub enum MasterResponse {
    ChunkLocations(Result<Vec<[IpAddr; 3]>, MasterError>)
}

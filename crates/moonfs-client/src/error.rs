use moonfs_protocol::{ChunkserverError, FrameError, MasterError};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("failed to read file")]
    Io(#[from] std::io::Error),

    #[error("failure on Master")]
    Master(MasterError),

    #[error("postcard error")]
    Encode(#[from] postcard::Error),

    #[error("failure on frame")]
    Frame(#[from] FrameError),

    #[error("failure on Chunkserver")]
    Chunkserver(ChunkserverError),

    #[error("unexpected response from server request")]
    UnexpectedResponse,
}


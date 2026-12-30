use std::{net::SocketAddr, path::PathBuf};

use moonfs_protocol::{CHUNK_SIZE, ChunkserverRequest, ChunkserverResponse, MasterRequest, MasterResponse, receive_frame, send_frame};
use serde::de::DeserializeOwned;
use tokio::{fs, net::TcpStream};

use crate::error::ClientError;

// Generalize this cuz i can
// I LOVE RUST GENERIC 
async fn request<T>(addr: SocketAddr, req: &[u8]) -> Result<T, ClientError>
where T: DeserializeOwned {
    // Send frame
    let mut socket = TcpStream::connect(addr).await?;
    send_frame(&mut socket, req).await?;

    // Receive
    let resp = receive_frame(&mut socket).await?;
    let resp: T = postcard::from_bytes(&resp)?;
    Ok(resp)
}

pub struct Client {
    master_addr: SocketAddr,
}

impl Client {
    pub fn new(master_addr: SocketAddr) -> Self {
        Self { master_addr }
    }

    pub async fn upload(
        &self, 
        src: PathBuf, 
        dst: PathBuf
    ) -> Result<(), ClientError> {
        let content = fs::read(src).await?;
        self.write(dst, &content).await
    }

    // Request from master, then request chunkserver
    pub async fn write(&self, dst: PathBuf, content: &[u8]) -> Result<(), ClientError> {
        let file_size = content.len() as u64;

        let master_req = MasterRequest::CreateFile {
            path: dst,
            file_size,
        };

        let master_req = postcard::to_allocvec(&master_req)?;
        let master_resp: MasterResponse = request(self.master_addr, &master_req).await?;

        if let MasterResponse::Error(e) = master_resp {
            return Err(ClientError::Master(e));
        }
        let MasterResponse::FileCreated(chunk_locations) = master_resp else {
            return Err(ClientError::UnexpectedResponse);
        };

        let content_chunks = content
            .chunks(CHUNK_SIZE as usize);

        if content_chunks.len() != chunk_locations.len() {
            return Err(ClientError::UnexpectedResponse);
        }

        for (content_chunk, chunk_location) in content_chunks.zip(chunk_locations) {
            let chunkserver_req = ChunkserverRequest::WriteChunk {
                handle: chunk_location.handle,
                content: content_chunk, 
            };
            let chunkserver_req = postcard::to_allocvec(&chunkserver_req)?;

            // send upload to each chunkserver replica
            for replica_addr in chunk_location.replicas {
                let replica_resp: ChunkserverResponse = request(replica_addr, &chunkserver_req).await?;

                if let ChunkserverResponse::Error(e) = replica_resp {
                    return Err(ClientError::Chunkserver(e));
                }

                let ChunkserverResponse::ChunkWritten { handle } = replica_resp else {
                    return Err(ClientError::UnexpectedResponse);
                };
                if handle != chunk_location.handle {
                    return Err(ClientError::UnexpectedResponse);
                }
            }
        }

        Ok(())
    }

    pub async fn read(&self, path: PathBuf, offset: u64, len: usize) -> Result<Vec<u8>, ClientError> {
        let idx = (offset / CHUNK_SIZE) as usize;
        let master_req = MasterRequest::GetChunkLocations {
            path,
            idx,
        };
        let master_req = postcard::to_allocvec(&master_req)?;
        let master_resp: MasterResponse = request(self.master_addr, &master_req).await?;

        if let MasterResponse::Error(e) = master_resp {
            //return
        }
        let bytes = Vec::with_capacity(len);


        Ok(bytes)
    }
}

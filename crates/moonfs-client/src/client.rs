use std::{net::SocketAddr, path::PathBuf};

use moonfs_protocol::{CHUNK_SIZE, ChunkLocation, ChunkserverRequest, ChunkserverResponse, MasterError, MasterRequest, MasterResponse, receive_frame, send_frame};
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

async fn read_chunk(location: &ChunkLocation) -> Result<Vec<u8>, ClientError> {
    let req = ChunkserverRequest::GetChunk { handle: location.handle };
    let req = postcard::to_allocvec(&req)?;

    let mut last_err = ClientError::UnexpectedResponse;
    for replica in location.replicas {
        match request(replica, &req).await {
            Ok(ChunkserverResponse::ChunkRead { content }) => return Ok(content),
            Ok(ChunkserverResponse::Error(e)) => last_err = ClientError::Chunkserver(e),
            Ok(_) => last_err = ClientError::UnexpectedResponse,
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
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

    /// Raw bytes read
    pub async fn read(&self, path: PathBuf, offset: u64, len: usize) -> Result<Vec<u8>, ClientError> {
        let mut bytes = Vec::with_capacity(len);
        let mut iter = 0;
        let mut content_idx = (offset % CHUNK_SIZE) as usize;
        
        while bytes.len() < len {
            // at offset=60 -> idx 0
            // next iter, 60 + 64 * 1 = 124, then divide chunksize (64) to get idx 1 
            let idx = ((offset + CHUNK_SIZE * iter) / CHUNK_SIZE) as usize;
            let master_req = MasterRequest::GetChunkLocations {
                path: path.clone(),
                idx,
            };
            let master_req = postcard::to_allocvec(&master_req)?;
            let master_resp: MasterResponse = request(self.master_addr, &master_req).await?;

            if let MasterResponse::Error(e) = master_resp {
                match e {
                    // read enough bytes, eof
                    MasterError::InvalidChunkIndex => return Ok(bytes),
                    _ => return Err(ClientError::Master(e)),
                }
            }

            let MasterResponse::ChunkLocation(chunk_location) = master_resp else {
                return Err(ClientError::UnexpectedResponse);
            };


            let content = read_chunk(&chunk_location).await?;
            // say chunk = 64
            // read(offset=60, len=60) 
            // this means read 4 bytes from first offset, 
            // then request next chunk, read the next 56 bytes
            while content_idx < content.len() && bytes.len() < len {
                bytes.push(content[content_idx]);
                content_idx += 1;
            }
            content_idx = 0;
            iter += 1;
        }

        Ok(bytes)
    }

    pub async fn download(&self, 
        lookup_path: PathBuf, 
        dst_path: PathBuf, 
        offset: u64, 
        len: usize
    ) {
        
    }
}

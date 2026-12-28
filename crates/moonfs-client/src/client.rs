use std::{net::SocketAddr, path::PathBuf};

use moonfs_protocol::{CHUNK_SIZE, ChunkserverRequest, ChunkserverResponse, FrameError, MasterRequest, MasterResponse, receive_frame, send_frame};
use tokio::{fs, net::TcpStream};

use crate::error::ClientError;


pub struct Client {
    master_addr: SocketAddr,
}

impl Client {
    pub fn new(master_addr: SocketAddr) -> Self {
        Self { master_addr }
    }

    // Request from master, then request chunkserver
    pub async fn write(&self, path: PathBuf) -> Result<(), ClientError> {
        let content = fs::read(path.clone()).await?;
        let file_size = content.len() as u64;

        let master_req = MasterRequest::CreateFile {
            path,
            file_size,
        };

        let mut master_socket = TcpStream::connect(self.master_addr).await?;
        let master_req = postcard::to_allocvec(&master_req)?;

        send_frame(&mut master_socket, &master_req).await?;

        let master_resp = receive_frame(&mut master_socket).await?;
        let master_resp: MasterResponse = postcard::from_bytes(&master_resp)?;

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

        for (chunk_location, content_chunk) in chunk_locations.iter().zip(content_chunks) {
            let chunkserver_req = ChunkserverRequest::WriteChunk {
                handle: chunk_location.handle,
                content: content_chunk, 
            };
            let chunkserver_req = postcard::to_allocvec(&chunkserver_req)?;

            // send upload to each chunkserver replica
            for replica_addr in chunk_location.replicas {
                let mut replica_socket = TcpStream::connect(replica_addr).await?;
                send_frame(&mut replica_socket, &chunkserver_req).await?;

                let replica_resp = receive_frame(&mut replica_socket).await?;
                let replica_resp: ChunkserverResponse = postcard::from_bytes(&replica_resp)?;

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
}

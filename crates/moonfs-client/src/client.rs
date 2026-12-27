use std::{net::SocketAddr, path::PathBuf};

use moonfs_protocol::{FrameError, MasterRequest, MasterResponse, receive_frame, send_frame};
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

        for chunk_location in chunk_locations {
        }

        Ok(())
    }
}

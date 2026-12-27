use std::{net::SocketAddr, path::PathBuf};

use moonfs_protocol::messages::{FrameError, MasterRequest, receive_frame, send_frame};
use tokio::{fs, net::TcpListener};

pub struct Client {
    addr: SocketAddr,
    master_addr: SocketAddr,
}

impl Client {
    pub fn new(addr: SocketAddr, master_addr: SocketAddr) -> Self {
        Self { addr, master_addr }
    }

    // Request from master, then request chunkserver
    pub async fn write(&self, path: PathBuf) -> Result<(), FrameError> {
        let content = fs::read(path.clone()).await?;
        let file_size = content.len() as u64;

        let master_req = MasterRequest::CreateFile {
            path,
            file_size,
        };

        let master_listener = TcpListener::bind(self.master_addr).await?;
        let (mut master_socket, _) = master_listener.accept().await?;

        let master_req = postcard::to_allocvec(&master_req)?;
        send_frame(&mut master_socket, &master_req).await?;

        //let client_lis
        //receive_frame()
        Ok(())
    }
}

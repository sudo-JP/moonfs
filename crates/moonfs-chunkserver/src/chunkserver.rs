use std::{fs, net::SocketAddr, path::PathBuf, sync::{Arc, Mutex}};

use moonfs_protocol::messages::{ChunkserverRequest, FrameError, receive_frame};
use tokio::net::{TcpListener, TcpStream};

pub struct Chunkserver {
    base_dir: PathBuf,
}

impl Chunkserver {
    pub fn new(base_dir: PathBuf) -> Self {
        Self { base_dir }
    }

    pub fn read_chunk(&self, id: u64) -> std::io::Result<Vec<u8>> {
        let path = self.base_dir.join(id.to_string());
        let bytes = fs::read(&path)?;
        Ok(bytes)
    }

    pub fn write_chunk(&self, content: &[u8], id: u64) -> std::io::Result<()> {
        let path = self.base_dir.join(id.to_string());
        fs::write(&path, content)?;
        Ok(())
    }

    pub async fn run(chunkserver: Arc<Mutex<Self>>, addr: SocketAddr) -> std::io::Result<!> {
        let listener = TcpListener::bind(addr).await?;

        loop {
            let (socket, peer_addr) = listener.accept().await?;
            let chunkserver = Arc::clone(&chunkserver);
            tokio::spawn(async move {

                if let Err(e) = handle_connection(chunkserver, socket, peer_addr).await {
                    eprint!("Failed to handle connection from Chunkserver: {e:?}")
                }
            });
        }
    }
}

async fn handle_connection(
    chunkserver: Arc<Mutex<Chunkserver>>, 
    mut socket: TcpStream, 
    peer_addr: SocketAddr
) -> Result<(), FrameError> {
    loop {
        match receive_frame(&mut socket).await {
            Ok(payload) => {
                let req: ChunkserverRequest = postcard::from_bytes(&payload)?;
                break;
            },
            Err(e) => {
                break;
            }
        }
    }
    todo!()
}

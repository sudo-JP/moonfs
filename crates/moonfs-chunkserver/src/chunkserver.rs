use std::{fs, net::SocketAddr, path::PathBuf, sync::{Arc, Mutex}};

use moonfs_protocol::messages::{ChunkserverError, ChunkserverRequest, ChunkserverResponse, FrameError, receive_frame};
use tokio::net::{TcpListener, TcpStream};

pub struct Chunkserver {
    base_dir: PathBuf,
}

impl Chunkserver {
    pub fn new(base_dir: PathBuf) -> Self {
        Self { base_dir }
    }

    fn get_path_by_id(&self, id: u64) -> PathBuf {
        self.base_dir.join(id.to_string())
    }

    fn read_chunk(&self, id: u64) -> std::io::Result<Vec<u8>> {
        let path = self.get_path_by_id(id);
        let bytes = fs::read(&path)?;
        Ok(bytes)
    }

    fn write_chunk(&self, id: u64, content: &[u8]) -> std::io::Result<()> {
        let path = self.get_path_by_id(id);
        fs::write(&path, content)?;
        Ok(())
    }

    fn delete_chunk(&self, id: u64) -> std::io::Result<()> {
        let path = self.get_path_by_id(id);
        fs::remove_file(&path)?;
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
    chunkserver_arc: Arc<Mutex<Chunkserver>>, 
    mut socket: TcpStream, 
    peer_addr: SocketAddr
) -> Result<(), FrameError> {
    loop {
        match receive_frame(&mut socket).await {
            Ok(payload) => {
                let req: ChunkserverRequest = postcard::from_bytes(&payload)?;

                let resp = {
                    let chunkserver = chunkserver_arc.lock().unwrap();
                    match req {
                        ChunkserverRequest::WriteChunk { id, content } => handle_chunkserver_write_data(&chunkserver, id, &content),
                        ChunkserverRequest::DeleteChunk(id) => handle_chunkserver_delete_chunk(&chunkserver, id),
                        ChunkserverRequest::GetChunk(id) => todo!(),
                    }
                };
                break;
            },
            Err(e) => {
                break;
            }
        }
    }
    todo!()
}

fn handle_chunkserver_write_data(
    chunkserver: &Chunkserver, 
    id: u64, 
    content: &[u8]
) -> ChunkserverResponse {
    match chunkserver.write_chunk(id, content) {
        Ok(_) => ChunkserverResponse::WroteChunk { id },
        Err(_) => ChunkserverResponse::Error(ChunkserverError::IdNotFound)
    }
}

fn handle_chunkserver_delete_chunk(
    chunkserver: &Chunkserver,
    id: u64
) -> ChunkserverResponse {
    match chunkserver.delete_chunk(id) {
        Ok(_) => ChunkserverResponse::DeletedChunk { id },
        Err(_) => ChunkserverResponse::Error(ChunkserverError::IdNotFound)
    }
}

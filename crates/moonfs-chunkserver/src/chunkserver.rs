use std::{net::SocketAddr, path::PathBuf, sync::Arc};

use moonfs_protocol::messages::{ChunkserverError, ChunkserverRequest, ChunkserverResponse, FrameError, receive_frame, send_frame};
use tokio::{fs, io, net::{TcpListener, TcpStream}};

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

    async fn read_chunk(&self, id: u64) -> io::Result<Vec<u8>> {
        let path = self.get_path_by_id(id);
        let bytes = fs::read(&path).await?;
        Ok(bytes)
    }

    async fn write_chunk(&self, id: u64, content: &[u8]) -> io::Result<()> {
        let path = self.get_path_by_id(id);
        fs::write(&path, content).await?;
        Ok(())
    }

    async fn delete_chunk(&self, id: u64) -> io::Result<()> {
        let path = self.get_path_by_id(id);
        fs::remove_file(&path).await?;
        Ok(())
    }

    pub async fn run(chunkserver: Arc<Self>, addr: SocketAddr) -> std::io::Result<!> {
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
    chunkserver: Arc<Chunkserver>, 
    mut socket: TcpStream, 
    peer_addr: SocketAddr
) -> Result<(), FrameError> {
    loop {
        match receive_frame(&mut socket).await {
            Ok(payload) => {
                let req: ChunkserverRequest = postcard::from_bytes(&payload)?;

                let resp = match req {
                    ChunkserverRequest::WriteChunk { id, content } => handle_chunkserver_write_data(&chunkserver, id, &content).await,
                    ChunkserverRequest::DeleteChunk(id) => handle_chunkserver_delete_chunk(&chunkserver, id).await,
                    ChunkserverRequest::GetChunk(id) =>handle_chunksever_get_chunk(&chunkserver, id).await,
                };

                let resp = postcard::to_allocvec(&resp)?;
                send_frame(&mut socket, &resp).await?;
            },
            Err(e) => {
                if !matches!(&e, FrameError::Io(io_err) if io_err.kind() == std::io::ErrorKind::UnexpectedEof) {
                    eprint!("Connection from {peer_addr} failed: {e:?}");
                }
                break;
            }
        }
    }
    Ok(())
}

async fn handle_chunkserver_write_data(
    chunkserver: &Chunkserver, 
    id: u64, 
    content: &[u8]
) -> ChunkserverResponse {
    match chunkserver.write_chunk(id, content).await {
        Ok(_) => ChunkserverResponse::WroteChunk { id },
        Err(e) => ChunkserverResponse::Error(ChunkserverError::from(e)),
    }
}

async fn handle_chunkserver_delete_chunk(
    chunkserver: &Chunkserver,
    id: u64
) -> ChunkserverResponse {
    match chunkserver.delete_chunk(id).await {
        Ok(_) => ChunkserverResponse::DeletedChunk { id },
        Err(e) => ChunkserverResponse::Error(ChunkserverError::from(e)),
    }
}

async fn handle_chunksever_get_chunk(
    chunkserver: &Chunkserver, 
    id: u64
) -> ChunkserverResponse {
    match chunkserver.read_chunk(id).await {
        Ok(content) => ChunkserverResponse::GetChunk { content },
        Err(e) => ChunkserverResponse::Error(ChunkserverError::from(e)),
    }
}

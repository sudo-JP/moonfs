use std::{net::SocketAddr, path::PathBuf, sync::Arc};

use moonfs_protocol::{ChunkserverError, ChunkserverRequest, ChunkserverResponse, FrameError, receive_frame, send_frame};
use tokio::{fs, io, net::{TcpListener, TcpStream}};

pub struct Chunkserver {
    base_dir: PathBuf,
}

impl Chunkserver {
    pub async fn new(base_dir: PathBuf) -> io::Result<Self> {
        fs::create_dir_all(&base_dir).await?;
        Ok(Self { base_dir })
    }

    fn get_path_by_handle(&self, handle: u64) -> PathBuf {
        self.base_dir.join(handle.to_string())
    }

    async fn read_chunk(&self, handle: u64) -> io::Result<Vec<u8>> {
        let path = self.get_path_by_handle(handle);
        let bytes = fs::read(&path).await?;
        Ok(bytes)
    }

    async fn write_chunk(&self, handle: u64, content: &[u8]) -> io::Result<()> {
        let path = self.get_path_by_handle(handle);
        fs::write(&path, content).await?;
        Ok(())
    }

    async fn delete_chunk(&self, handle: u64) -> io::Result<()> {
        let path = self.get_path_by_handle(handle);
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
                    ChunkserverRequest::WriteChunk { handle, content } => handle_chunkserver_write_chunk(&chunkserver, handle, &content).await,
                    ChunkserverRequest::DeleteChunk { handle } => handle_chunkserver_delete_chunk(&chunkserver, handle).await,
                    ChunkserverRequest::GetChunk { handle } =>handle_chunkserver_get_chunk(&chunkserver, handle).await,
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

async fn handle_chunkserver_write_chunk(
    chunkserver: &Chunkserver, 
    handle: u64, 
    content: &[u8]
) -> ChunkserverResponse {
    match chunkserver.write_chunk(handle, content).await {
        Ok(_) => ChunkserverResponse::ChunkWritten { handle },
        Err(e) => ChunkserverResponse::Error(ChunkserverError::from(e)),
    }
}

async fn handle_chunkserver_delete_chunk(
    chunkserver: &Chunkserver,
    handle: u64
) -> ChunkserverResponse {
    match chunkserver.delete_chunk(handle).await {
        Ok(_) => ChunkserverResponse::ChunkDeleted { handle },
        Err(e) => ChunkserverResponse::Error(ChunkserverError::from(e)),
    }
}

async fn handle_chunkserver_get_chunk(
    chunkserver: &Chunkserver, 
    handle: u64
) -> ChunkserverResponse {
    match chunkserver.read_chunk(handle).await {
        Ok(content) => ChunkserverResponse::ChunkRead { content },
        Err(e) => ChunkserverResponse::Error(ChunkserverError::from(e)),
    }
}

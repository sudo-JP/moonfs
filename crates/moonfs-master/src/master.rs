use std::{collections::{HashMap, hash_map::Entry}, net::SocketAddr, path::{Path, PathBuf}, sync::{Arc, Mutex}};
use moonfs_protocol::messages::{ChunkLocation, FrameError, MasterError, MasterRequest, MasterResponse, receive_frame, send_frame};
use tokio::net::{TcpListener, TcpStream};


#[derive(Clone, Copy)]
struct Chunk {
    handle: u64,
    replicas: [usize; 3],
}

enum NamespaceNode {
    Directory(HashMap<String, NamespaceNode>),
    File(Vec<Chunk>),
}

impl Default for NamespaceNode {
    fn default() -> Self {
        NamespaceNode::Directory(HashMap::default())
    }
}

pub struct Master {
    address: SocketAddr,
    namespace_node: NamespaceNode,
    chunkservers_addr: Vec<SocketAddr>,
    current_chunk: usize,
    next_handle: u64,
}

// These functions originally was on the Master
// Tho there's some borrowing issue so switching to this
// known as split borrow apparently
fn round_robin_next(current_chunk: &mut usize, chunkservers_len: usize) -> usize {
    let idx = *current_chunk;
    *current_chunk = (idx + 1) % chunkservers_len;
    idx
}

fn get_next_handle(next_handle: &mut u64) -> u64 {
    let handle = *next_handle;
    *next_handle = handle + 1;
    handle
}

fn upload_to_chunk(
    file_size: usize, 
    current_chunk: &mut usize, 
    next_handle: &mut u64,
    chunkservers_len: usize
) -> Result<Vec<Chunk>, MasterError> {
    
    if chunkservers_len < 3 {
        return Err(MasterError::NotEnoughChunkservers);
    }
    let chunk_count = file_size.div_ceil(Master::CHUNK_SIZE);
    let chunkserver_indices: Vec<Chunk> = (0..chunk_count)
        .map(|_| 
            Chunk {
                handle: get_next_handle(next_handle),
                replicas: std::array::from_fn(|_| round_robin_next(current_chunk, chunkservers_len)),
            }
        )
        .collect();


    Ok(chunkserver_indices)
}

impl Master {
    const CHUNK_SIZE: usize = 64 << 20;

    pub fn new(master_addr: SocketAddr, chunkservers_addr: Vec<SocketAddr>) -> Self {
        Self {
            address: master_addr,
            namespace_node: NamespaceNode::default(),
            chunkservers_addr,
            current_chunk: 0,
            next_handle: 0,
        } 
    }

    pub fn add_chunkserver(&mut self, chunkserver_addr: SocketAddr) -> usize {
        self.chunkservers_addr.push(chunkserver_addr);
        self.chunkservers_addr.len() - 1
    }

    pub fn get_address(&self) -> SocketAddr {
        self.address
    }

    // Wow look at me, using the never type after it got stablized
    pub async fn run(master: Arc<Mutex<Self>>, addr: SocketAddr) -> std::io::Result<!> {
        let listener = TcpListener::bind(addr).await?;

        loop {
            let (socket, peer_addr) = listener.accept().await?;

            let master = Arc::clone(&master);
            tokio::spawn(async move {
                if let Err(e) = handle_connection(master, socket, peer_addr).await {
                    eprint!("Failed to handle connection: {e:?}")
                }
            });
        }
    }

    
    // Return each partition replicas
    pub fn create_file(&mut self, path: &Path, file_size: usize) -> Result<Vec<ChunkLocation>, MasterError> {
        let n = path.components().count();
        let path_iter = path.iter()
            .filter_map(|os_str| os_str.to_str());

        let mut node = &mut self.namespace_node;
        for (i, segment) in path_iter.enumerate() {
            node = match node {
                NamespaceNode::Directory(m) => {
                    match m.entry(segment.to_string()) {
                        Entry::Occupied(e) => {
                            match e.get() {
                                NamespaceNode::Directory(_) => e.into_mut(),
                                NamespaceNode::File(_) => return Err(MasterError::FileAlreadyExists),
                            }
                        },
                        // If namespace doesn't exist, then make one
                        Entry::Vacant(e) => { 
                            // Last component aka a file
                            if i == n - 1 {
                                let chunk_parititons = upload_to_chunk(
                                    file_size, 
                                    &mut self.current_chunk,
                                    &mut self.next_handle,
                                    self.chunkservers_addr.len()
                                )?;
                                e.insert(NamespaceNode::File(chunk_parititons.clone()));

                                // Found the file so return the entry
                                return Ok(chunk_parititons.iter()
                                    .map(|chunk|
                                        ChunkLocation {
                                            handle: chunk.handle,
                                            replicas: chunk.replicas.map(|i| 
                                                self.chunkservers_addr[i]
                                            )
                                        } 
                                    ).collect()
                                );
                            } else {
                                // Returns it's &mut
                                e.insert(NamespaceNode::default())
                            }
                        },
                    }
                },
                NamespaceNode::File(_) => return Err(MasterError::NotADirectory),
            } 
        }

        Err(MasterError::IsADirectory)
    }

    pub fn lookup(&self, path: &Path, chunk_idx: usize) -> Result<ChunkLocation, MasterError> {
        let path_iter = path.iter()
            .filter_map(|os_str| os_str.to_str());

        let mut node = &self.namespace_node;
        for segment in path_iter {
            match node {
                NamespaceNode::Directory(m) => {
                    if let Some(data) = m.get(segment) {
                        node = data;
                    } else {
                        return Err(MasterError::PathNotFound);
                    }
                }, 
                _ => {}
            }
        }

        let NamespaceNode::File(chunkservers) = node else {
            return Err(MasterError::PathNotFound)
        };

        let Some(chunk_location) = chunkservers.get(chunk_idx) else {
            return Err(MasterError::InvalidChunkIndex);
        };
        Ok(ChunkLocation {
            handle: chunk_location.handle,
            replicas: chunk_location.replicas.map(|i| self.chunkservers_addr[i])
        })
    }
}


async fn handle_connection(master_arc: Arc<Mutex<Master>>, mut socket: TcpStream, peer_addr: SocketAddr) -> Result<(), FrameError> {
    loop {
        match receive_frame(&mut socket).await {
            Ok(payload) => {
                let req: MasterRequest = postcard::from_bytes(&payload)?;

                // Do the request
                // Also the block is for the lock, so it goes out
                // of scope before the next await
                // could use drop(master) here too
                let resp = {
                    let mut master = master_arc.lock().unwrap();
                    match req {
                        MasterRequest::GetChunkLocations { path, idx } => handle_master_get_chunk(&mut master, path, idx),
                        MasterRequest::CreateFile { path, file_size } => handle_master_create_file(&mut master, path, file_size)
                    }
                };

                // Send back response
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

fn handle_master_get_chunk(master: &mut Master, path: PathBuf, idx: usize)  -> MasterResponse {
    match master.lookup(&path, idx) {
        Ok(replicas) => MasterResponse::ChunkLocations(replicas),
        Err(e) => MasterResponse::Error(e),
    }
}

fn handle_master_create_file(master: &mut Master, path: PathBuf, file_size: usize) -> MasterResponse {
    match master.create_file(&path, file_size) {
        Ok(partitions) => MasterResponse::CreateFileSucessful(partitions),
        Err(e) => MasterResponse::Error(e),
    }
}

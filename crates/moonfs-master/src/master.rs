use std::{collections::{HashMap, hash_map::Entry}, net::SocketAddr, path::{Path, PathBuf}, sync::{Arc, Mutex}};
use moonfs_protocol::messages::{FrameError, MasterError, MasterRequest, MasterResponse, receive_frame, send_frame};
use tokio::net::{TcpListener, TcpStream};


enum NamespaceNode {
    Directory(HashMap<String, NamespaceNode>),
    File(Vec<[usize; 3]>),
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
}

// These functions originally was on the Master
// Tho there's some borrowing issue so switching to this
// known as split borrow apparently
fn round_robin_next(current_chunk: &mut usize, chunkservers_len: usize) -> usize {
    let idx = *current_chunk;
    *current_chunk = (idx + 1) % chunkservers_len;
    idx
}

fn upload_to_chunk(file_size: usize, current_chunk: &mut usize, chunkservers_len: usize) -> Result<Vec<[usize; 3]>, MasterError> {
    
    if chunkservers_len < 3 {
        return Err(MasterError::NotEnoughChunkservers);
    }
    let chunk_count = file_size.div_ceil(Master::CHUNK_SIZE);
    let chunkserver_indices: Vec<[usize; 3]> = (0..chunk_count)
        .map(|_| std::array::from_fn(|_| round_robin_next(current_chunk, chunkservers_len)))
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
    pub fn create_file(&mut self, path: &Path, file_size: usize) -> Result<Vec<[SocketAddr; 3]>, MasterError> {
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
                                    self.chunkservers_addr.len()
                                )?;
                                e.insert(NamespaceNode::File(chunk_parititons.clone()));

                                // Found the file so return the entry
                                return Ok(chunk_parititons.iter()
                                    .map(|replicas| replicas
                                        .map(|i| self.chunkservers_addr[i])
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

    pub fn lookup(&self, path: &Path, chunk_idx: usize) -> Result<[SocketAddr; 3], MasterError> {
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

        if let None = chunkservers.get(chunk_idx) {
            Err(MasterError::InvalidChunkIndex)
        } else {
            let chunkservers_addr: [SocketAddr; 3] = chunkservers[chunk_idx]
                .map(|i| self.chunkservers_addr[i].clone());

            Ok(chunkservers_addr)
        }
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

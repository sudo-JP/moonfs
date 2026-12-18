use std::{collections::HashMap, net::SocketAddr, path::Path, sync::{Arc, Mutex}};
use moonfs_protocol::messages::{FrameError, MasterError, MasterRequest, receive_frame};
use tokio::net::{TcpListener, TcpStream};

const CHUNK_SIZE: usize = 64 << 20;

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

pub enum MasterOperationError {
    PathNotFound,
    InvalidChunk,
    NotEnoughChunkservers,
    InvalidMasterRequest,
    FailedToBindAddress,
    FailedToReadAddress,
    FailedToDeserializeData,
}


impl Master {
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

    fn round_robin_next(&mut self) -> usize {
        let idx = self.current_chunk;
        self.current_chunk = (idx + 1) % self.chunkservers_addr.len();
        idx
    }

    fn upload_to_chunk(&mut self, file_size: usize) -> Result<Vec<[usize; 3]>, MasterOperationError> {
        if self.chunkservers_addr.len() < 3 {
            return Err(MasterOperationError::NotEnoughChunkservers);
        }
        let chunk_count = file_size.div_ceil(CHUNK_SIZE);
        let chunkserver_indices = (0..chunk_count)
            .map(|_| [
                self.round_robin_next(),
                self.round_robin_next(),
                self.round_robin_next(),
            ])
            .collect::<Vec<[usize; 3]>>();

        Ok(chunkserver_indices)
    }

    // Wow look at me, using the never type after it got stablized
    pub async fn run(&mut self, master: Arc<Mutex<Self>>) -> Result<!, MasterOperationError> {
        let listener = TcpListener::bind(self.address).await
            .map_err(|_| MasterOperationError::FailedToBindAddress)?;

        loop {
            let (mut socket, peer_addr) = listener.accept().await
                .map_err(|_| MasterOperationError::FailedToReadAddress)?;


            if let Err(e) = handle_connection(master.clone(), socket, peer_addr).await {
                eprint!("Failed to handle connection: {e:?}")
            }
        }
    }

    
    pub fn create_file(&mut self, path: &Path, file_size: usize) -> Result<Vec<[usize; 3]>, MasterOperationError> {
        let n = path.components().count();
        let path_iter = path.iter()
            .filter_map(|os_str| os_str.to_str());

        let chunk_parititons = self.upload_to_chunk(file_size)?;
        let mut node = &mut self.namespace_node;
        for (i, segment) in path_iter.enumerate() {
            node = match node {
                NamespaceNode::Directory(m) => {
                    if !m.contains_key(segment) {
                        let new_node = if i == n - 1 {
                            NamespaceNode::File(chunk_parititons.clone())
                        } else {
                            NamespaceNode::Directory(HashMap::default())                            
                        };

                        m.insert(segment.to_string(), new_node);
                    }
                    m.get_mut(segment).unwrap()
                },
                NamespaceNode::File(_) => { node }
            } 
        }
        Ok(chunk_parititons)
    }

    pub fn lookup(&self, path: &Path, chunk_idx: usize) -> Result<[SocketAddr; 3], MasterOperationError> {
        let path_iter = path.iter()
            .filter_map(|os_str| os_str.to_str());

        let mut node = &self.namespace_node;
        for segment in path_iter {
            match node {
                NamespaceNode::Directory(m) => {
                    if let Some(data) = m.get(segment) {
                        node = data;
                    } else {
                        return Err(MasterOperationError::PathNotFound);
                    }
                }, 
                _ => {}
            }
        }

        let NamespaceNode::File(chunkservers) = node else {
            return Err(MasterOperationError::PathNotFound)
        };

        if let None = chunkservers.get(chunk_idx) {
            Err(MasterOperationError::InvalidChunk)
        } else {
            let chunkservers_addr: [SocketAddr; 3] = chunkservers[chunk_idx]
                .map(|i| self.chunkservers_addr[i].clone());

            Ok(chunkservers_addr)
        }
    }
}


async fn handle_connection(master: Arc<Mutex<Master>>, mut socket: TcpStream, peer_addr: SocketAddr) -> Result<(), FrameError> {
    loop {
        match receive_frame(&mut socket).await {
            Ok(payload) => {
                let req: MasterRequest = postcard::from_bytes(&payload)?;
                match req {
                    MasterRequest::GetChunkLocations { path, idx } => master.lock().unwrap().lookup(&path, idx),
                };
            },
            Err(e) => {
                eprint!("Connection from {peer_addr} failed: {e:?}");
                break;
            },
        }

    }
    Ok(())
}

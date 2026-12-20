use std::{collections::HashMap, net::SocketAddr, path::{Path, PathBuf}, sync::{Arc, Mutex}};
use moonfs_protocol::messages::{FrameError, MasterError, MasterRequest, MasterResponse, receive_frame};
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

    fn upload_to_chunk(&mut self, file_size: usize) -> Result<Vec<[usize; 3]>, MasterError> {
        if self.chunkservers_addr.len() < 3 {
            return Err(MasterError::NotEnoughChunkservers);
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

    
    pub fn create_file(&mut self, path: &Path, file_size: usize) -> Result<Vec<[usize; 3]>, MasterError> {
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
        let payload_result = receive_frame(&mut socket).await;
        let mut master = master_arc.lock().unwrap();
        match payload_result {
            Ok(payload) => {
                let req: MasterRequest = postcard::from_bytes(&payload)?;
                match req {
                    MasterRequest::GetChunkLocations { path, idx } => handle_master_get_chunk(&mut master, path, idx),
                    MasterRequest::CreateFile { path, file_size } => handle_master_create_file(&mut master, path, file_size)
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

fn handle_master_get_chunk(master: &mut Master, path: PathBuf, idx: usize)  -> MasterResponse {
    master.lookup(&path, idx);
    todo!()
}

fn handle_master_create_file(master: &mut Master, path: PathBuf, file_size: usize) -> MasterResponse {
    master.create_file(&path, file_size);
    todo!()
}

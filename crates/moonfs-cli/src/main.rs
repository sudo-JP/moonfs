use std::{net::SocketAddr, path::PathBuf, sync::{Arc, Mutex}};

use clap::Parser;
use moonfs_chunkserver::Chunkserver;
use moonfs_cli::{Cli, Command};
use moonfs_client::{Client, ClientError};
use moonfs_master::Master;
use tokio::net::TcpListener;

async fn start(chunkservers: usize, addr: SocketAddr) -> std::io::Result<()> {
    // Check if master addr is available
    TcpListener::bind(addr).await?;     
    let mut chunkserver_port = addr.port() + 1;
    let ip = addr.ip();
    let mut chunkserver_addrs = Vec::with_capacity(chunkservers);

    // Find available port for chunkserver
    // note, if addr is invalid, just find next port
    // dont report error unlike master
    for _ in 0..chunkservers {
        loop {
            let addr = SocketAddr::new(ip, chunkserver_port);
            chunkserver_port += 1;
            if let Ok(_) = TcpListener::bind(addr).await {
                chunkserver_addrs.push(addr);
                break;
            }
        }
    }

    let master = Master::new(chunkserver_addrs.clone());

    // Start chunkserver 
    for (id, addr) in chunkserver_addrs.into_iter().enumerate() {
        let data_path = PathBuf::from(format!("data/chunkserver_{id}/"));
        let chunkserver = Chunkserver::new(data_path).await?;

        // Spawn each chunkserver
        tokio::spawn(async move {
            let chunkserver = Arc::new(chunkserver);
            let Err(e) = Chunkserver::run(chunkserver, addr).await;
            eprintln!("Chunkserver error: {e}");
        });
    }

    // Start master
    let master = Mutex::new(master);
    let master = Arc::new(master);
    Master::run(master, addr).await?;
}

async fn upload(
    src_path: PathBuf, 
    dst_path: PathBuf, 
    master_addr: SocketAddr
) -> Result<(), ClientError> {
    let client = Client::new(master_addr);
    client.upload(src_path, dst_path).await
}

async fn read(
    lookup_path: PathBuf, 
    output_Path: PathBuf, 
    master_addr: SocketAddr
) {
    let client = Client::new(master_addr);
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    match cli.command {
        Command::Start { chunkservers, addr } => start(chunkservers, addr).await?,
        Command::Upload { src_path, dst_path, master } => upload(src_path, dst_path, master).await?,
        Command::Read { lookup_path, output_path, master } => read(lookup_path, output_path, master).await,
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(e) = run(cli).await {
        eprintln!("error: {e}");
        std::process::exit(1);
    };
}

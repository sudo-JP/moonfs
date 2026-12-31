use std::{net::SocketAddr, path::PathBuf};

use clap::Parser;
use moonfs_cli::{Cli, Command};

async fn start(chunkservers: usize, addr: SocketAddr) {
    
}

async fn upload(src_path: PathBuf, dst_path: PathBuf, master_addr: SocketAddr) {

}

async fn read(lookup_path: PathBuf, output_Path: PathBuf, master_addr: SocketAddr) {

}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    match cli.command {
        Command::Start { chunkservers, addr } => start(chunkservers, addr).await,
        Command::Upload { src_path, dst_path, master } => upload(src_path, dst_path, master).await,
        Command::Read { lookup_path, output_path, master } => read(lookup_path, output_path, master).await,
    }
}

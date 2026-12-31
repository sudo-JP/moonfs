use clap::{Parser, Subcommand};
use std::{net::SocketAddr, path::PathBuf};

#[derive(Debug, Subcommand)]
pub enum Command {
    Start {
        #[arg(long, default_value_t = 3)]
        chunkservers: usize,

        #[arg(long, default_value = "127.0.0.1:9000")]
        addr: SocketAddr,
    }, 
    Upload {
        src_path: PathBuf, 
        dst_path: PathBuf,

        #[arg(long, default_value = "127.0.0.1:9000")]
        master: SocketAddr,
    },
    Read {
        lookup_path: PathBuf,
        output_path: PathBuf,

        #[arg(long, default_value = "127.0.0.1:9000")]
        master: SocketAddr,
    },
}

#[derive(Parser, Debug)]
#[command(version, about, long_about = "MoonFS is a Distributed File System")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

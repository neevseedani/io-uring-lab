use std::net::SocketAddr;
use std::thread;

use anyhow::{Context, Result};
use clap::Parser;
use io_uring_lab::backends::{self, Backend};
use io_uring_lab::protocol::Protocol;

#[derive(Parser, Debug)]
#[command(
    name = "server",
    about = "Echo / tiny HTTP server with selectable I/O backend"
)]
struct Args {
    /// Listen address.
    #[arg(long, default_value = "127.0.0.1:8080")]
    addr: String,

    /// Backend: threads | readiness | io_uring
    #[arg(long, default_value = "threads")]
    backend: String,

    /// Protocol: echo | http
    #[arg(long, default_value = "http")]
    protocol: String,

    /// Worker threads for the threads backend.
    #[arg(long, default_value_t = 4)]
    workers: usize,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let addr: SocketAddr = args.addr.parse().context("parse --addr")?;
    let backend = Backend::parse(&args.backend)?;
    let protocol = match args.protocol.as_str() {
        "echo" => Protocol::Echo,
        "http" => Protocol::Http,
        other => anyhow::bail!("unknown protocol {other:?}; expected echo|http"),
    };

    // Spawn the server on a dedicated thread so the main thread can park
    // without needing Send bounds on platform-specific poll types.
    let workers = args.workers;
    let handle = thread::spawn(move || backends::run(backend, addr, protocol, workers));
    match handle.join() {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e),
        Err(_) => anyhow::bail!("server thread panicked"),
    }
}

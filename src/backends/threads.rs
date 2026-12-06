//! Thread-pool backend with blocking sockets.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result};

use crate::protocol::{drain_echo, drain_http, Protocol};
use crate::stats::Stats;

pub fn run(addr: SocketAddr, protocol: Protocol, workers: usize, stats: Arc<Stats>) -> Result<()> {
    let listener = TcpListener::bind(addr).with_context(|| format!("bind {addr}"))?;
    listener.set_nonblocking(false)?;
    eprintln!("threads listening on {addr} protocol={protocol} workers={workers}");

    let workers = workers.max(1);
    let (tx, rx) = mpsc::channel::<TcpStream>();
    // Share the receiver across workers with a mutex.
    let rx = Arc::new(std::sync::Mutex::new(rx));

    for id in 0..workers {
        let rx = Arc::clone(&rx);
        let stats = Arc::clone(&stats);
        thread::Builder::new()
            .name(format!("worker-{id}"))
            .spawn(move || worker_loop(rx, protocol, stats))
            .context("spawn worker")?;
    }

    // Keep sender alive by moving into accept loop; drop closes channel on exit.
    accept_loop(listener, tx, stats)
}

fn accept_loop(listener: TcpListener, tx: Sender<TcpStream>, stats: Arc<Stats>) -> Result<()> {
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stats.record_connection();
                if tx.send(stream).is_err() {
                    break;
                }
            }
            Err(e) => {
                eprintln!("accept error: {e}");
                thread::sleep(Duration::from_millis(10));
            }
        }
    }
    Ok(())
}

fn worker_loop(
    rx: Arc<std::sync::Mutex<Receiver<TcpStream>>>,
    protocol: Protocol,
    stats: Arc<Stats>,
) {
    loop {
        let stream = {
            let guard = match rx.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            match guard.recv() {
                Ok(s) => s,
                Err(_) => return,
            }
        };
        if let Err(e) = handle_connection(stream, protocol, &stats) {
            eprintln!("connection error: {e}");
        }
    }
}

fn handle_connection(mut stream: TcpStream, protocol: Protocol, stats: &Stats) -> Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    stream.set_write_timeout(Some(Duration::from_secs(30)))?;

    let mut read_buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let mut out = Vec::new();

    loop {
        let n = match stream.read(&mut tmp) {
            Ok(0) => return Ok(()),
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        read_buf.extend_from_slice(&tmp[..n]);
        out.clear();
        match protocol {
            Protocol::Echo => {
                drain_echo(&mut read_buf, &mut out, stats).map_err(anyhow::Error::msg)?
            }
            Protocol::Http => {
                drain_http(&mut read_buf, &mut out, stats).map_err(anyhow::Error::msg)?
            }
        }
        if !out.is_empty() {
            stream.write_all(&out)?;
        }
    }
}

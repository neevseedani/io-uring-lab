//! Single-threaded readiness backend (epoll on Linux, kqueue on macOS) via mio.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use mio::net::{TcpListener, TcpStream};
use mio::{Events, Interest, Poll, Token};

use crate::protocol::{drain_echo, drain_http, Protocol};
use crate::stats::Stats;

const LISTENER: Token = Token(0);

struct Conn {
    stream: TcpStream,
    read_buf: Vec<u8>,
    write_buf: Vec<u8>,
    write_pos: usize,
}

impl Conn {
    fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            read_buf: Vec::with_capacity(4096),
            write_buf: Vec::new(),
            write_pos: 0,
        }
    }

    fn pending_write(&self) -> bool {
        self.write_pos < self.write_buf.len()
    }
}

pub fn run(addr: SocketAddr, protocol: Protocol, stats: Arc<Stats>) -> Result<()> {
    let mut poll = Poll::new().context("create poll")?;
    let mut events = Events::with_capacity(1024);
    let mut listener = TcpListener::bind(addr).with_context(|| format!("bind {addr}"))?;
    poll.registry()
        .register(&mut listener, LISTENER, Interest::READABLE)
        .context("register listener")?;

    let kind = if cfg!(target_os = "linux") {
        "epoll"
    } else if cfg!(target_os = "macos")
        || cfg!(target_os = "freebsd")
        || cfg!(target_os = "openbsd")
    {
        "kqueue"
    } else {
        "poll"
    };
    eprintln!("readiness ({kind}) listening on {addr} protocol={protocol}");

    let mut conns: HashMap<Token, Conn> = HashMap::new();
    let mut next_token = Token(1);

    loop {
        poll.poll(&mut events, Some(Duration::from_secs(1)))
            .context("poll")?;

        for event in events.iter() {
            match event.token() {
                LISTENER => loop {
                    match listener.accept() {
                        Ok((mut stream, _)) => {
                            stats.record_connection();
                            let token = next_token;
                            next_token = Token(next_token.0 + 1);
                            poll.registry()
                                .register(&mut stream, token, Interest::READABLE)
                                .context("register conn")?;
                            conns.insert(token, Conn::new(stream));
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) => return Err(e.into()),
                    }
                },
                token => {
                    let Some(conn) = conns.get_mut(&token) else {
                        continue;
                    };
                    let mut close = false;
                    let mut interest = Interest::READABLE;

                    if event.is_readable() {
                        match read_conn(conn, protocol, &stats) {
                            Ok(false) => close = true,
                            Ok(true) => {}
                            Err(e) => {
                                eprintln!("read error: {e}");
                                close = true;
                            }
                        }
                    }

                    if !close && (event.is_writable() || conn.pending_write()) {
                        match flush_write(conn) {
                            Ok(()) => {}
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                            Err(e) => {
                                eprintln!("write error: {e}");
                                close = true;
                            }
                        }
                    }

                    if close {
                        let mut conn = conns.remove(&token).unwrap();
                        let _ = poll.registry().deregister(&mut conn.stream);
                        continue;
                    }

                    if conn.pending_write() {
                        interest = Interest::READABLE | Interest::WRITABLE;
                    }
                    if let Err(e) = poll
                        .registry()
                        .reregister(&mut conn.stream, token, interest)
                    {
                        eprintln!("reregister error: {e}");
                        conns.remove(&token);
                    }
                }
            }
        }
    }
}

fn read_conn(conn: &mut Conn, protocol: Protocol, stats: &Stats) -> Result<bool> {
    let mut tmp = [0u8; 4096];
    loop {
        match conn.stream.read(&mut tmp) {
            Ok(0) => return Ok(false),
            Ok(n) => {
                conn.read_buf.extend_from_slice(&tmp[..n]);
                let mut out = Vec::new();
                match protocol {
                    Protocol::Echo => drain_echo(&mut conn.read_buf, &mut out, stats)
                        .map_err(anyhow::Error::msg)?,
                    Protocol::Http => drain_http(&mut conn.read_buf, &mut out, stats)
                        .map_err(anyhow::Error::msg)?,
                }
                if !out.is_empty() {
                    if conn.write_pos >= conn.write_buf.len() {
                        conn.write_buf = out;
                        conn.write_pos = 0;
                    } else {
                        conn.write_buf.extend_from_slice(&out);
                    }
                    flush_write(conn)?;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(true),
            Err(e) => return Err(e.into()),
        }
    }
}

fn flush_write(conn: &mut Conn) -> io::Result<()> {
    while conn.write_pos < conn.write_buf.len() {
        match conn.stream.write(&conn.write_buf[conn.write_pos..]) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::WriteZero, "write returned 0")),
            Ok(n) => conn.write_pos += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
            Err(e) => return Err(e),
        }
    }
    conn.write_buf.clear();
    conn.write_pos = 0;
    Ok(())
}

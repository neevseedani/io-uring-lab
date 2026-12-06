//! io_uring backend (Linux only).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use io_uring::{opcode, types, IoUring};
use libc::{self, sockaddr_storage, socklen_t};

use crate::protocol::{drain_echo, drain_http, Protocol};
use crate::stats::Stats;

const LISTEN_BACKLOG: i32 = 1024;
const BUF_SIZE: usize = 4096;

enum Op {
    Accept,
    Recv { fd: RawFd },
    Send { fd: RawFd },
}

struct Conn {
    fd: OwnedFd,
    read_buf: Vec<u8>,
    write_buf: Vec<u8>,
    write_pos: usize,
    recv_scratch: Vec<u8>,
    /// True while a recv SQE is outstanding.
    recv_inflight: bool,
    /// True while a send SQE is outstanding.
    send_inflight: bool,
}

impl Conn {
    fn new(fd: OwnedFd) -> Self {
        Self {
            fd,
            read_buf: Vec::with_capacity(BUF_SIZE),
            write_buf: Vec::new(),
            write_pos: 0,
            recv_scratch: vec![0u8; BUF_SIZE],
            recv_inflight: false,
            send_inflight: false,
        }
    }

    fn pending_write(&self) -> bool {
        self.write_pos < self.write_buf.len()
    }
}

pub fn run(addr: SocketAddr, protocol: Protocol, stats: Arc<Stats>) -> Result<()> {
    let listen_fd = bind_listen(addr)?;
    eprintln!("io_uring listening on {addr} protocol={protocol}");

    let mut ring = IoUring::new(256).context("create io_uring")?;
    let mut user_data: HashMap<u64, Op> = HashMap::new();
    let mut conns: HashMap<RawFd, Conn> = HashMap::new();
    let mut next_ud: u64 = 1;

    // Accept buffer kept alive for the duration of each accept SQE.
    let mut accept_addr: sockaddr_storage = unsafe { std::mem::zeroed() };
    let mut accept_len: socklen_t = std::mem::size_of::<sockaddr_storage>() as socklen_t;

    push_accept(
        &mut ring,
        &mut user_data,
        &mut next_ud,
        listen_fd.as_raw_fd(),
        &mut accept_addr,
        &mut accept_len,
    )?;

    loop {
        ring.submit_and_wait(1).context("submit_and_wait")?;
        let mut completions = Vec::new();
        for cqe in ring.completion() {
            completions.push((cqe.user_data(), cqe.result()));
        }

        for (ud, result) in completions {
            let op = user_data.remove(&ud).context("missing user_data")?;
            match op {
                Op::Accept => {
                    if result < 0 {
                        eprintln!("accept failed: {}", -result);
                    } else {
                        let fd = result as RawFd;
                        set_nodelay(fd)?;
                        stats.record_connection();
                        let conn = Conn::new(unsafe { OwnedFd::from_raw_fd(fd) });
                        conns.insert(fd, conn);
                        push_recv(&mut ring, &mut user_data, &mut next_ud, &mut conns, fd)?;
                    }
                    // Re-arm accept.
                    push_accept(
                        &mut ring,
                        &mut user_data,
                        &mut next_ud,
                        listen_fd.as_raw_fd(),
                        &mut accept_addr,
                        &mut accept_len,
                    )?;
                }
                Op::Recv { fd } => {
                    let Some(conn) = conns.get_mut(&fd) else {
                        continue;
                    };
                    conn.recv_inflight = false;
                    if result <= 0 {
                        close_conn(&mut conns, fd);
                        continue;
                    }
                    let n = result as usize;
                    let chunk = conn.recv_scratch[..n].to_vec();
                    conn.read_buf.extend_from_slice(&chunk);

                    let mut out = Vec::new();
                    let drain_result = match protocol {
                        Protocol::Echo => drain_echo(&mut conn.read_buf, &mut out, &stats),
                        Protocol::Http => drain_http(&mut conn.read_buf, &mut out, &stats),
                    };
                    if let Err(e) = drain_result {
                        eprintln!("protocol error: {e}");
                        close_conn(&mut conns, fd);
                        continue;
                    }
                    if !out.is_empty() {
                        if conn.write_pos >= conn.write_buf.len() {
                            conn.write_buf = out;
                            conn.write_pos = 0;
                        } else {
                            conn.write_buf.extend_from_slice(&out);
                        }
                    }
                    // Schedule send if needed, then next recv.
                    if conn.pending_write() && !conn.send_inflight {
                        push_send(&mut ring, &mut user_data, &mut next_ud, &mut conns, fd)?;
                    }
                    if let Some(c) = conns.get_mut(&fd) {
                        if !c.recv_inflight {
                            push_recv(&mut ring, &mut user_data, &mut next_ud, &mut conns, fd)?;
                        }
                    }
                }
                Op::Send { fd } => {
                    let Some(conn) = conns.get_mut(&fd) else {
                        continue;
                    };
                    conn.send_inflight = false;
                    if result < 0 {
                        eprintln!("send failed: {}", -result);
                        close_conn(&mut conns, fd);
                        continue;
                    }
                    conn.write_pos += result as usize;
                    if conn.write_pos >= conn.write_buf.len() {
                        conn.write_buf.clear();
                        conn.write_pos = 0;
                    }
                    if conn.pending_write() {
                        push_send(&mut ring, &mut user_data, &mut next_ud, &mut conns, fd)?;
                    }
                }
            }
        }
    }
}

fn close_conn(conns: &mut HashMap<RawFd, Conn>, fd: RawFd) {
    conns.remove(&fd);
}

fn push_accept(
    ring: &mut IoUring,
    user_data: &mut HashMap<u64, Op>,
    next_ud: &mut u64,
    listen_fd: RawFd,
    addr: &mut sockaddr_storage,
    addr_len: &mut socklen_t,
) -> Result<()> {
    let ud = *next_ud;
    *next_ud += 1;
    let entry = opcode::Accept::new(types::Fd(listen_fd), addr as *mut _ as *mut _, addr_len)
        .build()
        .user_data(ud);
    unsafe {
        ring.submission().push(&entry).context("push accept")?;
    }
    user_data.insert(ud, Op::Accept);
    Ok(())
}

fn push_recv(
    ring: &mut IoUring,
    user_data: &mut HashMap<u64, Op>,
    next_ud: &mut u64,
    conns: &mut HashMap<RawFd, Conn>,
    fd: RawFd,
) -> Result<()> {
    let conn = conns.get_mut(&fd).context("recv missing conn")?;
    if conn.recv_inflight {
        return Ok(());
    }
    let ud = *next_ud;
    *next_ud += 1;
    let ptr = conn.recv_scratch.as_mut_ptr();
    let len = conn.recv_scratch.len();
    let entry = opcode::Recv::new(types::Fd(fd), ptr, len as u32)
        .build()
        .user_data(ud);
    unsafe {
        ring.submission().push(&entry).context("push recv")?;
    }
    conn.recv_inflight = true;
    user_data.insert(ud, Op::Recv { fd });
    Ok(())
}

fn push_send(
    ring: &mut IoUring,
    user_data: &mut HashMap<u64, Op>,
    next_ud: &mut u64,
    conns: &mut HashMap<RawFd, Conn>,
    fd: RawFd,
) -> Result<()> {
    let conn = conns.get_mut(&fd).context("send missing conn")?;
    if conn.send_inflight || !conn.pending_write() {
        return Ok(());
    }
    let ud = *next_ud;
    *next_ud += 1;
    let slice = &conn.write_buf[conn.write_pos..];
    let entry = opcode::Send::new(types::Fd(fd), slice.as_ptr(), slice.len() as u32)
        .build()
        .user_data(ud);
    unsafe {
        ring.submission().push(&entry).context("push send")?;
    }
    conn.send_inflight = true;
    user_data.insert(ud, Op::Send { fd });
    Ok(())
}

fn bind_listen(addr: SocketAddr) -> Result<OwnedFd> {
    let domain = match addr {
        SocketAddr::V4(_) => libc::AF_INET,
        SocketAddr::V6(_) => libc::AF_INET6,
    };
    let fd = unsafe { libc::socket(domain, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        bail!("socket: {}", std::io::Error::last_os_error());
    }
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    let yes: libc::c_int = 1;
    unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            &yes as *const _ as *const _,
            std::mem::size_of_val(&yes) as socklen_t,
        );
    }

    match addr {
        SocketAddr::V4(a) => {
            let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
            sa.sin_family = libc::AF_INET as _;
            sa.sin_port = a.port().to_be();
            sa.sin_addr.s_addr = u32::from(*a.ip()).to_be();
            let rc = unsafe {
                libc::bind(
                    fd.as_raw_fd(),
                    &sa as *const _ as *const libc::sockaddr,
                    std::mem::size_of_val(&sa) as socklen_t,
                )
            };
            if rc < 0 {
                bail!("bind: {}", std::io::Error::last_os_error());
            }
        }
        SocketAddr::V6(a) => {
            let mut sa: libc::sockaddr_in6 = unsafe { std::mem::zeroed() };
            sa.sin6_family = libc::AF_INET6 as _;
            sa.sin6_port = a.port().to_be();
            sa.sin6_addr.s6_addr = a.ip().octets();
            let rc = unsafe {
                libc::bind(
                    fd.as_raw_fd(),
                    &sa as *const _ as *const libc::sockaddr,
                    std::mem::size_of_val(&sa) as socklen_t,
                )
            };
            if rc < 0 {
                bail!("bind: {}", std::io::Error::last_os_error());
            }
        }
    }

    let rc = unsafe { libc::listen(fd.as_raw_fd(), LISTEN_BACKLOG) };
    if rc < 0 {
        bail!("listen: {}", std::io::Error::last_os_error());
    }
    Ok(fd)
}

fn set_nodelay(fd: RawFd) -> Result<()> {
    let yes: libc::c_int = 1;
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_NODELAY,
            &yes as *const _ as *const _,
            std::mem::size_of_val(&yes) as socklen_t,
        )
    };
    if rc < 0 {
        bail!("TCP_NODELAY: {}", std::io::Error::last_os_error());
    }
    Ok(())
}

// Silence unused IntoRawFd import warning on some rustc versions by referencing it.
#[allow(dead_code)]
fn _into_raw(fd: OwnedFd) -> RawFd {
    fd.into_raw_fd()
}

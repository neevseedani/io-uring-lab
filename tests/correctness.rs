//! Framing and HTTP correctness tests (no io_uring required).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use io_uring_lab::protocol::echo_response;

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

struct Server {
    child: Child,
    addr: SocketAddr,
}

impl Server {
    fn spawn(backend: &str, protocol: &str) -> Self {
        let port = free_port();
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_server"))
            .args([
                "--addr",
                &addr.to_string(),
                "--backend",
                backend,
                "--protocol",
                protocol,
                "--workers",
                "2",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn server");
        wait_for_port(addr);
        Self { child, addr }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn wait_for_port(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if TcpStream::connect_timeout(&addr, Duration::from_millis(50)).is_ok() {
            // Give the accept loop a moment after the first connect attempt
            // (connection may have been refused mid-bind).
            thread::sleep(Duration::from_millis(20));
            if TcpStream::connect_timeout(&addr, Duration::from_millis(50)).is_ok() {
                return;
            }
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("server did not accept on {addr}");
}

fn connect(addr: SocketAddr) -> TcpStream {
    let mut last = None;
    for _ in 0..20 {
        match TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
            Ok(s) => {
                s.set_nodelay(true).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                s.set_write_timeout(Some(Duration::from_secs(2))).unwrap();
                return s;
            }
            Err(e) => {
                last = Some(e);
                thread::sleep(Duration::from_millis(25));
            }
        }
    }
    panic!("connect failed: {last:?}");
}

#[test]
fn threads_echo_framing() {
    let srv = Server::spawn("threads", "echo");
    let mut stream = connect(srv.addr);
    let payload = b"frame-me";
    let req = echo_response(payload);
    stream.write_all(&req).unwrap();
    let mut buf = vec![0u8; req.len()];
    stream.read_exact(&mut buf).unwrap();
    assert_eq!(buf, req);
}

#[test]
fn readiness_echo_framing() {
    let srv = Server::spawn("readiness", "echo");
    let mut stream = connect(srv.addr);
    let payload = b"kqueue-or-epoll";
    let req = echo_response(payload);
    stream.write_all(&req).unwrap();
    let mut buf = vec![0u8; req.len()];
    stream.read_exact(&mut buf).unwrap();
    assert_eq!(buf, req);
}

#[test]
fn threads_http_root_and_stats() {
    let srv = Server::spawn("threads", "http");
    let mut stream = connect(srv.addr);

    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
        .unwrap();
    let resp = read_http(&mut stream);
    assert!(resp.contains("200 OK"), "{resp}");
    assert!(resp.contains("ok\n"), "{resp}");

    stream
        .write_all(b"GET /stats HTTP/1.1\r\nHost: t\r\n\r\n")
        .unwrap();
    let stats = read_http(&mut stream);
    assert!(stats.contains("200 OK"), "{stats}");
    assert!(stats.contains("connections="), "{stats}");
    assert!(stats.contains("requests="), "{stats}");
}

#[test]
fn readiness_http_root_and_stats() {
    let srv = Server::spawn("readiness", "http");
    let mut stream = connect(srv.addr);

    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: t\r\n\r\n")
        .unwrap();
    let resp = read_http(&mut stream);
    assert!(resp.contains("200 OK"), "{resp}");
    assert!(resp.contains("ok\n"), "{resp}");

    stream
        .write_all(b"GET /stats HTTP/1.1\r\nHost: t\r\n\r\n")
        .unwrap();
    let stats = read_http(&mut stream);
    assert!(stats.contains("connections="), "{stats}");
}

#[test]
fn threads_echo_pipelined() {
    let srv = Server::spawn("threads", "echo");
    let mut stream = connect(srv.addr);
    let a = echo_response(b"one");
    let b = echo_response(b"two");
    let mut combined = a.clone();
    combined.extend_from_slice(&b);
    stream.write_all(&combined).unwrap();
    let mut buf = vec![0u8; combined.len()];
    stream.read_exact(&mut buf).unwrap();
    assert_eq!(buf, combined);
}

#[test]
fn io_uring_rejected_or_runs() {
    // On non-Linux, the server must exit with a clear error. On Linux, a
    // quick echo round-trip should succeed.
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let mut child = Command::new(env!("CARGO_BIN_EXE_server"))
        .args([
            "--addr",
            &addr,
            "--backend",
            "io_uring",
            "--protocol",
            "echo",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn");

    if cfg!(target_os = "linux") {
        let addr: SocketAddr = addr.parse().unwrap();
        wait_for_port(addr);
        let mut stream = connect(addr);
        let req = echo_response(b"uring");
        stream.write_all(&req).unwrap();
        let mut buf = vec![0u8; req.len()];
        stream.read_exact(&mut buf).unwrap();
        assert_eq!(buf, req);
        let _ = child.kill();
        let _ = child.wait();
    } else {
        let status = child.wait().expect("wait");
        assert!(!status.success(), "io_uring should fail off Linux");
    }
}

fn read_http(stream: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if Instant::now() > deadline {
            break;
        }
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let end = end + 4;
                    if let Ok(header) = std::str::from_utf8(&buf[..end]) {
                        if let Some(line) = header
                            .lines()
                            .find(|l| l.to_ascii_lowercase().starts_with("content-length:"))
                        {
                            if let Ok(cl) = line.split(':').nth(1).unwrap().trim().parse::<usize>()
                            {
                                if buf.len() >= end + cl {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut => break,
            Err(_) => break,
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

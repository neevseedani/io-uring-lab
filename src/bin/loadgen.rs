//! In-tree load generator for echo and HTTP protocols.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use clap::Parser;
use io_uring_lab::protocol::echo_response;

#[derive(Parser, Debug)]
#[command(
    name = "loadgen",
    about = "Measure latency and throughput against the lab server"
)]
struct Args {
    #[arg(long, default_value = "127.0.0.1:8080")]
    addr: String,

    /// Protocol: echo | http
    #[arg(long, default_value = "http")]
    protocol: String,

    /// Concurrent client connections / workers.
    #[arg(long, default_value_t = 32)]
    concurrency: usize,

    /// Total requests across all workers.
    #[arg(long, default_value_t = 20_000)]
    requests: usize,

    /// Echo payload size in bytes (echo protocol only).
    #[arg(long, default_value_t = 64)]
    payload: usize,

    /// Warmup requests discarded from latency stats.
    #[arg(long, default_value_t = 500)]
    warmup: usize,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let addr: SocketAddr = args.addr.parse().context("parse --addr")?;
    let protocol = args.protocol.as_str();
    if protocol != "echo" && protocol != "http" {
        bail!("unknown protocol {:?}", args.protocol);
    }

    let concurrency = args.concurrency.max(1);
    let per_worker = (args.requests / concurrency).max(1);
    let warmup_per = args.warmup / concurrency;

    let latencies = Arc::new(std::sync::Mutex::new(Vec::with_capacity(args.requests)));
    let errors = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicU64::new(0));

    let start = Instant::now();
    let mut handles = Vec::with_capacity(concurrency);

    for _ in 0..concurrency {
        let protocol = protocol.to_string();
        let latencies = Arc::clone(&latencies);
        let errors = Arc::clone(&errors);
        let done = Arc::clone(&done);
        let payload = args.payload;
        handles.push(thread::spawn(move || {
            if let Err(e) = worker(
                addr, &protocol, per_worker, warmup_per, payload, &latencies, &errors, &done,
            ) {
                eprintln!("worker error: {e:#}");
                errors.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    for h in handles {
        let _ = h.join();
    }
    let elapsed = start.elapsed();

    let mut samples = latencies.lock().unwrap().clone();
    samples.sort_by(|a, b| a.total_cmp(b));
    let n = samples.len();
    if n == 0 {
        bail!(
            "no successful samples (errors={})",
            errors.load(Ordering::Relaxed)
        );
    }

    let p50 = percentile(&samples, 50.0);
    let p99 = percentile(&samples, 99.0);
    let p999 = percentile(&samples, 99.9);
    let total = done.load(Ordering::Relaxed);
    let err = errors.load(Ordering::Relaxed);
    let secs = elapsed.as_secs_f64().max(1e-9);
    let rps = total as f64 / secs;

    println!("protocol={protocol} concurrency={concurrency} requests={total} errors={err}");
    println!("elapsed_s={:.3} throughput_rps={:.0}", secs, rps);
    println!("latency_us p50={:.0} p99={:.0} p999={:.0}", p50, p99, p999);

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn worker(
    addr: SocketAddr,
    protocol: &str,
    requests: usize,
    warmup: usize,
    payload_len: usize,
    latencies: &Arc<std::sync::Mutex<Vec<f64>>>,
    errors: &AtomicU64,
    done: &AtomicU64,
) -> Result<()> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(5))
        .with_context(|| format!("connect {addr}"))?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    stream.set_write_timeout(Some(Duration::from_secs(5)))?;

    let echo_payload = vec![b'x'; payload_len];
    let echo_req = echo_response(&echo_payload); // same framing as request
    let http_req = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";

    let mut local = Vec::with_capacity(requests);
    let mut read_buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 8192];

    for i in 0..requests {
        let t0 = Instant::now();
        match protocol {
            "echo" => {
                stream.write_all(&echo_req)?;
                let expect = echo_req.len();
                read_exact_len(&mut stream, &mut read_buf, &mut tmp, expect)?;
                if read_buf[..expect] != echo_req[..] {
                    errors.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }
            "http" => {
                stream.write_all(http_req)?;
                read_http_response(&mut stream, &mut read_buf, &mut tmp)?;
                if !read_buf.windows(3).any(|w| w == b"ok\n") {
                    errors.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            }
            _ => unreachable!(),
        }
        let us = t0.elapsed().as_secs_f64() * 1_000_000.0;
        if i >= warmup {
            local.push(us);
        }
        done.fetch_add(1, Ordering::Relaxed);
    }

    latencies.lock().unwrap().extend(local);
    Ok(())
}

fn read_exact_len(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    tmp: &mut [u8],
    expect: usize,
) -> Result<()> {
    buf.clear();
    while buf.len() < expect {
        let n = stream.read(tmp)?;
        if n == 0 {
            bail!("eof before {expect} bytes");
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Ok(())
}

fn read_http_response(stream: &mut TcpStream, buf: &mut Vec<u8>, tmp: &mut [u8]) -> Result<()> {
    buf.clear();
    loop {
        let n = stream.read(tmp)?;
        if n == 0 {
            bail!("eof before complete http response");
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(header_end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let header_end = header_end + 4;
            let header = std::str::from_utf8(&buf[..header_end]).unwrap_or("");
            let mut content_len = None;
            for line in header.lines() {
                let lower = line.to_ascii_lowercase();
                if let Some(v) = lower.strip_prefix("content-length:") {
                    content_len = v.trim().parse::<usize>().ok();
                }
            }
            let Some(cl) = content_len else {
                // No content-length; treat headers-only as done if we saw status.
                if header.starts_with("HTTP/") {
                    return Ok(());
                }
                continue;
            };
            if buf.len() >= header_end + cl {
                return Ok(());
            }
        }
    }
}

fn percentile(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = (pct / 100.0) * (sorted.len() as f64 - 1.0);
    let lo = rank.floor() as usize;
    let hi = rank.ceil() as usize;
    if lo == hi {
        sorted[lo]
    } else {
        let w = rank - lo as f64;
        sorted[lo] * (1.0 - w) + sorted[hi] * w
    }
}

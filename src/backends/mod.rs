//! Server backends: threads, readiness (epoll/kqueue), and io_uring.

mod readiness;
mod threads;

#[cfg(target_os = "linux")]
mod uring;

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{bail, Result};

use crate::protocol::Protocol;
use crate::stats::Stats;

/// Which I/O strategy to use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Backend {
    Threads,
    Readiness,
    IoUring,
}

impl Backend {
    pub fn as_str(self) -> &'static str {
        match self {
            Backend::Threads => "threads",
            Backend::Readiness => "readiness",
            Backend::IoUring => "io_uring",
        }
    }

    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "threads" => Ok(Backend::Threads),
            "readiness" | "epoll" | "kqueue" => Ok(Backend::Readiness),
            "io_uring" | "uring" => Ok(Backend::IoUring),
            other => bail!("unknown backend {other:?}; expected threads|readiness|io_uring"),
        }
    }
}

/// Run the selected backend until the process is killed.
pub fn run(backend: Backend, addr: SocketAddr, protocol: Protocol, workers: usize) -> Result<()> {
    let stats = Arc::new(Stats::new());
    match backend {
        Backend::Threads => threads::run(addr, protocol, workers, stats),
        Backend::Readiness => readiness::run(addr, protocol, stats),
        Backend::IoUring => {
            #[cfg(target_os = "linux")]
            {
                uring::run(addr, protocol, stats)
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (addr, protocol, stats);
                bail!(
                    "io_uring is Linux-only; on this platform use --backend threads or --backend readiness"
                );
            }
        }
    }
}

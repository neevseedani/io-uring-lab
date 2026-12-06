# io-uring-lab

Same length-prefixed echo and tiny HTTP/1.1 server built three ways: blocking thread pool, readiness (epoll / kqueue), and io_uring - with measured tail latency.

## Results

HTTP `GET /`, 40k requests (1k warmup discarded), release builds. Latency in microseconds.

### Apple M4, arm64, macOS 26.6.2

| Backend | Concurrency | Throughput rps | p50 us | p99 us | p999 us |
|---|---:|---:|---:|---:|---:|
| threads (4 workers) | 1 | 77634 | 12 | 21 | 46 |
| threads (4 workers) | 32 | 142493 | 24 | 63 | 99 |
| threads (4 workers) | 128 | 135862 | 26 | 65 | 110 |
| readiness (kqueue) | 1 | 73647 | 12 | 21 | 54 |
| readiness (kqueue) | 32 | 184027 | 160 | 304 | 331 |
| readiness (kqueue) | 128 | 172538 | 672 | 1837 | 2422 |

Echo, 64-byte payload, concurrency 32, same machine:

| Backend | Throughput rps | p50 us | p99 us | p999 us |
|---|---:|---:|---:|---:|
| threads (4 workers) | 124654 | 29 | 67 | 115 |
| readiness (kqueue) | 156521 | 191 | 300 | 335 |

### Linux / io_uring

| Backend | Concurrency | Throughput rps | p50 us | p99 us | p999 us |
|---|---:|---:|---:|---:|---:|
| threads | TBD | TBD | TBD | TBD | TBD |
| readiness (epoll) | TBD | TBD | TBD | TBD | TBD |
| io_uring | TBD | TBD | TBD | TBD | TBD |

No Linux host was available for this run. io_uring numbers are left TBD on purpose - not invented. On macOS, `--backend io_uring` exits with a clear error; CI still builds and tests threads + readiness on both OSes, and exercises io_uring on Linux runners only.

### Why the backends differ

- **threads**: each connection is handled with blocking `read`/`write` on a worker. Under load, work spreads across cores, so p99 stays low on this M4. The cost is more syscalls and context switches per byte of progress.
- **readiness (kqueue here, epoll on Linux)**: one event loop multiplexes many sockets. At concurrency 1 it matches threads. At 32-128 it pushes higher aggregate rps on this machine, but a single thread serializes completion, so queueing shows up as much higher p50/p99.
- **io_uring (Linux)**: submissions and completions batch through a ring, cutting syscall overhead versus readiness. Expect the largest gain when the workload is syscall-bound (many small ops). Measure on Linux before drawing conclusions; rows above stay TBD until that run exists.

## Run

```bash
# Prefer MacOSX26 SDK on this machine if the default linker fails:
# export SDKROOT=/Library/Developer/CommandLineTools/SDKs/MacOSX26.sdk

cargo build --release

# HTTP server (threads | readiness | io_uring)
./target/release/server --addr 127.0.0.1:8080 --backend threads --protocol http --workers 4
./target/release/server --addr 127.0.0.1:8080 --backend readiness --protocol http

# Loadgen
./target/release/loadgen --addr 127.0.0.1:8080 --protocol http --concurrency 32 --requests 40000

# Echo
./target/release/server --addr 127.0.0.1:8080 --backend readiness --protocol echo
./target/release/loadgen --addr 127.0.0.1:8080 --protocol echo --concurrency 32 --payload 64
```

Tests (no io_uring required on macOS):

```bash
cargo test --all-targets
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

## Layout

```
src/
  lib.rs              shared exports
  protocol.rs         length-prefixed echo + HTTP/1.1 GET / and GET /stats
  stats.rs            connection / request counters
  backends/
    mod.rs            backend selection
    threads.rs        thread pool + blocking sockets
    readiness.rs      mio poll (kqueue / epoll)
    uring.rs          io_uring (Linux only)
  bin/server.rs       server CLI
  bin/loadgen.rs      in-tree load generator (p50 / p99 / p999)
tests/correctness.rs  framing + HTTP checks for threads and readiness
.github/workflows/ci.yml
```

## Protocol notes

- **echo**: 4-byte big-endian length + payload; reply mirrors the frame. Max payload 64 KiB.
- **http**: `GET /` returns `ok\n`; `GET /stats` returns plain-text `connections=` / `requests=` counters. Keep-alive is supported.

# io-uring-lab brief

Same echo / tiny HTTP server built three ways: threads, epoll (or kqueue on macOS), and io_uring - with real tail-latency numbers.

## Scope
- Protocol: length-prefixed echo and a minimal HTTP/1.1 `GET /` + `GET /stats` (plain text).
- Backends: (1) thread-per-connection or thread pool + blocking sockets, (2) single-threaded or multi-threaded readiness (epoll on Linux, kqueue on macOS), (3) io_uring on Linux only (skip or stub on macOS CI with a clear note).
- Loadgen in-tree or scripted (`wrk` / custom): report p50 / p99 / p999 latency and throughput at a few concurrencies.
- Correctness tests for framing and HTTP responses without needing io_uring.
- README explains why each backend behaves differently under load. Real numbers with machine noted (Linux for io_uring; macOS for threads + kqueue).

## Done when
Tests pass on Linux and macOS CI; README has results table from real runs (Linux host for io_uring rows - if no Linux box locally, leave those rows TBD with a clear note and still ship threads/kqueue numbers from this Mac); how to run; layout. No invented numbers. Do not rent cloud VMs without asking.

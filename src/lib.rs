//! Shared protocol and server backends for io-uring-lab.

pub mod backends;
pub mod protocol;
pub mod stats;

pub use backends::{run, Backend};
pub use protocol::{echo_response, handle_http, parse_http_request, Protocol};
pub use stats::Stats;

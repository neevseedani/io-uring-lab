//! Length-prefixed echo and minimal HTTP/1.1 handling.

use std::fmt;

use crate::stats::Stats;

/// Wire protocol the server speaks on a given bind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    /// 4-byte big-endian length followed by payload; reply mirrors the frame.
    Echo,
    /// HTTP/1.1 GET / and GET /stats only.
    Http,
}

impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Protocol::Echo => "echo",
            Protocol::Http => "http",
        }
    }
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Maximum echo payload accepted (keeps memory bounded under load).
pub const MAX_ECHO_PAYLOAD: usize = 64 * 1024;

/// Encode a length-prefixed echo response for `payload`.
pub fn echo_response(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Try to parse one complete echo frame from `buf`.
/// Returns `(payload, bytes_consumed)` or `None` if more data is needed.
/// Returns `Err` on a length that exceeds `MAX_ECHO_PAYLOAD`.
pub fn try_parse_echo(buf: &[u8]) -> Result<Option<(&[u8], usize)>, &'static str> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if len > MAX_ECHO_PAYLOAD {
        return Err("echo payload too large");
    }
    if buf.len() < 4 + len {
        return Ok(None);
    }
    Ok(Some((&buf[4..4 + len], 4 + len)))
}

/// Parsed HTTP request line + whether the full request headers are present.
#[derive(Debug, PartialEq, Eq)]
pub struct HttpRequest<'a> {
    pub method: &'a str,
    pub path: &'a str,
}

/// Parse the request line from a buffer that already contains `\r\n\r\n`.
pub fn parse_http_request(buf: &[u8]) -> Result<HttpRequest<'_>, &'static str> {
    let text = std::str::from_utf8(buf).map_err(|_| "non-utf8 http")?;
    let line_end = text.find("\r\n").ok_or("missing request line")?;
    let line = &text[..line_end];
    let mut parts = line.split_whitespace();
    let method = parts.next().ok_or("missing method")?;
    let path = parts.next().ok_or("missing path")?;
    let _version = parts.next().ok_or("missing version")?;
    Ok(HttpRequest { method, path })
}

/// True when `buf` contains a complete HTTP header block.
pub fn http_headers_complete(buf: &[u8]) -> bool {
    find_header_end(buf).is_some()
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4)
}

/// Build an HTTP/1.1 response for a parsed request, updating `stats`.
pub fn handle_http(req: &HttpRequest<'_>, stats: &Stats) -> Vec<u8> {
    stats.record_request();
    match (req.method, req.path) {
        ("GET", "/") => http_response(200, "OK", b"ok\n"),
        ("GET", "/stats") => {
            let body = format!(
                "connections={}\nrequests={}\n",
                stats.connections(),
                stats.requests()
            );
            http_response(200, "OK", body.as_bytes())
        }
        ("GET", _) => http_response(404, "Not Found", b"not found\n"),
        _ => http_response(405, "Method Not Allowed", b"method not allowed\n"),
    }
}

fn http_response(status: u16, reason: &str, body: &[u8]) -> Vec<u8> {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
        body.len()
    );
    let mut out = Vec::with_capacity(header.len() + body.len());
    out.extend_from_slice(header.as_bytes());
    out.extend_from_slice(body);
    out
}

/// Process as many complete echo frames as possible from `buf`, appending
/// responses to `out`. Drains consumed bytes from the front of `buf`.
pub fn drain_echo(buf: &mut Vec<u8>, out: &mut Vec<u8>, stats: &Stats) -> Result<(), &'static str> {
    loop {
        match try_parse_echo(buf)? {
            None => break,
            Some((payload, consumed)) => {
                stats.record_request();
                out.extend_from_slice(&echo_response(payload));
                buf.drain(..consumed);
            }
        }
    }
    Ok(())
}

/// Process as many complete HTTP requests as possible from `buf`.
pub fn drain_http(buf: &mut Vec<u8>, out: &mut Vec<u8>, stats: &Stats) -> Result<(), &'static str> {
    while let Some(end) = find_header_end(buf) {
        let req = parse_http_request(&buf[..end])?;
        out.extend_from_slice(&handle_http(&req, stats));
        buf.drain(..end);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::Stats;

    #[test]
    fn echo_roundtrip_frame() {
        let payload = b"hello";
        let frame = echo_response(payload);
        let parsed = try_parse_echo(&frame).unwrap().unwrap();
        assert_eq!(parsed.0, payload);
        assert_eq!(parsed.1, frame.len());
    }

    #[test]
    fn echo_rejects_huge() {
        let mut frame = (MAX_ECHO_PAYLOAD as u32 + 1).to_be_bytes().to_vec();
        frame.extend_from_slice(&[0u8; 8]);
        assert!(try_parse_echo(&frame).is_err());
    }

    #[test]
    fn http_root_and_stats() {
        let stats = Stats::new();
        stats.record_connection();
        let root = parse_http_request(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let resp = handle_http(&root, &stats);
        assert!(std::str::from_utf8(&resp).unwrap().contains("200 OK"));
        assert!(resp.windows(3).any(|w| w == b"ok\n"));

        let st = parse_http_request(b"GET /stats HTTP/1.1\r\nHost: x\r\n\r\n").unwrap();
        let body = handle_http(&st, &stats);
        let text = std::str::from_utf8(&body).unwrap();
        assert!(text.contains("connections=1"));
        assert!(text.contains("requests=2"));
    }
}

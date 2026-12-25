//! Zero-dependency flat JSON helpers and minimal HTTP client for Origin <-> Edge
//! control plane registration and deregistration.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

/// Escape a string for safe embedding inside a JSON double-quoted literal.
pub fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {}
            c => out.push(c),
        }
    }
    out
}

/// Extract a string value for `"key": "value"` from a flat JSON object.
pub fn json_get_str(json: &str, key: &str) -> Option<String> {
    let after_colon = find_key_value_start(json, key)?;
    let rest = after_colon.strip_prefix('"')?;
    let mut out = String::new();
    let mut chars = rest.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                let esc = chars.next()?;
                match esc {
                    '"' => out.push('"'),
                    '\\' => out.push('\\'),
                    '/' => out.push('/'),
                    'n' => out.push('\n'),
                    'r' => out.push('\r'),
                    't' => out.push('\t'),
                    other => out.push(other),
                }
            }
            '"' => return Some(out),
            other => out.push(other),
        }
    }
    None
}

/// Extract an unsigned integer value for `"key": 123` from a flat JSON object.
pub fn json_get_u64(json: &str, key: &str) -> Option<u64> {
    let after_colon = find_key_value_start(json, key)?;
    let digits: String = after_colon
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    if digits.is_empty() {
        return None;
    }
    digits.parse::<u64>().ok()
}

fn find_key_value_start<'a>(json: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("\"{key}\"");
    let mut offset = 0usize;
    while let Some(pos) = json[offset..].find(&needle) {
        let after_key = &json[offset + pos + needle.len()..];
        let trimmed = after_key.trim_start();
        if let Some(after_colon) = trimmed.strip_prefix(':') {
            return Some(after_colon.trim_start());
        }
        offset += pos + needle.len();
    }
    None
}

/// Minimal HTTP/1.1 response returned by `send_control_request`.
#[derive(Debug, Clone)]
pub struct ControlHttpResponse {
    pub status: u16,
    pub body: String,
}

/// Send a synchronous JSON/control HTTP/1.1 request to Origin's control endpoint.
pub fn send_control_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    bearer_token: Option<&str>,
    body: Option<&str>,
    timeout: Duration,
) -> io::Result<ControlHttpResponse> {
    let mut stream = TcpStream::connect_timeout(&addr, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;

    let payload = body.unwrap_or("");
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    if let Some(token) = bearer_token {
        req.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if body.is_some() {
        req.push_str("Content-Type: application/json\r\n");
    }
    req.push_str(&format!("Content-Length: {}\r\n\r\n{payload}", payload.len()));

    stream.write_all(req.as_bytes())?;
    stream.flush()?;

    let mut raw = String::new();
    stream.read_to_string(&mut raw)?;

    let (head, resp_body) = raw.split_once("\r\n\r\n").ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "malformed HTTP response")
    })?;

    let status_line = head.lines().next().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "missing HTTP status line")
    })?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid HTTP status code"))?;

    Ok(ControlHttpResponse {
        status,
        body: resp_body.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flat_json_extractors_parse_strings_and_numbers() {
        let body = r#"{
            "edge_id": 2,
            "relay_addr": "127.0.0.1:11002",
            "whep_url": "http://127.0.0.1:8082",
            "max_viewers": 500
        }"#;

        assert_eq!(json_get_u64(body, "edge_id"), Some(2));
        assert_eq!(json_get_u64(body, "max_viewers"), Some(500));
        assert_eq!(
            json_get_str(body, "relay_addr").as_deref(),
            Some("127.0.0.1:11002")
        );
        assert_eq!(
            json_get_str(body, "whep_url").as_deref(),
            Some("http://127.0.0.1:8082")
        );
        assert_eq!(json_get_u64(body, "missing"), None);
    }

    #[test]
    fn json_escape_handles_quotes_and_backslashes() {
        assert_eq!(json_escape(r#"a"b\c"#), r#"a\"b\\c"#);
    }
}

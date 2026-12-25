//! Minimal non-blocking HTTP/1.1 WHIP / WHEP signaling server backed only by
//! `std::net::TcpListener` (no async runtime or heavy HTTP framework required).
//!
//! Endpoints:
//! - `OPTIONS *` -> `204 No Content` (CORS preflight for browsers)
//! - `GET /health` -> `200 OK` (`{"status":"ok"}`)
//! - `GET /metrics` -> `200 OK` (JSON from `SignalingHandler::metrics_json`)
//! - `POST /{prefix}/{stream_id}` -> `201 Created` (`application/sdp` + `Location`)
//! - `DELETE /{prefix}/{stream_id}/sessions/{session_id}` -> `200 OK` / `404 Not Found`

use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use core_router::StreamId;
use mio::net::{TcpListener, TcpStream};
use mio::{Interest, Registry, Token};

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_BODY_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone)]
pub struct SignalingConfig {
    /// Route prefix without leading/trailing slashes: `"whip"` or `"whep"`.
    pub prefix: String,
    /// Optional `Authorization: Bearer <token>` shared secret.
    pub bearer_token: Option<String>,
    /// Per-accepted-connection read/write timeout so slow clients never stall the loop.
    pub io_timeout: Duration,
    /// Optional HTML page served at `GET /` for zero-CORS local testing.
    pub index_html: Option<&'static str>,
}

impl SignalingConfig {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
            bearer_token: None,
            io_timeout: Duration::from_millis(250),
            index_html: None,
        }
    }

    pub fn with_bearer_token(mut self, token: Option<String>) -> Self {
        self.bearer_token = token;
        self
    }

    pub fn with_index_html(mut self, html: &'static str) -> Self {
        self.index_html = Some(html);
        self
    }
}

/// Callback interface implemented by `OriginRuntime` and `EdgeRuntime`.
pub trait SignalingHandler {
    /// Accept an SDP Offer for `stream` and return `(session_id, answer_sdp)`.
    fn on_offer(&mut self, stream: StreamId, offer_sdp: &str) -> Result<(u64, String), String>;

    /// Terminate an existing session. Returns `true` if found and removed.
    fn on_delete(&mut self, stream: StreamId, session_id: u64) -> bool;

    /// Optional JSON metrics payload served at `GET /metrics`.
    fn metrics_json(&self) -> String {
        "{\"status\":\"ok\"}".to_string()
    }

    /// Optional control-plane hook for `/control/*` routes (authenticated via Bearer token if set).
    /// Return `Some((http_status, reason_phrase, json_body))` to handle the request.
    fn on_control(
        &mut self,
        _method: &str,
        _path: &str,
        _body: &str,
    ) -> Option<(u16, &'static str, String)> {
        None
    }
}

pub struct SignalingServer {
    listener: TcpListener,
    config: SignalingConfig,
}

impl SignalingServer {
    pub fn bind(addr: SocketAddr, config: SignalingConfig) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        Ok(Self { listener, config })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Register the underlying HTTP listener with a `mio::Registry` for zero-sleep
    /// event-driven wakeups.
    pub fn register(&mut self, registry: &Registry, token: Token) -> io::Result<()> {
        registry.register(&mut self.listener, token, Interest::READABLE)
    }

    /// Drain all currently queued HTTP connections without blocking the media loop.
    pub fn poll<H: SignalingHandler>(&self, handler: &mut H) {
        loop {
            match self.listener.accept() {
                Ok((mut stream, _peer)) => {
                    self.handle_connection(&mut stream, handler);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }
    }

    fn handle_connection<H: SignalingHandler>(&self, stream: &mut TcpStream, handler: &mut H) {
        let deadline = Instant::now() + self.config.io_timeout;
        let req = match read_http_request(stream, deadline) {
            Ok(req) => req,
            Err(HttpReadError::PayloadTooLarge) => {
                let _ = write_response(
                    stream,
                    deadline,
                    413,
                    "Payload Too Large",
                    "text/plain",
                    None,
                    "payload too large",
                );
                return;
            }
            Err(_) => {
                let _ = write_response(
                    stream,
                    deadline,
                    400,
                    "Bad Request",
                    "text/plain",
                    None,
                    "malformed http request",
                );
                return;
            }
        };

        let path = req.target.split('?').next().unwrap_or(&req.target);

        if req.method == "OPTIONS" {
            let _ = write_response(stream, deadline, 204, "No Content", "text/plain", None, "");
            return;
        }

        if req.method == "GET" && (path == "/" || path == "/index.html")
            && let Some(html) = self.config.index_html
        {
            let _ = write_response(
                stream,
                deadline,
                200,
                "OK",
                "text/html; charset=utf-8",
                None,
                html,
            );
            return;
        }

        if req.method == "GET" && path == "/health" {
            let _ = write_response(
                stream,
                deadline,
                200,
                "OK",
                "application/json",
                None,
                "{\"status\":\"ok\"}",
            );
            return;
        }

        if req.method == "GET" && path == "/metrics" {
            let body = handler.metrics_json();
            let _ = write_response(stream, deadline, 200, "OK", "application/json", None, &body);
            return;
        }

        if !self.is_authorized(&req.authorization) {
            let _ = write_response(
                stream,
                deadline,
                401,
                "Unauthorized",
                "text/plain",
                None,
                "unauthorized",
            );
            return;
        }

        if path.starts_with("/control")
            && let Some((status, reason, body)) =
                handler.on_control(&req.method, path, &req.body)
        {
            let _ = write_response(
                stream,
                deadline,
                status,
                reason,
                "application/json",
                None,
                &body,
            );
            return;
        }

        let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
        match (req.method.as_str(), segments.as_slice()) {
            ("POST", [prefix, stream_str]) if *prefix == self.config.prefix => {
                let Ok(stream_num) = stream_str.parse::<u64>() else {
                    let _ = write_response(
                        stream,
                        deadline,
                        400,
                        "Bad Request",
                        "text/plain",
                        None,
                        "invalid stream_id",
                    );
                    return;
                };
                match handler.on_offer(StreamId(stream_num), &req.body) {
                    Ok((session_id, answer_sdp)) => {
                        let location = format!(
                            "/{}/{}/sessions/{}",
                            self.config.prefix, stream_num, session_id
                        );
                        let _ = write_response(
                            stream,
                            deadline,
                            201,
                            "Created",
                            "application/sdp",
                            Some(&location),
                            &answer_sdp,
                        );
                    }
                    Err(err) => {
                        let _ = write_response(
                            stream,
                            deadline,
                            400,
                            "Bad Request",
                            "text/plain",
                            None,
                            &err,
                        );
                    }
                }
            }
            ("DELETE", [prefix, stream_str, "sessions", session_str])
                if *prefix == self.config.prefix =>
            {
                let (Ok(stream_num), Ok(session_id)) =
                    (stream_str.parse::<u64>(), session_str.parse::<u64>())
                else {
                    let _ = write_response(
                        stream,
                        deadline,
                        400,
                        "Bad Request",
                        "text/plain",
                        None,
                        "invalid id",
                    );
                    return;
                };
                if handler.on_delete(StreamId(stream_num), session_id) {
                    let _ = write_response(
                        stream,
                        deadline,
                        200,
                        "OK",
                        "text/plain",
                        None,
                        "deleted",
                    );
                } else {
                    let _ = write_response(
                        stream,
                        deadline,
                        404,
                        "Not Found",
                        "text/plain",
                        None,
                        "session not found",
                    );
                }
            }
            _ => {
                let _ = write_response(
                    stream,
                    deadline,
                    404,
                    "Not Found",
                    "text/plain",
                    None,
                    "not found",
                );
            }
        }
    }

    fn is_authorized(&self, header: &Option<String>) -> bool {
        let Some(expected) = &self.config.bearer_token else {
            return true;
        };
        let Some(actual) = header else {
            return false;
        };
        actual
            .strip_prefix("Bearer ")
            .or_else(|| actual.strip_prefix("bearer "))
            .is_some_and(|token| token.trim() == expected.as_str())
    }
}

struct HttpRequest {
    method: String,
    target: String,
    authorization: Option<String>,
    body: String,
}

enum HttpReadError {
    Io,
    Malformed,
    PayloadTooLarge,
}

fn read_with_deadline(stream: &mut TcpStream, buf: &mut [u8], deadline: Instant) -> Result<usize, HttpReadError> {
    loop {
        match stream.read(buf) {
            Ok(n) => return Ok(n),
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::Interrupted => {
                if Instant::now() >= deadline {
                    return Err(HttpReadError::Io);
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(_) => return Err(HttpReadError::Io),
        }
    }
}

fn write_all_with_deadline(stream: &mut TcpStream, mut data: &[u8], deadline: Instant) -> io::Result<()> {
    while !data.is_empty() {
        match stream.write(data) {
            Ok(0) => return Err(io::Error::new(ErrorKind::WriteZero, "closed")),
            Ok(n) => data = &data[n..],
            Err(e) if e.kind() == ErrorKind::WouldBlock || e.kind() == ErrorKind::Interrupted => {
                if Instant::now() >= deadline {
                    return Err(io::Error::new(ErrorKind::TimedOut, "write timeout"));
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn read_http_request(stream: &mut TcpStream, deadline: Instant) -> Result<HttpRequest, HttpReadError> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 2048];
    let header_end;

    loop {
        if let Some(pos) = find_header_end(&buf) {
            header_end = pos;
            break;
        }
        if buf.len() >= MAX_HEADER_BYTES {
            return Err(HttpReadError::PayloadTooLarge);
        }
        let n = read_with_deadline(stream, &mut tmp, deadline)?;
        if n == 0 {
            return Err(HttpReadError::Malformed);
        }
        buf.extend_from_slice(&tmp[..n]);
    }

    let header_text = std::str::from_utf8(&buf[..header_end]).map_err(|_| HttpReadError::Malformed)?;
    let mut lines = header_text.split("\r\n");
    let request_line = lines.next().ok_or(HttpReadError::Malformed)?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().ok_or(HttpReadError::Malformed)?.to_string();
    let target = parts.next().ok_or(HttpReadError::Malformed)?.to_string();

    let mut content_length = 0usize;
    let mut authorization = None;

    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                content_length = value
                    .trim()
                    .parse::<usize>()
                    .map_err(|_| HttpReadError::Malformed)?;
            } else if name.eq_ignore_ascii_case("authorization") {
                authorization = Some(value.trim().to_string());
            }
        }
    }

    if content_length > MAX_BODY_BYTES {
        return Err(HttpReadError::PayloadTooLarge);
    }

    let body_start = header_end + 4;
    while buf.len() < body_start + content_length {
        let n = read_with_deadline(stream, &mut tmp, deadline)?;
        if n == 0 {
            return Err(HttpReadError::Malformed);
        }
        buf.extend_from_slice(&tmp[..n]);
    }

    let body = String::from_utf8(buf[body_start..body_start + content_length].to_vec())
        .map_err(|_| HttpReadError::Malformed)?;

    Ok(HttpRequest {
        method,
        target,
        authorization,
        body,
    })
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn write_response(
    stream: &mut TcpStream,
    deadline: Instant,
    status: u16,
    reason: &str,
    content_type: &str,
    location: Option<&str>,
    body: &str,
) -> io::Result<()> {
    let mut head = format!(
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Private-Network: true\r\n\
         Access-Control-Allow-Methods: GET, POST, DELETE, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type, Authorization\r\n\
         Access-Control-Expose-Headers: Location\r\n\
         Connection: close\r\n",
        body.len()
    );
    if let Some(loc) = location {
        head.push_str(&format!("Location: {loc}\r\n"));
    }
    head.push_str("\r\n");

    write_all_with_deadline(stream, head.as_bytes(), deadline)?;
    if !body.is_empty() {
        write_all_with_deadline(stream, body.as_bytes(), deadline)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    struct MockHandler {
        next_session: u64,
        deleted: Vec<(StreamId, u64)>,
    }

    impl SignalingHandler for MockHandler {
        fn on_offer(&mut self, stream: StreamId, offer_sdp: &str) -> Result<(u64, String), String> {
            self.next_session += 1;
            Ok((
                self.next_session,
                format!("v=0\r\n;answer-for={};len={}", stream.0, offer_sdp.len()),
            ))
        }

        fn on_delete(&mut self, stream: StreamId, session_id: u64) -> bool {
            self.deleted.push((stream, session_id));
            session_id == 1
        }

        fn metrics_json(&self) -> String {
            "{\"active_streams\":1}".to_string()
        }
    }

    fn send_raw_http(addr: SocketAddr, req: &str) -> String {
        let mut client = std::net::TcpStream::connect(addr).expect("connect");
        client.write_all(req.as_bytes()).expect("write");
        let mut out = String::new();
        client.read_to_string(&mut out).expect("read");
        out
    }

    #[test]
    fn whip_post_options_delete_metrics_and_auth() {
        let server = SignalingServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            SignalingConfig::new("whep").with_bearer_token(Some("secret123".into())),
        )
        .expect("bind");
        let addr = server.local_addr().unwrap();

        let mut handler = MockHandler {
            next_session: 0,
            deleted: Vec::new(),
        };

        // 1) OPTIONS preflight succeeds without auth
        let t = thread::spawn(move || {
            send_raw_http(
                addr,
                "OPTIONS /whep/1 HTTP/1.1\r\nHost: localhost\r\n\r\n",
            )
        });
        while !t.is_finished() {
            server.poll(&mut handler);
            thread::sleep(Duration::from_millis(2));
        }
        let resp = t.join().unwrap();
        assert!(resp.starts_with("HTTP/1.1 204 No Content"));
        assert!(resp.contains("Access-Control-Expose-Headers: Location"));

        // 2) POST without token returns 401
        let t = thread::spawn(move || {
            send_raw_http(
                addr,
                "POST /whep/1 HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\n\r\nsdp",
            )
        });
        while !t.is_finished() {
            server.poll(&mut handler);
            thread::sleep(Duration::from_millis(2));
        }
        assert!(t.join().unwrap().starts_with("HTTP/1.1 401 Unauthorized"));

        // 3) POST with valid Bearer token returns 201 + Location + SDP
        let offer = "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n";
        let req = format!(
            "POST /whep/42 HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret123\r\nContent-Type: application/sdp\r\nContent-Length: {}\r\n\r\n{}",
            offer.len(),
            offer
        );
        let t = thread::spawn(move || send_raw_http(addr, &req));
        while !t.is_finished() {
            server.poll(&mut handler);
            thread::sleep(Duration::from_millis(2));
        }
        let resp = t.join().unwrap();
        assert!(resp.starts_with("HTTP/1.1 201 Created"));
        assert!(resp.contains("Location: /whep/42/sessions/1\r\n"));
        assert!(resp.contains(";answer-for=42;"));

        // 4) DELETE session returns 200
        let t = thread::spawn(move || {
            send_raw_http(
                addr,
                "DELETE /whep/42/sessions/1 HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret123\r\n\r\n",
            )
        });
        while !t.is_finished() {
            server.poll(&mut handler);
            thread::sleep(Duration::from_millis(2));
        }
        assert!(t.join().unwrap().starts_with("HTTP/1.1 200 OK"));
        assert_eq!(handler.deleted, vec![(StreamId(42), 1)]);

        // 5) GET /metrics returns JSON
        let t = thread::spawn(move || {
            send_raw_http(addr, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        });
        while !t.is_finished() {
            server.poll(&mut handler);
            thread::sleep(Duration::from_millis(2));
        }
        let resp = t.join().unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"));
        assert!(resp.ends_with("{\"active_streams\":1}"));
    }
}

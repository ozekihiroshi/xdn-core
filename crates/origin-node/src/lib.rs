//! Origin node runtime: ingests WHIP streams via `str0m`, fragments frames
//! into MTU-safe relay datagrams for subscribed downstream Edges, and applies
//! 2nd-stage PLI aggregation before requesting keyframes from publishers.

use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::net::{SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use core_router::{
    CoreMetrics, EdgeId, ForwardTable, FrameReassembler, PliAggregator, StreamId, Target,
    UpstreamAction, decode_pli, fragment_media_frame,
};
use node_kit::{
    SignalingConfig, SignalingHandler, SignalingServer, build_server_rtc, detect_local_ipv4,
    is_h264_keyframe,
};
use str0m::change::SdpOffer;
use str0m::media::{KeyframeRequestKind, MediaData, MediaKind, Mid};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc};

#[derive(Debug, Clone)]
pub struct OriginConfig {
    pub http_bind: SocketAddr,
    pub ingest_udp_bind: SocketAddr,
    /// Optional public UDP address advertised in SDP ICE host candidates.
    /// Defaults to `ingest_udp_bind` (or the OS-assigned local_addr if port 0).
    pub public_udp_addr: Option<SocketAddr>,
    pub relay_udp_bind: SocketAddr,
    pub edges: Vec<(EdgeId, SocketAddr)>,
    pub pli_cooldown: Duration,
    pub bearer_token: Option<String>,
}

impl Default for OriginConfig {
    fn default() -> Self {
        Self {
            http_bind: "127.0.0.1:8080".parse().unwrap(),
            ingest_udp_bind: "0.0.0.0:10000".parse().unwrap(),
            public_udp_addr: None,
            relay_udp_bind: "127.0.0.1:10001".parse().unwrap(),
            edges: vec![(EdgeId(1), "127.0.0.1:11001".parse().unwrap())],
            pli_cooldown: Duration::from_millis(200),
            bearer_token: None,
        }
    }
}

struct PublisherSession {
    session_id: u64,
    rtc: Rtc,
    video_mid: Option<Mid>,
    audio_mid: Option<Mid>,
    next_frame_seq: u32,
}

struct OriginState {
    ingest_sock: UdpSocket,
    public_udp_addr: SocketAddr,
    relay_sock: UdpSocket,
    next_session_id: u64,
    publishers: HashMap<StreamId, PublisherSession>,
    addr_to_stream: HashMap<SocketAddr, StreamId>,
    edges: HashMap<EdgeId, SocketAddr>,
    routes: ForwardTable,
    pli: PliAggregator,
    /// Unused on Origin, kept only so `CoreMetrics::snapshot` reports a uniform schema.
    dummy_reassembler: FrameReassembler,
    frames_fragmented: u64,
    datagrams_relayed: u64,
    frames_dropped_too_large: u64,
    debug: bool,
    udp_rx_logged: u32,
}

impl OriginState {
    fn accept_whip_offer(
        &mut self,
        stream: StreamId,
        offer_sdp: &str,
        now: Instant,
    ) -> Result<(u64, String), String> {
        let mut rtc = build_server_rtc(now);
        let candidate = Candidate::host(self.public_udp_addr, "udp")
            .map_err(|e| format!("invalid host candidate: {e}"))?;
        rtc.add_local_candidate(candidate);

        let offer = SdpOffer::from_sdp_string(offer_sdp)
            .map_err(|e| format!("invalid SDP offer: {e}"))?;
        let answer = rtc
            .sdp_api()
            .accept_offer(offer)
            .map_err(|e| format!("failed to accept WHIP offer: {e}"))?;

        self.next_session_id += 1;
        let session_id = self.next_session_id;

        // Replace any existing publisher for the same stream cleanly.
        self.remove_publisher(stream);

        self.publishers.insert(
            stream,
            PublisherSession {
                session_id,
                rtc,
                video_mid: None,
                audio_mid: None,
                next_frame_seq: 0,
            },
        );

        // Automatically attach all configured downstream Edges to this stream.
        for &edge_id in self.edges.keys() {
            self.routes.subscribe(stream, Target::DownstreamEdge(edge_id));
        }

        // Initial drain captures `Event::MediaAdded` so video_mid / audio_mid are known immediately.
        let _ = self.drain_publisher(stream);

        let answer_sdp = answer.to_sdp_string();
        if self.debug {
            eprintln!(
                "[origin-node][debug] WHIP offer accepted stream={} session={} public_udp={}",
                stream.0, session_id, self.public_udp_addr
            );
            for line in answer_sdp.lines() {
                if line.starts_with("a=candidate:") || line.starts_with("a=ice-") || line.starts_with("m=") || line.starts_with("a=rtpmap:") || line.starts_with("a=fmtp:") {
                    eprintln!("[origin-node][debug] answer: {line}");
                }
            }
        }

        Ok((session_id, answer_sdp))
    }

    fn remove_publisher(&mut self, stream: StreamId) -> bool {
        let existed = self.publishers.remove(&stream).is_some();
        if existed {
            self.addr_to_stream.retain(|_, s| *s != stream);
            self.routes.remove_stream(stream);
            self.pli.remove_stream(stream);
        }
        existed
    }

    fn relay_media(&mut self, stream: StreamId, data: &MediaData) {
        let is_video = data.params.spec().codec.is_video();
        let is_keyframe = is_video && is_h264_keyframe(&data.data);

        let Some(pub_sess) = self.publishers.get_mut(&stream) else {
            return;
        };
        let frame_seq = pub_sess.next_frame_seq;
        pub_sess.next_frame_seq = pub_sess.next_frame_seq.wrapping_add(1);

        let rtp_ts = data.time.numer();
        let clock_rate = data.time.frequency().get();

        let datagrams = match fragment_media_frame(
            stream,
            is_keyframe,
            is_video,
            rtp_ts,
            clock_rate,
            frame_seq,
            &data.data,
        ) {
            Ok(pkts) => pkts,
            Err(_) => {
                self.frames_dropped_too_large += 1;
                return;
            }
        };

        self.frames_fragmented += 1;

        for pkt in &datagrams {
            self.routes.fanout_each(stream, pkt, |target, shared| {
                if let Target::DownstreamEdge(edge_id) = target
                    && let Some(&edge_addr) = self.edges.get(&edge_id)
                {
                    let _ = self.relay_sock.send_to(&shared, edge_addr);
                    self.datagrams_relayed += 1;
                }
            });
        }
    }

    fn request_publisher_keyframe(&mut self, stream: StreamId) {
        let Some(pub_sess) = self.publishers.get_mut(&stream) else {
            return;
        };
        let Some(video_mid) = pub_sess.video_mid else {
            return;
        };
        if let Some(mut writer) = pub_sess.rtc.writer(video_mid) {
            let _ = writer.request_keyframe(None, KeyframeRequestKind::Pli);
        }
    }

    fn drain_publisher(&mut self, stream: StreamId) -> Option<Instant> {
        loop {
            let output = {
                let pub_sess = self.publishers.get_mut(&stream)?;
                match pub_sess.rtc.poll_output() {
                    Ok(out) => out,
                    Err(_) => return None,
                }
            };

            match output {
                Output::Timeout(deadline) => return Some(deadline),
                Output::Transmit(transmit) => {
                    if let Err(err) = self
                        .ingest_sock
                        .send_to(&transmit.contents, transmit.destination)
                        && self.debug
                    {
                        eprintln!(
                            "[origin-node][debug] ingest send_to {} failed: {err}",
                            transmit.destination
                        );
                    }
                }
                Output::Event(event) => match event {
                    Event::Connected => {
                        eprintln!("[origin-node] stream {} publisher connected", stream.0);
                    }
                    Event::IceConnectionStateChange(st) => {
                        if self.debug {
                            eprintln!("[origin-node][debug] stream {} ice={st:?}", stream.0);
                        }
                    }
                    Event::MediaAdded(added) => {
                        if let Some(pub_sess) = self.publishers.get_mut(&stream) {
                            match added.kind {
                                MediaKind::Video => pub_sess.video_mid = Some(added.mid),
                                MediaKind::Audio => pub_sess.audio_mid = Some(added.mid),
                            }
                        }
                    }
                    Event::MediaData(data) => {
                        self.relay_media(stream, &data);
                    }
                    _ => {}
                },
            }
        }
    }

    fn handle_ingest_datagram(&mut self, raw: &[u8], src: SocketAddr, now: Instant) {
        // Use the advertised candidate address as `destination` so `str0m` matches
        // incoming packets even when the socket is bound to `0.0.0.0`.
        let receive = match Receive::new(Protocol::Udp, src, self.public_udp_addr, raw) {
            Ok(r) => r,
            Err(err) => {
                if self.debug && self.udp_rx_logged < 10 {
                    self.udp_rx_logged += 1;
                    eprintln!("[origin-node][debug] Receive::new err from {src} ({}B): {err}", raw.len());
                }
                return;
            }
        };
        let input = Input::Receive(now, receive);

        if let Some(&stream) = self.addr_to_stream.get(&src)
            && let Some(pub_sess) = self.publishers.get_mut(&stream)
            && pub_sess.rtc.accepts(&input)
        {
            let _ = pub_sess.rtc.handle_input(input);
            let _ = self.drain_publisher(stream);
            return;
        }

        // First STUN binding request or NAT rebind: find the publisher that accepts it.
        let matched = self
            .publishers
            .iter()
            .find(|(_, pub_sess)| pub_sess.rtc.accepts(&input))
            .map(|(&stream, _)| stream);

        if self.debug && self.udp_rx_logged < 10 {
            self.udp_rx_logged += 1;
            eprintln!(
                "[origin-node][debug] UDP rx from {src} -> {} ({}B) matched={matched:?}",
                self.public_udp_addr,
                raw.len()
            );
        }

        if let Some(stream) = matched {
            self.addr_to_stream.insert(src, stream);
            if let Some(pub_sess) = self.publishers.get_mut(&stream) {
                let _ = pub_sess.rtc.handle_input(input);
            }
            let _ = self.drain_publisher(stream);
        }
    }

    fn handle_edge_packet(&mut self, raw: &[u8], now: Instant) {
        let Some(stream) = decode_pli(raw) else {
            return;
        };
        if let UpstreamAction::EmitPli { stream } = self.pli.on_pli_request(stream, now) {
            self.request_publisher_keyframe(stream);
            let _ = self.drain_publisher(stream);
        }
    }
}

impl SignalingHandler for OriginState {
    fn on_offer(&mut self, stream: StreamId, offer_sdp: &str) -> Result<(u64, String), String> {
        self.accept_whip_offer(stream, offer_sdp, Instant::now())
    }

    fn on_delete(&mut self, stream: StreamId, session_id: u64) -> bool {
        let matches = self
            .publishers
            .get(&stream)
            .is_some_and(|p| p.session_id == session_id);
        if matches {
            self.remove_publisher(stream)
        } else {
            false
        }
    }

    fn metrics_json(&self) -> String {
        let m = CoreMetrics::snapshot(&self.pli, &self.dummy_reassembler, &self.routes);
        format!(
            "{{\"node\":\"origin\",\"publishers\":{},\"active_streams\":{},\"active_targets\":{},\"frames_fragmented\":{},\"datagrams_relayed\":{},\"frames_dropped_too_large\":{},\"pli_received\":{},\"pli_emitted\":{},\"pli_suppressed\":{}}}",
            self.publishers.len(),
            m.active_streams,
            m.active_targets,
            self.frames_fragmented,
            self.datagrams_relayed,
            self.frames_dropped_too_large,
            m.pli.received,
            m.pli.emitted,
            m.pli.suppressed,
        )
    }
}

pub struct OriginRuntime {
    signaling: SignalingServer,
    state: OriginState,
    recv_buf: Vec<u8>,
}

impl OriginRuntime {
    pub fn bind(config: OriginConfig) -> io::Result<Self> {
        let ingest_sock = UdpSocket::bind(config.ingest_udp_bind)?;
        ingest_sock.set_nonblocking(true)?;
        let bound_ingest = ingest_sock.local_addr()?;
        let public_udp_addr = config.public_udp_addr.unwrap_or_else(|| {
            if bound_ingest.ip().is_unspecified() {
                SocketAddr::from((detect_local_ipv4(), bound_ingest.port()))
            } else {
                bound_ingest
            }
        });

        let relay_sock = UdpSocket::bind(config.relay_udp_bind)?;
        relay_sock.set_nonblocking(true)?;

        let signaling = SignalingServer::bind(
            config.http_bind,
            SignalingConfig::new("whip")
                .with_bearer_token(config.bearer_token)
                .with_index_html(include_str!("../../../web/whip-test.html")),
        )?;

        let edges: HashMap<EdgeId, SocketAddr> = config.edges.into_iter().collect();

        Ok(Self {
            signaling,
            state: OriginState {
                ingest_sock,
                public_udp_addr,
                relay_sock,
                next_session_id: 0,
                publishers: HashMap::new(),
                addr_to_stream: HashMap::new(),
                edges,
                routes: ForwardTable::new(),
                pli: PliAggregator::new(config.pli_cooldown),
                dummy_reassembler: FrameReassembler::new(Duration::from_millis(150)),
                frames_fragmented: 0,
                datagrams_relayed: 0,
                frames_dropped_too_large: 0,
                debug: std::env::var("XDN_DEBUG").is_ok_and(|v| !v.is_empty() && v != "0"),
                udp_rx_logged: 0,
            },
            recv_buf: vec![0u8; 4096],
        })
    }

    pub fn http_addr(&self) -> io::Result<SocketAddr> {
        self.signaling.local_addr()
    }

    pub fn ingest_udp_addr(&self) -> io::Result<SocketAddr> {
        self.state.ingest_sock.local_addr()
    }

    pub fn public_udp_addr(&self) -> SocketAddr {
        self.state.public_udp_addr
    }

    pub fn relay_udp_addr(&self) -> io::Result<SocketAddr> {
        self.state.relay_sock.local_addr()
    }

    /// Dynamically register or update a downstream Edge relay endpoint.
    pub fn register_edge(&mut self, edge_id: EdgeId, relay_addr: SocketAddr) {
        self.state.edges.insert(edge_id, relay_addr);
        let streams: Vec<StreamId> = self.state.publishers.keys().copied().collect();
        for stream in streams {
            self.state
                .routes
                .subscribe(stream, Target::DownstreamEdge(edge_id));
        }
    }

    pub fn metrics(&self) -> CoreMetrics {
        CoreMetrics::snapshot(
            &self.state.pli,
            &self.state.dummy_reassembler,
            &self.state.routes,
        )
    }

    pub fn frames_fragmented(&self) -> u64 {
        self.state.frames_fragmented
    }

    /// Execute one non-blocking tick of signaling, relay PLI, ingest UDP, and timers.
    pub fn step(&mut self, now: Instant) {
        // 1) Non-blocking HTTP WHIP signaling
        self.signaling.poll(&mut self.state);

        // 2) Upstream PLI requests from downstream Edges
        loop {
            match self.state.relay_sock.recv(&mut self.recv_buf) {
                Ok(n) => {
                    let pkt = self.recv_buf[..n].to_vec();
                    self.state.handle_edge_packet(&pkt, now);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }

        // 3) WebRTC UDP packets from WHIP publishers
        loop {
            match self.state.ingest_sock.recv_from(&mut self.recv_buf) {
                Ok((n, src)) => {
                    let pkt = self.recv_buf[..n].to_vec();
                    self.state.handle_ingest_datagram(&pkt, src, now);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }

        // 4) Drive str0m timeouts and prune disconnected sessions
        let streams: Vec<StreamId> = self.state.publishers.keys().copied().collect();
        for stream in streams {
            if let Some(deadline) = self.state.drain_publisher(stream)
                && deadline <= now
            {
                if let Some(pub_sess) = self.state.publishers.get_mut(&stream) {
                    let _ = pub_sess.rtc.handle_input(Input::Timeout(now));
                }
                let _ = self.state.drain_publisher(stream);
            }
            let dead = self
                .state
                .publishers
                .get(&stream)
                .is_some_and(|p| !p.rtc.is_alive());
            if dead {
                self.state.remove_publisher(stream);
            }
        }

        // 5) Flush trailing aggregated PLIs when cooldown expires
        for action in self.state.pli.poll_timeout(now) {
            if let UpstreamAction::EmitPli { stream } = action {
                self.state.request_publisher_keyframe(stream);
                let _ = self.state.drain_publisher(stream);
            }
        }
    }

    pub fn run(&mut self) -> ! {
        let tick = Duration::from_millis(2);
        loop {
            self.step(Instant::now());
            std::thread::sleep(tick);
        }
    }
}

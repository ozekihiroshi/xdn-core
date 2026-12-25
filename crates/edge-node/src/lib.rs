//! Edge node runtime: receives MTU-fragmented UDP relay frames from Origin,
//! reassembles them with `FrameReassembler`, fans out via `str0m` WHEP to local
//! viewers with per-viewer Payload Type mapping, and runs 1st-stage PLI aggregation.

use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use core_router::{
    CoreMetrics, DataReassembler, DataRelayMetrics, EdgeId, ForwardTable, FrameReassembler,
    KeyframeKind, PliAggregator, RELAY_TYPE_DATA, RELAY_TYPE_MEDIA, StreamId, Target,
    UpstreamAction, ViewerId, encode_heartbeat, encode_pli,
};
use mio::net::UdpSocket;
use mio::{Events, Interest, Poll, Token};
use node_kit::{
    SignalingConfig, SignalingHandler, SignalingServer, build_server_rtc, detect_local_ipv4,
    json_escape, send_control_request,
};
use str0m::change::SdpOffer;
use str0m::channel::ChannelId;
use str0m::format::Codec;
use str0m::media::{Frequency, KeyframeRequestKind, MediaKind, MediaTime, Mid, Pt};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, IceConnectionState, Input, Output, Rtc};

#[derive(Debug, Clone)]
pub struct EdgeConfig {
    pub edge_id: EdgeId,
    pub http_bind: SocketAddr,
    pub viewer_udp_bind: SocketAddr,
    /// Optional public UDP address advertised in SDP ICE host candidates.
    pub public_udp_addr: Option<SocketAddr>,
    pub relay_udp_bind: SocketAddr,
    /// Optional relay UDP address reported to Origin in `POST /control/edges`.
    /// When omitted and `relay_udp_bind` is `0.0.0.0:<port>`, auto-detects container/host IPv4.
    pub public_relay_addr: Option<SocketAddr>,
    pub origin_relay_addr: SocketAddr,
    /// Optional Origin control-plane HTTP address for automatic self-registration
    /// (`POST /control/edges`) and deregistration (`DELETE /control/edges/{id}`).
    pub origin_control_http: Option<SocketAddr>,
    /// Public WHEP base URL reported to Origin (e.g. `http://127.0.0.1:8081`).
    pub public_whep_base: Option<String>,
    pub max_viewers: u32,
    pub heartbeat_interval: Duration,
    pub pli_cooldown: Duration,
    pub reassembly_max_age: Duration,
    pub bearer_token: Option<String>,
}

impl Default for EdgeConfig {
    fn default() -> Self {
        Self {
            edge_id: EdgeId(1),
            http_bind: "127.0.0.1:8081".parse().unwrap(),
            viewer_udp_bind: "0.0.0.0:11000".parse().unwrap(),
            public_udp_addr: None,
            relay_udp_bind: "127.0.0.1:11001".parse().unwrap(),
            public_relay_addr: None,
            origin_relay_addr: "127.0.0.1:10001".parse().unwrap(),
            origin_control_http: None,
            public_whep_base: None,
            max_viewers: 500,
            heartbeat_interval: Duration::from_secs(2),
            pli_cooldown: Duration::from_millis(200),
            reassembly_max_age: Duration::from_millis(150),
            bearer_token: None,
        }
    }
}

struct ViewerSession {
    rtc: Rtc,
    stream: StreamId,
    /// Video and audio tracks are kept strictly separate so multi-track SDP offers
    /// never overwrite one another.
    video: Option<(Mid, Pt)>,
    audio: Option<(Mid, Pt)>,
    mid_to_stream: HashMap<Mid, StreamId>,
    /// Open WebRTC DataChannels keyed by label (and reverse map for cleanup on close).
    channels: HashMap<String, ChannelId>,
    channel_labels: HashMap<ChannelId, String>,
    connected: bool,
    sent_initial_pli: bool,
}

struct EdgeState {
    viewer_sock: UdpSocket,
    public_udp_addr: SocketAddr,
    relay_sock: UdpSocket,
    origin_relay_addr: SocketAddr,
    next_viewer_id: u64,
    viewers: HashMap<ViewerId, ViewerSession>,
    addr_to_viewer: HashMap<SocketAddr, ViewerId>,
    routes: ForwardTable,
    pli: PliAggregator,
    reassembler: FrameReassembler,
    data_reassembler: DataReassembler,
    frames_written_to_viewers: u64,
    data_messages_written: u64,
    debug: bool,
    udp_rx_logged: u32,
}

impl EdgeState {
    fn accept_whep_offer(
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
            .map_err(|e| format!("failed to accept WHEP offer: {e}"))?;

        self.next_viewer_id += 1;
        let viewer_id = ViewerId(self.next_viewer_id);

        self.viewers.insert(
            viewer_id,
            ViewerSession {
                rtc,
                stream,
                video: None,
                audio: None,
                mid_to_stream: HashMap::new(),
                channels: HashMap::new(),
                channel_labels: HashMap::new(),
                connected: false,
                sent_initial_pli: false,
            },
        );
        self.routes
            .subscribe(stream, Target::LocalViewer(viewer_id));

        // Initial drain captures `Event::MediaAdded` and resolves per-viewer video/audio PTs.
        let _ = self.drain_viewer(viewer_id, now);

        let answer_sdp = answer.to_sdp_string();
        if self.debug {
            eprintln!(
                "[edge-node][debug] WHEP offer accepted stream={} viewer={} public_udp={}",
                stream.0, viewer_id.0, self.public_udp_addr
            );
            for line in answer_sdp.lines() {
                if line.starts_with("a=candidate:") || line.starts_with("a=ice-") || line.starts_with("m=") || line.starts_with("a=rtpmap:") || line.starts_with("a=fmtp:") {
                    eprintln!("[edge-node][debug] answer: {line}");
                }
            }
        }

        Ok((viewer_id.0, answer_sdp))
    }

    fn remove_viewer(&mut self, viewer_id: ViewerId) -> bool {
        let existed = self.viewers.remove(&viewer_id).is_some();
        if existed {
            self.addr_to_viewer.retain(|_, v| *v != viewer_id);
            self.routes
                .remove_target_from_all(Target::LocalViewer(viewer_id));
        }
        existed
    }

    fn send_upstream_pli(&self, stream: StreamId) {
        let pkt = encode_pli(stream);
        let _ = self.relay_sock.send_to(&pkt, self.origin_relay_addr);
    }

    fn request_upstream_pli(&mut self, stream: StreamId, kind: KeyframeKind, now: Instant) {
        if let UpstreamAction::EmitPli { stream } = self.pli.on_keyframe_request(stream, kind, now)
        {
            self.send_upstream_pli(stream);
        }
    }

    fn bind_media_track(session: &mut ViewerSession, mid: Mid, kind: MediaKind) {
        let Some(writer) = session.rtc.writer(mid) else {
            return;
        };
        match kind {
            MediaKind::Video => {
                let pt = writer
                    .payload_params()
                    .find(|p| p.spec().codec == Codec::H264)
                    .map(|p| p.pt());
                if let Some(pt) = pt {
                    session.video = Some((mid, pt));
                    session.mid_to_stream.insert(mid, session.stream);
                }
            }
            MediaKind::Audio => {
                let pt = writer
                    .payload_params()
                    .find(|p| p.spec().codec == Codec::Opus)
                    .map(|p| p.pt());
                if let Some(pt) = pt {
                    session.audio = Some((mid, pt));
                    session.mid_to_stream.insert(mid, session.stream);
                }
            }
        }
    }

    fn drain_viewer(&mut self, viewer_id: ViewerId, now: Instant) -> Option<Instant> {
        loop {
            let output = {
                let session = self.viewers.get_mut(&viewer_id)?;
                match session.rtc.poll_output() {
                    Ok(out) => out,
                    Err(_) => return None,
                }
            };

            match output {
                Output::Timeout(deadline) => return Some(deadline),
                Output::Transmit(transmit) => {
                    if let Err(err) = self
                        .viewer_sock
                        .send_to(&transmit.contents, transmit.destination)
                        && self.debug
                    {
                        eprintln!(
                            "[edge-node][debug] viewer send_to {} failed: {err}",
                            transmit.destination
                        );
                    }
                }
                Output::Event(event) => match event {
                    Event::MediaAdded(added) => {
                        if let Some(session) = self.viewers.get_mut(&viewer_id) {
                            Self::bind_media_track(session, added.mid, added.kind);
                        }
                    }
                    Event::Connected => {
                        eprintln!("[edge-node] viewer {} connected", viewer_id.0);
                        let mut trigger_initial_pli = None;
                        if let Some(session) = self.viewers.get_mut(&viewer_id) {
                            session.connected = true;
                            if !session.sent_initial_pli && session.video.is_some() {
                                session.sent_initial_pli = true;
                                trigger_initial_pli = Some(session.stream);
                            }
                        }
                        if let Some(stream) = trigger_initial_pli {
                            self.request_upstream_pli(stream, KeyframeKind::Pli, now);
                        }
                    }
                    Event::IceConnectionStateChange(state) => {
                        if self.debug {
                            eprintln!("[edge-node][debug] viewer {} ice={state:?}", viewer_id.0);
                        }
                        if state == IceConnectionState::Disconnected
                            && let Some(session) = self.viewers.get_mut(&viewer_id)
                        {
                            session.connected = false;
                        }
                    }
                    Event::KeyframeRequest(req) => {
                        let stream = self
                            .viewers
                            .get(&viewer_id)
                            .and_then(|s| s.mid_to_stream.get(&req.mid))
                            .copied();
                        if let Some(stream) = stream {
                            let kind = match req.kind {
                                KeyframeRequestKind::Pli => KeyframeKind::Pli,
                                KeyframeRequestKind::Fir => KeyframeKind::Fir,
                            };
                            self.request_upstream_pli(stream, kind, now);
                        }
                    }
                    Event::ChannelOpen(id, label) => {
                        if self.debug {
                            eprintln!(
                                "[edge-node][debug] viewer {} datachannel open: {label}",
                                viewer_id.0
                            );
                        }
                        if let Some(session) = self.viewers.get_mut(&viewer_id) {
                            session.channels.insert(label.clone(), id);
                            session.channel_labels.insert(id, label);
                        }
                    }
                    Event::ChannelClose(id) => {
                        if let Some(session) = self.viewers.get_mut(&viewer_id)
                            && let Some(label) = session.channel_labels.remove(&id)
                        {
                            session.channels.remove(&label);
                        }
                    }
                    _ => {}
                },
            }
        }
    }

    fn handle_viewer_datagram(&mut self, raw: &[u8], src: SocketAddr, now: Instant) {
        // Use the advertised candidate address as `destination` so `str0m` matches
        // incoming packets even when the socket is bound to `0.0.0.0`.
        let receive = match Receive::new(Protocol::Udp, src, self.public_udp_addr, raw) {
            Ok(r) => r,
            Err(err) => {
                if self.debug && self.udp_rx_logged < 10 {
                    self.udp_rx_logged += 1;
                    eprintln!("[edge-node][debug] Receive::new err from {src} ({}B): {err}", raw.len());
                }
                return;
            }
        };
        let input = Input::Receive(now, receive);

        if let Some(&viewer_id) = self.addr_to_viewer.get(&src)
            && let Some(session) = self.viewers.get_mut(&viewer_id)
            && session.rtc.accepts(&input)
        {
            let _ = session.rtc.handle_input(input);
            let _ = self.drain_viewer(viewer_id, now);
            return;
        }

        // Unknown sender (initial STUN binding or NAT rebinding): probe sessions via `accepts`.
        let matched = self
            .viewers
            .iter()
            .find(|(_, session)| session.rtc.accepts(&input))
            .map(|(&id, _)| id);

        if self.debug && self.udp_rx_logged < 10 {
            self.udp_rx_logged += 1;
            eprintln!(
                "[edge-node][debug] UDP rx from {src} -> {} ({}B) matched={matched:?}",
                self.public_udp_addr,
                raw.len()
            );
        }

        if let Some(viewer_id) = matched {
            self.addr_to_viewer.insert(src, viewer_id);
            if let Some(session) = self.viewers.get_mut(&viewer_id) {
                let _ = session.rtc.handle_input(input);
            }
            let _ = self.drain_viewer(viewer_id, now);
        }
    }

    fn handle_relay_packet(&mut self, raw: &[u8], now: Instant) {
        if raw.is_empty() {
            return;
        }
        match raw[0] {
            RELAY_TYPE_MEDIA => self.handle_media_relay_packet(raw, now),
            RELAY_TYPE_DATA => self.handle_data_relay_packet(raw, now),
            _ => {}
        }
    }

    fn handle_media_relay_packet(&mut self, raw: &[u8], now: Instant) {
        let Some(frame) = self.reassembler.push_datagram(raw, now) else {
            return;
        };

        if frame.is_keyframe {
            self.pli.on_keyframe_arrived(frame.stream, now);
        }

        let Some(freq) = Frequency::new(frame.clock_rate) else {
            return;
        };
        let media_time = MediaTime::new(frame.rtp_ts, freq);
        // Share a single Arc<[u8]> across all local viewers without per-viewer copying.
        let shared_arc: Arc<[u8]> = Arc::from(frame.payload.as_ref());

        let mut target_viewers = Vec::new();
        self.routes
            .fanout_each(frame.stream, &frame.payload, |target, _| {
                if let Target::LocalViewer(viewer_id) = target {
                    target_viewers.push(viewer_id);
                }
            });

        for viewer_id in target_viewers {
            let mut wrote = false;
            if let Some(session) = self.viewers.get_mut(&viewer_id)
                && session.connected
            {
                let track = if frame.is_video {
                    session.video
                } else {
                    session.audio
                };
                if let Some((mid, pt)) = track
                    && let Some(writer) = session.rtc.writer(mid)
                    && writer
                        .write(pt, now, media_time, Arc::clone(&shared_arc))
                        .is_ok()
                {
                    wrote = true;
                    self.frames_written_to_viewers += 1;
                }
            }
            if wrote {
                let _ = self.drain_viewer(viewer_id, now);
            }
        }
    }

    fn handle_data_relay_packet(&mut self, raw: &[u8], now: Instant) {
        let Some(msg) = self.data_reassembler.push_datagram(raw, now) else {
            return;
        };

        let mut target_viewers = Vec::new();
        self.routes
            .fanout_each(msg.stream, &msg.payload, |target, _| {
                if let Target::LocalViewer(viewer_id) = target {
                    target_viewers.push(viewer_id);
                }
            });

        for viewer_id in target_viewers {
            let mut wrote = false;
            if let Some(session) = self.viewers.get_mut(&viewer_id)
                && session.connected
            {
                let chan_id = if msg.label.is_empty() {
                    session.channels.values().next().copied()
                } else {
                    session.channels.get(&msg.label).copied()
                };
                if let Some(id) = chan_id
                    && let Some(mut chan) = session.rtc.channel(id)
                    && matches!(chan.write(msg.binary, &msg.payload), Ok(true))
                {
                    wrote = true;
                    self.data_messages_written += 1;
                }
            }
            if wrote {
                let _ = self.drain_viewer(viewer_id, now);
            }
        }
    }
}

impl SignalingHandler for EdgeState {
    fn on_offer(&mut self, stream: StreamId, offer_sdp: &str) -> Result<(u64, String), String> {
        self.accept_whep_offer(stream, offer_sdp, Instant::now())
    }

    fn on_delete(&mut self, stream: StreamId, session_id: u64) -> bool {
        let viewer_id = ViewerId(session_id);
        let matches = self
            .viewers
            .get(&viewer_id)
            .is_some_and(|v| v.stream == stream);
        if matches {
            self.remove_viewer(viewer_id)
        } else {
            false
        }
    }

    fn metrics_json(&self) -> String {
        let m = CoreMetrics::snapshot(&self.pli, &self.reassembler, &self.routes);
        let dm = self.data_reassembler.metrics();
        format!(
            "{{\"node\":\"edge\",\"viewers\":{},\"active_streams\":{},\"active_targets\":{},\"frames_reassembled\":{},\"single_packet_fast_path\":{},\"multi_packet_reassembled\":{},\"frames_evicted_incomplete\":{},\"frames_written_to_viewers\":{},\"data_messages_reassembled\":{},\"data_messages_written\":{},\"pli_received\":{},\"pli_emitted\":{},\"pli_suppressed\":{},\"pli_cancelled_by_keyframe\":{}}}",
            self.viewers.len(),
            m.active_streams,
            m.active_targets,
            m.relay.frames_reassembled,
            m.relay.single_packet_fast_path,
            m.relay.multi_packet_reassembled,
            m.relay.frames_evicted_incomplete,
            self.frames_written_to_viewers,
            dm.messages_reassembled,
            self.data_messages_written,
            m.pli.received,
            m.pli.emitted,
            m.pli.suppressed,
            m.pli.cancelled_by_keyframe,
        )
    }
}

const TOKEN_HTTP: Token = Token(0);
const TOKEN_VIEWER: Token = Token(1);
const TOKEN_RELAY: Token = Token(2);
const MAX_IDLE_POLL: Duration = Duration::from_secs(1);

fn min_instant(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

pub struct EdgeRuntime {
    edge_id: EdgeId,
    max_viewers: u32,
    public_whep_base: String,
    public_relay_addr: SocketAddr,
    origin_control_http: Option<SocketAddr>,
    bearer_token: Option<String>,
    heartbeat_interval: Duration,
    last_heartbeat_sent: Option<Instant>,
    signaling: SignalingServer,
    state: EdgeState,
    recv_buf: Vec<u8>,
}

impl EdgeRuntime {
    pub fn bind(config: EdgeConfig) -> io::Result<Self> {
        let viewer_sock = UdpSocket::bind(config.viewer_udp_bind)?;
        let bound_viewer = viewer_sock.local_addr()?;
        let public_udp_addr = config.public_udp_addr.unwrap_or_else(|| {
            if bound_viewer.ip().is_unspecified() {
                SocketAddr::from((detect_local_ipv4(), bound_viewer.port()))
            } else {
                bound_viewer
            }
        });

        let relay_sock = UdpSocket::bind(config.relay_udp_bind)?;
        let bound_relay = relay_sock.local_addr()?;
        let public_relay_addr = config.public_relay_addr.unwrap_or_else(|| {
            if bound_relay.ip().is_unspecified() {
                SocketAddr::from((detect_local_ipv4(), bound_relay.port()))
            } else {
                bound_relay
            }
        });

        let signaling = SignalingServer::bind(
            config.http_bind,
            SignalingConfig::new("whep")
                .with_bearer_token(config.bearer_token.clone())
                .with_index_html(include_str!("../../../web/whep-test.html")),
        )?;
        let bound_http = signaling.local_addr()?;
        let public_whep_base = config
            .public_whep_base
            .unwrap_or_else(|| format!("http://{bound_http}"));

        Ok(Self {
            edge_id: config.edge_id,
            max_viewers: config.max_viewers,
            public_whep_base,
            public_relay_addr,
            origin_control_http: config.origin_control_http,
            bearer_token: config.bearer_token,
            heartbeat_interval: config.heartbeat_interval,
            last_heartbeat_sent: None,
            signaling,
            state: EdgeState {
                viewer_sock,
                public_udp_addr,
                relay_sock,
                origin_relay_addr: config.origin_relay_addr,
                next_viewer_id: 0,
                viewers: HashMap::new(),
                addr_to_viewer: HashMap::new(),
                routes: ForwardTable::new(),
                pli: PliAggregator::new(config.pli_cooldown),
                reassembler: FrameReassembler::new(config.reassembly_max_age),
                data_reassembler: DataReassembler::new(config.reassembly_max_age),
                frames_written_to_viewers: 0,
                data_messages_written: 0,
                debug: std::env::var("XDN_DEBUG").is_ok_and(|v| !v.is_empty() && v != "0"),
                udp_rx_logged: 0,
            },
            recv_buf: vec![0u8; 4096],
        })
    }

    pub fn edge_id(&self) -> EdgeId {
        self.edge_id
    }

    /// Register this Edge dynamically with Origin's `/control/edges` HTTP API.
    pub fn register_with_origin(&mut self) -> io::Result<bool> {
        let Some(control_addr) = self.origin_control_http else {
            return Ok(false);
        };
        let body = format!(
            "{{\"edge_id\":{},\"relay_addr\":\"{}\",\"whep_url\":\"{}\",\"max_viewers\":{}}}",
            self.edge_id.0,
            self.public_relay_addr,
            json_escape(&self.public_whep_base),
            self.max_viewers
        );
        let reply = send_control_request(
            control_addr,
            "POST",
            "/control/edges",
            self.bearer_token.as_deref(),
            Some(&body),
            Duration::from_secs(2),
        )?;
        Ok(reply.status == 200 || reply.status == 201)
    }

    /// Gracefully deregister this Edge from Origin's `/control/edges/{edge_id}` API.
    pub fn deregister_from_origin(&self) -> io::Result<bool> {
        let Some(control_addr) = self.origin_control_http else {
            return Ok(false);
        };
        let path = format!("/control/edges/{}", self.edge_id.0);
        let reply = send_control_request(
            control_addr,
            "DELETE",
            &path,
            self.bearer_token.as_deref(),
            None,
            Duration::from_secs(2),
        )?;
        Ok(reply.status == 200)
    }

    /// Send one 13-byte UDP heartbeat reporting current viewer load to Origin.
    pub fn send_heartbeat(&mut self, now: Instant) {
        let active_viewers = u32::try_from(self.state.viewers.len()).unwrap_or(u32::MAX);
        let pkt = encode_heartbeat(self.edge_id, active_viewers, self.max_viewers);
        let _ = self
            .state
            .relay_sock
            .send_to(&pkt, self.state.origin_relay_addr);
        self.last_heartbeat_sent = Some(now);
    }

    pub fn http_addr(&self) -> io::Result<SocketAddr> {
        self.signaling.local_addr()
    }

    pub fn viewer_udp_addr(&self) -> io::Result<SocketAddr> {
        self.state.viewer_sock.local_addr()
    }

    pub fn public_udp_addr(&self) -> SocketAddr {
        self.state.public_udp_addr
    }

    pub fn relay_udp_addr(&self) -> io::Result<SocketAddr> {
        self.state.relay_sock.local_addr()
    }

    pub fn metrics(&self) -> CoreMetrics {
        CoreMetrics::snapshot(
            &self.state.pli,
            &self.state.reassembler,
            &self.state.routes,
        )
    }

    pub fn data_metrics(&self) -> DataRelayMetrics {
        self.state.data_reassembler.metrics()
    }

    pub fn data_messages_written(&self) -> u64 {
        self.state.data_messages_written
    }

    /// Execute one non-blocking tick of signaling, relay media/data, viewer UDP, and timers.
    ///
    /// Returns the earliest deadline at which timers (`str0m`, `PliAggregator`,
    /// `FrameReassembler`, `DataReassembler`, heartbeat interval) need the next wakeup.
    pub fn step(&mut self, now: Instant) -> Option<Instant> {
        // 1) Non-blocking HTTP WHEP signaling
        self.signaling.poll(&mut self.state);

        // 2) Upstream media & DataChannel fragments from Origin
        loop {
            match self.state.relay_sock.recv(&mut self.recv_buf) {
                Ok(n) => {
                    let pkt = self.recv_buf[..n].to_vec();
                    self.state.handle_relay_packet(&pkt, now);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }

        // 3) WebRTC UDP packets from WHEP viewers
        loop {
            match self.state.viewer_sock.recv_from(&mut self.recv_buf) {
                Ok((n, src)) => {
                    let pkt = self.recv_buf[..n].to_vec();
                    self.state.handle_viewer_datagram(&pkt, src, now);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }

        // 4) Drive str0m viewer timeouts, collect earliest next deadline, and prune dead sessions
        let mut next_deadline: Option<Instant> = None;
        let viewer_ids: Vec<ViewerId> = self.state.viewers.keys().copied().collect();
        for viewer_id in viewer_ids {
            if let Some(mut deadline) = self.state.drain_viewer(viewer_id, now) {
                if deadline <= now {
                    if let Some(session) = self.state.viewers.get_mut(&viewer_id) {
                        let _ = session.rtc.handle_input(Input::Timeout(now));
                    }
                    if let Some(d) = self.state.drain_viewer(viewer_id, now) {
                        deadline = d;
                    }
                }
                next_deadline = min_instant(next_deadline, Some(deadline));
            }
            let dead = self
                .state
                .viewers
                .get(&viewer_id)
                .is_some_and(|v| !v.rtc.is_alive());
            if dead {
                self.state.remove_viewer(viewer_id);
            }
        }

        // 5) Evict expired incomplete media frames and DataChannel fragments
        for evicted in self.state.reassembler.evict_expired(now) {
            if evicted.is_video {
                self.state
                    .request_upstream_pli(evicted.stream, KeyframeKind::Pli, now);
            }
        }
        let _ = self.state.data_reassembler.evict_expired(now);

        // 6) Flush trailing aggregated PLIs when cooldown expires
        for action in self.state.pli.poll_timeout(now) {
            if let UpstreamAction::EmitPli { stream } = action {
                self.state.send_upstream_pli(stream);
            }
        }

        // 7) Periodic 13-byte UDP heartbeat to Origin (keeps dynamic registration alive
        //    and reports active viewer load for least-loaded routing).
        let due_hb = self.last_heartbeat_sent.is_none_or(|last| {
            now.saturating_duration_since(last) >= self.heartbeat_interval
        });
        if due_hb {
            self.send_heartbeat(now);
        }

        next_deadline = min_instant(next_deadline, self.state.pli.next_timeout());
        next_deadline = min_instant(next_deadline, self.state.reassembler.next_timeout());
        next_deadline = min_instant(next_deadline, self.state.data_reassembler.next_timeout());
        if let Some(last_hb) = self.last_heartbeat_sent {
            next_deadline = min_instant(next_deadline, Some(last_hb + self.heartbeat_interval));
        }
        next_deadline
    }

    /// Create and register a `mio::Poll` covering HTTP signaling, viewer UDP, and relay UDP.
    pub fn create_poll(&mut self) -> io::Result<Poll> {
        let poll = Poll::new()?;
        self.signaling.register(poll.registry(), TOKEN_HTTP)?;
        poll.registry()
            .register(&mut self.state.viewer_sock, TOKEN_VIEWER, Interest::READABLE)?;
        poll.registry()
            .register(&mut self.state.relay_sock, TOKEN_RELAY, Interest::READABLE)?;
        Ok(poll)
    }

    /// Kernel event-driven main loop (`epoll`/`kqueue`/`IOCP` via `mio`): wakes immediately
    /// on incoming HTTP/UDP packets or the earliest Sans I/O timer deadline.
    pub fn run(&mut self) -> ! {
        let mut poll = self
            .create_poll()
            .expect("failed to initialize mio::Poll for edge-node");
        let mut events = Events::with_capacity(64);
        loop {
            let next_deadline = self.step(Instant::now());
            let now = Instant::now();
            let timeout = next_deadline
                .map(|d| d.saturating_duration_since(now).min(MAX_IDLE_POLL))
                .unwrap_or(MAX_IDLE_POLL);
            match poll.poll(&mut events, Some(timeout)) {
                Ok(()) => {}
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => panic!("edge-node mio poll failed: {e}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use core_router::fragment_media_frame;

    #[test]
    fn mio_poll_wakes_immediately_on_relay_udp_datagram_and_returns_next_deadline() {
        let mut edge = EdgeRuntime::bind(EdgeConfig {
            http_bind: "127.0.0.1:0".parse().unwrap(),
            viewer_udp_bind: "127.0.0.1:0".parse().unwrap(),
            relay_udp_bind: "127.0.0.1:0".parse().unwrap(),
            origin_relay_addr: "127.0.0.1:10001".parse().unwrap(),
            heartbeat_interval: Duration::from_secs(2),
            ..EdgeConfig::default()
        })
        .expect("bind edge");
        let relay_addr = edge.relay_udp_addr().unwrap();
        let mut poll = edge.create_poll().expect("create_poll");
        let mut events = Events::with_capacity(16);

        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let pkts =
            fragment_media_frame(StreamId(1), true, true, 90_000, 90_000, 1, b"idr").unwrap();
        sender.send_to(&pkts[0], relay_addr).unwrap();

        let started = Instant::now();
        poll.poll(&mut events, Some(Duration::from_secs(1)))
            .expect("poll");
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "mio::Poll must wake immediately on incoming relay UDP datagram"
        );

        let next_deadline = edge.step(Instant::now());
        assert!(
            next_deadline.is_some(),
            "step() must report next heartbeat/timer deadline"
        );
        assert_eq!(edge.metrics().relay.frames_reassembled, 1);
    }
}

//! Origin node runtime: ingests WHIP streams via `str0m`, fragments frames
//! into MTU-safe relay datagrams for subscribed downstream Edges, runs 2nd-stage
//! PLI aggregation, and exposes a minimal Stream Manager control plane for
//! dynamic Edge registration, heartbeat expiry, and least-loaded viewer routing.

use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use core_router::{
    CoreMetrics, EdgeId, EdgeRegistry, ForwardTable, FrameReassembler, PliAggregator,
    RegistryMetrics, StreamId, Target, UpstreamAction, decode_heartbeat, decode_pli,
    fragment_data_message, fragment_media_frame,
};
use mio::net::UdpSocket;
use mio::{Events, Interest, Poll, Token};
use node_kit::{
    SignalingConfig, SignalingHandler, SignalingServer, build_server_rtc, detect_local_ipv4,
    is_h264_keyframe, json_escape, json_get_str, json_get_u64,
};
use str0m::change::SdpOffer;
use str0m::channel::ChannelId;
use str0m::media::{KeyframeRequestKind, MediaData, MediaKind, Mid};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc};

#[derive(Debug, Clone)]
pub struct OriginConfig {
    pub http_bind: SocketAddr,
    pub ingest_udp_bind: SocketAddr,
    /// Optional public UDP address advertised in SDP ICE host candidates.
    /// Defaults to `ingest_udp_bind` (or auto-detected LAN IPv4 when bound to `0.0.0.0`).
    pub public_udp_addr: Option<SocketAddr>,
    pub relay_udp_bind: SocketAddr,
    /// Static/pinned downstream Edges pre-registered on startup.
    pub edges: Vec<(EdgeId, SocketAddr)>,
    pub pli_cooldown: Duration,
    /// Heartbeat expiry timeout for dynamically registered Edges.
    pub edge_heartbeat_timeout: Duration,
    /// Cluster utilization threshold (0..=100) reported as `scale_out_needed`.
    pub scale_out_threshold_percent: u8,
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
            edge_heartbeat_timeout: Duration::from_secs(10),
            scale_out_threshold_percent: 60,
            bearer_token: None,
        }
    }
}

struct PublisherSession {
    session_id: u64,
    rtc: Rtc,
    video_mid: Option<Mid>,
    audio_mid: Option<Mid>,
    channels: HashMap<ChannelId, String>,
    next_frame_seq: u32,
}

struct OriginState {
    ingest_sock: UdpSocket,
    public_udp_addr: SocketAddr,
    relay_sock: UdpSocket,
    next_session_id: u64,
    publishers: HashMap<StreamId, PublisherSession>,
    addr_to_stream: HashMap<SocketAddr, StreamId>,
    registry: EdgeRegistry,
    scale_out_threshold_percent: u8,
    routes: ForwardTable,
    pli: PliAggregator,
    /// Unused on Origin, kept only so `CoreMetrics::snapshot` reports a uniform schema.
    dummy_reassembler: FrameReassembler,
    next_data_seq: HashMap<StreamId, u32>,
    frames_fragmented: u64,
    datagrams_relayed: u64,
    frames_dropped_too_large: u64,
    data_messages_relayed: u64,
    debug: bool,
    udp_rx_logged: u32,
}

impl OriginState {
    fn attach_edge_to_active_streams(&mut self, edge_id: EdgeId) -> usize {
        let streams: Vec<StreamId> = self.publishers.keys().copied().collect();
        let count = streams.len();
        for stream in streams {
            self.routes
                .subscribe(stream, Target::DownstreamEdge(edge_id));
        }
        count
    }

    fn register_dynamic_edge(
        &mut self,
        edge_id: EdgeId,
        relay_addr: SocketAddr,
        public_whep_base: Option<String>,
        max_viewers: u32,
        now: Instant,
    ) -> (bool, usize) {
        let is_new = self
            .registry
            .register(edge_id, relay_addr, public_whep_base, max_viewers, now);
        let attached = self.attach_edge_to_active_streams(edge_id);
        (is_new, attached)
    }

    fn deregister_edge(&mut self, edge_id: EdgeId) -> bool {
        let removed = self.registry.deregister(edge_id).is_some();
        if removed {
            self.routes
                .remove_target_from_all(Target::DownstreamEdge(edge_id));
        }
        removed
    }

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
                channels: HashMap::new(),
                next_frame_seq: 0,
            },
        );

        // Attach all currently registered downstream Edges to this stream.
        let edge_ids: Vec<EdgeId> = self.registry.edges().iter().map(|e| e.edge_id).collect();
        for edge_id in edge_ids {
            self.routes
                .subscribe(stream, Target::DownstreamEdge(edge_id));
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
                if line.starts_with("a=candidate:")
                    || line.starts_with("a=ice-")
                    || line.starts_with("m=")
                    || line.starts_with("a=rtpmap:")
                    || line.starts_with("a=fmtp:")
                {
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
                    && let Some(edge_info) = self.registry.get(edge_id)
                {
                    let _ = self.relay_sock.send_to(&shared, edge_info.relay_addr);
                    self.datagrams_relayed += 1;
                }
            });
        }
    }

    fn relay_data(&mut self, stream: StreamId, label: &str, binary: bool, payload: &[u8]) -> usize {
        let seq_entry = self.next_data_seq.entry(stream).or_insert(0);
        let msg_seq = *seq_entry;
        *seq_entry = seq_entry.wrapping_add(1);

        let datagrams = match fragment_data_message(stream, label, binary, msg_seq, payload) {
            Ok(pkts) => pkts,
            Err(_) => {
                self.frames_dropped_too_large += 1;
                return 0;
            }
        };

        // Fan out to Edges subscribed to `stream`; if called via control API before a WHIP
        // publisher attaches, fall back to all currently registered active Edges.
        let mut target_addrs = Vec::new();
        if self.routes.target_count(stream) > 0 {
            let empty = bytes::Bytes::new();
            self.routes.fanout_each(stream, &empty, |target, _| {
                if let Target::DownstreamEdge(edge_id) = target
                    && let Some(edge_info) = self.registry.get(edge_id)
                {
                    target_addrs.push(edge_info.relay_addr);
                }
            });
        } else {
            for edge_info in self.registry.edges() {
                target_addrs.push(edge_info.relay_addr);
            }
        }

        if target_addrs.is_empty() {
            return 0;
        }

        self.data_messages_relayed += 1;
        for pkt in &datagrams {
            for &edge_addr in &target_addrs {
                let _ = self.relay_sock.send_to(pkt, edge_addr);
                self.datagrams_relayed += 1;
            }
        }
        target_addrs.len()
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
                    Event::ChannelOpen(id, label) => {
                        if self.debug {
                            eprintln!(
                                "[origin-node][debug] stream {} datachannel open: {label}",
                                stream.0
                            );
                        }
                        if let Some(pub_sess) = self.publishers.get_mut(&stream) {
                            pub_sess.channels.insert(id, label);
                        }
                    }
                    Event::ChannelClose(id) => {
                        if let Some(pub_sess) = self.publishers.get_mut(&stream) {
                            pub_sess.channels.remove(&id);
                        }
                    }
                    Event::ChannelData(cd) => {
                        let label = self
                            .publishers
                            .get(&stream)
                            .and_then(|p| p.channels.get(&cd.id))
                            .cloned()
                            .unwrap_or_default();
                        self.relay_data(stream, &label, cd.binary, &cd.data);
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
                    eprintln!(
                        "[origin-node][debug] Receive::new err from {src} ({}B): {err}",
                        raw.len()
                    );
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
        if let Some(stream) = decode_pli(raw) {
            if let UpstreamAction::EmitPli { stream } = self.pli.on_pli_request(stream, now) {
                self.request_publisher_keyframe(stream);
                let _ = self.drain_publisher(stream);
            }
            return;
        }

        if let Some(hb) = decode_heartbeat(raw) {
            let updated =
                self.registry
                    .heartbeat(hb.edge_id, hb.active_viewers, Some(hb.max_viewers), now);
            if !updated && self.debug {
                eprintln!(
                    "[origin-node][debug] ignored UDP heartbeat from unregistered edge {}",
                    hb.edge_id.0
                );
            }
        }
    }

    fn edges_json(&self) -> String {
        let rm = self.registry.metrics();
        let scale_out = self
            .registry
            .scale_out_needed(self.scale_out_threshold_percent);
        let items: Vec<String> = self
            .registry
            .edges()
            .into_iter()
            .map(|e| {
                let whep = match &e.public_whep_base {
                    Some(u) => format!("\"{}\"", json_escape(u)),
                    None => "null".to_string(),
                };
                format!(
                    "{{\"edge_id\":{},\"relay_addr\":\"{}\",\"whep_url\":{},\"active_viewers\":{},\"max_viewers\":{},\"pinned\":{}}}",
                    e.edge_id.0,
                    e.relay_addr,
                    whep,
                    e.active_viewers,
                    e.max_viewers,
                    e.pinned
                )
            })
            .collect();

        format!(
            "{{\"active_edges\":{},\"total_viewers\":{},\"total_capacity\":{},\"scale_out_needed\":{},\"heartbeats_received\":{},\"edges_expired\":{},\"edges\":[{}]}}",
            rm.active_edges,
            rm.total_viewers,
            rm.total_capacity,
            scale_out,
            rm.heartbeats_received,
            rm.edges_expired,
            items.join(",")
        )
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
        let rm = self.registry.metrics();
        let scale_out = self
            .registry
            .scale_out_needed(self.scale_out_threshold_percent);
        format!(
            "{{\"node\":\"origin\",\"publishers\":{},\"active_streams\":{},\"active_targets\":{},\"active_edges\":{},\"total_edge_viewers\":{},\"total_edge_capacity\":{},\"edges_expired\":{},\"scale_out_needed\":{},\"frames_fragmented\":{},\"datagrams_relayed\":{},\"frames_dropped_too_large\":{},\"data_messages_relayed\":{},\"pli_received\":{},\"pli_emitted\":{},\"pli_suppressed\":{}}}",
            self.publishers.len(),
            m.active_streams,
            m.active_targets,
            rm.active_edges,
            rm.total_viewers,
            rm.total_capacity,
            rm.edges_expired,
            scale_out,
            self.frames_fragmented,
            self.datagrams_relayed,
            self.frames_dropped_too_large,
            self.data_messages_relayed,
            m.pli.received,
            m.pli.emitted,
            m.pli.suppressed,
        )
    }

    fn on_control(
        &mut self,
        method: &str,
        path: &str,
        body: &str,
    ) -> Option<(u16, &'static str, String)> {
        let segs: Vec<&str> = path.trim_matches('/').split('/').collect();
        let now = Instant::now();

        match (method, segs.as_slice()) {
            ("GET", ["control", "edges"]) => Some((200, "OK", self.edges_json())),

            ("POST", ["control", "edges"]) => {
                let Some(edge_num) = json_get_u64(body, "edge_id").and_then(|v| u32::try_from(v).ok())
                else {
                    return Some((
                        400,
                        "Bad Request",
                        "{\"error\":\"missing or invalid edge_id\"}".to_string(),
                    ));
                };
                let Some(relay_addr) = json_get_str(body, "relay_addr")
                    .and_then(|s| s.parse::<SocketAddr>().ok())
                else {
                    return Some((
                        400,
                        "Bad Request",
                        "{\"error\":\"missing or invalid relay_addr\"}".to_string(),
                    ));
                };
                let whep_url = json_get_str(body, "whep_url");
                let max_viewers = json_get_u64(body, "max_viewers")
                    .and_then(|v| u32::try_from(v).ok())
                    .unwrap_or(500);

                let (is_new, attached) = self.register_dynamic_edge(
                    EdgeId(edge_num),
                    relay_addr,
                    whep_url,
                    max_viewers,
                    now,
                );
                let (status, reason) = if is_new {
                    (201, "Created")
                } else {
                    (200, "OK")
                };
                Some((
                    status,
                    reason,
                    format!(
                        "{{\"edge_id\":{},\"status\":\"registered\",\"active_streams_attached\":{}}}",
                        edge_num, attached
                    ),
                ))
            }

            ("POST", ["control", "edges", id_str, "heartbeat"]) => {
                let Ok(edge_num) = id_str.parse::<u32>() else {
                    return Some((
                        400,
                        "Bad Request",
                        "{\"error\":\"invalid edge_id\"}".to_string(),
                    ));
                };
                let active_viewers = json_get_u64(body, "active_viewers")
                    .and_then(|v| u32::try_from(v).ok())
                    .unwrap_or(0);
                let max_viewers =
                    json_get_u64(body, "max_viewers").and_then(|v| u32::try_from(v).ok());

                if self
                    .registry
                    .heartbeat(EdgeId(edge_num), active_viewers, max_viewers, now)
                {
                    Some((200, "OK", format!("{{\"edge_id\":{},\"status\":\"ok\"}}", edge_num)))
                } else {
                    Some((
                        404,
                        "Not Found",
                        "{\"error\":\"edge not registered\"}".to_string(),
                    ))
                }
            }

            ("DELETE", ["control", "edges", id_str]) => {
                let Ok(edge_num) = id_str.parse::<u32>() else {
                    return Some((
                        400,
                        "Bad Request",
                        "{\"error\":\"invalid edge_id\"}".to_string(),
                    ));
                };
                if self.deregister_edge(EdgeId(edge_num)) {
                    Some((
                        200,
                        "OK",
                        format!("{{\"edge_id\":{},\"status\":\"deregistered\"}}", edge_num),
                    ))
                } else {
                    Some((
                        404,
                        "Not Found",
                        "{\"error\":\"edge not found\"}".to_string(),
                    ))
                }
            }

            ("GET", ["control", "route", stream_str]) => {
                let Ok(stream_num) = stream_str.parse::<u64>() else {
                    return Some((
                        400,
                        "Bad Request",
                        "{\"error\":\"invalid stream_id\"}".to_string(),
                    ));
                };
                let scale_out = self
                    .registry
                    .scale_out_needed(self.scale_out_threshold_percent);
                let Some(edge) = self.registry.select_best_edge() else {
                    return Some((
                        503,
                        "Service Unavailable",
                        format!(
                            "{{\"error\":\"no edge with available capacity\",\"scale_out_needed\":{}}}",
                            scale_out
                        ),
                    ));
                };
                let whep_url = match &edge.public_whep_base {
                    Some(u) => format!("\"{}\"", json_escape(u)),
                    None => "null".to_string(),
                };
                let whep_endpoint = match &edge.public_whep_base {
                    Some(u) => format!(
                        "\"{}/whep/{}\"",
                        json_escape(u.trim_end_matches('/')),
                        stream_num
                    ),
                    None => "null".to_string(),
                };
                Some((
                    200,
                    "OK",
                    format!(
                        "{{\"stream_id\":{},\"edge_id\":{},\"relay_addr\":\"{}\",\"whep_url\":{},\"whep_endpoint\":{},\"active_viewers\":{},\"max_viewers\":{},\"scale_out_needed\":{}}}",
                        stream_num,
                        edge.edge_id.0,
                        edge.relay_addr,
                        whep_url,
                        whep_endpoint,
                        edge.active_viewers,
                        edge.max_viewers,
                        scale_out
                    ),
                ))
            }

            ("POST", ["control", "streams", stream_str, "data"]) => {
                let Ok(stream_num) = stream_str.parse::<u64>() else {
                    return Some((
                        400,
                        "Bad Request",
                        "{\"error\":\"invalid stream_id\"}".to_string(),
                    ));
                };
                let label = json_get_str(body, "label").unwrap_or_else(|| "events".to_string());
                let payload = json_get_str(body, "data").unwrap_or_else(|| body.to_string());
                let edges_sent =
                    self.relay_data(StreamId(stream_num), &label, false, payload.as_bytes());
                Some((
                    200,
                    "OK",
                    format!(
                        "{{\"stream_id\":{},\"label\":\"{}\",\"edges_notified\":{}}}",
                        stream_num,
                        json_escape(&label),
                        edges_sent
                    ),
                ))
            }

            _ => None,
        }
    }
}

const TOKEN_HTTP: Token = Token(0);
const TOKEN_INGEST: Token = Token(1);
const TOKEN_RELAY: Token = Token(2);
const MAX_IDLE_POLL: Duration = Duration::from_secs(1);

fn min_instant(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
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
        let bound_ingest = ingest_sock.local_addr()?;
        let public_udp_addr = config.public_udp_addr.unwrap_or_else(|| {
            if bound_ingest.ip().is_unspecified() {
                SocketAddr::from((detect_local_ipv4(), bound_ingest.port()))
            } else {
                bound_ingest
            }
        });

        let relay_sock = UdpSocket::bind(config.relay_udp_bind)?;

        let signaling = SignalingServer::bind(
            config.http_bind,
            SignalingConfig::new("whip")
                .with_bearer_token(config.bearer_token)
                .with_index_html(include_str!("../../../web/whip-test.html")),
        )?;

        let now = Instant::now();
        let mut registry = EdgeRegistry::new(config.edge_heartbeat_timeout);
        for (edge_id, relay_addr) in config.edges {
            registry.register_pinned(edge_id, relay_addr, None, 500, now);
        }

        Ok(Self {
            signaling,
            state: OriginState {
                ingest_sock,
                public_udp_addr,
                relay_sock,
                next_session_id: 0,
                publishers: HashMap::new(),
                addr_to_stream: HashMap::new(),
                registry,
                scale_out_threshold_percent: config.scale_out_threshold_percent,
                routes: ForwardTable::new(),
                pli: PliAggregator::new(config.pli_cooldown),
                dummy_reassembler: FrameReassembler::new(Duration::from_millis(150)),
                next_data_seq: HashMap::new(),
                frames_fragmented: 0,
                datagrams_relayed: 0,
                frames_dropped_too_large: 0,
                data_messages_relayed: 0,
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

    /// Register or update a statically pinned downstream Edge relay endpoint.
    pub fn register_edge(&mut self, edge_id: EdgeId, relay_addr: SocketAddr) {
        self.state
            .registry
            .register_pinned(edge_id, relay_addr, None, 500, Instant::now());
        self.state.attach_edge_to_active_streams(edge_id);
    }

    pub fn registry_metrics(&self) -> RegistryMetrics {
        self.state.registry.metrics()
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

    /// Execute one non-blocking tick of signaling, relay PLI/heartbeats, ingest UDP, and timers.
    ///
    /// Returns the earliest deadline at which timers (`str0m`, `PliAggregator`, `EdgeRegistry`)
    /// need the next wakeup, allowing `mio::Poll` to sleep with 0% idle CPU.
    pub fn step(&mut self, now: Instant) -> Option<Instant> {
        // 1) Non-blocking HTTP WHIP signaling + /control/* plane
        self.signaling.poll(&mut self.state);

        // 2) Upstream PLI requests & 13B UDP heartbeats from downstream Edges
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

        // 4) Drive str0m timeouts, collect earliest next deadline, and prune dead sessions
        let mut next_deadline: Option<Instant> = None;
        let streams: Vec<StreamId> = self.state.publishers.keys().copied().collect();
        for stream in streams {
            if let Some(mut deadline) = self.state.drain_publisher(stream) {
                if deadline <= now {
                    if let Some(pub_sess) = self.state.publishers.get_mut(&stream) {
                        let _ = pub_sess.rtc.handle_input(Input::Timeout(now));
                    }
                    if let Some(d) = self.state.drain_publisher(stream) {
                        deadline = d;
                    }
                }
                next_deadline = min_instant(next_deadline, Some(deadline));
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
                if let Some(d) = self.state.drain_publisher(stream) {
                    next_deadline = min_instant(next_deadline, Some(d));
                }
            }
        }

        // 6) Evict expired dynamic Edges and remove them from the fanout table
        for expired_edge in self.state.registry.evict_expired(now) {
            self.state
                .routes
                .remove_target_from_all(Target::DownstreamEdge(expired_edge));
            eprintln!(
                "[origin-node] evicted expired edge {} (heartbeat timeout)",
                expired_edge.0
            );
        }

        next_deadline = min_instant(next_deadline, self.state.pli.next_timeout());
        next_deadline = min_instant(next_deadline, self.state.registry.next_timeout());
        next_deadline
    }

    /// Create and register a `mio::Poll` covering HTTP signaling, ingest UDP, and relay UDP.
    pub fn create_poll(&mut self) -> io::Result<Poll> {
        let poll = Poll::new()?;
        self.signaling.register(poll.registry(), TOKEN_HTTP)?;
        poll.registry()
            .register(&mut self.state.ingest_sock, TOKEN_INGEST, Interest::READABLE)?;
        poll.registry()
            .register(&mut self.state.relay_sock, TOKEN_RELAY, Interest::READABLE)?;
        Ok(poll)
    }

    /// Kernel event-driven main loop (`epoll`/`kqueue`/`IOCP` via `mio`): wakes immediately
    /// on incoming HTTP/UDP packets or the earliest Sans I/O timer deadline.
    pub fn run(&mut self) -> ! {
        let mut poll = self
            .create_poll()
            .expect("failed to initialize mio::Poll for origin-node");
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
                Err(e) => panic!("origin-node mio poll failed: {e}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use node_kit::send_control_request;

    #[test]
    fn mio_poll_wakes_immediately_on_http_control_request() {
        let mut origin = OriginRuntime::bind(OriginConfig {
            http_bind: "127.0.0.1:0".parse().unwrap(),
            ingest_udp_bind: "127.0.0.1:0".parse().unwrap(),
            relay_udp_bind: "127.0.0.1:0".parse().unwrap(),
            edges: Vec::new(),
            ..OriginConfig::default()
        })
        .expect("bind origin");
        let http_addr = origin.http_addr().unwrap();
        let mut poll = origin.create_poll().expect("create_poll");
        let mut events = Events::with_capacity(16);

        let client = std::thread::spawn(move || {
            send_control_request(
                http_addr,
                "GET",
                "/health",
                None,
                None,
                Duration::from_secs(2),
            )
            .expect("health request")
        });

        let started = Instant::now();
        poll.poll(&mut events, Some(Duration::from_secs(1)))
            .expect("poll");
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "mio::Poll must wake immediately on incoming HTTP TCP connection"
        );
        let _ = origin.step(Instant::now());

        let reply = client.join().unwrap();
        assert_eq!(reply.status, 200);
        assert_eq!(reply.body, "{\"status\":\"ok\"}");
    }
}

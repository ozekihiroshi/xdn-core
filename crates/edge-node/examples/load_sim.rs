//! Real-WebRTC load & burst simulator targeting running `origin-node` and `edge-node`
//! instances (e.g. Docker containers constrained to `dm`-class CPU/memory limits).
//!
//! Spawns `rooms` real `str0m` WHIP publishers and `rooms * viewers_per_room` real
//! `str0m` WHEP viewers over real localhost UDP (ICE + DTLS + SRTP), streams
//! 30 fps H.264 (periodic >MTU IDR keyframes + P-frames) + 50 fps Opus audio,
//! injects a simultaneous PLI burst from all viewers, and measures:
//! - End-to-end frame latency (p50 / p95 / p99 / max in milliseconds)
//! - Video/audio frame delivery counts across all viewers
//! - Actual PLIs received at publishers vs total viewer PLIs triggered
//!
//! Usage:
//!   cargo run --release -p edge-node --example load_sim -- \
//!     --rooms 1 --viewers-per-room 30 --duration-secs 8 \
//!     --origin-http 127.0.0.1:8080 --edge-http 127.0.0.1:8081

use std::env;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::sync::Arc;
use std::time::{Duration, Instant};

use node_kit::build_fixed_rtc;
use str0m::change::SdpAnswer;
use str0m::format::Codec;
use str0m::media::{Direction, Frequency, KeyframeRequestKind, MediaKind, MediaTime, Mid, Pt};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc};

const MAGIC_VIDEO: [u8; 4] = *b"XDNV";
const MAGIC_AUDIO: [u8; 4] = *b"XDNA";

struct SimArgs {
    rooms: usize,
    viewers_per_room: usize,
    duration_secs: u64,
    origin_http: SocketAddr,
    edge_http: SocketAddr,
    token: Option<String>,
}

fn parse_args() -> SimArgs {
    let mut rooms = 1usize;
    let mut viewers_per_room = 30usize;
    let mut duration_secs = 8u64;
    let mut origin_http: SocketAddr = "127.0.0.1:8080".parse().unwrap();
    let mut edge_http: SocketAddr = "127.0.0.1:8081".parse().unwrap();
    let mut token = None;

    let args: Vec<String> = env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--rooms" if i + 1 < args.len() => {
                rooms = args[i + 1].parse().expect("valid --rooms");
                i += 2;
            }
            "--viewers-per-room" if i + 1 < args.len() => {
                viewers_per_room = args[i + 1].parse().expect("valid --viewers-per-room");
                i += 2;
            }
            "--duration-secs" if i + 1 < args.len() => {
                duration_secs = args[i + 1].parse().expect("valid --duration-secs");
                i += 2;
            }
            "--origin-http" if i + 1 < args.len() => {
                origin_http = args[i + 1].parse().expect("valid --origin-http");
                i += 2;
            }
            "--edge-http" if i + 1 < args.len() => {
                edge_http = args[i + 1].parse().expect("valid --edge-http");
                i += 2;
            }
            "--token" if i + 1 < args.len() => {
                token = Some(args[i + 1].clone());
                i += 2;
            }
            _ => i += 1,
        }
    }

    SimArgs {
        rooms,
        viewers_per_room,
        duration_secs,
        origin_http,
        edge_http,
        token,
    }
}

struct HttpReply {
    status: u16,
    location: Option<String>,
    body: String,
}

fn http_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    token: Option<&str>,
    body: &str,
) -> HttpReply {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(3))
        .unwrap_or_else(|e| panic!("failed to connect {addr}: {e}"));
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    stream.set_write_timeout(Some(Duration::from_secs(5))).unwrap();

    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    if let Some(ct) = content_type {
        req.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    req.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
    stream.write_all(req.as_bytes()).unwrap();

    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, resp_body) = raw.split_once("\r\n\r\n").expect("valid http response");
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut location = None;
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':')
            && k.eq_ignore_ascii_case("location")
        {
            location = Some(v.trim().to_string());
        }
    }
    HttpReply {
        status,
        location,
        body: resp_body.to_string(),
    }
}

struct PubPeer {
    location: String,
    rtc: Rtc,
    sock: UdpSocket,
    video_mid: Mid,
    audio_mid: Mid,
    video_pt: Pt,
    audio_pt: Pt,
    connected: bool,
    video_frames_sent: u64,
    audio_frames_sent: u64,
    plis_received: u64,
}

struct ViewPeer {
    location: String,
    rtc: Rtc,
    sock: UdpSocket,
    video_mid: Mid,
    connected: bool,
    video_frames_rx: u64,
    audio_frames_rx: u64,
}

fn step_socket_and_rtc(
    rtc: &mut Rtc,
    sock: &UdpSocket,
    now: Instant,
    buf: &mut [u8],
    on_event: &mut impl FnMut(Event),
) {
    let local = sock.local_addr().unwrap();
    loop {
        match sock.recv_from(buf) {
            Ok((n, src)) => {
                if let Ok(receive) = Receive::new(Protocol::Udp, src, local, &buf[..n]) {
                    let input = Input::Receive(now, receive);
                    if rtc.accepts(&input) {
                        let _ = rtc.handle_input(input);
                    }
                }
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(_) => break,
        }
    }
    loop {
        match rtc.poll_output() {
            Ok(Output::Timeout(deadline)) => {
                if deadline <= now {
                    let _ = rtc.handle_input(Input::Timeout(now));
                } else {
                    break;
                }
            }
            Ok(Output::Transmit(tx)) => {
                let _ = sock.send_to(&tx.contents, tx.destination);
            }
            Ok(Output::Event(ev)) => on_event(ev),
            Err(_) => break,
        }
    }
}

/// Build an Annex-B H.264 access unit with an embedded microsecond timestamp
/// right after the NAL header so viewers can compute exact end-to-end latency.
fn make_video_frame(is_keyframe: bool, sent_us: u64) -> Arc<[u8]> {
    let payload_size = if is_keyframe { 3800 } else { 700 };
    let mut au = Vec::with_capacity(payload_size + 40);
    if is_keyframe {
        // SPS (7) + PPS (8) + IDR (5)
        au.extend_from_slice(&[0, 0, 0, 1, 0x67, 0x42, 0xe0, 0x1f, 0xda, 0x01, 0x40, 0x16]);
        au.extend_from_slice(&[0, 0, 0, 1, 0x68, 0xce, 0x3c, 0x80]);
        au.extend_from_slice(&[0, 0, 0, 1, 0x65]);
    } else {
        // Non-IDR P-frame (NAL type 1)
        au.extend_from_slice(&[0, 0, 0, 1, 0x41]);
    }
    au.extend_from_slice(&MAGIC_VIDEO);
    au.extend_from_slice(&sent_us.to_be_bytes());
    // Fill with non-zero bytes (0x20..0xE0) so start-code emulation never occurs
    for i in 0..payload_size {
        au.push(((i % 192) + 0x20) as u8);
    }
    Arc::from(au)
}

fn make_audio_frame(sent_us: u64) -> Arc<[u8]> {
    let mut pkt = Vec::with_capacity(64);
    pkt.extend_from_slice(&MAGIC_AUDIO);
    pkt.extend_from_slice(&sent_us.to_be_bytes());
    pkt.resize(64, 0x5A);
    Arc::from(pkt)
}

fn extract_timestamp(data: &[u8], magic: &[u8; 4]) -> Option<u64> {
    let pos = data.windows(4).position(|w| w == magic)?;
    let ts_start = pos + 4;
    if ts_start + 8 > data.len() {
        return None;
    }
    Some(u64::from_be_bytes(data[ts_start..ts_start + 8].try_into().ok()?))
}

fn percentile_ms(sorted_us: &[u64], pct: f64) -> f64 {
    if sorted_us.is_empty() {
        return 0.0;
    }
    let idx = (((sorted_us.len() - 1) as f64) * pct / 100.0).round() as usize;
    sorted_us[idx.min(sorted_us.len() - 1)] as f64 / 1000.0
}

fn main() {
    let args = parse_args();
    let total_viewers = args.rooms * args.viewers_per_room;
    let sim_epoch = Instant::now();
    let mut recv_buf = vec![0u8; 4096];

    println!(
        "[load_sim] Starting: rooms={}, viewers_per_room={} (total_viewers={}), duration={}s",
        args.rooms, args.viewers_per_room, total_viewers, args.duration_secs
    );

    // 1) Connect WHIP publishers
    let mut pubs: Vec<PubPeer> = Vec::with_capacity(args.rooms);
    for r in 0..args.rooms {
        let stream_id = (r + 1) as u64;
        let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
        sock.set_nonblocking(true).unwrap();
        let mut rtc = build_fixed_rtc(Instant::now());
        rtc.add_local_candidate(Candidate::host(sock.local_addr().unwrap(), "udp").unwrap());

        let mut ch = rtc.sdp_api();
        let video_mid = ch.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
        let audio_mid = ch.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
        let (offer, pending) = ch.apply().unwrap();

        let reply = http_call(
            args.origin_http,
            "POST",
            &format!("/whip/{stream_id}"),
            Some("application/sdp"),
            args.token.as_deref(),
            &offer.to_sdp_string(),
        );
        assert_eq!(reply.status, 201, "WHIP failed for stream {stream_id}: {}", reply.body);
        rtc.sdp_api()
            .accept_answer(pending, SdpAnswer::from_sdp_string(&reply.body).unwrap())
            .unwrap();

        let video_pt = rtc
            .writer(video_mid)
            .unwrap()
            .payload_params()
            .find(|p| p.spec().codec == Codec::H264)
            .unwrap()
            .pt();
        let audio_pt = rtc
            .writer(audio_mid)
            .unwrap()
            .payload_params()
            .find(|p| p.spec().codec == Codec::Opus)
            .unwrap()
            .pt();

        pubs.push(PubPeer {
            location: reply.location.expect("WHIP location"),
            rtc,
            sock,
            video_mid,
            audio_mid,
            video_pt,
            audio_pt,
            connected: false,
            video_frames_sent: 0,
            audio_frames_sent: 0,
            plis_received: 0,
        });
    }

    // 2) Connect WHEP viewers (simultaneous burst join!)
    let join_start = Instant::now();
    let mut viewers: Vec<ViewPeer> = Vec::with_capacity(total_viewers);
    for r in 0..args.rooms {
        let stream_id = (r + 1) as u64;
        for _ in 0..args.viewers_per_room {
            let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
            sock.set_nonblocking(true).unwrap();
            let mut rtc = build_fixed_rtc(Instant::now());
            rtc.add_local_candidate(Candidate::host(sock.local_addr().unwrap(), "udp").unwrap());

            let mut ch = rtc.sdp_api();
            let video_mid = ch.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
            let _audio_mid = ch.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
            let (offer, pending) = ch.apply().unwrap();

            let reply = http_call(
                args.edge_http,
                "POST",
                &format!("/whep/{stream_id}"),
                Some("application/sdp"),
                args.token.as_deref(),
                &offer.to_sdp_string(),
            );
            assert_eq!(reply.status, 201, "WHEP failed for stream {stream_id}: {}", reply.body);
            rtc.sdp_api()
                .accept_answer(pending, SdpAnswer::from_sdp_string(&reply.body).unwrap())
                .unwrap();

            viewers.push(ViewPeer {
                location: reply.location.expect("WHEP location"),
                rtc,
                sock,
                video_mid,
                connected: false,
                video_frames_rx: 0,
                audio_frames_rx: 0,
            });
        }
    }
    println!(
        "[load_sim] Negotiated {} WHIP + {} WHEP sessions in {:.0} ms",
        pubs.len(),
        viewers.len(),
        join_start.elapsed().as_secs_f64() * 1000.0
    );

    // 3) Handshake phase: wait up to 8s for all peers to reach Event::Connected
    let hs_start = Instant::now();
    let hs_deadline = hs_start + Duration::from_secs(8);
    while Instant::now() < hs_deadline {
        let now = Instant::now();
        for p in &mut pubs {
            step_socket_and_rtc(&mut p.rtc, &p.sock, now, &mut recv_buf, &mut |ev| {
                if matches!(ev, Event::Connected) {
                    p.connected = true;
                }
            });
        }
        for v in &mut viewers {
            step_socket_and_rtc(&mut v.rtc, &v.sock, now, &mut recv_buf, &mut |ev| {
                if matches!(ev, Event::Connected) {
                    v.connected = true;
                }
            });
        }
        let pub_ok = pubs.iter().filter(|p| p.connected).count();
        let view_ok = viewers.iter().filter(|v| v.connected).count();
        if pub_ok == pubs.len() && view_ok == viewers.len() {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }

    let pub_connected = pubs.iter().filter(|p| p.connected).count();
    let view_connected = viewers.iter().filter(|v| v.connected).count();
    println!(
        "[load_sim] Connected: publishers={}/{}, viewers={}/{} in {:.0} ms",
        pub_connected,
        pubs.len(),
        view_connected,
        viewers.len(),
        hs_start.elapsed().as_secs_f64() * 1000.0
    );

    // 4) Streaming + simultaneous PLI burst phase
    let stream_start = Instant::now();
    let stream_end = stream_start + Duration::from_secs(args.duration_secs);
    let pli_burst_at = stream_start + Duration::from_secs(2);
    let mut pli_burst_fired = false;
    let mut viewer_plis_sent = 0u64;

    let video_interval = Duration::from_millis(33); // ~30 fps
    let audio_interval = Duration::from_millis(20); // 50 fps Opus
    let mut next_video = stream_start;
    let mut next_audio = stream_start;
    let mut video_tick: u64 = 0;
    let mut audio_tick: u64 = 0;

    let mut video_latencies_us: Vec<u64> = Vec::with_capacity(total_viewers * 300);
    let mut audio_latencies_us: Vec<u64> = Vec::with_capacity(total_viewers * 400);

    while Instant::now() < stream_end {
        let now = Instant::now();
        let now_us = now.duration_since(sim_epoch).as_micros() as u64;

        // Emit video frame (~30fps; every 30th frame is a >MTU 3.8KB IDR keyframe)
        if now >= next_video {
            let is_kf = video_tick.is_multiple_of(30);
            let frame = make_video_frame(is_kf, now_us);
            let rtp_ts = video_tick * 3000; // 90kHz / 30fps
            for p in &mut pubs {
                if p.connected
                    && let Some(writer) = p.rtc.writer(p.video_mid)
                    && writer
                        .write(
                            p.video_pt,
                            now,
                            MediaTime::new(rtp_ts, Frequency::NINETY_KHZ),
                            Arc::clone(&frame),
                        )
                        .is_ok()
                {
                    p.video_frames_sent += 1;
                }
            }
            video_tick += 1;
            next_video += video_interval;
        }

        // Emit Opus audio frame (50fps / 20ms)
        if now >= next_audio {
            let frame = make_audio_frame(now_us);
            let rtp_ts = audio_tick * 960; // 48kHz / 50fps
            for p in &mut pubs {
                if p.connected
                    && let Some(writer) = p.rtc.writer(p.audio_mid)
                    && writer
                        .write(
                            p.audio_pt,
                            now,
                            MediaTime::new(rtp_ts, Frequency::FORTY_EIGHT_KHZ),
                            Arc::clone(&frame),
                        )
                        .is_ok()
                {
                    p.audio_frames_sent += 1;
                }
            }
            audio_tick += 1;
            next_audio += audio_interval;
        }

        // Fire simultaneous PLI burst from ALL viewers at t=+2s
        if !pli_burst_fired && now >= pli_burst_at {
            pli_burst_fired = true;
            for v in &mut viewers {
                if v.connected
                    && let Some(mut writer) = v.rtc.writer(v.video_mid)
                    && writer.request_keyframe(None, KeyframeRequestKind::Pli).is_ok()
                {
                    viewer_plis_sent += 1;
                }
            }
            println!("[load_sim] Fired simultaneous PLI burst from {viewer_plis_sent} viewers!");
        }

        // Drive all publishers
        for p in &mut pubs {
            step_socket_and_rtc(&mut p.rtc, &p.sock, now, &mut recv_buf, &mut |ev| {
                if matches!(ev, Event::KeyframeRequest(_)) {
                    p.plis_received += 1;
                }
            });
        }

        // Drive all viewers and record exact end-to-end latencies
        for v in &mut viewers {
            step_socket_and_rtc(&mut v.rtc, &v.sock, now, &mut recv_buf, &mut |ev| {
                if let Event::MediaData(data) = ev {
                    let rx_us = Instant::now().duration_since(sim_epoch).as_micros() as u64;
                    if data.params.spec().codec == Codec::H264 {
                        v.video_frames_rx += 1;
                        if let Some(sent_us) = extract_timestamp(&data.data, &MAGIC_VIDEO) {
                            video_latencies_us.push(rx_us.saturating_sub(sent_us));
                        }
                    } else if data.params.spec().codec == Codec::Opus {
                        v.audio_frames_rx += 1;
                        if let Some(sent_us) = extract_timestamp(&data.data, &MAGIC_AUDIO) {
                            audio_latencies_us.push(rx_us.saturating_sub(sent_us));
                        }
                    }
                }
            });
        }

        std::thread::sleep(Duration::from_millis(1));
    }

    // 5) Fetch final server metrics before teardown
    let origin_metrics = http_call(
        args.origin_http,
        "GET",
        "/metrics",
        None,
        args.token.as_deref(),
        "",
    )
    .body;
    let edge_metrics = http_call(
        args.edge_http,
        "GET",
        "/metrics",
        None,
        args.token.as_deref(),
        "",
    )
    .body;

    // 6) Cleanly tear down all sessions via DELETE
    for v in &viewers {
        let _ = http_call(
            args.edge_http,
            "DELETE",
            &v.location,
            None,
            args.token.as_deref(),
            "",
        );
    }
    for p in &pubs {
        let _ = http_call(
            args.origin_http,
            "DELETE",
            &p.location,
            None,
            args.token.as_deref(),
            "",
        );
    }

    // 7) Compute and print summary report
    video_latencies_us.sort_unstable();
    audio_latencies_us.sort_unstable();

    let total_pub_video: u64 = pubs.iter().map(|p| p.video_frames_sent).sum();
    let total_pub_audio: u64 = pubs.iter().map(|p| p.audio_frames_sent).sum();
    let total_pub_plis: u64 = pubs.iter().map(|p| p.plis_received).sum();
    let total_view_video: u64 = viewers.iter().map(|v| v.video_frames_rx).sum();
    let total_view_audio: u64 = viewers.iter().map(|v| v.audio_frames_rx).sum();
    let expected_view_video = total_pub_video * args.viewers_per_room as u64;
    let expected_view_audio = total_pub_audio * args.viewers_per_room as u64;
    let video_delivery_pct = if expected_view_video > 0 {
        (total_view_video as f64 / expected_view_video as f64) * 100.0
    } else {
        0.0
    };
    let audio_delivery_pct = if expected_view_audio > 0 {
        (total_view_audio as f64 / expected_view_audio as f64) * 100.0
    } else {
        0.0
    };

    println!("\n================ LOAD SIMULATION REPORT ================");
    println!(
        "Topology         : {} room(s) x {} viewers = {} concurrent WebRTC viewers",
        args.rooms, args.viewers_per_room, total_viewers
    );
    println!(
        "Connected        : publishers {}/{}, viewers {}/{}",
        pub_connected,
        pubs.len(),
        view_connected,
        viewers.len()
    );
    println!(
        "Video delivered  : {}/{} ({:.2}%) | E2E latency p50={:.2}ms p95={:.2}ms p99={:.2}ms max={:.2}ms",
        total_view_video,
        expected_view_video,
        video_delivery_pct,
        percentile_ms(&video_latencies_us, 50.0),
        percentile_ms(&video_latencies_us, 95.0),
        percentile_ms(&video_latencies_us, 99.0),
        percentile_ms(&video_latencies_us, 100.0),
    );
    println!(
        "Audio delivered  : {}/{} ({:.2}%) | E2E latency p50={:.2}ms p95={:.2}ms p99={:.2}ms max={:.2}ms",
        total_view_audio,
        expected_view_audio,
        audio_delivery_pct,
        percentile_ms(&audio_latencies_us, 50.0),
        percentile_ms(&audio_latencies_us, 95.0),
        percentile_ms(&audio_latencies_us, 99.0),
        percentile_ms(&audio_latencies_us, 100.0),
    );
    println!(
        "PLI Burst Shield : viewer PLIs sent={} -> publisher PLIs received={} (per {} room(s))",
        viewer_plis_sent, total_pub_plis, args.rooms
    );
    println!("Origin /metrics  : {origin_metrics}");
    println!("Edge   /metrics  : {edge_metrics}");
    println!("========================================================");
}

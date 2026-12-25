//! End-to-end loopback integration test exercising the complete real path:
//!
//! ```text
//! str0m WHIP Publisher
//!   --[HTTP POST /whip/1 + real UDP ICE/DTLS/SRTP]--> origin-node
//!   --[28B-header MTU <= 1200B UDP relay fragments]--> edge-node
//!   --[HTTP POST /whep/1 + real UDP ICE/DTLS/SRTP]--> str0m WHEP Viewer
//!
//! str0m WHEP Viewer (initial PLI / explicit PLI)
//!   --> edge-node PliAggregator --[9B UDP PLI]--> origin-node PliAggregator
//!   --> str0m WHIP Publisher receives Event::KeyframeRequest
//! ```

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::sync::Arc;
use std::time::{Duration, Instant};

use core_router::EdgeId;
use edge_node::{EdgeConfig, EdgeRuntime};
use node_kit::build_fixed_rtc;
use origin_node::{OriginConfig, OriginRuntime};
use str0m::change::SdpAnswer;
use str0m::format::Codec;
use str0m::media::{Direction, Frequency, KeyframeRequestKind, MediaKind, MediaTime};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc};

struct HttpReply {
    status: u16,
    location: Option<String>,
    body: String,
}

fn http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    content_type: Option<&str>,
    body: &str,
) -> HttpReply {
    let mut stream = TcpStream::connect(addr).expect("connect http");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("timeout");

    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n");
    if let Some(ct) = content_type {
        req.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    req.push_str(&format!("Content-Length: {}\r\n\r\n{body}", body.len()));
    stream.write_all(req.as_bytes()).expect("write http");

    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read http");

    let (head, resp_body) = raw.split_once("\r\n\r\n").expect("valid http response");
    let mut lines = head.split("\r\n");
    let status_line = lines.next().expect("status line");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("numeric status");

    let mut location = None;
    for line in lines {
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

fn step_peer(
    rtc: &mut Rtc,
    sock: &UdpSocket,
    now: Instant,
    on_event: &mut impl FnMut(Event),
) {
    let mut buf = [0u8; 4096];
    let local = sock.local_addr().unwrap();
    loop {
        match sock.recv_from(&mut buf) {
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
        match rtc.poll_output().expect("poll_output") {
            Output::Timeout(deadline) => {
                if deadline <= now {
                    let _ = rtc.handle_input(Input::Timeout(now));
                } else {
                    break;
                }
            }
            Output::Transmit(tx) => {
                let _ = sock.send_to(&tx.contents, tx.destination);
            }
            Output::Event(ev) => on_event(ev),
        }
    }
}

/// Minimal synthetic Annex-B H.264 access unit containing SPS + PPS + IDR slice
/// large enough (> 3,800 bytes) to force multi-fragment UDP relay (> 1,200B MTU).
fn synthetic_large_h264_keyframe() -> Vec<u8> {
    let mut au = Vec::with_capacity(4200);
    // SPS (NAL type 7)
    au.extend_from_slice(&[0, 0, 0, 1, 0x67, 0x42, 0xe0, 0x1f, 0xda, 0x01, 0x40, 0x16]);
    // PPS (NAL type 8)
    au.extend_from_slice(&[0, 0, 0, 1, 0x68, 0xce, 0x3c, 0x80]);
    // IDR slice (NAL type 5) with 4,000 bytes payload -> forces 4 relay fragments
    au.extend_from_slice(&[0, 0, 0, 1, 0x65]);
    for i in 0..4000usize {
        // Avoid accidental 0x00 0x00 0x01 start-code emulation in payload bytes
        au.push(((i % 200) + 0x10) as u8);
    }
    au
}

#[test]
fn end_to_end_whip_origin_relay_edge_whep_media_and_pli() {
    let t0 = Instant::now();

    // 1) Bind Origin and Edge on ephemeral localhost ports and connect their relay sockets.
    let mut origin = OriginRuntime::bind(OriginConfig {
        http_bind: "127.0.0.1:0".parse().unwrap(),
        ingest_udp_bind: "127.0.0.1:0".parse().unwrap(),
        public_udp_addr: None,
        relay_udp_bind: "127.0.0.1:0".parse().unwrap(),
        edges: Vec::new(),
        pli_cooldown: Duration::from_millis(50),
        ..OriginConfig::default()
    })
    .expect("bind origin");

    let mut edge = EdgeRuntime::bind(EdgeConfig {
        http_bind: "127.0.0.1:0".parse().unwrap(),
        viewer_udp_bind: "127.0.0.1:0".parse().unwrap(),
        public_udp_addr: None,
        relay_udp_bind: "127.0.0.1:0".parse().unwrap(),
        origin_relay_addr: origin.relay_udp_addr().unwrap(),
        pli_cooldown: Duration::from_millis(50),
        reassembly_max_age: Duration::from_millis(200),
        ..EdgeConfig::default()
    })
    .expect("bind edge");

    origin.register_edge(EdgeId(1), edge.relay_udp_addr().unwrap());

    let origin_http = origin.http_addr().unwrap();
    let edge_http = edge.http_addr().unwrap();

    // 2) Create WHIP publisher peer (SendOnly video + audio) and negotiate via HTTP POST /whip/1.
    let pub_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    pub_sock.set_nonblocking(true).unwrap();
    let mut pub_rtc = build_fixed_rtc(t0);
    pub_rtc.add_local_candidate(Candidate::host(pub_sock.local_addr().unwrap(), "udp").unwrap());

    let mut changes = pub_rtc.sdp_api();
    let pub_video_mid = changes.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    let pub_audio_mid = changes.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    let (pub_offer, pub_pending) = changes.apply().expect("publisher offer");
    let pub_offer_sdp = pub_offer.to_sdp_string();

    let whip_thread = std::thread::spawn(move || {
        http_request(
            origin_http,
            "POST",
            "/whip/1",
            Some("application/sdp"),
            &pub_offer_sdp,
        )
    });
    while !whip_thread.is_finished() {
        origin.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    let whip_reply = whip_thread.join().unwrap();
    assert_eq!(whip_reply.status, 201, "WHIP failed: {}", whip_reply.body);
    let whip_location = whip_reply.location.expect("WHIP Location header");
    pub_rtc
        .sdp_api()
        .accept_answer(
            pub_pending,
            SdpAnswer::from_sdp_string(&whip_reply.body).expect("parse WHIP answer"),
        )
        .expect("accept WHIP answer");

    // 3) Create WHEP viewer peer (RecvOnly video + audio) and negotiate via HTTP POST /whep/1.
    let view_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    view_sock.set_nonblocking(true).unwrap();
    let mut view_rtc = build_fixed_rtc(t0);
    view_rtc.add_local_candidate(Candidate::host(view_sock.local_addr().unwrap(), "udp").unwrap());

    let mut vchanges = view_rtc.sdp_api();
    let view_video_mid =
        vchanges.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
    let _view_audio_mid =
        vchanges.add_media(MediaKind::Audio, Direction::RecvOnly, None, None, None);
    let (view_offer, view_pending) = vchanges.apply().expect("viewer offer");
    let view_offer_sdp = view_offer.to_sdp_string();

    let whep_thread = std::thread::spawn(move || {
        http_request(
            edge_http,
            "POST",
            "/whep/1",
            Some("application/sdp"),
            &view_offer_sdp,
        )
    });
    while !whep_thread.is_finished() {
        edge.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    let whep_reply = whep_thread.join().unwrap();
    assert_eq!(whep_reply.status, 201, "WHEP failed: {}", whep_reply.body);
    let whep_location = whep_reply.location.expect("WHEP Location header");
    view_rtc
        .sdp_api()
        .accept_answer(
            view_pending,
            SdpAnswer::from_sdp_string(&whep_reply.body).expect("parse WHEP answer"),
        )
        .expect("accept WHEP answer");

    // 4) Drive ICE + DTLS + SRTP handshake, verify PLI propagation and multi-fragment media delivery.
    let expected_video = synthetic_large_h264_keyframe();
    let expected_audio = vec![0xF8u8, 0xFF, 0xFE, 0x01, 0x02, 0x03, 0x04, 0x05];

    let mut pub_connected = false;
    let mut view_connected = false;
    let mut sent_media = false;
    let mut viewer_got_video = false;
    let mut viewer_got_audio = false;
    let mut viewer_requested_pli = false;
    let mut pub_received_pli = false;

    let pub_video_pt = pub_rtc
        .writer(pub_video_mid)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == Codec::H264)
        .expect("H.264 PT")
        .pt();
    let pub_audio_pt = pub_rtc
        .writer(pub_audio_mid)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == Codec::Opus)
        .expect("Opus PT")
        .pt();

    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline && !(pub_received_pli && viewer_got_video && viewer_got_audio) {
        let now = Instant::now();

        step_peer(&mut pub_rtc, &pub_sock, now, &mut |ev| match ev {
            Event::Connected => pub_connected = true,
            Event::KeyframeRequest(_) => pub_received_pli = true,
            _ => {}
        });

        origin.step(now);
        edge.step(now);

        step_peer(&mut view_rtc, &view_sock, now, &mut |ev| match ev {
            Event::Connected => view_connected = true,
            Event::MediaData(data) => {
                if data.params.spec().codec == Codec::H264
                    && data.data.as_ref() == expected_video.as_slice()
                {
                    viewer_got_video = true;
                } else if data.params.spec().codec == Codec::Opus
                    && data.data.as_ref() == expected_audio.as_slice()
                {
                    viewer_got_audio = true;
                }
            }
            _ => {}
        });

        // Step A: Once both ICE+DTLS sessions are Connected, publish a >MTU H.264 IDR
        // keyframe (4 KB -> 4 UDP relay fragments) and an Opus audio frame.
        if pub_connected && view_connected && !sent_media {
            sent_media = true;
            pub_rtc
                .writer(pub_video_mid)
                .unwrap()
                .write(
                    pub_video_pt,
                    now,
                    MediaTime::new(90_000, Frequency::NINETY_KHZ),
                    Arc::<[u8]>::from(expected_video.as_slice()),
                )
                .expect("write video keyframe");
            pub_rtc
                .writer(pub_audio_mid)
                .unwrap()
                .write(
                    pub_audio_pt,
                    now,
                    MediaTime::new(48_000, Frequency::FORTY_EIGHT_KHZ),
                    Arc::<[u8]>::from(expected_audio.as_slice()),
                )
                .expect("write opus frame");
        }

        // Step B: Once the viewer has received the stream (establishing SSRC on both
        // Viewer and Origin), send a real RTCP PLI from Viewer -> Edge -> Origin -> Publisher.
        if viewer_got_video && !viewer_requested_pli {
            viewer_requested_pli = true;
            view_rtc
                .writer(view_video_mid)
                .unwrap()
                .request_keyframe(None, KeyframeRequestKind::Pli)
                .expect("viewer request_keyframe");
        }

        std::thread::sleep(Duration::from_millis(2));
    }

    assert!(pub_connected, "publisher ICE+DTLS did not connect");
    assert!(view_connected, "viewer ICE+DTLS did not connect");
    assert!(
        pub_received_pli,
        "viewer initial PLI did not propagate Edge -> Origin -> Publisher"
    );
    assert!(
        viewer_got_video,
        "viewer did not receive reassembled >MTU H.264 IDR keyframe"
    );
    assert!(
        viewer_got_audio,
        "viewer did not receive Opus audio frame"
    );

    // Verify core-router metrics observed real fragmentation + PLI aggregation.
    let origin_metrics = origin.metrics();
    let edge_metrics = edge.metrics();
    assert_eq!(origin.frames_fragmented(), 2);
    assert!(origin_metrics.pli.emitted >= 1);
    assert!(edge_metrics.pli.emitted >= 1);
    assert!(edge_metrics.relay.multi_packet_reassembled >= 1);
    assert!(edge_metrics.relay.single_packet_fast_path >= 1);

    // 5) Tear down sessions cleanly via HTTP DELETE Location.
    let del_whep = std::thread::spawn(move || {
        http_request(edge_http, "DELETE", &whep_location, None, "")
    });
    while !del_whep.is_finished() {
        edge.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(del_whep.join().unwrap().status, 200);
    assert_eq!(edge.metrics().active_targets, 0);

    let del_whip = std::thread::spawn(move || {
        http_request(origin_http, "DELETE", &whip_location, None, "")
    });
    while !del_whip.is_finished() {
        origin.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(del_whip.join().unwrap().status, 200);
    assert_eq!(origin.metrics().active_streams, 0);
}

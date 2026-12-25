//! End-to-end integration test for the Step 3-1 dynamic control plane:
//! - Origin starts with zero static Edges.
//! - Edge 1 and Edge 2 dynamically register via `POST /control/edges`.
//! - Least-loaded viewer routing via `GET /control/route/{stream_id}`.
//! - Live >MTU H.264 keyframe fans out from WHIP Publisher to BOTH dynamic Edges.
//! - Edge 2 stops heartbeating (crash simulation) -> Origin automatically evicts Edge 2
//!   after `edge_heartbeat_timeout` and removes it from `ForwardTable`.
//! - Edge 1 gracefully deregisters via `DELETE /control/edges/1`.

use std::io::ErrorKind;
use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::time::{Duration, Instant};

use core_router::EdgeId;
use edge_node::{EdgeConfig, EdgeRuntime};
use node_kit::{build_fixed_rtc, json_get_str, json_get_u64, send_control_request};
use origin_node::{OriginConfig, OriginRuntime};
use str0m::change::SdpAnswer;
use str0m::format::Codec;
use str0m::media::{Direction, Frequency, MediaKind, MediaTime};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc};

fn run_http_while_stepping(
    origin: &mut OriginRuntime,
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&str>,
) -> node_kit::ControlHttpResponse {
    let method = method.to_string();
    let path = path.to_string();
    let token = token.map(str::to_string);
    let body = body.map(str::to_string);

    let handle = std::thread::spawn(move || {
        send_control_request(
            addr,
            &method,
            &path,
            token.as_deref(),
            body.as_deref(),
            Duration::from_secs(2),
        )
        .expect("control HTTP request")
    });
    while !handle.is_finished() {
        origin.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    handle.join().unwrap()
}

fn synthetic_large_h264_keyframe() -> Vec<u8> {
    let mut au = Vec::with_capacity(4200);
    au.extend_from_slice(&[0, 0, 0, 1, 0x67, 0x42, 0xe0, 0x1f, 0xda, 0x01, 0x40, 0x16]);
    au.extend_from_slice(&[0, 0, 0, 1, 0x68, 0xce, 0x3c, 0x80]);
    au.extend_from_slice(&[0, 0, 0, 1, 0x65]);
    for i in 0..4000usize {
        au.push(((i % 200) + 0x10) as u8);
    }
    au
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

#[test]
fn dynamic_multi_edge_registration_routing_fanout_and_heartbeat_eviction() {
    let token = "ctrl-secret";

    // 1) Origin starts with ZERO static edges and a 600ms heartbeat expiry (short enough
    //    for fast tests, long enough to survive debug-mode DTLS cert generation on CI).
    let mut origin = OriginRuntime::bind(OriginConfig {
        http_bind: "127.0.0.1:0".parse().unwrap(),
        ingest_udp_bind: "127.0.0.1:0".parse().unwrap(),
        public_udp_addr: None,
        relay_udp_bind: "127.0.0.1:0".parse().unwrap(),
        edges: Vec::new(),
        pli_cooldown: Duration::from_millis(50),
        edge_heartbeat_timeout: Duration::from_millis(600),
        scale_out_threshold_percent: 60,
        bearer_token: Some(token.to_string()),
    })
    .expect("bind origin");

    let origin_http = origin.http_addr().unwrap();
    let origin_relay = origin.relay_udp_addr().unwrap();

    // Unauthenticated control call must be rejected with 401.
    let unauth = run_http_while_stepping(&mut origin, origin_http, "GET", "/control/edges", None, None);
    assert_eq!(unauth.status, 401);

    // No edges registered yet -> /control/route/1 returns 503.
    let empty_route = run_http_while_stepping(
        &mut origin,
        origin_http,
        "GET",
        "/control/route/1",
        Some(token),
        None,
    );
    assert_eq!(empty_route.status, 503);

    // 2) Bind Edge 1 and Edge 2 with auto-registration pointed at Origin's HTTP control plane.
    let mut edge1 = EdgeRuntime::bind(EdgeConfig {
        edge_id: EdgeId(1),
        http_bind: "127.0.0.1:0".parse().unwrap(),
        viewer_udp_bind: "127.0.0.1:0".parse().unwrap(),
        relay_udp_bind: "127.0.0.1:0".parse().unwrap(),
        origin_relay_addr: origin_relay,
        origin_control_http: Some(origin_http),
        public_whep_base: Some("http://edge1.local:8081".to_string()),
        max_viewers: 100,
        heartbeat_interval: Duration::from_millis(80),
        bearer_token: Some(token.to_string()),
        ..EdgeConfig::default()
    })
    .expect("bind edge1");

    let mut edge2 = EdgeRuntime::bind(EdgeConfig {
        edge_id: EdgeId(2),
        http_bind: "127.0.0.1:0".parse().unwrap(),
        viewer_udp_bind: "127.0.0.1:0".parse().unwrap(),
        relay_udp_bind: "127.0.0.1:0".parse().unwrap(),
        origin_relay_addr: origin_relay,
        origin_control_http: Some(origin_http),
        public_whep_base: Some("http://edge2.local:8082".to_string()),
        max_viewers: 100,
        heartbeat_interval: Duration::from_millis(80),
        bearer_token: Some(token.to_string()),
        ..EdgeConfig::default()
    })
    .expect("bind edge2");

    // Register Edge 1 and Edge 2 via HTTP POST /control/edges.
    let r1 = std::thread::spawn(move || {
        let ok = edge1.register_with_origin().expect("edge1 register");
        (edge1, ok)
    });
    while !r1.is_finished() {
        origin.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    let (mut edge1, ok1) = r1.join().unwrap();
    assert!(ok1);

    let r2 = std::thread::spawn(move || {
        let ok = edge2.register_with_origin().expect("edge2 register");
        (edge2, ok)
    });
    while !r2.is_finished() {
        origin.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    let (mut edge2, ok2) = r2.join().unwrap();
    assert!(ok2);

    assert_eq!(origin.registry_metrics().active_edges, 2);

    // 3) Report heavier load on Edge 1 (80/100) vs Edge 2 (10/100) and verify least-loaded routing.
    let hb1 = run_http_while_stepping(
        &mut origin,
        origin_http,
        "POST",
        "/control/edges/1/heartbeat",
        Some(token),
        Some("{\"active_viewers\":80}"),
    );
    assert_eq!(hb1.status, 200);
    let hb2 = run_http_while_stepping(
        &mut origin,
        origin_http,
        "POST",
        "/control/edges/2/heartbeat",
        Some(token),
        Some("{\"active_viewers\":10}"),
    );
    assert_eq!(hb2.status, 200);

    let routed = run_http_while_stepping(
        &mut origin,
        origin_http,
        "GET",
        "/control/route/7",
        Some(token),
        None,
    );
    assert_eq!(routed.status, 200);
    assert_eq!(json_get_u64(&routed.body, "edge_id"), Some(2));
    assert_eq!(
        json_get_str(&routed.body, "whep_endpoint").as_deref(),
        Some("http://edge2.local:8082/whep/7")
    );

    // 4) Publish a real >MTU H.264 IDR keyframe via WHIP and verify BOTH dynamic Edges receive it.
    let t0 = Instant::now();
    let pub_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    pub_sock.set_nonblocking(true).unwrap();
    let mut pub_rtc = build_fixed_rtc(t0);
    pub_rtc.add_local_candidate(Candidate::host(pub_sock.local_addr().unwrap(), "udp").unwrap());

    let mut changes = pub_rtc.sdp_api();
    let pub_video_mid = changes.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    let (pub_offer, pub_pending) = changes.apply().unwrap();
    let offer_sdp = pub_offer.to_sdp_string();

    // Refresh both Edge heartbeats right after debug DTLS cert generation.
    let now = Instant::now();
    edge1.send_heartbeat(now);
    edge2.send_heartbeat(now);
    origin.step(now);

    let whip_resp = {
        let handle = std::thread::spawn(move || {
            let mut stream = std::net::TcpStream::connect(origin_http).unwrap();
            use std::io::{Read, Write};
            let req = format!(
                "POST /whip/7 HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/sdp\r\nContent-Length: {}\r\n\r\n{}",
                offer_sdp.len(),
                offer_sdp
            );
            stream.write_all(req.as_bytes()).unwrap();
            let mut raw = String::new();
            stream.read_to_string(&mut raw).unwrap();
            raw.split_once("\r\n\r\n").unwrap().1.to_string()
        });
        while !handle.is_finished() {
            origin.step(Instant::now());
            std::thread::sleep(Duration::from_millis(2));
        }
        handle.join().unwrap()
    };
    pub_rtc
        .sdp_api()
        .accept_answer(pub_pending, SdpAnswer::from_sdp_string(&whip_resp).unwrap())
        .unwrap();

    let pub_video_pt = pub_rtc
        .writer(pub_video_mid)
        .unwrap()
        .payload_params()
        .find(|p| p.spec().codec == Codec::H264)
        .unwrap()
        .pt();
    let keyframe = synthetic_large_h264_keyframe();

    let mut pub_connected = false;
    let mut sent = false;
    let deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < deadline
        && !(edge1.metrics().relay.multi_packet_reassembled >= 1
            && edge2.metrics().relay.multi_packet_reassembled >= 1)
    {
        let now = Instant::now();
        step_peer(&mut pub_rtc, &pub_sock, now, &mut |ev| {
            if matches!(ev, Event::Connected) {
                pub_connected = true;
            }
        });
        origin.step(now);
        edge1.step(now);
        edge2.step(now);

        if pub_connected && !sent {
            sent = true;
            pub_rtc
                .writer(pub_video_mid)
                .unwrap()
                .write(
                    pub_video_pt,
                    now,
                    MediaTime::new(90_000, Frequency::NINETY_KHZ),
                    Arc::<[u8]>::from(keyframe.as_slice()),
                )
                .unwrap();
        }
        std::thread::sleep(Duration::from_millis(2));
    }

    assert!(
        edge1.metrics().relay.multi_packet_reassembled >= 1,
        "Edge 1 did not receive dynamically fanned-out keyframe"
    );
    assert!(
        edge2.metrics().relay.multi_packet_reassembled >= 1,
        "Edge 2 did not receive dynamically fanned-out keyframe"
    );
    assert_eq!(origin.metrics().active_targets, 2);

    // 5) Crash Edge 2 (stop stepping edge2 so its UDP heartbeats stop) while Edge 1 stays alive.
    //    After 250ms timeout, Origin must automatically evict Edge 2 and drop it from ForwardTable.
    let expire_deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < expire_deadline && origin.registry_metrics().edges_expired == 0 {
        let now = Instant::now();
        edge1.step(now); // keeps sending 13B UDP heartbeats every 50ms
        origin.step(now);
        std::thread::sleep(Duration::from_millis(5));
    }

    assert_eq!(origin.registry_metrics().edges_expired, 1);
    assert_eq!(origin.registry_metrics().active_edges, 1);
    assert_eq!(
        origin.metrics().active_targets,
        1,
        "expired Edge 2 must be detached from ForwardTable"
    );
    assert!(
        origin.registry_metrics().heartbeats_received >= 3,
        "Edge 1 13B UDP heartbeats should have refreshed Origin"
    );

    // Routing now selects healthy Edge 1 exclusively.
    let routed_after = run_http_while_stepping(
        &mut origin,
        origin_http,
        "GET",
        "/control/route/7",
        Some(token),
        None,
    );
    assert_eq!(routed_after.status, 200);
    assert_eq!(json_get_u64(&routed_after.body, "edge_id"), Some(1));

    // 6) Gracefully deregister Edge 1 via DELETE /control/edges/1.
    let d1 = std::thread::spawn(move || edge1.deregister_from_origin().expect("deregister"));
    while !d1.is_finished() {
        origin.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(d1.join().unwrap());
    assert_eq!(origin.registry_metrics().active_edges, 0);
    assert_eq!(origin.metrics().active_targets, 0);
}

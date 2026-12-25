//! End-to-end integration test for Step 3-2 synchronized WebRTC DataChannel fanout:
//! - Real `str0m` WHIP Publisher opens DataChannel `"events"` alongside video.
//! - TWO real `str0m` WHEP Viewers open DataChannel `"events"` on Edge.
//! - Verifies:
//!   1) Text event sent by Publisher reaches BOTH Viewers via Origin -> UDP 0x04 -> Edge.
//!   2) Large >MTU (3,200B) binary event sent by Publisher is fragmented into 3 UDP datagrams,
//!      reassembled by Edge `DataReassembler`, and delivered byte-for-byte to BOTH Viewers.
//!   3) Control Plane HTTP `POST /control/streams/1/data` broadcasts synchronized events to
//!      BOTH Viewers even without Publisher involvement (e.g. alongside OBS WHIP).

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::time::{Duration, Instant};

use core_router::EdgeId;
use edge_node::{EdgeConfig, EdgeRuntime};
use node_kit::{build_fixed_rtc, send_control_request};
use origin_node::{OriginConfig, OriginRuntime};
use str0m::change::SdpAnswer;
use str0m::channel::ChannelId;
use str0m::media::{Direction, MediaKind};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc};

fn post_sdp(addr: SocketAddr, path: &str, offer_sdp: &str) -> String {
    let mut stream = TcpStream::connect(addr).expect("connect http");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("timeout");
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/sdp\r\nContent-Length: {}\r\n\r\n{offer_sdp}",
        offer_sdp.len()
    );
    stream.write_all(req.as_bytes()).expect("write");
    let mut raw = String::new();
    stream.read_to_string(&mut raw).expect("read");
    let (head, body) = raw.split_once("\r\n\r\n").expect("http split");
    assert!(
        head.starts_with("HTTP/1.1 201 Created"),
        "expected 201, got: {head} / {body}"
    );
    body.to_string()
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

fn connect_viewer(
    edge: &mut EdgeRuntime,
    edge_http: SocketAddr,
    t0: Instant,
) -> (Rtc, UdpSocket, ChannelId) {
    let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    sock.set_nonblocking(true).unwrap();
    let mut rtc = build_fixed_rtc(t0);
    rtc.add_local_candidate(Candidate::host(sock.local_addr().unwrap(), "udp").unwrap());

    let mut ch = rtc.sdp_api();
    let _v = ch.add_media(MediaKind::Video, Direction::RecvOnly, None, None, None);
    let dc_id = ch.add_channel("events".to_string());
    let (offer, pending) = ch.apply().unwrap();
    let offer_sdp = offer.to_sdp_string();

    let h = std::thread::spawn(move || post_sdp(edge_http, "/whep/1", &offer_sdp));
    while !h.is_finished() {
        edge.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    let answer_sdp = h.join().unwrap();
    rtc.sdp_api()
        .accept_answer(pending, SdpAnswer::from_sdp_string(&answer_sdp).unwrap())
        .unwrap();
    (rtc, sock, dc_id)
}

#[test]
fn synchronized_datachannel_fanout_text_large_binary_and_control_injection() {
    let t0 = Instant::now();

    let mut origin = OriginRuntime::bind(OriginConfig {
        http_bind: "127.0.0.1:0".parse().unwrap(),
        ingest_udp_bind: "127.0.0.1:0".parse().unwrap(),
        relay_udp_bind: "127.0.0.1:0".parse().unwrap(),
        edges: Vec::new(),
        ..OriginConfig::default()
    })
    .expect("bind origin");

    let mut edge = EdgeRuntime::bind(EdgeConfig {
        http_bind: "127.0.0.1:0".parse().unwrap(),
        viewer_udp_bind: "127.0.0.1:0".parse().unwrap(),
        relay_udp_bind: "127.0.0.1:0".parse().unwrap(),
        origin_relay_addr: origin.relay_udp_addr().unwrap(),
        ..EdgeConfig::default()
    })
    .expect("bind edge");

    origin.register_edge(EdgeId(1), edge.relay_udp_addr().unwrap());

    let origin_http = origin.http_addr().unwrap();
    let edge_http = edge.http_addr().unwrap();

    // 1) Publisher with Video + DataChannel "events"
    let pub_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    pub_sock.set_nonblocking(true).unwrap();
    let mut pub_rtc = build_fixed_rtc(t0);
    pub_rtc.add_local_candidate(Candidate::host(pub_sock.local_addr().unwrap(), "udp").unwrap());

    let mut pch = pub_rtc.sdp_api();
    let _pv = pch.add_media(MediaKind::Video, Direction::SendOnly, None, None, None);
    let pub_dc_id = pch.add_channel("events".to_string());
    let (pub_offer, pub_pending) = pch.apply().unwrap();
    let pub_offer_sdp = pub_offer.to_sdp_string();

    let h = std::thread::spawn(move || post_sdp(origin_http, "/whip/1", &pub_offer_sdp));
    while !h.is_finished() {
        origin.step(Instant::now());
        std::thread::sleep(Duration::from_millis(2));
    }
    let pub_answer = h.join().unwrap();
    pub_rtc
        .sdp_api()
        .accept_answer(pub_pending, SdpAnswer::from_sdp_string(&pub_answer).unwrap())
        .unwrap();

    // 2) Two Viewers, each with DataChannel "events"
    let (mut v1_rtc, v1_sock, _v1_dc) = connect_viewer(&mut edge, edge_http, t0);
    let (mut v2_rtc, v2_sock, _v2_dc) = connect_viewer(&mut edge, edge_http, t0);

    let mut pub_dc_open = false;
    let mut v1_dc_open = false;
    let mut v2_dc_open = false;
    let mut sent_from_pub = false;

    let text_msg = b"{\"move\":\"7g7f\"}".to_vec();
    let large_binary: Vec<u8> = (0..3200usize).map(|i| ((i * 7) % 251) as u8).collect();
    let server_msg = b"server-cue:42".to_vec();

    let mut v1_rx: Vec<(bool, Vec<u8>)> = Vec::new();
    let mut v2_rx: Vec<(bool, Vec<u8>)> = Vec::new();
    let mut sent_server_inject = false;

    let deadline = Instant::now() + Duration::from_secs(6);
    while Instant::now() < deadline && !(v1_rx.len() >= 3 && v2_rx.len() >= 3) {
        let now = Instant::now();

        step_peer(&mut pub_rtc, &pub_sock, now, &mut |ev| {
            if let Event::ChannelOpen(id, _) = ev
                && id == pub_dc_id
            {
                pub_dc_open = true;
            }
        });

        origin.step(now);
        edge.step(now);

        step_peer(&mut v1_rtc, &v1_sock, now, &mut |ev| match ev {
            Event::ChannelOpen(_, _) => v1_dc_open = true,
            Event::ChannelData(cd) => v1_rx.push((cd.binary, cd.data)),
            _ => {}
        });

        step_peer(&mut v2_rtc, &v2_sock, now, &mut |ev| match ev {
            Event::ChannelOpen(_, _) => v2_dc_open = true,
            Event::ChannelData(cd) => v2_rx.push((cd.binary, cd.data)),
            _ => {}
        });

        // Once Publisher and both Viewers have open SCTP DataChannels, send 1 text + 1 >MTU binary.
        if pub_dc_open && v1_dc_open && v2_dc_open && !sent_from_pub {
            sent_from_pub = true;
            assert!(
                pub_rtc
                    .channel(pub_dc_id)
                    .unwrap()
                    .write(false, &text_msg)
                    .unwrap()
            );
            assert!(
                pub_rtc
                    .channel(pub_dc_id)
                    .unwrap()
                    .write(true, &large_binary)
                    .unwrap()
            );
        }

        // Once both Viewers received the 2 publisher messages, test server-injected control API.
        if v1_rx.len() == 2 && v2_rx.len() == 2 && !sent_server_inject {
            sent_server_inject = true;
            let body = "{\"label\":\"events\",\"data\":\"server-cue:42\"}".to_string();
            let h = std::thread::spawn(move || {
                send_control_request(
                    origin_http,
                    "POST",
                    "/control/streams/1/data",
                    None,
                    Some(&body),
                    Duration::from_secs(2),
                )
                .unwrap()
            });
            while !h.is_finished() {
                let n = Instant::now();
                origin.step(n);
                edge.step(n);
                std::thread::sleep(Duration::from_millis(2));
            }
            let reply = h.join().unwrap();
            assert_eq!(reply.status, 200);
        }

        std::thread::sleep(Duration::from_millis(2));
    }

    assert!(pub_dc_open, "publisher DataChannel did not open");
    assert!(v1_dc_open && v2_dc_open, "viewer DataChannels did not open");

    let expected = vec![
        (false, text_msg),
        (true, large_binary),
        (false, server_msg),
    ];
    assert_eq!(v1_rx, expected, "Viewer 1 DataChannel messages mismatch");
    assert_eq!(v2_rx, expected, "Viewer 2 DataChannel messages mismatch");

    let dm = edge.data_metrics();
    assert_eq!(dm.messages_reassembled, 3);
    assert_eq!(dm.single_packet_fast_path, 2);
    assert_eq!(dm.multi_packet_reassembled, 1);
    assert_eq!(edge.data_messages_written(), 6);
}

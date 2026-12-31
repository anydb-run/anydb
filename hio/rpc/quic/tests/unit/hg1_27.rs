//! Regression tests for `HG1_27`: anti-amplification peer validation,
//! strictly shorter stateless resets, bounded endpoint output queues, and
//! `AR112_02` lost control frame filtering & cwnd-bypass.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Instant,
};

use hio_quic::{
  EndpointCfg,
  conn::{Conn, State},
  crypto::{ResetKey, Side, initial_key_set},
  dcid::STATELESS_RESET_MIN,
  endpoint::inner::{Inner, OUT_QUEUE_CAP},
  frame::{Dir, Frame},
  packet::{SPACE_DATA, SPACE_HANDSHAKE, SPACE_INITIAL},
  recovery::SentPacket,
  stream::Stream,
};

use super::conn_helper::{addr, client_cfg, server_cfg};

fn established_conn(now: Instant) -> Conn {
  let mut conn =
    Conn::new_client(&client_cfg(), addr(), "localhost", now).expect("client connection");
  let cid = conn.local_cid.clone();
  conn.discard_space(SPACE_INITIAL);
  conn.discard_space(SPACE_HANDSHAKE);
  conn.key_li[SPACE_DATA] = Some(initial_key_set(&cid, Side::Client).expect("initial keys"));
  conn.established = true;
  conn.state = State::Established;
  conn.handshake_confirmed = true;
  conn.recovery.confirm_handshake();
  conn.peer_max_stream_bidi = 4;
  conn.peer_param.initial_max_stream_data_bidi_remote = 1 << 20;
  conn.send_max_data = 1 << 20;
  conn
}

#[test]
fn hg1_27_spoofed_source_does_not_inflate_anti_amplification_budget() {
  let now = Instant::now();
  let mut conn = established_conn(now);
  conn.anti.validated = false;
  conn.anti.recv = 1200;

  let spoofed = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 99, 0, 2)), 4444);
  let garbage = [0x40_u8; 4096];
  conn
    .on_datagram(now, &garbage, spoofed)
    .expect("spoofed datagram ignored cleanly");
  assert_eq!(
    conn.anti.recv, 1200,
    "unvalidated peer address spoofing must not enlarge anti.recv"
  );

  let peer = conn.peer_addr;
  conn
    .on_datagram(now, &[0x40_u8; 64], peer)
    .expect("on-path datagram");
  assert_eq!(conn.anti.recv, 1264);
}

#[test]
fn hg1_27_stateless_reset_is_strictly_shorter_and_bounded_below() {
  let key = ResetKey::new(&[0x42; 32]);
  let dcid = [0x11_u8; 8];

  // RFC 9000 §10.3: triggering packets <= STATELESS_RESET_MIN (21) must fail.
  let mut buf = Vec::new();
  assert!(key.stateless_reset_into(&dcid, 0, &mut buf).is_err());
  assert!(
    key
      .stateless_reset_into(&dcid, STATELESS_RESET_MIN, &mut buf)
      .is_err()
  );

  // Packets in 22..=47 must produce a reset strictly shorter than trigger_len.
  for trigger_len in (STATELESS_RESET_MIN + 1)..=47 {
    let mut reset = Vec::new();
    key
      .stateless_reset_into(&dcid, trigger_len, &mut reset)
      .expect("reset for valid trigger");
    assert!(reset.len() >= STATELESS_RESET_MIN);
    assert!(
      reset.len() < trigger_len,
      "reset len {} must be strictly < trigger_len {}",
      reset.len(),
      trigger_len
    );
    assert_eq!(reset[0] & 0x80, 0);
  }

  let mut large = Vec::new();
  key
    .stateless_reset_into(&dcid, 1200, &mut large)
    .expect("reset for large packet");
  assert_eq!(large.len(), 47);

  // End-to-end demux test: a 21..=47 unknown short packet never triggers equal-length echo,
  // and <= 21 triggers nothing at all.
  let srv_cfg = server_cfg();
  let inner = Inner::new(EndpointCfg::default(), None, Some(srv_cfg)).expect("server inner");
  let mut state = inner.borrow_mut();
  let peer = addr();

  let mut short_21 = vec![0x40_u8; STATELESS_RESET_MIN];
  short_21[1..9].copy_from_slice(&dcid);
  state.on_datagram(Instant::now(), &short_21, peer);
  assert!(state.out.is_empty(), "21-byte short packet must be ignored");

  for len in [22_usize, 32, 47] {
    let mut pkt = vec![0x40_u8; len];
    pkt[1..9].copy_from_slice(&dcid);
    state.on_datagram(Instant::now(), &pkt, peer);
    let (_, reply) = state.out.pop_front().expect("reset queued");
    assert!(reply.len() >= STATELESS_RESET_MIN);
    assert!(reply.len() < len);
  }
}

#[test]
fn hg1_27_endpoint_demux_out_queue_is_capped_and_recycles_overflow() {
  let srv_cfg = server_cfg();
  let inner = Inner::new(EndpointCfg::default(), None, Some(srv_cfg)).expect("server inner");
  let mut state = inner.borrow_mut();
  let peer = addr();

  for i in 0..(OUT_QUEUE_CAP + 64) {
    let mut pkt = vec![0x40_u8; 32];
    pkt[1..9].copy_from_slice(&(i as u64).to_le_bytes());
    state.on_datagram(Instant::now(), &pkt, peer);
  }
  assert_eq!(state.out.len(), OUT_QUEUE_CAP);
  assert!(!state.pool.is_empty(), "overflow buffers must be recycled");
}

#[test]
fn hg1_27_ar112_02_lost_control_frames_filter_stale_and_bypass_cwnd() {
  let now = Instant::now();
  let mut conn = established_conn(now);
  let mut stream = Stream::bidi(0, 1024, 1024);
  conn.stream.insert(0, stream);
  conn.recv_max_data = 2000;

  // Stale MaxData (1000 < recv_max_data) and stale MaxStreamData (< max_data) must be dropped.
  conn.requeue_lost(SPACE_DATA, Frame::MaxData(1000));
  conn.requeue_lost(SPACE_DATA, Frame::MaxStreamData { id: 0, max: 512 });
  assert!(conn.ctrl.is_empty());

  // Fresh lost MaxData and MaxStreamData must route into the control queue, deduplicated, NOT retry_li.
  conn.requeue_lost(SPACE_DATA, Frame::MaxData(2000));
  conn.requeue_lost(SPACE_DATA, Frame::MaxData(2500));
  conn.requeue_lost(SPACE_DATA, Frame::MaxStreamData { id: 0, max: 1024 });
  assert!(conn.retry_li[SPACE_DATA].is_empty());
  assert_eq!(conn.ctrl.len(), 2);

  // Even when congestion window is saturated (cwnd_ok == false), essential lost control frames
  // queued in the control queue must still transmit in poll_transmit rather than deadlocking.
  conn.recovery.inflight_byte = 1 << 30;
  let mut out = Vec::new();
  let mut pool = Vec::new();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("poll_transmit while cwnd full");
  assert_eq!(out.len(), 1, "control frames must bypass full cwnd");
  assert!(conn.ctrl.is_empty());

  // Dropped closed/reset stream frames must be rejected by is_frame_fresh.
  stream = conn.stream.remove(&0).expect("stream present");
  drop(stream);
  conn.requeue_lost(SPACE_DATA, Frame::MaxStreamData { id: 0, max: 2048 });
  assert!(conn.ctrl.is_empty());
}

/// Flight packet recorded without transmitting, for loss-timer simulations.
fn sent(now: Instant, pn: u64, frame_li: Vec<Frame>) -> SentPacket {
  SentPacket {
    pn,
    time: now,
    size: 1200,
    ack_eliciting: true,
    in_flight: true,
    frame_li,
  }
}

#[test]
fn hg1_27_timeout_loss_routes_fresh_control_frames_past_cwnd() {
  let now = Instant::now();
  let mut conn = established_conn(now);
  conn.recv_max_data = 2000;
  conn.next_pn[SPACE_DATA] = 2;

  // pn 0 carried one fresh and one stale MAX_DATA; pn 1 pushes pn 0 out of the
  // packet threshold so the loss timer declares it lost.
  conn.recovery.on_sent(
    now,
    SPACE_DATA,
    sent(now, 0, vec![Frame::MaxData(2000), Frame::MaxData(100)]),
  );
  conn
    .recovery
    .on_sent(now, SPACE_DATA, sent(now, 1, Vec::new()));
  conn.recovery.space[SPACE_DATA].largest_acked = Some(1);
  conn.recovery.space[SPACE_DATA].loss_time = Some(now);
  conn.recovery.inflight_byte = 1 << 30;

  conn.on_timeout(now);

  assert_eq!(
    conn.ctrl.len(),
    1,
    "the stale MAX_DATA is dropped and the fresh one is kept"
  );
  assert!(
    conn.retry_li.iter().all(|queue| queue.is_empty()),
    "a lost control frame must not land in the cwnd-gated retry queue"
  );

  let mut out = Vec::new();
  let mut pool = Vec::new();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("poll_transmit with a full congestion window");
  assert_eq!(out.len(), 1, "a lost control frame must bypass a full cwnd");
  assert!(conn.ctrl.is_empty());
}

#[test]
fn hg1_27_pto_probe_drops_stale_control_frames() {
  let now = Instant::now();
  let mut conn = established_conn(now);
  conn.recv_max_data = 2000;
  conn
    .recovery
    .on_sent(now, SPACE_DATA, sent(now, 0, vec![Frame::MaxData(100)]));

  let pto = conn
    .recovery
    .pto_time(SPACE_DATA)
    .expect("armed PTO deadline");
  conn.on_timeout(pto);

  assert_eq!(
    conn.probe_li[SPACE_DATA].front(),
    Some(&Frame::Ping),
    "a probe of only stale control frames must fall back to PING"
  );
  assert!(
    conn.probe_li[SPACE_DATA]
      .iter()
      .all(|frame| *frame != Frame::MaxData(100)),
    "the stale MAX_DATA must not reach the wire"
  );
}

#[test]
fn hg1_27_ctrl_queue_covers_unidirectional_stream_limits() {
  let now = Instant::now();
  let mut conn = established_conn(now);
  conn.push_ctrl_dedup(Frame::MaxStreams {
    dir: Dir::Uni,
    max: 4,
  });
  conn.push_ctrl_dedup(Frame::MaxStreams {
    dir: Dir::Uni,
    max: 8,
  });
  conn.push_ctrl_dedup(Frame::MaxStreams {
    dir: Dir::Uni,
    max: 6,
  });
  assert_eq!(conn.ctrl.max_streams_uni, Some(8));
  conn.push_ctrl_dedup(Frame::StreamsBlocked {
    dir: Dir::Uni,
    limit: 8,
  });
  assert_eq!(conn.ctrl.streams_blocked_uni, Some(8));
  assert_eq!(conn.ctrl.len(), 2);
}

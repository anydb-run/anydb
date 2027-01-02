use std::{
  net::SocketAddr,
  time::{Duration, Instant},
};

use hio_quic::{
  conn::{
    Conn, State,
    send::{path_pad, take_buf},
  },
  crypto::{Side, initial_key_set},
  endpoint::flush::recycle_buf,
  error::{Error, code},
  frame::{self, Frame, FrameRef},
  packet::{self, SPACE_DATA, SPACE_HANDSHAKE, SPACE_INITIAL},
  stream::Stream,
  varint::Reader,
};

use super::conn_helper::{client, client_cfg, established};

#[test]
fn application_space_crypto_is_packed_after_the_handshake() {
  let now = Instant::now();
  let addr = "127.0.0.1:4433".parse().expect("loopback address");
  let mut conn =
    Conn::new_client(&client_cfg(), addr, "localhost", now).expect("client connection");
  conn.established = true;
  conn.state = State::Established;
  conn.crypto_send[SPACE_DATA] = b"ticket".to_vec();
  let mut record = Vec::new();
  let mut ack_eliciting = false;
  conn.pack_crypto(SPACE_DATA, 1000, &mut record, &mut ack_eliciting);
  assert!(ack_eliciting);
  assert_eq!(conn.crypto_sent[SPACE_DATA], 6);
  assert!(matches!(
    record.as_slice(),
    [Frame::CryptoRef { offset: 0, len: 6 }]
  ));
  let mut decoded = Reader::new(&conn.frame_scratch);
  assert!(matches!(
    frame::decode_ref(&mut decoded).expect("decode"),
    FrameRef::Crypto { offset: 0, data } if data == b"ticket"
  ));
}

#[test]
fn only_streams_with_work_are_queued_and_reaped() {
  let now = Instant::now();
  let addr = "127.0.0.1:4433".parse().expect("loopback address");
  let mut conn =
    Conn::new_client(&client_cfg(), addr, "localhost", now).expect("client connection");
  conn.established = true;
  conn.send_max_data = u64::MAX;
  // A large table whose streams have nothing to send must not be scanned.
  for index in 0..10_000_u64 {
    let id = index * 4 + 1;
    conn.stream.insert(id, Stream::recv_only(id, 64 * 1024));
  }
  for index in 0..3_u64 {
    let id = index * 4;
    conn.stream.insert(id, Stream::send_only(id, u64::MAX));
    conn.write_stream(id, b"payload").expect("write");
  }
  assert_eq!(conn.send_ready.len(), 3);
  let mut record = Vec::new();
  let mut ack_eliciting = false;
  conn.pack_stream(10_000, &mut record, &mut ack_eliciting);
  assert!(ack_eliciting);
  assert_eq!(record.len(), 3);
  assert!(
    record
      .iter()
      .all(|frame| matches!(frame, Frame::StreamRef { .. }))
  );
  assert!(conn.send_ready.is_empty());

  // Reclaiming follows state transitions too, not the table size.
  conn.mark_done(1);
  assert_eq!(conn.done_cand.len(), 1);
  conn.reap_stream();
  assert!(conn.done_cand.is_empty());
  assert!(conn.stream.contains_key(&1));
}

/// Client connection with one send stream blocked by the given limits.
fn blocked_send(conn_max: u64, stream_max: u64) -> Conn {
  let now = Instant::now();
  let addr = "127.0.0.1:4433".parse().expect("loopback address");
  let mut conn =
    Conn::new_client(&client_cfg(), addr, "localhost", now).expect("client connection");
  conn.established = true;
  conn.state = State::Established;
  conn.send_max_data = conn_max;
  conn.stream.insert(0, Stream::send_only(0, stream_max));
  conn.write_stream(0, b"payload").expect("write");
  let mut record = Vec::new();
  let mut ack_eliciting = false;
  conn.pack_stream(4096, &mut record, &mut ack_eliciting);
  assert!(ack_eliciting, "blocked frame must be ack-eliciting");
  conn
}

/// Decodes every frame left in the connection's frame scratch.
fn scratch_frames(conn: &Conn) -> Vec<Frame> {
  let mut rd = Reader::new(&conn.frame_scratch);
  let mut li = Vec::new();
  while !rd.is_empty() {
    li.push(owned(frame::decode_ref(&mut rd).expect("decode")));
  }
  li
}

/// Materializes a borrowed frame so tests can compare it with [`Frame`].
fn owned(frame: FrameRef<'_>) -> Frame {
  match frame {
    FrameRef::Crypto { offset, data } => Frame::Crypto {
      offset,
      data: data.to_vec(),
    },
    FrameRef::Stream {
      id,
      offset,
      fin,
      data,
    } => Frame::Stream {
      id,
      offset,
      fin,
      data: data.to_vec(),
    },
    FrameRef::Owned(frame) => frame,
  }
}

/// Decrypts `datagram` with the sender's own keys for `space` and returns its
/// frames, so a test sees exactly what the wire carries.
fn packet_frames(conn: &Conn, space: usize, datagram: &mut [u8]) -> Vec<Frame> {
  let dcid_len = if space == SPACE_DATA {
    conn.peer_cid.len()
  } else {
    0
  };
  let meta = packet::parse(datagram, 0, dcid_len).expect("parse packet");
  let key_set = conn.key_li[space].as_ref().expect("sender keys");
  let pn =
    packet::unprotect(key_set.local_hp.as_ref(), datagram, &meta, None).expect("unprotect packet");
  let header_len = packet::payload_off(&meta, datagram);
  let end = meta.end;
  let plain = packet::decrypt(
    key_set.local_pkt.as_ref(),
    &mut datagram[..end],
    header_len,
    pn,
  )
  .expect("decrypt packet");
  let mut rd = Reader::new(plain);
  let mut li = Vec::new();
  while !rd.is_empty() {
    li.push(owned(frame::decode_ref(&mut rd).expect("decode frame")));
  }
  li
}

#[test]
fn application_close_without_1rtt_keys_uses_a_transport_close() {
  let now = Instant::now();
  let addr = "127.0.0.1:4433".parse().expect("loopback address");
  let mut conn =
    Conn::new_client(&client_cfg(), addr, "localhost", now).expect("client connection");
  assert!(
    conn.key_li[SPACE_DATA].is_none(),
    "handshake is not done yet"
  );
  conn.close_app(0x100, b"stop", now);

  let mut out = Vec::new();
  let mut pool = Vec::new();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit close");
  let (_, mut datagram) = out.pop().expect("one close datagram");
  let frame_li = packet_frames(&conn, SPACE_INITIAL, &mut datagram);

  assert!(
    matches!(
      frame_li.as_slice(),
      [Frame::ConnectionClose { app: false, code: code::APPLICATION_ERROR, frame_type: Some(0), reason }, ..]
        if reason == "stop"
    ),
    "RFC 9000 §10.2.3 requires a transport close before 1-RTT keys: {frame_li:?}"
  );
  assert_eq!(
    conn.close_cause(),
    Some((true, 0x100, "stop".to_string())),
    "the local close cause keeps the application code"
  );
}

#[test]
fn application_close_with_1rtt_keys_stays_an_application_close() {
  let now = Instant::now();
  let addr = "127.0.0.1:4433".parse().expect("loopback address");
  let mut conn =
    Conn::new_client(&client_cfg(), addr, "localhost", now).expect("client connection");
  let cid = conn.local_cid.clone();
  // A real 1-RTT key set is not needed to check the frame choice.
  conn.key_li[SPACE_DATA] = Some(initial_key_set(&cid, Side::Client).expect("initial keys"));
  conn.close_app(0x100, b"stop", now);

  let mut out = Vec::new();
  let mut pool = Vec::new();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit close");
  let (_, mut datagram) = out.pop().expect("one close datagram");
  let frame_li = packet_frames(&conn, SPACE_DATA, &mut datagram);
  assert!(
    matches!(
      frame_li.as_slice(),
      [
        Frame::ConnectionClose {
          app: true,
          code: 0x100,
          frame_type: None,
          ..
        },
        ..
      ]
    ),
    "1-RTT keys let the application close travel unchanged: {frame_li:?}"
  );
}

#[test]
fn connection_block_reports_only_data_blocked() {
  let conn = blocked_send(0, 1000);
  let frames = scratch_frames(&conn);
  assert_eq!(frames, [Frame::DataBlocked(0)]);
}

#[test]
fn stream_block_reports_only_stream_data_blocked() {
  let conn = blocked_send(1000, 0);
  let frames = scratch_frames(&conn);
  assert_eq!(frames, [Frame::StreamDataBlocked { id: 0, limit: 0 }]);
}

#[test]
fn datagram_buffer_is_reused_after_recycling() {
  let mut pool = Vec::new();
  let mut datagram = take_buf(&mut pool, 1200);
  datagram.extend_from_slice(b"payload");
  let ptr = datagram.as_ptr();
  let capacity = datagram.capacity();
  recycle_buf(&mut pool, datagram);
  let reused = take_buf(&mut pool, 1200);
  assert_eq!(reused.as_ptr(), ptr, "the pooled allocation is reused");
  assert_eq!(reused.capacity(), capacity);
  assert!(reused.is_empty());
}

#[test]
fn too_small_buffer_is_rebuilt_instead_of_grown() {
  let mut pool = vec![Vec::with_capacity(8)];
  let buf = take_buf(&mut pool, 1200);
  assert!(buf.capacity() >= 1200);
  assert!(pool.is_empty());
}

#[test]
fn both_path_validation_frames_pad_to_the_minimum_initial_size() {
  let min = packet::MIN_INITIAL_DATAGRAM;
  assert_eq!(path_pad(&Frame::PathChallenge([0; 8])), min);
  assert_eq!(path_pad(&Frame::PathResponse([0; 8])), min);
  assert_eq!(path_pad(&Frame::Ping), 0);
}

/// A pending handshake is not a saturated peer window: only an established
/// connection can report [`Error::StreamLimit`] for its stream credit.
#[test]
fn open_before_handshake_reports_not_established() {
  let mut handshaking = client();
  assert!(matches!(
    handshaking.open_bidi(),
    Err(Error::NotEstablished)
  ));
  assert!(matches!(handshaking.open_uni(), Err(Error::NotEstablished)));

  let mut conn = established();
  conn.open_bidi().expect("first stream fits the credit");
  assert!(matches!(conn.open_bidi(), Err(Error::StreamLimit)));
  assert!(matches!(conn.open_uni(), Err(Error::StreamLimit)));
}

/// Established client connection with synthetic 1-RTT keys for send-path tests.
fn data_conn(now: Instant) -> Conn {
  let addr = "127.0.0.1:4433".parse().expect("loopback address");
  let mut conn =
    Conn::new_client(&client_cfg(), addr, "localhost", now).expect("client connection");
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
fn pto_after_stream_reset_emits_ping_and_recovers_prior_flight() {
  let now = Instant::now();
  let mut conn = data_conn(now);
  let id = conn.open_bidi().expect("open bidi");
  conn.write_stream(id, b"hello").expect("write stream");

  let mut out = Vec::new();
  let mut pool = Vec::new();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit stream");
  assert_eq!(out.len(), 1);
  assert!(conn.recovery.space[SPACE_DATA].sent.contains_key(&0));

  conn.reset_stream(id, 7).expect("reset stream");
  let pto = conn
    .recovery
    .pto_time(SPACE_DATA)
    .expect("armed PTO deadline");
  conn.on_timeout(pto);
  assert_eq!(
    conn.probe_li[SPACE_DATA].front(),
    Some(&Frame::Ping),
    "stale StreamRef must fall back to Frame::Ping"
  );

  out.clear();
  conn
    .poll_transmit(pto, &mut out, &mut pool)
    .expect("transmit PTO probe");
  assert_eq!(out.len(), 1);
  let (_, mut datagram) = out.pop().expect("probe datagram");
  let frame_li = packet_frames(&conn, SPACE_DATA, &mut datagram);
  assert!(
    frame_li.contains(&Frame::Ping),
    "probe datagram must carry Frame::Ping: {frame_li:?}"
  );
  let probe_pkt = conn.recovery.space[SPACE_DATA]
    .sent
    .get(&1)
    .expect("probe packet must be recorded in sent");
  assert!(probe_pkt.ack_eliciting);
  let next = conn.next_deadline(pto).expect("next PTO deadline");
  assert!(
    next > pto,
    "next_deadline must advance beyond the probe timestamp"
  );

  let ack_at = pto + Duration::from_millis(1);
  conn
    .handle_frame(
      ack_at,
      SPACE_DATA,
      Frame::Ack {
        delay: 0,
        range_li: vec![frame::AckRange {
          smallest: 1,
          largest: 1,
        }],
      },
      conn.peer_addr,
      false,
    )
    .expect("handle ACK of probe");
  assert_eq!(conn.recovery.pto_count, 0, "ACK must reset pto_count");
  assert!(
    !conn.recovery.space[SPACE_DATA].sent.contains_key(&0),
    "prior unacked packet must be declared lost on probe ACK"
  );
  assert_eq!(conn.recovery.inflight_byte, 0);
}

#[test]
fn pure_ping_in_flight_still_triggers_subsequent_pto() {
  let now = Instant::now();
  let mut conn = data_conn(now);
  conn.probe_li[SPACE_DATA].push_back(Frame::Ping);

  let mut out = Vec::new();
  let mut pool = Vec::new();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit pure PING");
  assert_eq!(out.len(), 1);
  let first = conn.recovery.space[SPACE_DATA]
    .sent
    .get(&0)
    .expect("pure PING must be tracked in sent");
  assert!(first.ack_eliciting);
  assert!(first.frame_li.is_empty());

  let pto1 = conn.recovery.pto_time(SPACE_DATA).expect("first PTO");
  conn.on_timeout(pto1);
  out.clear();
  conn
    .poll_transmit(pto1, &mut out, &mut pool)
    .expect("transmit second PING");
  assert_eq!(out.len(), 1);

  let pto2 = conn.recovery.pto_time(SPACE_DATA).expect("second PTO");
  let loss = conn.recovery.on_loss_timeout(pto2);
  assert_eq!(
    loss.probe_space,
    Some(SPACE_DATA),
    "pure PING in-flight must still identify probe_space on subsequent PTO"
  );
  assert!(loss.frame_li.is_empty());
}

#[test]
fn blocked_frames_record_ack_eliciting_flight_packets() {
  for (conn_max, stream_max, expected) in [
    (0, 1000, Frame::DataBlocked(0)),
    (1000, 0, Frame::StreamDataBlocked { id: 0, limit: 0 }),
  ] {
    let now = Instant::now();
    let mut conn = data_conn(now);
    conn.send_max_data = conn_max;
    conn.peer_param.initial_max_stream_data_bidi_remote = stream_max;
    let id = conn.open_bidi().expect("open bidi");
    conn.write_stream(id, b"payload").expect("write");

    let mut out = Vec::new();
    let mut pool = Vec::new();
    conn
      .poll_transmit(now, &mut out, &mut pool)
      .expect("transmit blocked frame");
    assert_eq!(out.len(), 1);
    let (_, mut datagram) = out.pop().expect("blocked datagram");
    let frame_li = packet_frames(&conn, SPACE_DATA, &mut datagram);
    assert!(
      frame_li.contains(&expected),
      "expected {expected:?} in {frame_li:?}"
    );
    let pkt = conn.recovery.space[SPACE_DATA]
      .sent
      .get(&0)
      .expect("blocked packet must be tracked in sent");
    assert!(pkt.ack_eliciting);
    assert!(pkt.in_flight);
  }
}

#[test]
fn emit_path_to_candidate_address_does_not_pollute_main_recovery() {
  let now = Instant::now();
  let mut conn = data_conn(now);
  let alt: SocketAddr = "127.0.0.2:4433".parse().expect("alternate address");
  conn
    .path
    .record_recv(alt, packet::MIN_INITIAL_DATAGRAM as u64, now);
  conn
    .path_reply
    .push_back((alt, Frame::PathChallenge([1_u8; 8])));

  let mut out = Vec::new();
  let mut pool = Vec::new();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit off-path challenge");
  assert_eq!(out.len(), 1);
  assert_eq!(out[0].0, alt);
  assert!(
    conn.recovery.space[SPACE_DATA].sent.is_empty(),
    "off-path probe must not enter main-path sent map"
  );
  assert_eq!(conn.recovery.inflight_byte, 0);
  assert!(conn.recovery.pto_time(SPACE_DATA).is_none());

  // Same frame to the active peer address is tracked normally.
  conn
    .path_reply
    .push_back((conn.peer_addr, Frame::PathChallenge([2_u8; 8])));
  out.clear();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit on-path challenge");
  assert_eq!(out.len(), 1);
  assert!(conn.recovery.space[SPACE_DATA].sent.contains_key(&1));
  assert!(conn.recovery.inflight_byte > 0);
}

/// Established server-side connection with synthetic 1-RTT keys for reset tests.
fn data_server() -> Conn {
  let mut conn = established();
  conn.side = Side::Server;
  conn.discard_space(SPACE_INITIAL);
  conn.discard_space(SPACE_HANDSHAKE);
  let cid = conn.local_cid.clone();
  conn.key_li[SPACE_DATA] = Some(initial_key_set(&cid, Side::Server).expect("server keys"));
  conn.recovery.confirm_handshake();
  conn.granted_bidi = 4;
  conn.peer_max_stream_bidi = 4;
  conn.peer_param.initial_max_stream_data_bidi_remote = 1 << 20;
  conn.send_max_data = 1 << 20;
  conn
}

#[test]
fn reset_waits_for_ack_and_retransmits_same_code_and_final_size() {
  let now = Instant::now();
  let mut conn = data_server();
  let id = 0_u64;

  // Client opens the bidirectional stream and sends a complete request.
  conn.ensure_peer_stream(id).expect("peer bidi stream");
  conn
    .handle_stream(id, 0, true, b"request")
    .expect("request frame");
  let mut buf = [0_u8; 7];
  assert_eq!(conn.read_stream(id, &mut buf).expect("read request"), 7);
  assert_eq!(&buf, b"request");
  assert_eq!(conn.read_stream(id, &mut buf[..1]).expect("read EOF"), 0);

  // The server writes a short response, then resets and releases the stream.
  conn.write_stream(id, b"resp").expect("write response");
  let mut out = Vec::new();
  let mut pool = Vec::new();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit response");
  out.clear();

  conn.reset_stream(id, 42).expect("reset stream");
  let reset_at = now + Duration::from_millis(1);
  conn
    .poll_transmit(reset_at, &mut out, &mut pool)
    .expect("transmit reset");
  let reset_pn = conn.next_pn[SPACE_DATA] - 1;
  let mut reset_frame = None;
  for (_, mut datagram) in out.drain(..) {
    for frame in packet_frames(&conn, SPACE_DATA, &mut datagram) {
      if matches!(frame, Frame::ResetStream { id: 0, .. }) {
        reset_frame = Some(frame);
      }
    }
  }
  let Some(Frame::ResetStream {
    code, final_size, ..
  }) = reset_frame
  else {
    panic!("the first reset packet must carry RESET_STREAM");
  };
  assert_eq!((code, final_size), (42, 4));
  conn.reap_stream();
  assert!(
    conn.stream.contains_key(&id),
    "a queued reset must stay reclaimable until acknowledged"
  );

  // Later packets on another stream make an ACK declare the dropped reset lost.
  let other = conn.open_bidi().expect("open other bidi");
  conn
    .write_stream(other, &[0x5A_u8; 4096])
    .expect("write other stream");
  conn.finish_stream(other).expect("finish other stream");
  let data_at = reset_at + Duration::from_millis(1);
  conn
    .poll_transmit(data_at, &mut out, &mut pool)
    .expect("transmit later packets");
  out.clear();
  let latest = conn.next_pn[SPACE_DATA] - 1;
  assert!(
    latest >= reset_pn + 3,
    "later packets must exceed the loss threshold: reset={reset_pn}, latest={latest}"
  );
  let ack_at = data_at + Duration::from_millis(1);
  conn
    .handle_frame(
      ack_at,
      SPACE_DATA,
      Frame::Ack {
        delay: 0,
        range_li: vec![frame::AckRange {
          smallest: latest,
          largest: latest,
        }],
      },
      conn.peer_addr,
      false,
    )
    .expect("ack later packets");
  assert_eq!(
    conn.ctrl.reset_stream_q.front().copied(),
    Some((id, 42, 4)),
    "loss recovery must requeue the same reset frame"
  );

  let retransmit_at = ack_at + Duration::from_millis(1);
  conn
    .poll_transmit(retransmit_at, &mut out, &mut pool)
    .expect("retransmit reset");
  let mut retransmit = None;
  for (_, mut datagram) in out.drain(..) {
    let frames = packet_frames(&conn, SPACE_DATA, &mut datagram);
    if let Some(frame) = frames
      .into_iter()
      .find(|frame| matches!(frame, Frame::ResetStream { id: 0, .. }))
    {
      retransmit = Some(frame);
    }
  }
  let retransmit_pn = conn.recovery.space[SPACE_DATA]
    .sent
    .iter()
    .find_map(|(pn, pkt)| {
      pkt
        .frame_li
        .iter()
        .any(|frame| matches!(frame, Frame::ResetStream { id: 0, .. }))
        .then_some(*pn)
    })
    .expect("a retransmitted reset packet");
  let Some(Frame::ResetStream {
    code: retry_code,
    final_size: retry_final,
    ..
  }) = retransmit
  else {
    panic!("retransmission must carry RESET_STREAM");
  };
  assert_eq!((retry_code, retry_final), (42, 4));

  // The peer observes the error immediately without waiting for its timeout.
  let mut peer = established();
  let _peer_stream = peer.open_bidi().expect("peer open bidi");
  peer
    .handle_reset(id, retry_code, retry_final)
    .expect("peer reset frame");
  let mut peer_buf = [0_u8; 8];
  let err = peer
    .read_stream(id, &mut peer_buf)
    .expect_err("peer must observe the reset error");
  assert!(matches!(err, Error::StreamReset(42)), "got {err:?}");

  // Acknowledging the reset retires the stream exactly once.
  let closed_before = conn.closed_bidi;
  conn
    .handle_frame(
      retransmit_at + Duration::from_millis(1),
      SPACE_DATA,
      Frame::Ack {
        delay: 0,
        range_li: vec![frame::AckRange {
          smallest: retransmit_pn,
          largest: retransmit_pn,
        }],
      },
      conn.peer_addr,
      false,
    )
    .expect("ack reset retransmission");
  assert!(
    conn
      .stream
      .get(&id)
      .and_then(|st| st.send.as_ref())
      .is_some_and(|send| send.reset_acked)
  );
  conn.requeue_lost(
    SPACE_DATA,
    Frame::ResetStream {
      id,
      code: 42,
      final_size: 4,
    },
  );
  assert!(
    conn.ctrl.reset_stream_q.iter().all(|(rid, ..)| *rid != id),
    "a late loss of an acknowledged reset must not requeue it"
  );
  conn.reap_stream();
  assert!(
    !conn.stream.contains_key(&id),
    "an acknowledged reset retires the stream"
  );
  assert_eq!(conn.closed_bidi, closed_before + 1);
  conn.reap_stream();
  assert_eq!(conn.closed_bidi, closed_before + 1, "reclaim is idempotent");

  conn.requeue_lost(
    SPACE_DATA,
    Frame::ResetStream {
      id,
      code: 42,
      final_size: 4,
    },
  );
  assert!(
    conn.ctrl.reset_stream_q.iter().all(|(rid, ..)| *rid != id),
    "a reset for a reclaimed stream stays stale"
  );
}

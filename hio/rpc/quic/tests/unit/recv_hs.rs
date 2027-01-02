use std::{
  net::SocketAddr,
  time::{Duration, Instant},
};

use hio_quic::{
  conn::{Conn, PATH_CHALLENGE_TIMEOUT, PATH_REPLY_MAX, send::BURST},
  crypto::{Side, initial_key_set},
  frame::{Frame, FrameRef, decode_ref},
  packet::{self, PacketKind, SPACE_DATA, SPACE_HANDSHAKE, SPACE_INITIAL},
  recovery::SentPacket,
  varint::Reader,
};
#[cfg(not(miri))]
use hio_quic::{endpoint::inner::Inner, error::code};

use super::conn_helper::{addr, client, established, install_data_key_set};
#[cfg(not(miri))]
use super::conn_helper::{
  drive, forged_initial, retry_of, retry_server_with, server, server_cfg, server_for,
  server_initial, trusted_client_cfg,
};

#[test]
fn datagram_too_long_halves_the_path_and_replays_the_flight() {
  let now = Instant::now();
  let mut conn = client();
  conn.max_dgram = 8192;
  conn.recovery.set_max_datagram(8192);
  let frame = Frame::Stream {
    id: 0,
    offset: 0,
    fin: false,
    data: b"inflight".to_vec(),
  };
  conn.recovery.on_sent(
    now,
    SPACE_DATA,
    SentPacket {
      pn: 0,
      time: now,
      size: 8192,
      ack_eliciting: true,
      in_flight: true,
      frame_li: vec![frame.clone()],
    },
  );

  assert!(conn.shrink_path(now));
  assert_eq!(conn.max_dgram, 4096);
  assert_eq!(conn.recovery.cwnd(), 14_720);
  assert_eq!(conn.recovery.inflight_byte, 0);
  assert_eq!(conn.retry_li[SPACE_DATA].pop_front(), Some(frame));

  // A size between the floor and twice the floor lands on the floor, then the
  // next rejection cannot shrink further.
  conn.max_dgram = 2_400;
  assert!(conn.shrink_path(now));
  assert_eq!(conn.max_dgram, 1_200);
  conn.max_dgram = 1200;
  assert!(!conn.shrink_path(now));
  assert_eq!(conn.max_dgram, 1200);
}

#[test]
fn path_validation_replays_the_flight_and_clears_probes() {
  let now = Instant::now();
  let mut conn = client();
  let frame = Frame::Stream {
    id: 0,
    offset: 0,
    fin: false,
    data: b"inflight".to_vec(),
  };
  conn.recovery.on_sent(
    now,
    SPACE_DATA,
    SentPacket {
      pn: 0,
      time: now,
      size: 1200,
      ack_eliciting: true,
      in_flight: true,
      frame_li: vec![frame.clone()],
    },
  );
  conn.probe_li[SPACE_DATA].push_back(Frame::Ping);
  let next: SocketAddr = "127.0.0.2:4433".parse().expect("loopback address");

  conn.validate_path(next, now);

  assert_eq!(conn.peer_addr, next);
  assert!(conn.probe_li[SPACE_DATA].is_empty());
  assert_eq!(conn.recovery.inflight_byte, 0);
  assert_eq!(conn.retry_li[SPACE_DATA].pop_front(), Some(frame));
  assert!(conn.retry_li[SPACE_DATA].is_empty());
}

#[test]
fn pending_path_challenge_clears_on_timeout() {
  let now = Instant::now();
  let mut conn = established();
  conn.path.challenge = Some((addr(), [5; 8], now));
  let deadline = now + PATH_CHALLENGE_TIMEOUT;
  assert_eq!(conn.next_deadline(now), Some(deadline));

  conn.on_timeout(deadline - Duration::from_millis(1));
  assert!(
    conn.path.challenge.is_some(),
    "an unexpired challenge stays pending"
  );
  assert_eq!(conn.next_deadline(now), Some(deadline));

  conn.on_timeout(deadline);
  assert!(
    conn.path.challenge.is_none(),
    "an unanswered challenge is abandoned at its timeout"
  );
  assert!(
    conn.next_deadline(deadline).is_none(),
    "the abandoned challenge arms no further deadline"
  );
}

#[test]
fn peer_path_challenges_are_capped_by_the_transmit_burst() {
  let now = Instant::now();
  let mut conn = established();
  install_data_key_set(&mut conn);
  for token in 0_u64..PATH_REPLY_MAX as u64 * 4 {
    conn
      .handle_frame(
        now,
        SPACE_DATA,
        Frame::PathChallenge(token.to_be_bytes()),
        addr(),
        false,
      )
      .expect("path challenge");
  }
  assert_eq!(conn.path_reply.len(), PATH_REPLY_MAX);
  assert!(conn.has_send_work(now, SPACE_DATA));

  let mut out = Vec::new();
  let mut pool = Vec::new();
  let more = conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit");
  assert!(more, "a capped queue still advertises work");
  assert_eq!(out.len(), BURST, "one poll drains the whole budget");
  assert_eq!(conn.path_reply.len(), PATH_REPLY_MAX - BURST);
}

#[test]
fn new_path_challenges_throttle_foreign_addrs_and_enforce_anti_amplification() {
  let now = Instant::now();
  let mut conn = established();
  conn.anti.validated = true;
  install_data_key_set(&mut conn);
  let cand = SocketAddr::from(([127, 0, 0, 2], 4000));
  let other = SocketAddr::from(([127, 0, 0, 3], 4001));

  // Feed one 50-byte 1-RTT packet from unvalidated candidate `cand`.
  let mut pkt = Vec::new();
  let mut payload = Vec::new();
  Frame::PathChallenge([1_u8; 8]).encode(&mut payload);
  let pn = 1_u64;
  let peer_keys = initial_key_set(&conn.peer_cid, Side::Server).expect("peer 1-RTT keys");
  let cfg = packet::EncodeCfg {
    kind: PacketKind::Short,
    dcid: &conn.local_cid,
    scid: &[],
    token: &[],
    pn,
    pn_len: 1,
    pad_to: 50,
  };
  packet::encode(&peer_keys, &cfg, &payload, &mut pkt).expect("encode 50B 1-RTT packet");
  assert_eq!(pkt.len(), 50);

  conn
    .on_datagram(now, &pkt, cand)
    .expect("candidate 1-RTT packet");
  // Interleaved challenge from another unvalidated address must be throttled
  // while `cand` is pending.
  conn
    .handle_frame(
      now,
      SPACE_DATA,
      Frame::PathChallenge([2_u8; 8]),
      other,
      false,
    )
    .expect("throttled other challenge");
  assert_eq!(conn.path.challenge.as_ref().map(|(a, ..)| *a), Some(cand));

  // Transmit: bytes sent to `cand` must not exceed 3 * 50 = 150 (0 bytes sent).
  let mut out = Vec::new();
  let mut pool = Vec::new();
  let _ = conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit");
  let sent_to_cand: usize = out
    .iter()
    .filter(|(a, _)| *a == cand)
    .map(|(_, d)| d.len())
    .sum();
  assert!(
    sent_to_cand <= 3 * pkt.len(),
    "amplification exceeded 3x limit: sent {sent_to_cand} for {} recv",
    pkt.len()
  );
  assert_eq!(sent_to_cand, 0);

  // Once `cand` provides enough bytes (3 * recv >= 1200), a padded probe can emit.
  conn.path.record_recv(cand, 400, now);
  out.clear();
  let _ = conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit after budget");
  let sent_to_cand_after: usize = out
    .iter()
    .filter(|(a, _)| *a == cand)
    .map(|(_, d)| d.len())
    .sum();
  assert_eq!(sent_to_cand_after, packet::MIN_INITIAL_DATAGRAM);
}

#[test]
fn path_reply_flood_never_starves_stream_and_ack_in_same_burst() {
  let now = Instant::now();
  let mut conn = established();
  conn.anti.validated = true;
  conn.peer_max_stream_bidi = 4;
  conn.peer_param.initial_max_stream_data_bidi_remote = 1 << 20;
  conn.send_max_data = 1 << 20;
  install_data_key_set(&mut conn);

  // Flood more than PATH_REPLY_MAX path challenges from the primary peer address.
  for token in 0_u64..(PATH_REPLY_MAX as u64 * 2) {
    conn
      .handle_frame(
        now,
        SPACE_DATA,
        Frame::PathChallenge(token.to_be_bytes()),
        addr(),
        false,
      )
      .expect("path challenge");
  }
  // Queue a STREAM write and an immediate ACK at the same time.
  let sid = conn.open_bidi().expect("open bidi");
  conn
    .write_stream(sid, b"must-not-starve")
    .expect("write stream");
  conn.ack_pending[SPACE_DATA] = true;
  conn.ack_deadline = Some(now);

  let mut out = Vec::new();
  let mut pool = Vec::new();
  let _ = conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit");

  let peer_keys = initial_key_set(&conn.peer_cid, Side::Server).expect("peer key set");
  let dcid_len = conn.peer_cid.len();
  let mut path_pkts = 0_usize;
  let mut data_pkts = 0_usize;
  for (_, mut dg) in out {
    let mut scratch = dg.clone();
    let meta = packet::parse(&scratch, 0, dcid_len).expect("short header");
    let pn =
      packet::unprotect(peer_keys.remote_hp.as_ref(), &mut scratch, &meta, None).expect("hp");
    let hlen = packet::payload_off(&meta, &scratch);
    let plain =
      packet::decrypt(peer_keys.remote_pkt.as_ref(), &mut scratch, hlen, pn).expect("dec");
    let mut rd = Reader::new(plain);
    let mut saw_path = false;
    let mut saw_stream_or_ack = false;
    while !rd.is_empty() {
      match decode_ref(&mut rd).expect("frame") {
        FrameRef::Owned(Frame::PathResponse(_) | Frame::PathChallenge(_)) => {
          saw_path = true;
        }
        FrameRef::Stream { .. } | FrameRef::Owned(Frame::Ack { .. }) => {
          saw_stream_or_ack = true;
        }
        _ => {}
      }
    }
    if saw_path {
      path_pkts += 1;
    }
    if saw_stream_or_ack {
      data_pkts += 1;
    }
    dg.clear();
  }
  assert!(
    path_pkts <= BURST / 2,
    "path replies exceeded quota: {path_pkts}"
  );
  assert!(
    data_pkts >= 1,
    "STREAM/ACK frames were starved by path_reply flood"
  );
}

#[cfg(not(miri))]
#[test]
fn server_keeps_initial_keys_until_a_client_handshake_packet() {
  let now = Instant::now();
  let mut conn = server();
  conn.crypto_send[SPACE_INITIAL] = b"server hello".to_vec();
  let mut out = Vec::new();
  let mut pool = Vec::new();
  conn
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit Initial flight");
  assert!(!out.is_empty(), "the Initial flight must leave the server");
  assert!(
    !conn.recovery.space[SPACE_INITIAL].sent.is_empty(),
    "the ServerHello stays retransmittable"
  );

  // Sending Handshake bytes alone must not release the Initial space: a lost
  // ServerHello still has to be retransmittable (RFC 9001 §4.9.1).
  conn.crypto_sent[SPACE_HANDSHAKE] = 1;
  conn.maybe_discard_space();
  assert!(conn.key_li[SPACE_INITIAL].is_some());
  assert!(!conn.recovery.space[SPACE_INITIAL].sent.is_empty());

  // Successfully processing a client Handshake packet releases it.
  conn.on_packet(now, SPACE_HANDSHAKE, 0);
  conn.maybe_discard_space();
  assert!(conn.key_li[SPACE_INITIAL].is_none());
  assert!(conn.recovery.space[SPACE_INITIAL].sent.is_empty());
}

#[cfg(not(miri))]
#[test]
fn client_discards_initial_keys_after_its_handshake_flight() {
  let mut conn = client();
  conn.crypto_sent[SPACE_HANDSHAKE] = 1;
  conn.maybe_discard_space();
  assert!(conn.key_li[SPACE_INITIAL].is_none());
}

#[cfg(not(miri))]
#[test]
fn unauthenticated_initial_cannot_hijack_peer_cid() {
  let now = Instant::now();
  let mut client =
    Conn::new_client(&trusted_client_cfg(), addr(), "localhost", now).expect("client connection");
  let orig = client.orig_dcid.clone();
  let local = client.local_cid.clone();

  // An off-path attacker echoes the client's cleartext SCID as the DCID and
  // claims a bogus source connection ID. The bad tag makes it unauthenticated.
  let forged = forged_initial(&local, &[0xaa; 8], &orig);
  client
    .on_datagram(now, &forged, addr())
    .expect("forged Initial must be dropped");
  assert_eq!(
    client.peer_cid, orig,
    "an unauthenticated Initial must not change peer_cid"
  );

  let mut server = server_for(&client);
  let server_cid = server.local_cid.clone();
  drive(&mut client, &mut server, now);
  assert_eq!(
    client.peer_cid, server_cid,
    "the first authenticated Initial fixes peer_cid"
  );
  assert!(client.established, "the handshake still completes");
  assert!(server.established);
}

#[cfg(not(miri))]
#[test]
fn authenticated_initial_with_empty_scid_is_adopted() {
  let now = Instant::now();
  let mut client =
    Conn::new_client(&trusted_client_cfg(), addr(), "localhost", now).expect("client connection");
  let orig = client.orig_dcid.clone();
  let local = client.local_cid.clone();
  // RFC 9000 §7.2 permits a server to choose a zero-length source connection ID.
  // A padding-only payload authenticates without advancing the handshake.
  let initial = server_initial(&local, &[], &orig, &[]);
  client
    .on_datagram(now, &initial, addr())
    .expect("authenticated empty-SCID Initial");
  assert!(
    client.peer_cid.is_empty(),
    "an authenticated empty server SCID must be adopted"
  );
  assert!(!client.established);
}

/// Runs a Retry (`R`) followed by a server Initial carrying `server_cid` (`S`)
/// and verifies handshake completion and subsequent 1-RTT DCID selection.
#[cfg(not(miri))]
fn assert_retry_adopts_server_scid(server_cid: &[u8]) {
  let now = Instant::now();
  let mut client =
    Conn::new_client(&trusted_client_cfg(), addr(), "localhost", now).expect("client connection");
  let retry_scid = [0x93_u8, 1, 2, 3, 4, 5, 6, 7];
  let retry = retry_of(
    &client,
    &client.local_cid.clone(),
    &retry_scid,
    b"token",
    false,
  );
  client
    .on_datagram(now, &retry, addr())
    .expect("valid Retry");

  let mut server = retry_server_with(
    &client.orig_dcid,
    &retry_scid,
    server_cid,
    &client.local_cid,
    now,
  );
  drive(&mut client, &mut server, now);

  assert!(client.established, "client handshake must complete");
  assert!(server.established, "server handshake must complete");
  assert_eq!(client.peer_cid, server_cid);
  assert_eq!(client.retry_scid.as_deref(), Some(retry_scid.as_slice()));

  // Subsequent 1-RTT packets from the client must target the server's SCID.
  client.push_ctrl_dedup(Frame::Ping);
  let mut out = Vec::new();
  let mut pool = Vec::new();
  client
    .poll_transmit(now, &mut out, &mut pool)
    .expect("transmit post-handshake packet");
  assert!(!out.is_empty());
  for (_, datagram) in &out {
    let meta = packet::parse(datagram, 0, server_cid.len()).expect("parse 1-RTT packet");
    assert_eq!(meta.kind, PacketKind::Short);
    assert_eq!(meta.dcid(datagram), server_cid);
    server
      .on_datagram(now, datagram, addr())
      .expect("server accepts packet addressed to its SCID");
  }
}

#[cfg(not(miri))]
#[test]
fn retry_followed_by_distinct_server_scid_completes_handshake() {
  assert_retry_adopts_server_scid(&[0x55_u8; 8]);
}

#[cfg(not(miri))]
#[test]
fn retry_followed_by_empty_server_scid_completes_handshake() {
  assert_retry_adopts_server_scid(&[]);
}

#[cfg(not(miri))]
#[test]
fn coalesced_post_initial_protocol_error_closes_without_leaking_conn() {
  let now = Instant::now();
  let mut client =
    Conn::new_client(&trusted_client_cfg(), addr(), "localhost", now).expect("client connection");
  let dcid = client.orig_dcid.clone();
  let scid = client.local_cid.clone();
  let client_keys = initial_key_set(&dcid, Side::Client).expect("client initial keys");

  let mut ping_plain = Vec::new();
  Frame::Ping.encode(&mut ping_plain);
  let mut bad_plain = Vec::new();
  Frame::HandshakeDone.encode(&mut bad_plain);

  let mut coalesced = Vec::new();
  packet::encode(
    &client_keys,
    &packet::EncodeCfg {
      kind: PacketKind::Initial,
      dcid: &dcid,
      scid: &scid,
      token: &[],
      pn: 0,
      pn_len: 1,
      pad_to: packet::MIN_INITIAL_DATAGRAM,
    },
    &ping_plain,
    &mut coalesced,
  )
  .expect("encode initial ping");
  packet::encode(
    &client_keys,
    &packet::EncodeCfg {
      kind: PacketKind::Initial,
      dcid: &dcid,
      scid: &scid,
      token: &[],
      pn: 1,
      pn_len: 1,
      pad_to: 0,
    },
    &bad_plain,
    &mut coalesced,
  )
  .expect("encode coalesced protocol violation");

  let cfg = server_cfg();
  let inner = Inner::new(cfg.cfg.clone(), None, Some(cfg)).expect("server endpoint");
  let mut state = inner.borrow_mut();
  state.on_datagram(now, &coalesced, addr());

  assert!(state.conn.is_empty());
  assert!(state.cid.is_empty());
  assert!(state.orig_cid.is_empty());
  assert!(state.ready.is_empty());
  assert_eq!(state.next_id, 0);
  assert_eq!(state.out.len(), 1);

  let (to, close_pkt) = state.out.pop_front().expect("connection close reply");
  assert_eq!(to, addr());
  client
    .on_datagram(now, &close_pkt, addr())
    .expect("client processes CONNECTION_CLOSE");
  assert!(!client.is_open());
  let close = client.close_cause().expect("close cause recorded");
  assert!(!close.0);
  assert_eq!(close.1, code::PROTOCOL_VIOLATION);
}

use std::{
  cell::{Cell, RefCell},
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use hio_exec::{Executor, sleep, spawn_local};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_trait::DriverCfg;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

thread_local! {
  static CURRENT_NET: RefCell<Option<NetCore<PlatDriver>>> = const { RefCell::new(None) };
}

struct NetGuard(Option<NetCore<PlatDriver>>);

impl Drop for NetGuard {
  fn drop(&mut self) {
    let prev = self.0.take();
    CURRENT_NET.with(|slot| {
      *slot.borrow_mut() = prev;
    });
  }
}

fn run<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let core = NetCore::new(Rc::clone(&driver));
  let prev = CURRENT_NET.with(|slot| slot.borrow_mut().replace(core));
  let _guard = NetGuard(prev);
  Executor::new(driver).block_on(fut)
}

fn current_net_core() -> NetCore<PlatDriver> {
  CURRENT_NET.with(|slot| {
    slot
      .borrow()
      .as_ref()
      .expect("current_net_core called outside run")
      .clone()
  })
}
use hio_quic_core::{
  dcid::{DCID_LEN, Dcid},
  frame::Frame,
  packet::{self, EncodeCfg, MIN_PAYLOAD, PacketKind, SAMPLE_LEN, encode_with, header_len},
  protect::{PacketOpen, PacketSeal},
};
use hio_quic_dcid::{CORE_SLOT_CNT, DcidRoute};
use hio_quic_plain::{Error, PlainCfg, PlainEndpoint, PlainMode, PlainProtect};
use hio_restart::{BpfProg, SimCtx};
use hio_udp::UdpSock;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[test]
fn bpf_routes_plaintext_short_header_across_generations() {
  let prog = BpfProg::reuseport_route(3, 4);
  assert!(prog.validate().is_ok());

  let p = PlainProtect::new(PlainMode::Crc32c);
  let route_old = DcidRoute::new(0, 3);
  let dcid_old = Dcid::from_suffix(route_old, [1, 2, 3, 4, 5]).encode();
  let mut pkt = Vec::new();
  encode_with(
    &p,
    &p,
    true, // draining flag must NOT disturb BPF routing offsets
    &EncodeCfg {
      kind: PacketKind::Short,
      dcid: &dcid_old,
      scid: &[],
      token: &[],
      pn: 7,
      pn_len: 2,
      pad_to: 64,
    },
    b"hello",
    &mut pkt,
  )
  .unwrap();

  // Prepend an 8-byte synthetic UDP header as expected by `SimCtx`.
  let mut udp_pkt = vec![0_u8; 8];
  udp_pkt.extend_from_slice(&pkt);

  // Even after active_gen flips to 1, existing gen-0 short-header packets stay on gen 0 core 3.
  let slot = prog.simulate(&SimCtx {
    ip_protocol: 17,
    payload: &udp_pkt,
    hash: 0x1234,
    active_gen: 1,
    core_cnt: 8,
  });
  assert_eq!(slot, Some(3));

  // New gen-1 packet routes to gen 1 core 2.
  let route_new = DcidRoute::new(1, 2);
  let dcid_new = Dcid::from_suffix(route_new, [9, 8, 7, 6, 5]).encode();
  let mut pkt2 = Vec::new();
  encode_with(
    &p,
    &p,
    false,
    &EncodeCfg {
      kind: PacketKind::Short,
      dcid: &dcid_new,
      scid: &[],
      token: &[],
      pn: 1,
      pn_len: 2,
      pad_to: 64,
    },
    b"hi",
    &mut pkt2,
  )
  .unwrap();
  let mut udp_pkt2 = vec![0_u8; 8];
  udp_pkt2.extend_from_slice(&pkt2);
  let slot2 = prog.simulate(&SimCtx {
    ip_protocol: 17,
    payload: &udp_pkt2,
    hash: 0x1234,
    active_gen: 1,
    core_cnt: 8,
  });
  assert_eq!(slot2, Some(CORE_SLOT_CNT + 2));

  // Castagnoli CRC32C matches independent polynomial 0x82F6_3B78 (distinct from IEEE 0xEDB8_8320)
  // and rejects a flipped payload byte.
  let mut body = b"12345\0\0\0\0".to_vec();
  let (payload_part, tag_out) = body.split_at_mut(5);
  p.seal_in_place(1, b"hdr", payload_part, tag_out).unwrap();
  assert_eq!(tag_out, bit_crc32c(b"hdr12345").to_le_bytes());
  assert_ne!(tag_out, bit_crc32_ieee(b"hdr12345").to_le_bytes());
  assert!(p.open_in_place(1, b"hdr", &mut body).is_ok());
  body[0] ^= 0x01;
  assert!(p.open_in_place(1, b"hdr", &mut body).is_err());
}

fn bit_crc(poly: u32, data: &[u8]) -> u32 {
  let mut crc = u32::MAX;
  for &b in data {
    crc ^= u32::from(b);
    for _ in 0..8 {
      let mask = (crc & 1).wrapping_neg();
      crc = (crc >> 1) ^ (poly & mask);
    }
  }
  !crc
}

fn bit_crc32c(data: &[u8]) -> u32 {
  bit_crc(0x82F6_3B78, data)
}

fn bit_crc32_ieee(data: &[u8]) -> u32 {
  bit_crc(0xEDB8_8320, data)
}

#[test]
fn multistream_roundtrip_and_graceful_drain() {
  run(async {
    let srv_old = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let old_addr = srv_old.local_addr().unwrap();

    let srv_new = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(1, 0)).with_mode(PlainMode::None),
    )
    .unwrap();
    let new_addr = srv_new.local_addr().unwrap();

    let old_task = spawn_local(async move {
      let conn = srv_old.accept().await.unwrap();
      let mut s1 = conn.accept_bidi().await.unwrap();
      let mut s2 = conn.accept_bidi().await.unwrap();
      // Enter drain mid-connection; in-flight streams must still complete.
      srv_old.begin_drain();
      let d1 = s1.read_to_end().await.unwrap();
      let d2 = s2.read_to_end().await.unwrap();
      s1.send_and_finish(&d1).await.unwrap();
      s2.send_and_finish(&d2).await.unwrap();
      assert!(srv_old.accept().await.is_err());
    });

    let new_task = spawn_local(async move {
      let conn = srv_new.accept().await.unwrap();
      let mut s = conn.accept_bidi().await.unwrap();
      let d = s.read_to_end().await.unwrap();
      s.send_and_finish(&d).await.unwrap();
    });

    let cli_old = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn_old = cli_old.connect(old_addr).await.unwrap();
    let mut s1 = conn_old.open_bidi().unwrap();
    let mut s2 = conn_old.open_bidi().unwrap();
    s1.send_and_finish(b"stream-one").await.unwrap();
    s2.send_and_finish(b"stream-two").await.unwrap();
    assert_eq!(s1.read_to_end().await.unwrap(), b"stream-one");
    assert_eq!(s2.read_to_end().await.unwrap(), b"stream-two");
    assert!(conn_old.is_peer_draining());

    // New connection goes cleanly to generation 1 endpoint.
    let cli_new = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(1, 1)).with_mode(PlainMode::None),
    )
    .unwrap();
    let conn_new = cli_new.connect(new_addr).await.unwrap();
    let mut sn = conn_new.open_bidi().unwrap();
    sn.send_and_finish(b"gen-one").await.unwrap();
    assert_eq!(sn.read_to_end().await.unwrap(), b"gen-one");

    let _ = old_task.await;
    let _ = new_task.await;
  });
}

#[test]
fn max_streams_bidi_sliding_replenishment_and_health_check() {
  run(async {
    let srv = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(4),
    )
    .unwrap();
    let srv_addr = srv.local_addr().unwrap();

    let srv_task = spawn_local(async move {
      let conn = srv.accept().await.unwrap();
      assert!(!conn.is_closing_or_closed());
      // Keep stream 0 open across 30 subsequent streams to test out-of-order reclaim.
      let mut held = conn.accept_bidi().await.unwrap();
      assert_eq!(held.recv_exact(4).await.unwrap(), b"hold");

      for seq in 0..30_u32 {
        let mut st = conn.accept_bidi().await.unwrap();
        let data = st.read_to_end().await.unwrap();
        assert_eq!(data, seq.to_le_bytes());
        st.send_and_finish(&data).await.unwrap();
      }
      held.send_and_finish(b"done").await.unwrap();
      assert!(matches!(conn.accept_bidi().await, Err(Error::Closed)));
      assert!(conn.is_closing_or_closed());
    });

    let cli = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(4),
    )
    .unwrap();
    let conn = cli.connect(srv_addr).await.unwrap();
    assert!(!conn.is_closing_or_closed());

    let mut held = conn.open_bidi().unwrap();
    held.send(b"hold").await.unwrap();

    for seq in 0..30_u32 {
      let mut st = conn.open_bidi().unwrap();
      st.send_and_finish(&seq.to_le_bytes()).await.unwrap();
      let got = st.read_to_end().await.unwrap();
      assert_eq!(got, seq.to_le_bytes());
    }

    held.finish().await.unwrap();
    assert_eq!(held.read_to_end().await.unwrap(), b"done");
    drop(held);

    conn.close().await;
    assert!(conn.is_closing_or_closed());
    srv_task.await.unwrap();
  });
}

#[test]
fn idle_server_begin_drain_notifies_client_peer_draining() {
  run(async {
    let srv = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv_addr = srv.local_addr().unwrap();

    let srv_task = spawn_local(async move {
      let _srv_conn = srv.accept().await.unwrap();
      sleep(Duration::from_millis(80)).await;
      srv.begin_drain();
      sleep(Duration::from_millis(120)).await;
    });

    let cli = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = cli.connect(srv_addr).await.unwrap();
    assert!(!conn.is_peer_draining());

    // Wait past the server's idle drain trigger without sending any new streams.
    let mut notified = false;
    for _ in 0..100 {
      if conn.is_peer_draining() {
        notified = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      notified,
      "idle client connection must observe is_peer_draining after srv.begin_drain()"
    );
    assert!(matches!(conn.open_bidi(), Err(Error::Draining)));
    srv_task.await.unwrap();
  });
}

fn encode_short_raw(
  dcid: &[u8; DCID_LEN],
  pn: u64,
  key_phase: bool,
  payload: &[u8],
  mode: PlainMode,
) -> Vec<u8> {
  let protect = PlainProtect::new(mode);
  let mut cfg = EncodeCfg {
    kind: PacketKind::Short,
    dcid,
    scid: &[],
    token: &[],
    pn,
    pn_len: 2,
    pad_to: 0,
  };
  let hlen = header_len(&cfg);
  cfg.pad_to = hlen + 4 + SAMPLE_LEN;
  let mut pkt = Vec::with_capacity(cfg.pad_to.max(hlen + payload.len().max(MIN_PAYLOAD)) + 8);
  encode_with(&protect, &protect, key_phase, &cfg, payload, &mut pkt).unwrap();
  pkt
}

#[test]
fn gv5_22_malformed_and_replayed_short_packets_do_not_close_or_hijack_peer() {
  run(async {
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();

    let front = Rc::new(UdpSock::bind(current_net_core(), loopback()).unwrap());
    let front_addr = front.local_addr().unwrap();
    let back = Rc::new(UdpSock::bind(current_net_core(), loopback()).unwrap());
    let stop = Rc::new(Cell::new(false));
    let client_addr = Rc::new(Cell::new(None::<SocketAddr>));
    let server_dcid = Rc::new(RefCell::new(None::<[u8; DCID_LEN]>));
    let client_dcid = Rc::new(RefCell::new(None::<[u8; DCID_LEN]>));

    let f1 = Rc::clone(&front);
    let b1 = Rc::clone(&back);
    let ca1 = Rc::clone(&client_addr);
    let sd1 = Rc::clone(&server_dcid);
    let s1 = Rc::clone(&stop);
    let t1 = spawn_local(async move {
      let mut buf = vec![0_u8; 4096];
      while !s1.get() {
        let (res, ret) = f1.recv_from(buf).await;
        buf = ret;
        let Ok((n, from)) = res else { break };
        if ca1.get().is_none() {
          ca1.set(Some(from));
        }
        if sd1.borrow().is_none()
          && let Ok(meta) = packet::parse(&buf[..n], 0, DCID_LEN)
          && meta.kind == PacketKind::Short
        {
          let mut cid = [0_u8; DCID_LEN];
          cid.copy_from_slice(meta.dcid(&buf[..n]));
          *sd1.borrow_mut() = Some(cid);
        }
        let _ = b1.send_to(buf[..n].to_vec(), srv_addr).await;
      }
    });
    let f2 = Rc::clone(&front);
    let b2 = Rc::clone(&back);
    let ca2 = Rc::clone(&client_addr);
    let cd2 = Rc::clone(&client_dcid);
    let s2 = Rc::clone(&stop);
    let t2 = spawn_local(async move {
      let mut buf = vec![0_u8; 4096];
      while !s2.get() {
        let (res, ret) = b2.recv_from(buf).await;
        buf = ret;
        let Ok((n, _)) = res else { break };
        if cd2.borrow().is_none()
          && let Ok(meta) = packet::parse(&buf[..n], 0, DCID_LEN)
          && meta.kind == PacketKind::Short
        {
          let mut cid = [0_u8; DCID_LEN];
          cid.copy_from_slice(meta.dcid(&buf[..n]));
          *cd2.borrow_mut() = Some(cid);
        }
        if let Some(c) = ca2.get() {
          let _ = f2.send_to(buf[..n].to_vec(), c).await;
        }
      }
    });

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let conn = cli_ep.connect(front_addr).await.unwrap();
    let srv_conn = srv_ep.accept().await.unwrap();

    // Establish initial stream and capture server/client DCIDs.
    let mut cs1 = conn.open_bidi().unwrap();
    cs1.send_and_finish(b"hello").await.unwrap();
    let mut ss1 = srv_conn.accept_bidi().await.unwrap();
    assert_eq!(ss1.read_to_end().await.unwrap(), b"hello");
    ss1.send_and_finish(b"world").await.unwrap();
    assert_eq!(cs1.read_to_end().await.unwrap(), b"world");
    let srv_dcid = server_dcid.borrow().expect("captured server dcid");

    // 1. Third-party attacker sends a malformed truncated frame with a high PN.
    // Must be dropped silently without closing the connection or hijacking peer_addr.
    let att_recv = Rc::new(UdpSock::bind(current_net_core(), loopback()).unwrap());
    let attacker_seen = Rc::new(Cell::new(false));
    let attacker_seen_clone = Rc::clone(&attacker_seen);
    let att_rx = Rc::clone(&att_recv);
    let s3 = Rc::clone(&stop);
    let t3 = spawn_local(async move {
      let buf = vec![0_u8; 1024];
      if !s3.get()
        && let (Ok((n, _)), _) = att_rx.recv_from(buf).await
        && n > 0
      {
        attacker_seen_clone.set(true);
      }
    });
    // Truncated STREAM+LEN frame (type 0x0a, id=0, len=63 > padded payload) -> decode_ref fails.
    let malformed = encode_short_raw(
      &srv_dcid,
      9000,
      false,
      &[0x0a, 0x00, 0x3f],
      PlainMode::Crc32c,
    );
    let _ = att_recv.send_to(malformed, srv_addr).await;
    sleep(Duration::from_millis(20)).await;

    // 2. Attacker sends a stale PN=0 Ping from a third-party address.
    let mut ping_payload = Vec::new();
    Frame::Ping.encode(&mut ping_payload);
    let stale_pn = encode_short_raw(&srv_dcid, 0, false, &ping_payload, PlainMode::Crc32c);
    let _ = att_recv.send_to(stale_pn, srv_addr).await;
    sleep(Duration::from_millis(20)).await;

    // Real client still communicates normally over the proxy (peer_addr intact, not closed).
    let mut cs2 = conn.open_bidi().unwrap();
    cs2.send_and_finish(b"still-alive").await.unwrap();
    let mut ss2 = srv_conn.accept_bidi().await.unwrap();
    assert_eq!(ss2.read_to_end().await.unwrap(), b"still-alive");
    ss2.send_and_finish(b"ok").await.unwrap();
    assert_eq!(cs2.read_to_end().await.unwrap(), b"ok");
    assert!(
      !attacker_seen.get(),
      "attacker must receive neither CONNECTION_CLOSE nor hijacked peer traffic"
    );

    // 3. Send a malformed short packet with KEY_PHASE_BIT=1 directly to client's
    // UDP socket using the real client DCID: client must not mark peer_draining=true.
    let cli_addr = client_addr.get().expect("client addr");
    let cli_dcid = client_dcid.borrow().expect("captured client dcid");
    let bad_drain = encode_short_raw(
      &cli_dcid,
      9001,
      true,
      &[0x0a, 0x00, 0x3f],
      PlainMode::Crc32c,
    );
    let _ = att_recv.send_to(bad_drain, cli_addr).await;
    sleep(Duration::from_millis(15)).await;
    assert!(
      !conn.is_peer_draining(),
      "malformed packet with key-phase bit must not poison peer_draining"
    );

    stop.set(true);
    t1.abort();
    t2.abort();
    t3.abort();
  });
}

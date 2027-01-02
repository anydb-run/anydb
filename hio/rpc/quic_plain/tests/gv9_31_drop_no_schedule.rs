//! Regression tests for `GV9_31`:
//! Dropping invalid, empty, or replayed 1-RTT packets in `on_short_packet` must not
//! unconditionally call `schedule_locked` and wake the TX loop (`tx_conn_polls`).

use std::{
  cell::RefCell,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};

use hio_exec::{Executor, sleep, timeout};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic_core::{
  frame::Frame,
  packet::{EncodeCfg, PacketKind, SAMPLE_LEN, encode_with, header_len},
};
use hio_quic_dcid::DcidRoute;
use hio_quic_plain::{PlainCfg, PlainEndpoint, PlainMode, PlainProtect};
use hio_trait::DriverCfg;
use hio_udp::UdpSock;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

thread_local! {
  static CURRENT_NET: RefCell<Option<NetCore<PlatDriver>>> = const { RefCell::new(None) };
}

fn run<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let core = NetCore::new(driver.clone());
  CURRENT_NET.with(|slot| {
    *slot.borrow_mut() = Some(core);
  });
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

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn encode_short(dcid: &[u8], pn: u64, payload: &[u8]) -> Vec<u8> {
  let protect = PlainProtect::new(PlainMode::Crc32c);
  let mut cfg = EncodeCfg {
    kind: PacketKind::Short,
    dcid,
    scid: &[],
    token: &[],
    pn,
    pn_len: 4,
    pad_to: 0,
  };
  cfg.pad_to = header_len(&cfg) + 4 + SAMPLE_LEN;
  let mut pkt = Vec::with_capacity(cfg.pad_to + payload.len());
  encode_with(&protect, &protect, false, &cfg, payload, &mut pkt).expect("encode 1-RTT");
  pkt
}

#[test]
fn gv9_31_dropped_short_packets_do_not_schedule_tx_polls() {
  run(async {
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind server");
    let srv_addr = srv_ep.local_addr().expect("srv_addr");
    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_accept_enabled(false),
    )
    .expect("bind client");

    let cli_conn = cli_ep.connect(srv_addr).await.expect("connect");
    let srv_conn = timeout(Duration::from_secs(2), srv_ep.accept())
      .await
      .expect("accept timeout")
      .expect("accept");

    // Let handshake/initial ACKs settle.
    sleep(Duration::from_millis(40)).await;
    let dcid = srv_conn.local_dcid();
    let sock = UdpSock::bind(current_net_core(), loopback()).expect("raw sock");

    // First send one valid Ping packet (pn=5000) to populate `recv_pn` and advance `largest_recv`.
    let mut ping_payload = Vec::new();
    Frame::Ping.encode(&mut ping_payload);
    let _ = sock
      .send_to(encode_short(&dcid, 5000, &ping_payload), srv_addr)
      .await;
    sleep(Duration::from_millis(40)).await;

    let polls_before = srv_ep.stats().tx_conn_polls;

    // Replay duplicate pn=5000, stale pn=50 behind the replay window, and malformed payload (0x7f).
    for _ in 0..8 {
      let _ = sock
        .send_to(encode_short(&dcid, 5000, &ping_payload), srv_addr)
        .await;
      let _ = sock
        .send_to(encode_short(&dcid, 50, &ping_payload), srv_addr)
        .await;
      let _ = sock
        .send_to(encode_short(&dcid, 5001, &[0x7f]), srv_addr)
        .await;
    }
    sleep(Duration::from_millis(40)).await;

    assert_eq!(
      srv_ep.stats().tx_conn_polls,
      polls_before,
      "dropped invalid/replayed short packets must not schedule TX loop polls"
    );
    assert!(!srv_conn.is_closing_or_closed());
    drop(cli_conn);
  });
}

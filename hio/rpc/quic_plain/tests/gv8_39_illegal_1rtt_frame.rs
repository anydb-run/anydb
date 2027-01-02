//! Regression tests for `GV8_39`:
//! Plaintext 1-RTT receive loop must exhaustively reject illegal/unimplemented
//! frames (`CRYPTO`, `NEW_TOKEN`, `PATH_CHALLENGE`, etc.) with `CONNECTION_CLOSE`
//! instead of swallowing and ACKing them.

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

fn assert_illegal_1rtt_frame_closes_conn(illegal_frame: Frame) {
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

    // Extract peer routing metadata from a real packet or craft an authenticated 1-RTT packet.
    let sock = UdpSock::bind(current_net_core(), loopback()).expect("raw sock");
    let protect = PlainProtect::new(PlainMode::Crc32c);
    let mut payload = Vec::new();
    illegal_frame.encode(&mut payload);
    let dcid = srv_conn.local_dcid();
    let mut cfg = EncodeCfg {
      kind: PacketKind::Short,
      dcid: &dcid,
      scid: &[],
      token: &[],
      pn: 99,
      pn_len: 1,
      pad_to: 0,
    };
    cfg.pad_to = header_len(&cfg) + 4 + SAMPLE_LEN;
    let mut pkt = Vec::with_capacity(cfg.pad_to + payload.len());
    encode_with(&protect, &protect, false, &cfg, &payload, &mut pkt).expect("encode 1-RTT");
    let _ = sock.send_to(pkt, srv_addr).await;

    sleep(Duration::from_millis(40)).await;
    assert!(
      srv_conn.is_closing_or_closed(),
      "1-RTT illegal frame must trigger CONNECTION_CLOSE"
    );
    drop(cli_conn);
  });
}

#[test]
fn gv8_39_1rtt_rejects_crypto_new_token_and_path_challenge() {
  assert_illegal_1rtt_frame_closes_conn(Frame::Crypto {
    offset: 0,
    data: b"forged-crypto".to_vec(),
  });
  assert_illegal_1rtt_frame_closes_conn(Frame::NewToken {
    token: b"forged-token".to_vec(),
  });
  assert_illegal_1rtt_frame_closes_conn(Frame::PathChallenge([1_u8; 8]));
}

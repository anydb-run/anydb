//! GV4_47 regression tests: Initial hello decoding accepts only the
//! parameter-carrying version byte and rejects the removed legacy version.

use std::{
  cell::RefCell,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};

use hio_exec::{Executor, sleep};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic_core::{
  dcid::DCID_LEN,
  packet::{EncodeCfg, MIN_PAYLOAD, PacketKind, SAMPLE_LEN, encode_with, header_len},
};
use hio_quic_dcid::DcidRoute;
use hio_quic_plain::{PlainCfg, PlainEndpoint, PlainMode, PlainProtect};
use hio_trait::DriverCfg;
use hio_udp::UdpSock;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

const HELLO_MAGIC: u8 = 0x50;
const HELLO_VER_LEGACY: u8 = 0;
const HELLO_VER_REMOVED_PARAMS: u8 = 1;
const HELLO_VER_CLIENT: u8 = 2;

fn run<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let core = NetCore::new(driver.clone());
  CURRENT_NET.with(|slot| {
    *slot.borrow_mut() = Some(core);
  });
  Executor::new(driver).block_on(fut)
}

thread_local! {
  static CURRENT_NET: RefCell<Option<NetCore<PlatDriver>>> = const { RefCell::new(None) };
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

fn encode_initial(ver: u8, tag: u8) -> Vec<u8> {
  let protect = PlainProtect::new(PlainMode::Crc32c);
  let dcid = [tag; DCID_LEN];
  let scid = [tag ^ 0xa5; DCID_LEN];
  let hello = [HELLO_MAGIC, ver, 0, 0];
  let mut cfg = EncodeCfg {
    kind: PacketKind::Initial,
    dcid: &dcid,
    scid: &scid,
    token: &[],
    pn: 1,
    pn_len: 1,
    pad_to: 0,
  };
  let hlen = header_len(&cfg);
  cfg.pad_to = hlen + 4 + SAMPLE_LEN;
  let mut pkt = Vec::with_capacity(cfg.pad_to.max(hlen + MIN_PAYLOAD) + 8);
  encode_with(&protect, &protect, false, &cfg, &hello, &mut pkt).unwrap();
  pkt
}

#[test]
fn gv8_01_legacy_and_v1_hello_rejected_and_client_v2_accepted() {
  run(async {
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let srv_addr = srv_ep.local_addr().unwrap();
    let sock = UdpSock::bind(current_net_core(), loopback()).unwrap();

    // Legacy version byte 0 and removed v1 params byte must both be rejected.
    let _ = sock
      .send_to(encode_initial(HELLO_VER_LEGACY, 0x11), srv_addr)
      .await;
    let _ = sock
      .send_to(encode_initial(HELLO_VER_REMOVED_PARAMS, 0x22), srv_addr)
      .await;
    sleep(Duration::from_millis(30)).await;
    assert_eq!(srv_ep.tracked_conn_cnt(), 0);

    // Client-role version byte 2 must be accepted.
    let _ = sock
      .send_to(encode_initial(HELLO_VER_CLIENT, 0x33), srv_addr)
      .await;
    let _conn = srv_ep.accept().await.unwrap();
    assert_eq!(srv_ep.tracked_conn_cnt(), 1);
  });
}

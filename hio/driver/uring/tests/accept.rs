#![cfg(all(target_os = "linux", feature = "tcp"))]
#![cfg(not(miri))]

//! Multishot accept integration test.
//!
//! The listener serves repeated connection bursts through multishot accept.

#![expect(
  clippy::disallowed_methods,
  reason = "the test spawns a real peer thread for the connection burst"
)]
#[path = "support/drive.rs"]
mod drive;

use std::{
  io::{Read, Write},
  net::{Ipv4Addr, TcpStream},
  thread,
  time::Duration,
};

use drive::block_on;
use hio_trait::{Domain, DriverCfg, NetDriver, Platform, SockCfg, SockType, TcpDriver};
use hio_uring::{UringDriver, UringPlatform, op_code};

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(5);

/// Longest single wait handed to the ring.
const WAIT_SLICE: Duration = Duration::from_millis(10);

/// Connections the burst opens before the listener accepts any.
const CONN_CNT: usize = 4;

/// Payload of one exchange.
const MSG: &[u8] = b"hi";

/// Accepts a burst of queued connections and echoes one payload on each.
#[test]
fn repeated_accepts_serve_a_connection_burst() {
  let (driver, _wake) = UringPlatform::new_driver(&DriverCfg::new()).expect("driver creation");
  assert!(
    driver.supports_op(op_code::OP_ACCEPT),
    "io_uring must advertise IORING_OP_ACCEPT"
  );
  let unbound = driver
    .sock_open(
      Domain::V4,
      SockType::Stream,
      &SockCfg::new().with_reuse_addr(true),
    )
    .expect("open listener");
  let listener = driver.sock_adopt(unbound).expect("adopt listener");
  driver
    .tcp_bind(&listener, "127.0.0.1:0".parse().expect("address"))
    .expect("bind");
  driver.tcp_listen(&listener, 128).expect("listen");
  let local = driver.tcp_local_addr(&listener).expect("local address");

  let peer = thread::spawn(move || {
    let mut stream_li = Vec::with_capacity(CONN_CNT);
    for _ in 0..CONN_CNT {
      let mut stream = TcpStream::connect(local).expect("client connect");
      stream.write_all(MSG).expect("client write");
      stream_li.push(stream);
    }
    let mut echo_li = Vec::with_capacity(CONN_CNT);
    for stream in &mut stream_li {
      let mut buf = [0u8; MSG.len()];
      stream.read_exact(&mut buf).expect("client read");
      echo_li.push(buf);
    }
    echo_li
  });

  let mut conn_li = Vec::with_capacity(CONN_CNT);
  for _ in 0..CONN_CNT {
    let (unbound, peer_addr) =
      block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
    assert_eq!(
      peer_addr.ip(),
      Ipv4Addr::LOCALHOST,
      "the multishot entry must still name the peer"
    );
    let conn = driver.sock_adopt(unbound).expect("adopt connection");
    let (res, buf) = block_on(&driver, driver.tcp_recv(&conn, vec![0u8; MSG.len()]));
    let read = res.expect("connection receive");
    assert_eq!(&buf[..read], MSG);
    let (res, _buf) = block_on(&driver, driver.tcp_send(&conn, buf[..read].to_vec()));
    assert_eq!(res.expect("connection send"), MSG.len());
    conn_li.push(conn);
  }

  for echo in peer.join().expect("peer thread") {
    assert_eq!(&echo, MSG, "an accepted connection lost its payload");
  }
  assert!(
    !driver.accept_multi_off(),
    "multishot accept must stay enabled without falling back to single-shot"
  );
  assert!(
    driver.accept_multi_armed_cnt() >= 1,
    "multishot accept must remain armed while listener is open"
  );
  assert!(
    driver.accept_multi_submit_cnt() >= 1,
    "multishot accept must submit >= 1 SQE"
  );
  assert!(
    driver.accept_multi_complete_cnt() >= CONN_CNT as u64,
    "multishot accept must reap >= CONN_CNT CQEs"
  );
  for conn in conn_li {
    block_on(&driver, driver.sock_close(conn)).expect("close connection");
  }
  block_on(&driver, driver.sock_close(listener)).expect("close listener");
}

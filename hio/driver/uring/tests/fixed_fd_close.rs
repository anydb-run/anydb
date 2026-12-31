#![cfg(all(target_os = "linux", feature = "net", feature = "tcp"))]
#![cfg(not(miri))]

//! Closing a fixed-slot socket must drain its deferred release before sleeping.
//!
//! A staged receive and a parked accept keep the slot release pending, so a
//! blocking wait must first publish the queue and clear the slot; otherwise the
//! kernel keeps the closed socket's file reference and the peer never observes
//! EOF.

#[path = "support/drive.rs"]
mod drive;

use std::{
  pin::pin,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use drive::block_on;
use hio_trait::{Domain, DriverCfg, IoDriver, NetDriver, SockCfg, SockType, TcpDriver};
use hio_uring::UringDriver;

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(5);

/// Sleep slice used between completion polls.
const WAIT_SLICE: Duration = Duration::from_millis(5);

/// Operations needed to promote the accepted socket onto the fixed table.
const PROMOTE_OPS: usize = 8;

/// Bound on the blocking wait that must complete once EOF is observed.
const SHORT_TIMEOUT: Duration = Duration::from_secs(1);

#[test]
fn closing_a_socket_drains_its_deferred_fixed_slot_before_blocking() {
  let (driver, _wake) =
    UringDriver::new(&DriverCfg::new().with_fixed_fd_cap(4)).expect("io_uring driver");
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
  driver.tcp_listen(&listener, 16).expect("listen");
  let local = driver.tcp_local_addr(&listener).expect("local address");

  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open client");
  let client = driver.sock_adopt(unbound).expect("adopt client");
  block_on(&driver, driver.tcp_connect(&client, local)).expect("connect");
  let (unbound, _peer_addr) =
    block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  let server = driver.sock_adopt(unbound).expect("adopt server");

  for _ in 0..PROMOTE_OPS {
    let (res, _buf) = block_on(&driver, driver.tcp_send(&client, vec![b'x']));
    assert_eq!(res.expect("client send"), 1);
  }
  let ops_before = driver.fixed_fd_op_cnt();
  for _ in 0..PROMOTE_OPS {
    let (res, buf) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; 1]));
    assert_eq!(res.expect("server recv"), 1);
    assert_eq!(buf[0], b'x');
  }
  assert!(
    driver.fixed_fd_op_cnt() > ops_before,
    "the accepted socket must reach the fixed table before closing"
  );
  assert!(
    driver.fixed_fd_live_cnt() >= 1,
    "a promoted socket must hold a live fixed slot"
  );

  let eof = {
    let mut read = pin!(driver.tcp_recv(&client, vec![0u8; 1]));
    let mut accept = pin!(driver.tcp_accept_unbound(&listener));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
      matches!(read.as_mut().poll(&mut cx), Poll::Pending),
      "the client receive must stay in flight"
    );
    assert!(
      matches!(accept.as_mut().poll(&mut cx), Poll::Pending),
      "the listener accept must stay in flight"
    );
    drop(server);

    let started = Instant::now();
    driver
      .submit_wait(Some(SHORT_TIMEOUT))
      .expect("blocking wait");
    assert!(
      started.elapsed() < SHORT_TIMEOUT,
      "the deferred fixed slot must drain before the wait blocks"
    );
    let (res, _buf) = block_on(&driver, read.as_mut());
    res.expect("client eof")
  };
  assert_eq!(eof, 0, "closing the server socket must deliver EOF");
  block_on(&driver, driver.sock_close(client)).expect("close client");
  block_on(&driver, driver.sock_close(listener)).expect("close listener");
}

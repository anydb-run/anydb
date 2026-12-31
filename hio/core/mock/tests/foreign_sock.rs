//! Equal endpoint numbers on distinct mock drivers must never alias.

use std::{
  future::Future,
  net::SocketAddr,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use hio_mock::{MockDriver, MockSock};
use hio_trait::{
  Domain, DriverCfg, ErrorKind, IoResult, NetDriver, NetExtDriver, SockCfg, SockType, TcpDriver,
  UdpDriver, UdsDriver, UdsHandlePassDriver,
};
#[cfg(feature = "idle")]
use hio_trait::{IdlePoll, IdlePollDriver};

fn driver() -> Rc<MockDriver> {
  MockDriver::new(&DriverCfg::new()).expect("driver").0
}

/// Foreign operations must finish immediately, without submitting work.
fn immediate<F: Future>(fut: F) -> F::Output {
  let Poll::Ready(out) = pin!(fut).poll(&mut Context::from_waker(Waker::noop())) else {
    panic!("foreign operation reached the driver");
  };
  out
}

fn run<F: Future>(driver: &MockDriver, fut: F) -> F::Output {
  let mut fut = pin!(fut);
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
      return out;
    }
    let _ = driver.tick();
  }
}

fn rejected<T>(res: IoResult<T>) {
  assert_eq!(
    res.err().expect("foreign socket").kind(),
    ErrorKind::InvalidInput
  );
}

#[test]
fn tcp_rejects_foreign_io_and_close_only_releases_the_owner() {
  let a = driver();
  let b = driver();
  let (client_a, server_a) = a.tcp_pair().expect("pair A");
  let (client_b, server_b) = b.tcp_pair().expect("pair B");
  let (res, buf) = immediate(b.tcp_send(&server_a, b"XY".to_vec()));
  rejected(res);
  assert_eq!(buf, b"XY");
  let (res, buf) = immediate(b.tcp_recv_vec(&server_a, [vec![7; 2]]));
  rejected(res);
  assert_eq!(buf, [vec![7; 2]]);
  rejected(immediate(b.tcp_send_zc(&server_a, b"zz".as_slice())).0);
  rejected(immediate(b.tcp_readable(&server_a)));
  rejected(b.tcp_local_addr(&server_a));
  rejected(b.sock_fionread(&server_a));
  rejected(b.set_broadcast(&server_a, true));
  assert!(!b.sock_broadcast(&server_b).expect("local broadcast"));

  rejected(immediate(b.sock_close(server_a)));
  b.sock_drop(client_a);
  assert_eq!(a.live_ep_cnt(), 0);
  assert_eq!(b.live_ep_cnt(), 2);
  let (res, _) = run(&b, b.tcp_send(&server_b, b"OK".as_slice()));
  assert_eq!(res.expect("send B"), 2);
  let (res, buf) = run(&b, b.tcp_recv(&client_b, vec![0; 2]));
  assert_eq!(res.expect("receive B"), 2);
  assert_eq!(buf, b"OK");
}

fn udp(driver: &MockDriver) -> MockSock {
  let raw = driver
    .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
    .expect("open");
  let sock = driver.sock_adopt(raw).expect("adopt");
  driver
    .udp_bind(&sock, SocketAddr::from(([127, 0, 0, 1], 0)))
    .expect("bind");
  sock
}

#[test]
fn udp_rejects_foreign_io_before_readiness_or_batch_transfer() {
  let a = driver();
  let b = driver();
  let foreign = udp(&a);
  let local = udp(&b);
  let addr = b.udp_local_addr(&local).expect("address");
  let mut buf = [7; 2];
  rejected(b.try_recv_from(&foreign, &mut buf).expect("hard error"));
  rejected(
    b.try_send_batch(&foreign, &[b"XY"], &[addr])
      .expect("hard error"),
  );
  rejected(
    b.try_send_gso(&foreign, &[b"XY"], addr, 2)
      .expect("hard error"),
  );
  rejected(immediate(b.udp_send_to(&foreign, b"XY".as_slice(), addr)).0);
  let (res, back) = immediate(b.udp_recv_vec_from(&foreign, [vec![5; 2]]));
  rejected(res);
  assert_eq!(back, [vec![5; 2]]);
  assert!(b.try_recv_from(&local, &mut buf).is_none());
  assert_eq!(buf, [7; 2]);
}

#[test]
fn uds_rejects_foreign_handle_transfer() {
  let a = driver();
  let b = driver();
  let (foreign, _peer_a) = a.uds_pair().expect("pair A");
  let (local, peer) = b.uds_pair().expect("pair B");
  let (res, buf) = immediate(b.uds_send_with_handle(&foreign, b"XY".to_vec(), &[7]));
  rejected(res);
  assert_eq!(buf, b"XY");
  let mut out = vec![9];
  rejected(immediate(b.uds_recv_with_handle(&foreign, vec![0; 2], &mut out)).0);
  assert_eq!(out, [9]);
  rejected(immediate(b.uds_recv(&foreign, vec![0; 2])).0);
  assert_eq!(
    run(&b, b.uds_send(&local, b"OK".as_slice()))
      .0
      .expect("send"),
    2
  );
  let (res, back) = run(&b, b.uds_recv(&peer, vec![0; 2]));
  assert_eq!(res.expect("receive"), 2);
  assert_eq!(back, b"OK");
}

#[cfg(feature = "idle")]
#[test]
fn idle_rejects_a_foreign_socket_or_poller() {
  let a = driver();
  let b = driver();
  let (foreign, peer_a) = a.tcp_pair().expect("pair A");
  let (local, _peer_b) = b.tcp_pair().expect("pair B");
  let mut set = b.idle_set_new().expect("set");
  let ((foreign, meta), err) = b.idle_park(&mut set, foreign, 7).expect_err("foreign park");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert_eq!(meta, 7);
  assert_eq!(MockDriver::idle_len(&set), 0);
  let (poll, mut state) = a.idle_poll_new().expect("poll");
  rejected(b.idle_watch(&poll, &mut state, &local, 7));
  rejected(b.idle_drain(&poll, &mut state, 1, |_, _| panic!("wrong poll")));
  a.idle_watch(&poll, &mut state, &foreign, 123)
    .expect("watch");
  let (other, _) = b.idle_poll_new().expect("other poll");
  rejected(b.idle_drain(&other, &mut state, 1, |_, _| panic!("foreign state")));
  let (second, _) = a.idle_poll_new().expect("second poll");
  rejected(a.idle_watch(&second, &mut state, &foreign, 99));
  drop(peer_a);
  let mut fired = None;
  a.idle_drain(&poll, &mut state, 1, |key, _| fired = Some(key))
    .expect("drain");
  assert_eq!(fired, Some(123));
  let key = b.idle_park(&mut set, local, 8).expect("local park");
  rejected(a.idle_try_send(&mut set, key, b"XY"));
  rejected(a.idle_try_recv(&mut set, key, &mut [0; 2]));
  rejected(a.idle_unpark(&mut set, key));
  assert_eq!(MockDriver::idle_get(&set, key), Some(&8));
  let (local, meta) = b.idle_unpark(&mut set, key).expect("owner unpark");
  assert_eq!(meta, 8);
  assert!(b.tcp_local_addr(&local).is_ok());
  assert!(a.tcp_local_addr(&foreign).is_ok());
}

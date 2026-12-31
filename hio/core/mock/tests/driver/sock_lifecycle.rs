//! Socket handle lifecycle coverage of the mock backend: handle adoption,
//! listener bounds, wildcard matching and local domain streams.

use std::{
  io::ErrorKind,
  net::{Ipv4Addr, SocketAddr},
  path::Path,
  pin::pin,
  thread,
};

use hio_mock::MockDriver;
use hio_trait::{
  Domain, DriverCfg, ErrorKind as HioTraitErrorKind, FsDriver, IntoPathView, NetDriver,
  NetStdDriver, OpenOpt, Shutdown, SockCfg, SockType, TcpDriver, UdsDriver,
};

use super::{
  block_on,
  common::{
    PORT_ANY, abandon_completed, loopback, open_sock, std_tcp_stub, std_udp_stub, tcp_listener,
  },
  poll_once,
};

#[test]
fn sock_std_conversion_unsupported() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let err = driver
    .sock_from_std_tcp(std_tcp_stub())
    .expect_err("std TCP must be rejected");
  assert_eq!(err.kind(), ErrorKind::Unsupported);

  let err = driver
    .sock_from_std_udp(std_udp_stub())
    .expect_err("std UDP must be rejected");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
}

#[test]
fn sock_adopt_local_on_other_driver() {
  let (first, _wake) = MockDriver::new(&DriverCfg::new()).expect("first driver");
  let (second, _wake) = MockDriver::new(&DriverCfg::new()).expect("second driver");

  // A local handle owns no endpoint yet, so any driver may adopt it.
  let unbound = first
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open unbound");
  let sock = second
    .sock_adopt(unbound)
    .expect("local unbound adopts on another driver");
  second
    .tcp_bind(&sock, loopback(PORT_ANY))
    .expect("bind on adopting driver");
  assert_eq!(second.live_ep_cnt(), 1);
  assert_eq!(first.live_ep_cnt(), 0, "source fabric must stay empty");

  // A local handle that is never adopted owns no endpoint and drops silently.
  let idle = first
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open idle");
  drop(idle);

  let (listener, addr) = tcp_listener(&first);
  let client = open_sock(&first, SockType::Stream);
  block_on(&first, first.tcp_connect(&client, addr)).expect("connect");
  let (accepted, peer) = block_on(&first, first.tcp_accept_unbound(&listener)).expect("accept");
  assert_eq!(peer, first.tcp_local_addr(&client).expect("client address"));

  drop(accepted);
  let _ = first.tick();
  assert!(first.chaos_stat().orphan_drop_cnt > 0);
}

#[test]
fn accepted_unbound_dropped_off_thread_releases_endpoint() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (listener, addr) = tcp_listener(&driver);
  let client = open_sock(&driver, SockType::Stream);
  block_on(&driver, driver.tcp_connect(&client, addr)).expect("connect");
  let (accepted, _peer) = block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  let before = driver.chaos_stat().orphan_drop_cnt;

  // The handle is `Send`, so a plain move to another thread must still release
  // the accepted endpoint instead of leaving it in the fabric forever.
  thread::scope(|scope| {
    scope.spawn(move || {
      drop(accepted);
    });
  });
  let _ = driver.tick();
  assert_eq!(
    driver.chaos_stat().orphan_drop_cnt,
    before + 1,
    "off-thread drop did not release the endpoint"
  );

  // The released endpoint is gone, which the peer observes as a broken pipe.
  let (res, _buf) = block_on(&driver, driver.tcp_send(&client, b"x".to_vec()));
  assert_eq!(
    res.expect_err("send to a released endpoint").kind(),
    ErrorKind::BrokenPipe
  );
}

#[test]
fn sock_adopt_local_from_other_thread() {
  let (first, _wake) = MockDriver::new(&DriverCfg::new()).expect("first driver");
  let unbound = first
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open unbound");
  thread::scope(|scope| {
    scope.spawn(move || {
      let (other, _wake) = MockDriver::new(&DriverCfg::new()).expect("other driver");
      let sock = other
        .sock_adopt(unbound)
        .expect("local unbound adopts across threads");
      other
        .tcp_bind(&sock, loopback(PORT_ANY))
        .expect("bind on adopting driver");
      assert_eq!(other.live_ep_cnt(), 1);
    });
  });
  assert_eq!(first.live_ep_cnt(), 0, "source fabric must stay empty");
}

#[test]
fn sock_adopt_accepted_cross_driver_is_rejected() {
  let (first, _wake) = MockDriver::new(&DriverCfg::new()).expect("first driver");
  let (second, _wake) = MockDriver::new(&DriverCfg::new()).expect("second driver");
  let (listener, addr) = tcp_listener(&first);
  let client = open_sock(&first, SockType::Stream);
  block_on(&first, first.tcp_connect(&client, addr)).expect("connect");
  let (accepted, _peer) = block_on(&first, first.tcp_accept_unbound(&listener)).expect("accept");
  // An accepted handle carries an endpoint and pipe in the creating fabric.
  let err = second
    .sock_adopt(accepted)
    .expect_err("accepted handle stays on its driver");
  assert_eq!(err.kind(), ErrorKind::Unsupported);
}

#[test]
fn unclaimed_open_and_accept_release_their_handle() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let path = Path::new("/unclaimed").into_path_view();
  let opt = OpenOpt::new().with_create(true).with_write(true);
  for _ in 0..3 {
    abandon_completed(&driver, driver.file_open(path, opt));
    block_on(&driver, driver.fs_unlink(path)).expect("unlink");
    assert_eq!(driver.inode_cnt(), 0);
    {
      let (listener, addr) = tcp_listener(&driver);
      let client = open_sock(&driver, SockType::Stream);
      block_on(&driver, driver.tcp_connect(&client, addr)).expect("connect");
      abandon_completed(&driver, driver.tcp_accept_unbound(&listener));
      assert_eq!(driver.live_ep_cnt(), 2);
    }
    {
      let listener = driver.uds_bind(path).expect("bind");
      driver.uds_listen(&listener, 8).expect("listen");
      let _client = block_on(&driver, driver.uds_connect(path)).expect("connect");
      abandon_completed(&driver, driver.uds_accept_unbound(&listener));
    }
    assert_eq!(driver.live_ep_cnt(), 0);
    assert_eq!(driver.live_slot_cnt(), 0);
  }
}

#[test]
fn tcp_listener_lifecycle() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (listener, addr) = tcp_listener(&driver);
  driver
    .tcp_set_nodelay(&listener, true)
    .expect("set nodelay");

  let client = open_sock(&driver, SockType::Stream);
  let (res, buf) = block_on(
    &driver,
    driver.tcp_connect_with(&client, addr, b"hello".to_vec()),
  );
  assert_eq!(res.expect("connect-with"), 5);
  assert_eq!(buf.as_slice(), b"hello");
  assert_eq!(driver.tcp_peer_addr(&client).expect("client peer"), addr);

  let (unbound, peer) = block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  assert_eq!(
    peer,
    driver.tcp_local_addr(&client).expect("client address")
  );
  let server = driver.sock_adopt(unbound).expect("adopt accepted");
  assert_eq!(
    driver.tcp_peer_addr(&server).expect("server peer"),
    driver.tcp_local_addr(&client).expect("client address")
  );

  let (res, buf) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; 8]));
  assert_eq!(res.expect("recv"), 5);
  assert_eq!(&buf[..5], b"hello");
}

#[test]
fn accept_without_listen_reports_invalid_input() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let tcp = open_sock(&driver, SockType::Stream);
  driver
    .tcp_bind(&tcp, loopback(PORT_ANY))
    .expect("bind unlistened tcp socket");
  let err = block_on(&driver, driver.tcp_accept_unbound(&tcp))
    .expect_err("accept before listen completes with an error");
  assert_eq!(err.kind(), HioTraitErrorKind::InvalidInput);

  let uds = driver
    .uds_bind(Path::new("/hio_mock_uds_no_listen.sock").into_path_view())
    .expect("uds bind");
  let err = block_on(&driver, driver.uds_accept_unbound(&uds))
    .expect_err("uds accept before listen completes with an error");
  assert_eq!(err.kind(), HioTraitErrorKind::InvalidInput);
}

/// Closing a listener also releases the server endpoints still queued in its
/// backlog; otherwise their pipes stay live with no handle left to close them.
#[test]
fn listener_close_reclaims_queued_accept_backlog() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (listener, addr) = tcp_listener(&driver);
  let client_li: Vec<_> = (0..3)
    .map(|_| {
      let client = open_sock(&driver, SockType::Stream);
      block_on(&driver, driver.tcp_connect(&client, addr)).expect("connect");
      client
    })
    .collect();
  // Listener, three clients and one queued server endpoint per connection.
  assert_eq!(driver.live_ep_cnt(), 7);

  drop(listener);
  let _ = driver.tick();
  assert_eq!(
    driver.live_ep_cnt(),
    3,
    "closing the listener must only drop its backlog"
  );

  drop(client_li);
  let _ = driver.tick();
  assert_eq!(driver.live_ep_cnt(), 0);

  // The reclaimed pipes are reusable for a new listener and connection.
  let (listener, addr) = tcp_listener(&driver);
  let client = open_sock(&driver, SockType::Stream);
  block_on(&driver, driver.tcp_connect(&client, addr)).expect("reconnect");
  let (unbound, _peer) = block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  let server = driver.sock_adopt(unbound).expect("adopt accepted");
  let (res, _buf) = block_on(&driver, driver.tcp_send(&client, b"reuse".to_vec()));
  assert_eq!(res.expect("send"), 5);
  let (res, buf) = block_on(&driver, driver.tcp_recv(&server, vec![0u8; 8]));
  assert_eq!(res.expect("recv"), 5);
  assert_eq!(&buf[..5], b"reuse");
}

#[test]
fn stream_bind_conflict_uses_wildcard_matching() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let wild = open_sock(&driver, SockType::Stream);
  driver
    .tcp_bind(&wild, SocketAddr::from((Ipv4Addr::UNSPECIFIED, PORT_ANY)))
    .expect("bind wildcard");
  let port = driver
    .tcp_local_addr(&wild)
    .expect("wildcard address")
    .port();
  let lo = open_sock(&driver, SockType::Stream);
  let err = driver
    .tcp_bind(&lo, loopback(port))
    .expect_err("wildcard covers loopback");
  assert_eq!(err.kind(), ErrorKind::AddrInUse);

  // Both sides opting into reuse lets the overlapping bind succeed.
  let (reuse, _wake) = MockDriver::new(&DriverCfg::new()).expect("reuse driver");
  let cfg = SockCfg::new().with_reuse_addr(true);
  let first = {
    let unbound = reuse
      .sock_open(Domain::V4, SockType::Stream, &cfg)
      .expect("open");
    reuse.sock_adopt(unbound).expect("adopt")
  };
  reuse
    .tcp_bind(&first, SocketAddr::from((Ipv4Addr::UNSPECIFIED, PORT_ANY)))
    .expect("bind wildcard with reuse");
  let port = reuse.tcp_local_addr(&first).expect("reuse address").port();
  let second = {
    let unbound = reuse
      .sock_open(Domain::V4, SockType::Stream, &cfg)
      .expect("open");
    reuse.sock_adopt(unbound).expect("adopt")
  };
  reuse
    .tcp_bind(&second, loopback(port))
    .expect("overlapping bind with reuse on both sides");
}

/// A wildcard listener has no address of its own: the accepted socket and the
/// client peer view report the concrete address the client dialed.
#[test]
fn wildcard_accept_reports_dialed_local_addr() {
  const PORT: u16 = 12_345;
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let listener = open_sock(&driver, SockType::Stream);
  driver
    .tcp_bind(&listener, SocketAddr::from((Ipv4Addr::UNSPECIFIED, PORT)))
    .expect("bind wildcard");
  driver.tcp_listen(&listener, 8).expect("listen");

  let client = open_sock(&driver, SockType::Stream);
  block_on(&driver, driver.tcp_connect(&client, loopback(PORT))).expect("connect");
  let (unbound, _peer) = block_on(&driver, driver.tcp_accept_unbound(&listener)).expect("accept");
  let accepted = driver.sock_adopt(unbound).expect("adopt accepted");

  assert_eq!(
    driver.tcp_local_addr(&accepted).expect("accepted local"),
    loopback(PORT)
  );
  assert_eq!(
    driver.tcp_peer_addr(&client).expect("client peer"),
    loopback(PORT)
  );
}

/// The ephemeral range is finite, so a full range must fail instead of handing
/// out a port the fabric never bound.
#[test]
#[cfg_attr(miri, ignore = "25k sockets are too slow under Miri")]
fn ephemeral_port_exhaustion_reports_addr_in_use() {
  // Ports 40000..=65535, one per `:0` bind.
  const PORT_CNT: usize = u16::MAX as usize - 40_000 + 1;
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let mut sock_li = Vec::with_capacity(PORT_CNT);
  for _ in 0..PORT_CNT {
    let sock = open_sock(&driver, SockType::Stream);
    driver
      .tcp_bind(&sock, loopback(PORT_ANY))
      .expect("bind ephemeral");
    sock_li.push(sock);
  }
  // The range is walked to its end: the last successful bind took the top port.
  assert_eq!(
    driver
      .tcp_local_addr(sock_li.last().expect("one successful bind"))
      .expect("last local")
      .port(),
    u16::MAX
  );

  let extra = open_sock(&driver, SockType::Stream);
  let err = driver
    .tcp_bind(&extra, loopback(PORT_ANY))
    .expect_err("ephemeral range is full");
  assert_eq!(err.kind(), ErrorKind::AddrInUse);
  assert_eq!(
    driver
      .tcp_local_addr(&extra)
      .expect_err("a refused bind records no address")
      .kind(),
    ErrorKind::NotConnected
  );
}

#[test]
fn uds_stream_roundtrip() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/hio_mock_uds.sock");
  let listener = driver.uds_bind(path.into_path_view()).expect("uds bind");
  driver.uds_listen(&listener, 8).expect("uds listen");

  let client = block_on(&driver, driver.uds_connect(path.into_path_view())).expect("uds connect");
  let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("uds accept");
  let server = driver.sock_adopt(unbound).expect("adopt accepted");

  let (res, buf) = block_on(&driver, driver.uds_send(&client, b"uds".to_vec()));
  assert_eq!(res.expect("uds send"), 3);
  assert_eq!(buf.as_slice(), b"uds");
  let (res, buf) = block_on(&driver, driver.uds_recv(&server, vec![0u8; 8]));
  assert_eq!(res.expect("uds recv"), 3);
  assert_eq!(&buf[..3], b"uds");

  block_on(&driver, driver.uds_shutdown(&client, Shutdown::Both)).expect("uds shutdown");
  let (res, _buf) = block_on(&driver, driver.uds_recv(&server, vec![0u8; 8]));
  assert_eq!(res.expect("recv after shutdown"), 0);
}

#[test]
fn uds_connect_drop_while_pending_releases_endpoint() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/hio_mock_uds_drop.sock");
  let listener = driver.uds_bind(path.into_path_view()).expect("uds bind");
  driver.uds_listen(&listener, 8).expect("uds listen");

  {
    let mut fut = pin!(driver.uds_connect(path.into_path_view()));
    assert!(poll_once(fut.as_mut()).is_pending());
  }
  let _ = driver.tick();

  let client =
    block_on(&driver, driver.uds_connect(path.into_path_view())).expect("uds connect after drop");
  let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("uds accept");
  let server = driver.sock_adopt(unbound).expect("adopt accepted");
  let (res, buf) = block_on(&driver, driver.uds_send(&client, b"ok".to_vec()));
  assert_eq!(res.expect("uds send"), 2);
  assert_eq!(buf.as_slice(), b"ok");
  let (res, buf) = block_on(&driver, driver.uds_recv(&server, vec![0u8; 4]));
  assert_eq!(res.expect("uds recv"), 2);
  assert_eq!(&buf[..2], b"ok");
}

/// A connect future dropped before its first poll never opens an endpoint, so
/// the fabric table must stay empty instead of leaking the eager entry.
#[test]
fn uds_connect_drop_before_first_poll_keeps_endpoint_table_clean() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/hio_mock_uds_unpolled.sock");
  assert_eq!(driver.live_ep_cnt(), 0);

  drop(driver.uds_connect(path.into_path_view()));
  let _ = driver.tick();
  assert_eq!(driver.live_ep_cnt(), 0);

  // The driver stays fully usable afterwards.
  let listener = driver.uds_bind(path.into_path_view()).expect("uds bind");
  driver.uds_listen(&listener, 8).expect("uds listen");
  let client = block_on(&driver, driver.uds_connect(path.into_path_view())).expect("uds connect");
  // The listener, the client endpoint and the pending-server endpoint.
  assert_eq!(driver.live_ep_cnt(), 3);
  block_on(&driver, driver.uds_shutdown(&client, Shutdown::Both)).expect("uds shutdown");
}

#[test]
fn uds_pair_roundtrip() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let (first, second) = driver.uds_pair().expect("uds pair");
  let (res, _buf) = block_on(&driver, driver.uds_send(&first, b"pair".to_vec()));
  assert_eq!(res.expect("pair send"), 4);
  let (res, buf) = block_on(&driver, driver.uds_recv(&second, vec![0u8; 8]));
  assert_eq!(res.expect("pair recv"), 4);
  assert_eq!(&buf[..4], b"pair");
  block_on(&driver, driver.uds_shutdown(&first, Shutdown::Write)).expect("pair shutdown");
  let (res, _buf) = block_on(&driver, driver.uds_recv(&second, vec![0u8; 8]));
  assert_eq!(res.expect("pair recv after shutdown"), 0);
}

/// A bound UDS endpoint that never called `uds_listen` refuses connections and
/// leaves no client or server endpoint behind.
#[test]
fn uds_connect_requires_listening_endpoint() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/hio_mock_uds_requires_listen.sock");
  let listener = driver.uds_bind(path.into_path_view()).expect("uds bind");
  assert_eq!(driver.live_ep_cnt(), 1, "bind creates one endpoint");

  let err = block_on(&driver, driver.uds_connect(path.into_path_view()))
    .expect_err("connect to an unlistened uds endpoint must fail");
  assert_eq!(err.kind(), ErrorKind::ConnectionRefused);
  assert_eq!(
    driver.live_ep_cnt(),
    1,
    "a refused connect must not leave a client endpoint behind"
  );

  // Once the endpoint listens, the same path connects and accepts normally.
  driver.uds_listen(&listener, 8).expect("uds listen");
  let client = block_on(&driver, driver.uds_connect(path.into_path_view())).expect("uds connect");
  let unbound = block_on(&driver, driver.uds_accept_unbound(&listener)).expect("uds accept");
  let server = driver.sock_adopt(unbound).expect("adopt accepted");
  let (res, _buf) = block_on(&driver, driver.uds_send(&client, b"ok".to_vec()));
  assert_eq!(res.expect("uds send"), 2);
  let (res, buf) = block_on(&driver, driver.uds_recv(&server, vec![0u8; 4]));
  assert_eq!(res.expect("uds recv"), 2);
  assert_eq!(&buf[..2], b"ok");
}

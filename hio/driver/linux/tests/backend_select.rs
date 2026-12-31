#![cfg(all(
  target_os = "linux",
  feature = "poll",
  feature = "net",
  feature = "tcp",
  feature = "udp",
  feature = "uds",
  feature = "fs",
  feature = "signal"
))]
#![cfg(not(miri))]

//! Backend selector integration tests.
//!
//! The `epoll` loop runs the same transport and file contract as the
//! `io_uring` loop, so one end-to-end pass covers every domain the selector
//! forwards. The probe test accepts either compiled backend, and the mismatch
//! test proves that a handle of one loop is rejected by the other instead of
//! reaching a descriptor it does not own.

pub mod support;

use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::Duration,
};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxPlatform, LinuxSock, LinuxWake};
use hio_trait::{
  Domain, DriverCfg, ErrorKind, FsDriver, IoDriver, NetDriver, OpenOpt, PathView, Platform,
  SendFileDriver, SignalDriver, SignalKind, SockCfg, SockType, TcpDriver, UdpDriver, UdsDriver,
};
use support::block_on;

/// Builds a driver with an explicit backend.
fn driver_with(backend: LinuxBackend) -> (Rc<LinuxDriver>, LinuxWake) {
  LinuxDriver::with_backend(&DriverCfg::new(), backend).expect("driver creation failed")
}

/// Opens one unbound socket of the requested kind.
fn open_sock(driver: &LinuxDriver, ty: SockType) -> LinuxSock {
  let unbound = driver
    .sock_open(Domain::V4, ty, &SockCfg::new())
    .expect("socket open failed");
  driver.sock_adopt(unbound).expect("socket adopt failed")
}

/// Opens a loopback TCP pair on `driver`.
fn tcp_pair(driver: &LinuxDriver) -> (LinuxSock, LinuxSock) {
  let listener = open_sock(driver, SockType::Stream);
  driver
    .tcp_bind(&listener, "127.0.0.1:0".parse().expect("address"))
    .expect("bind failed");
  driver.tcp_listen(&listener, 128).expect("listen failed");
  let addr = driver.tcp_local_addr(&listener).expect("local address");
  let client = open_sock(driver, SockType::Stream);
  block_on(driver, driver.tcp_connect(&client, addr)).expect("connect failed");
  let (unbound, _peer) =
    block_on(driver, driver.tcp_accept_unbound(&listener)).expect("accept failed");
  let server = driver.sock_adopt(unbound).expect("adopt accepted handle");
  block_on(driver, driver.sock_close(listener)).expect("close listener");
  (client, server)
}

/// Runs one TCP echo round trip.
fn tcp_echo(driver: &LinuxDriver) {
  let (client, server) = tcp_pair(driver);
  let (res, _buf) = block_on(
    driver,
    driver.tcp_send(&client, Vec::from(&b"tcp-ping"[..])),
  );
  res.expect("client send failed");
  let (res, buf) = block_on(driver, driver.tcp_recv(&server, vec![0u8; 64]));
  let cnt = res.expect("server receive failed");
  assert_eq!(&buf[..cnt], b"tcp-ping");
  let (res, _buf) = block_on(driver, driver.tcp_send(&server, Vec::from(&buf[..cnt])));
  res.expect("server echo failed");
  let (res, buf) = block_on(driver, driver.tcp_recv(&client, vec![0u8; 64]));
  let cnt = res.expect("client receive failed");
  assert_eq!(&buf[..cnt], b"tcp-ping");
  block_on(driver, driver.sock_close(client)).expect("close client");
  block_on(driver, driver.sock_close(server)).expect("close server");
}

/// Runs one UDP datagram round trip.
fn udp_ping_pong(driver: &LinuxDriver) {
  let first = open_sock(driver, SockType::Dgram);
  driver
    .udp_bind(&first, "127.0.0.1:0".parse().expect("address"))
    .expect("first bind failed");
  let first_addr = driver.udp_local_addr(&first).expect("first address");
  let second = open_sock(driver, SockType::Dgram);
  driver
    .udp_bind(&second, "127.0.0.1:0".parse().expect("address"))
    .expect("second bind failed");
  let second_addr = driver.udp_local_addr(&second).expect("second address");
  let (res, _buf) = block_on(
    driver,
    driver.udp_send_to(&first, Vec::from(&b"udp-ping"[..]), second_addr),
  );
  res.expect("first send failed");
  let (res, buf) = block_on(driver, driver.udp_recv_from(&second, vec![0u8; 64]));
  let (cnt, peer) = res.expect("second receive failed");
  assert_eq!(&buf[..cnt], b"udp-ping");
  assert_eq!(peer, first_addr);
  let (res, _buf) = block_on(
    driver,
    driver.udp_send_to(&second, Vec::from(&buf[..cnt]), first_addr),
  );
  res.expect("second send failed");
  let (res, _buf) = block_on(driver, driver.udp_recv_from(&first, vec![0u8; 64]));
  let (cnt, peer) = res.expect("first receive failed");
  assert_eq!(cnt, 8);
  assert_eq!(peer, second_addr);
  block_on(driver, driver.sock_close(first)).expect("close first");
  block_on(driver, driver.sock_close(second)).expect("close second");
}

/// Runs one Unix-domain stream echo round trip.
fn uds_echo(driver: &LinuxDriver, path: &Path) {
  let _ = fs::remove_file(path);
  let listener = driver
    .uds_bind(PathView::from(path))
    .expect("bind local socket failed");
  driver.uds_listen(&listener, 128).expect("listen failed");
  let client = block_on(driver, driver.uds_connect(PathView::from(path))).expect("connect failed");
  let unbound = block_on(driver, driver.uds_accept_unbound(&listener)).expect("accept failed");
  let server = driver.sock_adopt(unbound).expect("adopt accepted handle");
  let (res, _buf) = block_on(
    driver,
    driver.uds_send(&client, Vec::from(&b"uds-ping"[..])),
  );
  res.expect("client send failed");
  let (res, buf) = block_on(driver, driver.uds_recv(&server, vec![0u8; 64]));
  let cnt = res.expect("server receive failed");
  assert_eq!(&buf[..cnt], b"uds-ping");
  let (res, _buf) = block_on(driver, driver.uds_send(&server, Vec::from(&buf[..cnt])));
  res.expect("server echo failed");
  let (res, buf) = block_on(driver, driver.uds_recv(&client, vec![0u8; 64]));
  let cnt = res.expect("client receive failed");
  assert_eq!(&buf[..cnt], b"uds-ping");
  block_on(driver, driver.sock_close(client)).expect("close client");
  block_on(driver, driver.sock_close(server)).expect("close server");
  block_on(driver, driver.sock_close(listener)).expect("close listener");
  let _ = fs::remove_file(path);
}

/// Creates one file filled with `body` and returns its path.
fn seed_file(dir: &Path, body: &[u8]) -> PathBuf {
  let path = dir.join("payload.bin");
  fs::write(&path, body).expect("seed file failed");
  path
}

/// Runs one positional file read and write.
fn file_round_trip(driver: &LinuxDriver, dir: &Path) {
  let path = dir.join("round_trip.bin");
  let opt = OpenOpt {
    read: true,
    write: true,
    create: true,
    truncate: true,
    ..OpenOpt::new()
  };
  let file = block_on(
    driver,
    driver.file_open(PathView::from(path.as_path()), opt),
  )
  .expect("file open failed");
  let (res, _buf) = block_on(
    driver,
    driver.file_write_at(&file, Vec::from(&b"file-payload"[..]), 0),
  );
  assert_eq!(res.expect("file write failed"), 12);
  let (res, buf) = block_on(driver, driver.file_read_at(&file, vec![0u8; 32], 0));
  let cnt = res.expect("file read failed");
  assert_eq!(&buf[..cnt], b"file-payload");
  block_on(driver, driver.file_close(file)).expect("file close failed");
  let _ = fs::remove_file(&path);
}

/// Transfers a seeded file into a stream socket with `send_file_raw`.
fn send_file_round_trip(driver: &LinuxDriver, dir: &Path) {
  const BODY: &[u8] = b"sendfile-payload";
  let path = seed_file(dir, BODY);
  let (client, server) = tcp_pair(driver);
  let file = block_on(
    driver,
    driver.file_open(
      PathView::from(path.as_path()),
      OpenOpt {
        read: true,
        ..OpenOpt::new()
      },
    ),
  )
  .expect("payload open failed");
  let sent = block_on(
    driver,
    driver.send_file_raw(&file, &client, 0, BODY.len() as u64),
  )
  .expect("send_file failed");
  assert_eq!(sent, BODY.len() as u64);
  let mut received = Vec::new();
  while received.len() < BODY.len() {
    let (res, buf) = block_on(
      driver,
      driver.tcp_recv(&server, vec![0u8; BODY.len() - received.len()]),
    );
    let cnt = res.expect("receive failed");
    received.extend_from_slice(&buf[..cnt]);
  }
  assert_eq!(received, BODY);
  block_on(driver, driver.file_close(file)).expect("payload close failed");
  block_on(driver, driver.sock_close(client)).expect("close client");
  block_on(driver, driver.sock_close(server)).expect("close server");
}

/// Delivers one `SIGUSR1` to a watch opened on `driver`.
fn signal_delivery(driver: &LinuxDriver) {
  let sig = driver
    .signal_open(SignalKind::User1.as_set())
    .expect("signal open failed");
  // SAFETY: `raise` targets the calling thread and takes no pointer.
  assert_eq!(unsafe { libc::raise(libc::SIGUSR1) }, 0, "raise failed");
  assert_eq!(
    block_on(driver, driver.signal_next(&sig)).expect("delivery lost"),
    SignalKind::User1
  );
  driver.signal_close(sig).expect("signal close failed");
}

#[test]
fn epoll_backend_serves_every_domain() {
  let (driver, _wake) = driver_with(LinuxBackend::Epoll);
  assert_eq!(driver.backend(), LinuxBackend::Epoll);

  let dir = env::temp_dir().join(format!("hio_backend_select_{}", process::id()));
  fs::create_dir_all(&dir).expect("temporary directory");
  let uds_path = dir.join("backend.sock");

  tcp_echo(&driver);
  udp_ping_pong(&driver);
  uds_echo(&driver, &uds_path);
  file_round_trip(&driver, &dir);
  send_file_round_trip(&driver, &dir);
  signal_delivery(&driver);

  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn auto_selects_a_compiled_backend() {
  let (driver, _wake) = LinuxDriver::new(&DriverCfg::new()).expect("auto selection failed");
  assert!(matches!(
    driver.backend(),
    LinuxBackend::IoUring | LinuxBackend::Epoll
  ));
  // The effective configuration reports the tier the kernel accepted instead
  // of the automatic request, while every caller-set field stays intact.
  let cfg = driver.cfg();
  let requested = DriverCfg::new();
  assert_eq!(cfg.sq_cap, requested.sq_cap);
  assert_eq!(cfg.cq_mult, requested.cq_mult);
  assert_eq!(cfg.fixed_fd_cap, requested.fixed_fd_cap);
  assert_eq!(cfg.submit_all, requested.submit_all);
  assert_eq!(cfg.poll_mode, requested.poll_mode);
  assert_eq!(cfg.napi, requested.napi);
  match driver.backend() {
    // The completion ring reports the concrete tier it accepted.
    LinuxBackend::IoUring => assert!(
      requested.setup_tier.fallback_li().contains(&cfg.setup_tier),
      "the accepted tier {:?} is outside the automatic chain",
      cfg.setup_tier
    ),
    // The readiness loop has no setup tiers and keeps the request unchanged.
    LinuxBackend::Epoll => assert_eq!(cfg.setup_tier, requested.setup_tier),
    LinuxBackend::Auto => panic!("auto selection must resolve a concrete backend"),
  }
}

#[test]
fn platform_alias_uses_the_selector() {
  let (driver, _wake) = LinuxPlatform::new_driver(&DriverCfg::new()).expect("platform driver");
  assert!(matches!(
    driver.backend(),
    LinuxBackend::IoUring | LinuxBackend::Epoll
  ));
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("idle wait failed");
}

#[cfg(feature = "uring")]
#[test]
fn epoll_handle_is_rejected_by_uring_driver() {
  let (poll_driver, _poll_wake) = driver_with(LinuxBackend::Epoll);
  let poll_sock = open_sock(&poll_driver, SockType::Stream);
  let Some(uring_driver) = support::try_driver(LinuxBackend::IoUring) else {
    return;
  };
  assert_eq!(uring_driver.backend(), LinuxBackend::IoUring);
  let err = uring_driver
    .tcp_local_addr(&poll_sock)
    .expect_err("a foreign handle was accepted");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  // The handle still belongs to its own loop and closes cleanly there.
  block_on(&poll_driver, poll_driver.sock_close(poll_sock)).expect("poll close failed");
}

/// Every backend selector rejects an invalid `DriverCfg` before it dispatches.
#[test]
fn an_invalid_config_is_rejected_for_every_backend() {
  for cfg in [
    DriverCfg::new().with_sq_cap(0),
    DriverCfg::new().with_cq_mult(0),
  ] {
    for backend in [
      LinuxBackend::IoUring,
      LinuxBackend::Epoll,
      LinuxBackend::Auto,
    ] {
      match LinuxDriver::with_backend(&cfg, backend) {
        Ok(_) => panic!("{backend:?} accepted an invalid driver configuration"),
        Err(err) => assert_eq!(err.kind(), ErrorKind::InvalidInput),
      }
    }
  }
}

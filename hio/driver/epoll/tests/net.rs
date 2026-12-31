#![cfg(all(target_os = "linux", feature = "tcp"))]
#![cfg(not(miri))]

//! Integration tests of the Linux epoll backend.
//!
//! Every test drives one `EpollDriver` through `hio_exec` and relies on the
//! loop itself to wake the parked future: no test spins on readiness without a
//! matching `epoll_wait`.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use std::{
  io::{Read, Write},
  net::{Shutdown, TcpStream},
  rc::Rc,
  thread,
  time::Duration,
};

use hio_epoll::EpollPlatform;
use hio_exec::Executor;
use hio_trait::{Domain, DriverCfg, NetDriver, Platform, SockCfg, SockType, TcpDriver};

#[test]
fn tcp_echo_round_trip() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).unwrap();
  let exec = Executor::new(Rc::clone(&driver));
  exec.block_on(async {
    let unbound = driver
      .sock_open(
        Domain::V4,
        SockType::Stream,
        &SockCfg::new().with_reuse_addr(true),
      )
      .unwrap();
    let listener = driver.sock_adopt(unbound).unwrap();
    let addr = "127.0.0.1:0".parse().unwrap();
    driver.tcp_bind(&listener, addr).unwrap();
    driver.tcp_listen(&listener, 8).unwrap();
    let local = driver.tcp_local_addr(&listener).unwrap();
    let peer = thread::spawn(move || {
      let mut stream = TcpStream::connect(local).unwrap();
      stream.write_all(b"ping").unwrap();
      let mut buf = [0u8; 4];
      stream.read_exact(&mut buf).unwrap();
      buf
    });
    let (client_unbound, _peer) = driver.tcp_accept_unbound(&listener).await.unwrap();
    let client = driver.sock_adopt(client_unbound).unwrap();
    let (res, buf) = driver.tcp_recv(&client, vec![0u8; 4]).await;
    assert_eq!(res.unwrap(), 4);
    assert_eq!(&buf[..], b"ping");
    let (res, _buf) = driver.tcp_send(&client, buf).await;
    assert_eq!(res.unwrap(), 4);
    assert_eq!(&peer.join().unwrap()[..], b"ping");
  });
}

/// A receive that takes only half of the queued message fills its buffer, so
/// the cached read bit stays set. Under edge triggering the kernel reports no
/// new edge for the bytes still queued, so that cached bit is what drives the
/// next receive; under level triggering the still-readable socket is reported
/// again. Either way the peer sends nothing new, yet the second half arrives.
#[test]
fn partial_read_rearms_on_the_still_readable_socket() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).unwrap();
  let exec = Executor::new(Rc::clone(&driver));
  exec.block_on(async {
    let unbound = driver
      .sock_open(
        Domain::V4,
        SockType::Stream,
        &SockCfg::new().with_reuse_addr(true),
      )
      .unwrap();
    let listener = driver.sock_adopt(unbound).unwrap();
    let addr = "127.0.0.1:0".parse().unwrap();
    driver.tcp_bind(&listener, addr).unwrap();
    driver.tcp_listen(&listener, 8).unwrap();
    let local = driver.tcp_local_addr(&listener).unwrap();
    let peer = thread::spawn(move || {
      let mut stream = TcpStream::connect(local).unwrap();
      // The whole message is queued before the server reads, so the first
      // receive leaves the second half inside the socket buffer.
      stream.write_all(b"12345678").unwrap();
      thread::sleep(Duration::from_millis(50));
      let mut buf = [0u8; 8];
      stream.read_exact(&mut buf).unwrap();
      buf
    });
    let (client_unbound, _peer) = driver.tcp_accept_unbound(&listener).await.unwrap();
    let client = driver.sock_adopt(client_unbound).unwrap();
    // Blocking this core is safe here: no server future is in flight yet, and
    // the pause only guarantees the peer's write reached the socket buffer.
    thread::sleep(Duration::from_millis(20));
    let (res, first) = driver.tcp_recv(&client, vec![0u8; 4]).await;
    assert_eq!(res.unwrap(), 4);
    assert_eq!(&first[..], b"1234");
    // The first read filled its whole buffer, so the cached read bit survived
    // even though four bytes remain. Under `EPOLLET` the kernel will not
    // report those bytes again, so this receive must be served by the cached
    // bit rather than by any new peer activity; under level triggering the
    // kernel re-reports the socket instead.
    let (res, second) = driver.tcp_recv(&client, vec![0u8; 4]).await;
    assert_eq!(
      res.unwrap(),
      4,
      "a still-readable socket must re-arm the cleared read cache"
    );
    assert_eq!(&second[..], b"5678");
    let (res, _buf) = driver.tcp_send(&client, b"12345678".to_vec()).await;
    assert_eq!(res.unwrap(), 8);
    assert_eq!(&peer.join().unwrap()[..], b"12345678");
  });
}

#[test]
fn send_after_peer_half_close() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).unwrap();
  let exec = Executor::new(Rc::clone(&driver));
  exec.block_on(async {
    let cfg = SockCfg::new()
      .with_reuse_addr(true)
      .with_snd_buf(Some(16_384));
    let unbound = driver
      .sock_open(Domain::V4, SockType::Stream, &cfg)
      .unwrap();
    let listener = driver.sock_adopt(unbound).unwrap();
    let addr = "127.0.0.1:0".parse().unwrap();
    driver.tcp_bind(&listener, addr).unwrap();
    driver.tcp_listen(&listener, 8).unwrap();
    let local = driver.tcp_local_addr(&listener).unwrap();
    let expect: Vec<u8> = (0..256 * 1024).map(|i| (i % 251) as u8).collect();
    let peer = thread::spawn(move || {
      let mut stream = TcpStream::connect(local).unwrap();
      stream.write_all(b"bye").unwrap();
      // Closing only the write half leaves the read half usable.
      stream.shutdown(Shutdown::Write).unwrap();
      // Pausing lets the sender fill its send buffer while `EPOLLRDHUP` holds.
      thread::sleep(Duration::from_millis(30));
      let mut got = Vec::new();
      stream.read_to_end(&mut got).unwrap();
      got
    });
    let (client_unbound, _peer) = driver.tcp_accept_unbound(&listener).await.unwrap();
    let client = driver.sock_adopt(client_unbound).unwrap();
    let (res, buf) = driver.tcp_recv(&client, vec![0u8; 16]).await;
    assert_eq!(res.unwrap(), 3);
    assert_eq!(&buf[..3], b"bye");
    let (res, _buf) = driver.tcp_recv(&client, vec![0u8; 16]).await;
    assert_eq!(
      res.unwrap(),
      0,
      "the half-close was not reported as end of stream"
    );
    // The peer closed only its write half, so the write side still accepts data.
    // One non-blocking send moves what the buffer holds, so drive the rest.
    let mut sent = 0;
    while sent < expect.len() {
      let (res, _buf) = driver.tcp_send(&client, expect[sent..].to_vec()).await;
      let n = res.expect("send failed");
      assert!(n > 0, "the send made no progress");
      sent += n;
    }
    assert_eq!(sent, expect.len(), "the send stopped early");
    driver.sock_close(client).await.unwrap();
    assert_eq!(peer.join().unwrap(), expect);
  });
}

#[cfg(feature = "udp")]
#[test]
fn udp_round_trip() {
  use hio_trait::UdpDriver;
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).unwrap();
  let exec = Executor::new(Rc::clone(&driver));
  exec.block_on(async {
    let open = || {
      let unbound = driver
        .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
        .unwrap();
      driver.sock_adopt(unbound).unwrap()
    };
    let sender = open();
    let receiver = open();
    let any = "127.0.0.1:0".parse().unwrap();
    driver.udp_bind(&receiver, any).unwrap();
    let target = driver.udp_local_addr(&receiver).unwrap();
    let (res, _buf) = driver
      .udp_send_to(&sender, vec![1u8, 2, 3, 4], target)
      .await;
    assert_eq!(res.unwrap(), 4);
    let (res, buf) = driver.udp_recv_from(&receiver, vec![0u8; 16]).await;
    let (cnt, _from) = res.unwrap();
    assert_eq!(cnt, 4);
    assert_eq!(&buf[..cnt], &[1u8, 2, 3, 4]);
  });
}

#[cfg(feature = "udp")]
#[test]
fn udp_empty_cap_is_rejected() {
  use hio_trait::{ErrorKind, UdpDriver};
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).unwrap();
  let exec = Executor::new(Rc::clone(&driver));
  exec.block_on(async {
    let open = || {
      let unbound = driver
        .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
        .unwrap();
      driver.sock_adopt(unbound).unwrap()
    };
    let sender = open();
    let receiver = open();
    let any = "127.0.0.1:0".parse().unwrap();
    driver.udp_bind(&receiver, any).unwrap();
    let target = driver.udp_local_addr(&receiver).unwrap();
    for seq in [1u8, 2u8] {
      let (res, _) = driver.udp_send_to(&sender, vec![seq], target).await;
      assert_eq!(res.unwrap(), 1);
    }

    let (res, _buf) = driver.udp_recv_from(&receiver, Vec::<u8>::new()).await;
    assert_eq!(
      res.expect_err("an empty receive buffer must fail").kind(),
      ErrorKind::InvalidInput
    );

    let (res, buf) = driver.udp_recv_from(&receiver, vec![0u8; 4]).await;
    let (len, _from) = res.expect("the first datagram is still queued");
    assert_eq!((len, buf[0]), (1, 1));
    let (res, buf) = driver.udp_recv_from(&receiver, vec![0u8; 4]).await;
    let (len, _from) = res.expect("the second datagram is still queued");
    assert_eq!((len, buf[0]), (1, 2));
  });
}

#[cfg(feature = "uds")]
#[test]
fn uds_echo_round_trip() {
  use std::{
    env::temp_dir,
    fs,
    os::unix::{ffi::OsStrExt, net::UnixStream},
    path::PathBuf,
    process::id,
  };

  use hio_trait::{PathView, UdsDriver};

  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).unwrap();
  let exec = Executor::new(Rc::clone(&driver));
  exec.block_on(async {
    let path: PathBuf = temp_dir().join(format!("hio_epoll_uds_{}.sock", id()));
    let _ = fs::remove_file(&path);
    let listener = driver
      .uds_bind(PathView::new(path.as_os_str().as_bytes()))
      .unwrap();
    driver.uds_listen(&listener, 8).unwrap();
    let peer_path = path.clone();
    let peer = thread::spawn(move || {
      let mut stream = UnixStream::connect(&peer_path).unwrap();
      stream.write_all(b"ping").unwrap();
      let mut buf = [0u8; 4];
      stream.read_exact(&mut buf).unwrap();
      buf
    });
    let client_unbound = driver.uds_accept_unbound(&listener).await.unwrap();
    let client = driver.sock_adopt(client_unbound).unwrap();
    let (res, buf) = driver.uds_recv(&client, vec![0u8; 4]).await;
    assert_eq!(res.unwrap(), 4);
    assert_eq!(&buf[..], b"ping");
    let (res, _buf) = driver.uds_send(&client, buf).await;
    assert_eq!(res.unwrap(), 4);
    assert_eq!(&peer.join().unwrap()[..], b"ping");
    let _ = fs::remove_file(&path);
  });
}

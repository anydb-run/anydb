#![cfg(all(target_os = "macos", feature = "tcp"))]

//! Integration tests of the macOS TCP layer.
//!
//! Each test runs one driver on one thread and drives it with a real waker:
//! the future parks inside `submit_wait`, and the readiness event collected by
//! `kevent64` wakes the very task that is waiting. No test polls in a loop
//! without a matching wait.
//!
//! The suite pins the observable contracts: a loopback connection works through
//! both the accepted and the adopted path, the managed receive rents exactly
//! the size class its byte hint announced and nothing at all while idle,
//! `connectx` carries the first payload, a half-close surfaces as EOF under
//! backpressure, cancelled futures leak neither blocks nor descriptors, and
//! Darwin `sendfile` transfers a whole range from a non-zero offset.

#[cfg(feature = "fs")]
use std::{
  env, fs,
  path::PathBuf,
  process,
  sync::atomic::{AtomicU64, Ordering},
};
use std::{
  future::Future,
  io,
  net::{SocketAddr, TcpStream, UdpSocket},
  os::fd::{AsRawFd, RawFd},
  pin::pin,
  task::{Context, Poll},
  thread,
  time::{Duration, Instant},
};

use hio_buf::SizeClass;
use hio_exec::join;
use hio_mac::{MacDriver, MacWake};
use hio_trait::{
  Domain, DriverCfg, IoBuf, IoDriver, IoError, IoResult, NetDriver, NetStdDriver, Shutdown,
  SockCfg, SockType, TcpDriver,
};

#[path = "support/net.rs"]
mod net;
mod support;

use net::{TEST_TIMEOUT, block_on, poll_once};
use support::{open_fd_cnt, process_guard};

/// Socket handle of the macOS driver.
type Sock = <MacDriver as NetDriver>::Sock;

/// Managed buffer pool of the macOS driver.
type BufPool = <MacDriver as NetDriver>::BufPool;

/// Listener backlog used by every test.
const BACKLOG: i32 = 128;

/// Payload bytes moved over the backpressured socket in the half-close test.
const BIG_LEN: usize = 512 * 1024;

/// Socket buffer size that forces backpressure in the transfer tests.
const TIGHT_BUF: usize = 8 * 1024;

/// Largest chunk one plain receive offers the kernel.
const RECV_CHUNK: usize = 64 * 1024;

/// Payload written by a single send while the send buffer is filled.
const FILL_CHUNK: usize = 32 * 1024;

/// Bound on the sends used to fill a socket buffer.
const FILL_ITER: usize = 4096;

/// First payload handed to `connectx` in its large-payload edge test.
const CONNECTX_LEN: usize = 256 * 1024;

/// Payload streamed through managed receives above the largest pool block.
const STREAM_LEN: usize = 128 * 1024;

/// Segments of the vector tests, above the stack table of the driver.
const SEG_CNT: usize = 24;

/// Payload bytes carried by each segment of the vector tests.
const SEG_LEN: usize = 128;

/// Size of the file transferred by the `sendfile` test.
#[cfg(feature = "fs")]
const FILE_LEN: usize = 1024 * 1024;

/// Offset the `sendfile` test starts from.
#[cfg(feature = "fs")]
const FILE_OFF: u64 = 4096;

/// Counter that keeps temporary file names unique.
#[cfg(feature = "fs")]
#[expect(
  clippy::disallowed_types,
  reason = "test threads need unique temporary paths"
)]
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Waits until `fd` reports at least `want` readable bytes.
///
/// The probe reads `FIONREAD` directly, so the staged `EV_ADD` changes stay
/// pending while the loopback delivery finishes in the kernel.
fn wait_readable(fd: RawFd, want: usize) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    let mut avail: libc::c_int = 0;
    // SAFETY: `fd` is a live socket and `avail` is one writable `c_int`, which
    // is exactly the argument `FIONREAD` writes.
    let rc = unsafe { libc::ioctl(fd, libc::FIONREAD as _, &raw mut avail) };
    if rc == 0 && avail.max(0) as usize >= want {
      return;
    }
    assert!(
      Instant::now() < deadline,
      "the loopback payload never reached the socket buffer"
    );
    thread::yield_now();
  }
}

/// Blocks rented by `pool` across every size class.
fn rented_block_cnt(pool: &BufPool) -> usize {
  [
    SizeClass::K1,
    SizeClass::K2,
    SizeClass::K4,
    SizeClass::K16,
    SizeClass::K64,
  ]
  .iter()
  .map(|&class| pool.live_block_cnt(class))
  .sum()
}

/// Opens, binds and listens on a loopback socket.
fn listen(driver: &MacDriver, cfg: SockCfg) -> (Sock, SocketAddr) {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &cfg)
    .expect("open the listener");
  let sock = driver.sock_adopt(unbound).expect("adopt the listener");
  driver
    .tcp_bind(&sock, "127.0.0.1:0".parse().expect("loopback address"))
    .expect("bind the listener");
  driver.tcp_listen(&sock, BACKLOG).expect("listen");
  let addr = driver
    .tcp_local_addr(&sock)
    .expect("read the bound address");
  (sock, addr)
}

/// Sends every byte of `data`, honouring partial writes.
async fn send_all(driver: &MacDriver, sock: &Sock, data: &[u8]) -> IoResult<usize> {
  let mut sent = 0;
  while sent < data.len() {
    let (res, _buf) = driver.tcp_send(sock, data[sent..].to_vec()).await;
    let n = res?;
    if n == 0 {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::WriteZero,
        "the peer accepted no byte",
      )));
    }
    sent += n;
  }
  Ok(sent)
}

/// Reads until `len` bytes arrived or the peer closed the stream.
async fn read_exact_len(driver: &MacDriver, sock: &Sock, len: usize) -> IoResult<Vec<u8>> {
  let mut out = Vec::with_capacity(len);
  while out.len() < len {
    let chunk = vec![0u8; (len - out.len()).min(RECV_CHUNK)];
    let (res, buf) = driver.tcp_recv(sock, chunk).await;
    let n = res?;
    if n == 0 {
      break;
    }
    out.extend_from_slice(&buf[..n]);
  }
  Ok(out)
}

/// Reads managed blocks until `len` bytes arrived or the peer closed.
async fn read_managed_len(
  driver: &MacDriver,
  sock: &Sock,
  pool: &BufPool,
  len: usize,
) -> IoResult<Vec<u8>> {
  let mut out = Vec::with_capacity(len);
  while out.len() < len {
    let buf = driver.tcp_recv_managed(sock, pool).await?;
    if buf.is_empty() {
      break;
    }
    out.extend_from_slice(buf.as_slice());
  }
  Ok(out)
}

/// Connects a fresh loopback socket to `addr` on the calling loop.
///
/// The address family of the target decides the family of the new socket, so a
/// caller may pass either an IPv4 or an IPv6 address.
fn connect(driver: &MacDriver, wake: &MacWake, addr: SocketAddr, cfg: SockCfg) -> Sock {
  let domain = if addr.is_ipv6() {
    Domain::V6
  } else {
    Domain::V4
  };
  let client = driver
    .sock_adopt(
      driver
        .sock_open(domain, SockType::Stream, &cfg)
        .expect("open the client"),
    )
    .expect("adopt the client");
  block_on(driver, wake, driver.tcp_connect(&client, addr)).expect("connect the client");
  client
}

/// Accepts one connection on `listener` and adopts the accepted handle.
fn accept(driver: &MacDriver, wake: &MacWake, listener: &Sock) -> Sock {
  let (unbound, _) =
    block_on(driver, wake, driver.tcp_accept_unbound(listener)).expect("accept the client");
  driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket")
}

/// Fills the send buffer of `sock` and reports whether a send finally parked.
///
/// The caller never drains the peer during the fill, so the writer reaches
/// backpressure once the kernel send buffer holds no more room.
fn fill_send_buf(driver: &MacDriver, wake: &MacWake, sock: &Sock) -> bool {
  let chunk = vec![0x5au8; FILL_CHUNK];
  for _ in 0..FILL_ITER {
    match poll_once(wake, driver.tcp_send(sock, chunk.clone())) {
      Poll::Ready((Ok(n), _buf)) => assert!(n > 0, "a partial send must move bytes"),
      Poll::Ready((Err(err), _buf)) => panic!("send failed while filling: {err}"),
      Poll::Pending => return true,
    }
  }
  false
}

#[test]
fn tcp_loopback_echo_and_std_adopt() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let (listener, addr) = listen(&driver, SockCfg::new());

  let stream = TcpStream::connect(addr).expect("connect the loopback listener");
  let client_addr = stream.local_addr().expect("read the client address");
  let (unbound, peer) =
    block_on(&driver, &wake, driver.tcp_accept_unbound(&listener)).expect("accept the client");
  assert_eq!(peer, client_addr, "the accept must report the peer address");
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");
  let client = driver
    .sock_from_std_tcp(stream)
    .expect("adopt the standard stream");

  assert_eq!(
    driver
      .tcp_local_addr(&server)
      .expect("accepted local address"),
    addr
  );
  assert_eq!(
    driver
      .tcp_peer_addr(&server)
      .expect("accepted peer address"),
    client_addr
  );
  assert_eq!(
    driver
      .tcp_local_addr(&client)
      .expect("client local address"),
    client_addr
  );
  assert_eq!(
    driver.tcp_peer_addr(&client).expect("client peer address"),
    addr
  );
  driver
    .tcp_set_nodelay(&server, true)
    .expect("enable nodelay on the accepted socket");
  driver
    .tcp_set_nodelay(&client, true)
    .expect("enable nodelay on the client");

  let payload = b"macos tcp echo".to_vec();
  let (res, sent_buf) = block_on(&driver, &wake, driver.tcp_send(&server, payload.clone()));
  assert_eq!(res.expect("send the echo payload"), payload.len());
  assert_eq!(sent_buf, payload, "the send must hand the buffer back");
  let (res, recv_buf) = block_on(&driver, &wake, driver.tcp_recv(&client, vec![0u8; 64]));
  let n = res.expect("receive the echo payload");
  assert_eq!(&recv_buf[..n], payload.as_slice());

  let zc = b"zero-copy-compatible".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send_zc(&client, zc.clone()));
  assert_eq!(res.expect("send through the zero-copy entry"), zc.len());
  let (res, recv_buf) = block_on(&driver, &wake, driver.tcp_recv(&server, vec![0u8; 64]));
  let n = res.expect("receive the zero-copy payload");
  assert_eq!(&recv_buf[..n], zc.as_slice());

  let part_li = vec![b"vec-".to_vec(), b"tor".to_vec()];
  let (res, part_li) = block_on(&driver, &wake, driver.tcp_send_vec(&client, part_li));
  assert_eq!(res.expect("send the vector"), 7);
  assert_eq!(
    part_li.iter().map(Vec::len).sum::<usize>(),
    7,
    "the vector must come back unchanged"
  );
  let recv_li = vec![vec![0u8; 4], vec![0u8; 8]];
  let (res, recv_li) = block_on(&driver, &wake, driver.tcp_recv_vec(&server, recv_li));
  let n = res.expect("receive the vector");
  assert_eq!(n, 7);
  let got: Vec<u8> = recv_li
    .iter()
    .flat_map(|part| part.iter().copied())
    .collect();
  assert_eq!(got.as_slice(), b"vec-tor".as_slice());

  // A handle adopted by another loop must never be touched by this one.
  let (foreign_driver, foreign_wake) =
    MacDriver::new(&DriverCfg::new()).expect("create the foreign driver");
  let foreign = foreign_driver
    .sock_adopt(
      foreign_driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the foreign socket"),
    )
    .expect("adopt the foreign socket");
  let err = driver
    .tcp_local_addr(&foreign)
    .expect_err("a foreign socket must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  block_on(
    &foreign_driver,
    &foreign_wake,
    foreign_driver.sock_close(foreign),
  )
  .expect("close the foreign socket");
  drop(foreign_driver);
  drop(foreign_wake);

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the accepted socket");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client socket");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn tcp_recv_managed_tier_borrow_and_zero_idle() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let (listener, addr) = listen(&driver, SockCfg::new());
  let pool = driver
    .buf_pool_new(16, 65_536)
    .expect("create the managed pool");
  assert_eq!(
    rented_block_cnt(&pool),
    0,
    "an idle connection must rent no block"
  );

  let tier_li = [
    (512usize, SizeClass::K1),
    (3 * 1024, SizeClass::K4),
    (12 * 1024, SizeClass::K16),
    (24 * 1024, SizeClass::K64),
  ];
  for (size, class) in tier_li {
    let client = driver
      .sock_adopt(
        driver
          .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
          .expect("open the tier client"),
      )
      .expect("adopt the tier client");
    block_on(&driver, &wake, driver.tcp_connect(&client, addr)).expect("connect the tier client");
    // Nagle would coalesce the segments of a larger payload, so the accepted
    // socket would see fewer bytes than the record the hint promised.
    driver
      .tcp_set_nodelay(&client, true)
      .expect("disable Nagle on the tier client");
    let payload: Vec<u8> = (0..size).map(|idx| (idx % 251) as u8).collect();
    let sent = block_on(&driver, &wake, send_all(&driver, &client, &payload))
      .expect("send the tier payload");
    assert_eq!(sent, size);

    let (unbound, _) = block_on(&driver, &wake, driver.tcp_accept_unbound(&listener))
      .expect("accept the tier client");
    // The payload crosses `lo0` in 16332-byte segments, so it is only complete
    // once the last acknowledgement lands. Waiting here keeps `EV_ADD` from
    // being staged before the kernel holds every byte, which is what makes the
    // first readiness record carry the exact length.
    wait_readable(unbound.as_raw_fd(), size);
    let server = driver.sock_adopt(unbound).expect("adopt the tier server");
    assert_eq!(
      rented_block_cnt(&pool),
      0,
      "the pool must stay empty until the receive runs"
    );

    let buf = block_on(&driver, &wake, driver.tcp_recv_managed(&server, &pool))
      .expect("receive one managed block");
    assert_eq!(
      buf.class(),
      class,
      "a {size}-byte hint must rent {class:?}, not {:?}",
      buf.class()
    );
    assert_eq!(buf.cap(), class.block_size(), "the block size must match");
    assert_eq!(buf.buf_len(), size, "the whole payload must be visible");
    assert_eq!(buf.as_init(), payload.as_slice());
    drop(buf);
    assert_eq!(
      rented_block_cnt(&pool),
      0,
      "returning the block must empty the pool"
    );

    block_on(&driver, &wake, driver.sock_close(server)).expect("close the tier server");
    block_on(&driver, &wake, driver.sock_close(client)).expect("close the tier client");
  }

  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(pool);
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn tcp_connect_with_connectx_and_half_close_backpressure() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let listener_cfg = SockCfg::new().with_rcv_buf(Some(TIGHT_BUF));
  let (listener, addr) = listen(&driver, listener_cfg);
  let client_cfg = SockCfg::new().with_snd_buf(Some(TIGHT_BUF));
  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &client_cfg)
        .expect("open the client"),
    )
    .expect("adopt the client");

  let first = b"connectx-first-payload".to_vec();
  let (res, sent_buf) = block_on(
    &driver,
    &wake,
    driver.tcp_connect_with(&client, addr, first.clone()),
  );
  assert_eq!(
    res.expect("connect with the first payload"),
    first.len(),
    "the first payload must ride the handshake"
  );
  assert_eq!(sent_buf, first);
  let (unbound, _) =
    block_on(&driver, &wake, driver.tcp_accept_unbound(&listener)).expect("accept the client");
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");

  let got = block_on(
    &driver,
    &wake,
    read_exact_len(&driver, &server, first.len()),
  )
  .expect("read the first payload");
  assert_eq!(got, first, "the piggybacked payload must arrive intact");

  let rest = b"-remainder".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&client, rest.clone()));
  assert_eq!(res.expect("send the remainder"), rest.len());
  let got = block_on(&driver, &wake, read_exact_len(&driver, &server, rest.len()))
    .expect("read the remainder");
  assert_eq!(got, rest);

  // A tight send buffer plus a slow reader forces the writer to park; the two
  // halves run side by side on the one driver thread.
  let big: Vec<u8> = (0..BIG_LEN).map(|idx| (idx % 253) as u8).collect();
  let (sent, received) = block_on(
    &driver,
    &wake,
    join(
      send_all(&driver, &client, &big),
      read_exact_len(&driver, &server, big.len()),
    ),
  );
  assert_eq!(sent.expect("send the large payload"), BIG_LEN);
  assert_eq!(
    received.expect("read the large payload"),
    big,
    "the backpressured transfer must be byte exact"
  );

  block_on(
    &driver,
    &wake,
    driver.tcp_shutdown(&client, Shutdown::Write),
  )
  .expect("half-close the write side");
  let (res, _) = block_on(&driver, &wake, driver.tcp_recv(&server, vec![0u8; 16]));
  assert_eq!(
    res.expect("read the end of stream"),
    0,
    "a write half-close must surface as EOF"
  );

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the accepted socket");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client socket");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

/// A peer read half-close that arrives under write backpressure must neither
/// wake the parked writer nor disturb the cached read end-of-stream, so the
/// read side still answers the prefixed bytes and then `0` without parking.
#[test]
fn tcp_peer_half_close_survives_write_backpressure() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  // The accepted socket inherits the tight buffers of its listener, so the
  // server writer parks once the peer stops reading.
  let (listener, addr) = listen(&driver, SockCfg::new().with_snd_buf(Some(TIGHT_BUF)));
  let client = driver
    .sock_adopt(
      driver
        .sock_open(
          Domain::V4,
          SockType::Stream,
          &SockCfg::new().with_rcv_buf(Some(TIGHT_BUF)),
        )
        .expect("open the client"),
    )
    .expect("adopt the client");
  block_on(&driver, &wake, driver.tcp_connect(&client, addr)).expect("connect the client");
  let (unbound, _) =
    block_on(&driver, &wake, driver.tcp_accept_unbound(&listener)).expect("accept the client");
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");

  {
    // The server writer parks once the peer receive buffer is full; its write
    // filter stays armed for the whole park.
    let big: Vec<u8> = (0..BIG_LEN).map(|idx| (idx % 253) as u8).collect();
    let waker = net::waker(&wake);
    let mut cx = Context::from_waker(&waker);
    let mut send_fut = pin!(send_all(&driver, &server, &big));
    assert!(
      send_fut.as_mut().poll(&mut cx).is_pending(),
      "a full peer buffer must park the writer"
    );

    // The peer sends a prefixed payload and half-closes its write side.
    let tail = b"half-close-tail".to_vec();
    block_on(&driver, &wake, driver.tcp_send(&client, tail.clone()))
      .0
      .expect("send the tail");
    block_on(
      &driver,
      &wake,
      driver.tcp_shutdown(&client, Shutdown::Write),
    )
    .expect("half-close the client");
    driver
      .submit_wait(Some(Duration::from_millis(20)))
      .expect("drive the loop over the EVFILT_READ edge");

    // A peer read half-close says nothing about the local write side, so the
    // parked writer stays parked even though the edge was delivered.
    assert!(
      send_fut.as_mut().poll(&mut cx).is_pending(),
      "a peer half-close must not wake a parked writer"
    );

    // The read side still answers the prefixed bytes and then the end of
    // stream, even though the writer was parked over the same edge.
    let (res, buf) = block_on(
      &driver,
      &wake,
      driver.tcp_recv(&server, vec![0u8; tail.len() + 16]),
    );
    let n = res.expect("read the prefixed tail");
    assert_eq!(
      &buf[..n],
      tail.as_slice(),
      "the prefixed payload must arrive intact"
    );
    // The end-of-stream edge may trail the payload by a turn, so the read is
    // retried over a bounded number of loop turns. Once the edge was cached,
    // the read answers `0` at once; a lost edge parks forever and fails here.
    let deadline = Instant::now() + TEST_TIMEOUT;
    loop {
      match poll_once(&wake, driver.tcp_recv(&server, vec![0u8; 16])) {
        Poll::Ready((Ok(0), _)) => break,
        Poll::Ready(_) => panic!("the read side answered a non-EOF result"),
        Poll::Pending => {
          assert!(
            Instant::now() < deadline,
            "the read side parked on an edge the kernel will not repeat"
          );
          driver
            .submit_wait(Some(Duration::from_millis(5)))
            .expect("drive the loop");
        }
      }
    }
  }

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the accepted socket");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client socket");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn tcp_future_cancel_zero_leak() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let (listener, addr) = listen(&driver, SockCfg::new());
  assert_eq!(driver.ready_live_cnt(), 1, "the listener owns one slot");

  // A pending accept must vanish without touching loop state.
  assert!(
    poll_once(&wake, driver.tcp_accept_unbound(&listener)).is_pending(),
    "an empty backlog must park the accept"
  );
  assert_eq!(
    driver.ready_live_cnt(),
    1,
    "the cancelled accept must not leak"
  );

  // The listener stays usable after the cancellation.
  let stream = TcpStream::connect(addr).expect("connect the loopback listener");
  let (unbound, _) =
    block_on(&driver, &wake, driver.tcp_accept_unbound(&listener)).expect("accept the client");
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");
  let client = driver
    .sock_from_std_tcp(stream)
    .expect("adopt the standard stream");
  assert_eq!(driver.ready_live_cnt(), 3, "each handle owns one slot");

  // A pending receive leaves the socket usable and the buffer reusable.
  assert!(
    poll_once(&wake, driver.tcp_recv(&server, vec![0u8; 16])).is_pending(),
    "an empty stream must park the receive"
  );
  let ping = b"ping".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&client, ping.clone()));
  assert_eq!(res.expect("send the ping"), ping.len());
  let (res, recv_buf) = block_on(&driver, &wake, driver.tcp_recv(&server, vec![0u8; 16]));
  let n = res.expect("receive the ping");
  assert_eq!(&recv_buf[..n], ping.as_slice());

  // A pending managed receive must rent no block before readiness.
  let pool = driver
    .buf_pool_new(8, 65_536)
    .expect("create the managed pool");
  assert_eq!(rented_block_cnt(&pool), 0);
  assert!(
    poll_once(&wake, driver.tcp_recv_managed(&server, &pool)).is_pending(),
    "an empty stream must park the managed receive"
  );
  assert_eq!(
    rented_block_cnt(&pool),
    0,
    "a parked managed receive must rent no block"
  );
  let managed = b"managed-after-cancel".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&client, managed.clone()));
  assert_eq!(res.expect("send the managed payload"), managed.len());
  let buf = block_on(&driver, &wake, driver.tcp_recv_managed(&server, &pool))
    .expect("receive the managed payload");
  assert_eq!(buf.as_init(), managed.as_slice());
  drop(buf);
  assert_eq!(rented_block_cnt(&pool), 0);

  // Fill the client send buffer, then cancel the send that would have parked.
  assert!(
    fill_send_buf(&driver, &wake, &client),
    "the send buffer must eventually fill"
  );

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the accepted socket");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client socket");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(
    driver.ready_live_cnt(),
    0,
    "every readiness slot must be released"
  );
  drop(pool);
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[path = "tcp/ext.rs"]
mod ext;

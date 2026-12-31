use std::{
  fs,
  future::Future,
  io::Read,
  net::{SocketAddr, TcpListener},
  pin::pin,
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_mac::{MacDriver, MacSock};
use hio_trait::{
  Domain, DriverCfg, FsDriver, IoDriver, NetDriver, OpenOpt, SendFileDriver, SockCfg, SockType,
  TcpDriver,
};

use super::{TEST_TIMEOUT, TempDir, block_on, open_fd_cnt, payload, process_guard, vp};

/// Byte count of the file transferred by the test.
const FILE_LEN: usize = 256 * 1024;

/// Offset the transfer starts from.
const FILE_OFF: u64 = 4096;

/// Bytes moved by one transfer.
const SEND_LEN: u64 = 64 * 1024;

/// Bound the receiver puts on its read.
const RECV_TIMEOUT: Duration = Duration::from_secs(10);

/// Opens, adopts and connects one IPv4 stream socket with `cfg`.
fn connect_hio(driver: &MacDriver, addr: SocketAddr, cfg: &SockCfg) -> MacSock {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, cfg)
    .expect("open the client socket");
  let sock = driver.sock_adopt(unbound).expect("adopt the client socket");
  block_on(driver, driver.tcp_connect(&sock, addr)).expect("connect the receiver");
  sock
}

/// Drives `fut` on this loop while reporting whether any poll had to park.
fn drive_observing<F: Future>(driver: &MacDriver, fut: F) -> (F::Output, bool) {
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let deadline = Instant::now() + TEST_TIMEOUT;
  let mut parked = false;
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return (out, parked);
    }
    parked = true;
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(
      !remain.is_zero(),
      "a send-file operation exceeded the test deadline"
    );
    driver
      .submit_wait(Some(remain))
      .expect("drive the macOS loop");
  }
}

#[test]
fn send_file_range() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("send_file");
  let path = dir.path().join("payload.bin");
  let body = payload(FILE_LEN);
  fs::write(&path, &body).expect("write the payload");

  let listener = TcpListener::bind("127.0.0.1:0").expect("bind the listener");
  let addr = listener.local_addr().expect("read the listener address");
  let recv_len = SEND_LEN as usize;
  let receiver = thread::spawn(move || {
    let (mut stream, _) = listener.accept().expect("accept the sender");
    stream
      .set_read_timeout(Some(RECV_TIMEOUT))
      .expect("bound the receiver read");
    let mut got = vec![0u8; recv_len];
    stream
      .read_exact(&mut got)
      .expect("read the transferred range");
    got
  });

  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let sock = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the client socket"),
    )
    .expect("adopt the client socket");
  block_on(&driver, driver.tcp_connect(&sock, addr)).expect("connect the receiver");
  let file = block_on(
    &driver,
    driver.file_open(vp(&path), OpenOpt::new().with_read(true)),
  )
  .expect("open the payload file");
  let sent = block_on(
    &driver,
    driver.send_file_raw(&file, &sock, FILE_OFF, SEND_LEN),
  )
  .expect("send the file range");
  assert_eq!(sent, SEND_LEN, "the whole range must reach the socket");
  let got = receiver.join().expect("receiver thread panicked");
  assert_eq!(
    got.as_slice(),
    &body[FILE_OFF as usize..][..recv_len],
    "the received bytes must be the requested range"
  );

  block_on(&driver, driver.file_close(file)).expect("close the file");
  // A handle dropped without an explicit close releases its descriptor at once.
  let dropped = block_on(
    &driver,
    driver.file_open(vp(&path), OpenOpt::new().with_read(true)),
  )
  .expect("open a second payload handle");
  drop(dropped);
  block_on(&driver, driver.sock_close(sock)).expect("close the socket");
  drop(driver);
  // The wake handle keeps the queue descriptor open as well, so it goes before
  // the count is taken.
  drop(_wake);
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the send-file path leaked a descriptor"
  );
}

#[test]
fn empty_and_past_end_range_move_nothing() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("send_file_empty");
  let path = dir.path().join("payload.bin");
  let body = payload(1024);
  fs::write(&path, &body).expect("write the payload");

  // The listener completes the loopback handshake from its backlog; no byte
  // ever reaches it, so it needs no receiver thread.
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind the listener");
  let addr = listener.local_addr().expect("read the listener address");
  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let sock = connect_hio(&driver, addr, &SockCfg::new());
    let file = block_on(
      &driver,
      driver.file_open(vp(&path), OpenOpt::new().with_read(true)),
    )
    .expect("open the payload file");

    assert_eq!(
      block_on(&driver, driver.send_file_raw(&file, &sock, 0, 0))
        .expect("an empty range must succeed"),
      0,
      "a zero length must move nothing"
    );
    for off in [body.len() as u64, body.len() as u64 + 4096] {
      assert_eq!(
        block_on(&driver, driver.send_file_raw(&file, &sock, off, 512))
          .expect("an end-of-file range must succeed"),
        0,
        "a range at or past the end must move nothing"
      );
    }

    block_on(&driver, driver.file_close(file)).expect("close the file");
    block_on(&driver, driver.sock_close(sock)).expect("close the socket");
  }
  drop(listener);
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the boundary path leaked a descriptor"
  );
}

#[test]
fn backpressure_parks_then_completes() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("send_file_backpressure");
  // Far above the loopback socket buffers, so the transfer must park.
  const TOTAL: usize = 4 * 1024 * 1024;
  let path = dir.path().join("payload.bin");
  let body = payload(TOTAL);
  fs::write(&path, &body).expect("write the payload");

  let listener = TcpListener::bind("127.0.0.1:0").expect("bind the listener");
  let addr = listener.local_addr().expect("read the listener address");
  let recv_len = TOTAL;
  let receiver = thread::spawn(move || {
    let (mut stream, _) = listener.accept().expect("accept the sender");
    stream
      .set_read_timeout(Some(RECV_TIMEOUT))
      .expect("bound the receiver read");
    // Pause so the small send buffer fills before a byte is drained.
    thread::sleep(Duration::from_millis(50));
    let mut got = vec![0u8; recv_len];
    stream
      .read_exact(&mut got)
      .expect("drain the transferred range");
    got
  });

  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let cfg = SockCfg::new().with_snd_buf(Some(16_384)).with_nodelay(true);
    let sock = connect_hio(&driver, addr, &cfg);
    let file = block_on(
      &driver,
      driver.file_open(vp(&path), OpenOpt::new().with_read(true)),
    )
    .expect("open the payload file");

    let (sent, parked) =
      drive_observing(&driver, driver.send_file_raw(&file, &sock, 0, TOTAL as u64));
    assert_eq!(
      sent.expect("send the file range"),
      TOTAL as u64,
      "the transfer stopped early"
    );
    assert!(parked, "a full send buffer must park the transfer once");

    let got = receiver.join().expect("receiver thread panicked");
    assert_eq!(got, body, "the receiver got different bytes");

    block_on(&driver, driver.sock_close(sock)).expect("close the socket");
    block_on(&driver, driver.file_close(file)).expect("close the file");
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the backpressure path leaked a descriptor"
  );
}

#[test]
fn cancel_releases_socket_and_file() {
  let _guard = process_guard();
  let base_cnt = open_fd_cnt();
  let dir = TempDir::new("send_file_cancel");
  // Far above the loopback socket buffers, so the stalled peer parks it.
  const TOTAL: usize = 4 * 1024 * 1024;
  let path = dir.path().join("payload.bin");
  fs::write(&path, payload(TOTAL)).expect("write the payload");

  let listener = TcpListener::bind("127.0.0.1:0").expect("bind the listener");
  let addr = listener.local_addr().expect("read the listener address");
  let receiver = thread::spawn(move || {
    let (stream, _) = listener.accept().expect("accept the sender");
    // Hold the connection without draining it, so the transfer cannot finish.
    thread::sleep(Duration::from_millis(200));
    drop(stream);
  });

  {
    let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
    let cfg = SockCfg::new().with_snd_buf(Some(16_384));
    let sock = connect_hio(&driver, addr, &cfg);
    let file = block_on(
      &driver,
      driver.file_open(vp(&path), OpenOpt::new().with_read(true)),
    )
    .expect("open the payload file");

    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    {
      let mut send_fut = pin!(driver.send_file_raw(&file, &sock, 0, TOTAL as u64));
      assert!(
        send_fut.as_mut().poll(&mut cx).is_pending(),
        "a stalled peer must park the transfer"
      );
    }

    block_on(&driver, driver.sock_close(sock)).expect("close the socket");
    block_on(&driver, driver.file_close(file)).expect("close the file");
    assert_eq!(
      driver.ready_live_cnt(),
      0,
      "a cancelled transfer kept a readiness slot"
    );
    drop(driver);
    // The wake handle keeps the queue descriptor open as well, so it goes
    // before the count is taken.
    drop(_wake);
    receiver.join().expect("receiver thread panicked");
  }
  drop(dir);
  assert_eq!(
    open_fd_cnt(),
    base_cnt,
    "the cancelled transfer leaked a descriptor"
  );
}

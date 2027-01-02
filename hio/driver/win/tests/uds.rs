#![cfg(all(target_os = "windows", feature = "uds"))]

//! Integration tests of the Windows local stream layer.
//!
//! Each test runs one driver on one thread and drives it with a real waker: the
//! future parks inside `submit_wait`, and the completion harvested from the
//! completion port wakes the very task that is waiting.
//!
//! The suite pins the observable contracts: a local stream carries data in both
//! directions and surfaces a half-close as EOF, several clients are accepted in
//! sequence, a stale socket file is reclaimed while a live listener, a regular
//! file and a directory keep their path, path validation rejects every
//! unencodable name, a cancelled accept leaves neither a slot nor an orphan
//! behind, and a handle owned by another loop is rejected.

use std::{
  env, fs,
  future::Future,
  path::{Path, PathBuf},
  pin::pin,
  process,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
  },
  task::{Context, Poll, Wake as TaskWake, Waker},
  time::{Duration, Instant},
};

use hio_queue::{SpinMutex as Mutex, SpinMutexGuard as MutexGuard};
use hio_trait::{
  Domain, DriverCfg, ErrorKind, IoDriver, NetDriver, PathView, RemoteWake, Shutdown, SockType,
  UdsDriver,
};
use hio_win::{WinDriver, WinWake};

/// Wall-clock bound of one asynchronous step.
const TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Listener backlog used by every test.
const BACKLOG: i32 = 128;

/// Borrows a standard path as the byte view the driver contract takes.
fn vp(path: &Path) -> PathView<'_> {
  PathView::try_from(path).expect("test path is valid UTF-8")
}

/// Longest path Windows encodes into `sun_path`, terminator excluded.
const MAX_PATH_LEN: usize = 107;

/// Bytes reserved for the socket names created inside one temporary directory.
const NAME_RESERVE: usize = 16;

/// Payload bytes moved over each connection of the echo tests.
const PAYLOAD_LEN: usize = 16;

/// Connections the multi-client test accepts.
const CLIENT_CNT: usize = 3;

/// Rounds of a stream call cancelled after its first pending poll.
const CANCEL_ROUND: usize = 16;

/// Payload of one send that cannot fit the kernel send buffer.
const PENDING_SEND_LEN: usize = 1 << 20;

/// Serializes the tests that rely on a quiet completion port.
///
/// A slot table counts only the operations of its own driver, so the lock is
/// not needed for correctness; it keeps a busy sibling from stretching the
/// bounded waits of the cancellation tests.
static PROCESS_LOCK: Mutex<()> = Mutex::new(());

/// Counter that keeps temporary directory names unique.
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Takes the process-wide test lock, ignoring poisoning by a failed sibling.
fn process_guard() -> MutexGuard<'static, ()> {
  PROCESS_LOCK.lock()
}

/// Temporary directory removed when the test ends.
struct TempDir {
  /// Directory holding every socket path of one test.
  dir: PathBuf,
}

impl TempDir {
  /// Creates one empty directory under the system temporary root.
  fn new(tag: &str) -> Self {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("hio_uds_{}_{tag}_{seq}", process::id()));
    fs::create_dir_all(&dir).expect("create the temporary directory");
    let room = dir.to_str().expect("the temporary path is utf-8").len();
    assert!(
      room + 1 + NAME_RESERVE <= MAX_PATH_LEN,
      "the temporary root leaves too little room for a socket name: {dir:?}"
    );
    Self { dir }
  }

  /// Path of one socket inside this directory.
  fn join(&self, name: &str) -> PathBuf {
    self.dir.join(name)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

/// Socket handle of the Windows driver.
type Sock = <WinDriver as NetDriver>::Sock;

/// Creates one loop and its wake handle.
fn new_driver() -> (Rc<WinDriver>, WinWake) {
  let (driver, wake) = WinDriver::new(&DriverCfg::new()).expect("create the windows driver");
  (driver, wake)
}

/// Wakes the loop that owns the task instead of spinning.
struct LoopWake {
  /// Handle that interrupts the driver's completion port.
  wake: WinWake,
}

impl LoopWake {
  /// Raises the loop wake handle.
  #[inline]
  fn raise(&self) {
    self.wake.wake().expect("wake the windows loop");
  }
}

impl TaskWake for LoopWake {
  #[inline]
  fn wake(self: Arc<Self>) {
    self.raise();
  }

  #[inline]
  fn wake_by_ref(self: &Arc<Self>) {
    self.raise();
  }
}

/// Polls `future` once with a waker that interrupts `wake`'s loop.
fn poll_once<F: Future>(wake: &WinWake, future: F) -> Poll<F::Output> {
  let waker = Waker::from(Arc::new(LoopWake { wake: wake.clone() }));
  let mut cx = Context::from_waker(&waker);
  let mut future = pin!(future);
  future.as_mut().poll(&mut cx)
}

/// Runs `future` to completion on the calling thread.
///
/// Every `Pending` turn parks inside [`IoDriver::submit_wait`], whose timeout is
/// the remaining test budget; a completion harvested from the port raises the
/// [`LoopWake`] waker, which ends the sleep and lets the future make progress.
fn block_on<F: Future>(driver: &WinDriver, wake: &WinWake, future: F) -> F::Output {
  let waker = Waker::from(Arc::new(LoopWake { wake: wake.clone() }));
  let mut cx = Context::from_waker(&waker);
  let mut future = pin!(future);
  let deadline = Instant::now() + TEST_TIMEOUT;
  loop {
    if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
      return out;
    }
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(!remain.is_zero(), "a UDS future exceeded the test deadline");
    driver
      .submit_wait(Some(remain))
      .expect("drive the windows loop");
  }
}

/// Drives the loop until every cancelled operation reported back.
fn drain_orphan(driver: &WinDriver) {
  let deadline = Instant::now() + TEST_TIMEOUT;
  while driver.orphan_cnt() > 0 {
    let remain = deadline.saturating_duration_since(Instant::now());
    assert!(
      !remain.is_zero(),
      "a cancelled operation never reported back"
    );
    driver
      .submit_wait(Some(remain))
      .expect("drive the windows loop");
  }
  assert_eq!(driver.live_slot_cnt(), 0, "every slot must be released");
}

/// Binds, listens, connects and accepts one local pair.
fn loopback_pair(driver: &WinDriver, wake: &WinWake, path: &Path) -> (Sock, Sock, Sock) {
  let listener = driver.uds_bind(vp(path)).expect("bind the listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");
  let client = block_on(driver, wake, driver.uds_connect(vp(path))).expect("connect the client");
  let unbound =
    block_on(driver, wake, driver.uds_accept_unbound(&listener)).expect("accept the client");
  assert_eq!(unbound.domain(), Domain::V4, "a local stream reports V4");
  assert_eq!(
    unbound.sock_type(),
    SockType::Stream,
    "a local stream reports Stream"
  );
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");
  (listener, client, server)
}

/// Sends `data` and checks that every byte was accepted.
fn send_all(driver: &WinDriver, wake: &WinWake, sock: &Sock, data: &[u8]) {
  let (res, _buf) = block_on(driver, wake, driver.uds_send(sock, data.to_vec()));
  assert_eq!(res.expect("send the payload"), data.len());
}

/// Receives exactly `len` bytes and returns them.
fn recv_len(driver: &WinDriver, wake: &WinWake, sock: &Sock, len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(len);
  while out.len() < len {
    let (res, buf) = block_on(
      driver,
      wake,
      driver.uds_recv(sock, vec![0u8; len - out.len()]),
    );
    let n = res.expect("receive the payload");
    assert!(n > 0, "the stream ended before the payload arrived");
    out.extend_from_slice(&buf[..n]);
  }
  out
}

#[test]
fn uds_loopback_roundtrip_and_eof() {
  let _guard = process_guard();
  let dir = TempDir::new("loop");
  let path = dir.join("s");
  let (driver, wake) = new_driver();
  let (listener, client, server) = loopback_pair(&driver, &wake, &path);
  assert_eq!(driver.live_slot_cnt(), 0, "an idle connection owns no slot");

  let request = vec![0x5au8; PAYLOAD_LEN];
  send_all(&driver, &wake, &client, &request);
  assert_eq!(
    recv_len(&driver, &wake, &server, PAYLOAD_LEN),
    request,
    "the forward direction must be byte exact"
  );

  let answer = vec![0xa5u8; PAYLOAD_LEN];
  send_all(&driver, &wake, &server, &answer);
  assert_eq!(
    recv_len(&driver, &wake, &client, PAYLOAD_LEN),
    answer,
    "the reverse direction must be byte exact"
  );

  // Empty buffers complete without reaching the kernel.
  let (res, empty_buf) = block_on(&driver, &wake, driver.uds_send(&client, Vec::new()));
  assert_eq!(res.expect("send an empty buffer"), 0);
  assert!(
    empty_buf.is_empty(),
    "the empty buffer must come back empty"
  );
  let (res, empty_buf) = block_on(&driver, &wake, driver.uds_recv(&server, Vec::new()));
  assert_eq!(res.expect("receive into an empty buffer"), 0);
  assert!(
    empty_buf.is_empty(),
    "the empty buffer must come back empty"
  );

  // A write shutdown surfaces as a clean zero-byte read on the peer.
  block_on(
    &driver,
    &wake,
    driver.uds_shutdown(&client, Shutdown::Write),
  )
  .expect("shutdown the write half");
  let (res, _buf) = block_on(&driver, &wake, driver.uds_recv(&server, vec![0u8; 16]));
  assert_eq!(
    res.expect("receive the end of stream"),
    0,
    "a write half-close must surface as EOF"
  );

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(driver.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(driver.orphan_cnt(), 0, "no orphan may leak");
  drop(driver);
  drop(wake);
}

#[test]
fn uds_multi_client_accept() {
  let _guard = process_guard();
  let dir = TempDir::new("multi");
  let path = dir.join("s");
  let (driver, wake) = new_driver();
  let listener = driver.uds_bind(vp(&path)).expect("bind the listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");

  // Every client connects before its accept runs, so the backlog, not the
  // accept loop, is what queues the handshakes.
  let mut client_li = Vec::with_capacity(CLIENT_CNT);
  let mut server_li = Vec::with_capacity(CLIENT_CNT);
  for _ in 0..CLIENT_CNT {
    client_li
      .push(block_on(&driver, &wake, driver.uds_connect(vp(&path))).expect("connect a client"));
    let unbound =
      block_on(&driver, &wake, driver.uds_accept_unbound(&listener)).expect("accept a client");
    server_li.push(
      driver
        .sock_adopt(unbound)
        .expect("adopt the accepted socket"),
    );
  }

  for (idx, (client, server)) in client_li.iter().zip(&server_li).enumerate() {
    let payload = vec![idx as u8; PAYLOAD_LEN];
    send_all(&driver, &wake, client, &payload);
    assert_eq!(
      recv_len(&driver, &wake, server, PAYLOAD_LEN),
      payload,
      "connection {idx} must be byte exact"
    );
  }

  for server in server_li {
    block_on(&driver, &wake, driver.sock_close(server)).expect("close an accepted socket");
  }
  for client in client_li {
    block_on(&driver, &wake, driver.sock_close(client)).expect("close a client");
  }
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(driver.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(driver.orphan_cnt(), 0, "no orphan may leak");
  drop(driver);
  drop(wake);
}

#[test]
fn uds_stale_reclaim_and_path_owner() {
  let _guard = process_guard();
  let dir = TempDir::new("owner");
  let (driver, wake) = new_driver();

  // A closed handle leaves its socket file behind, and the next bind of the
  // same path reclaims it.
  let stale = dir.join("stale");
  let stale_sock = driver.uds_bind(vp(&stale)).expect("first bind");
  assert!(stale.exists(), "a bind must create its socket file");
  block_on(&driver, &wake, driver.sock_close(stale_sock)).expect("close the first bind");
  assert!(
    stale.exists(),
    "a closed handle must leave its socket file behind"
  );
  let listener = driver
    .uds_bind(vp(&stale))
    .expect("a stale socket file must be reclaimed");
  driver.uds_listen(&listener, BACKLOG).expect("listen");
  let (client, server) = {
    let client =
      block_on(&driver, &wake, driver.uds_connect(vp(&stale))).expect("connect the path");
    let unbound =
      block_on(&driver, &wake, driver.uds_accept_unbound(&listener)).expect("accept the client");
    (
      client,
      driver
        .sock_adopt(unbound)
        .expect("adopt the accepted socket"),
    )
  };
  let probe = vec![0x11u8; PAYLOAD_LEN];
  send_all(&driver, &wake, &client, &probe);
  assert_eq!(
    recv_len(&driver, &wake, &server, PAYLOAD_LEN),
    probe,
    "the reclaimed path must serve a fresh connection"
  );

  // A live listener keeps its path and its error.
  let live = dir.join("live");
  let live_listener = driver.uds_bind(vp(&live)).expect("bind the live listener");
  driver.uds_listen(&live_listener, BACKLOG).expect("listen");
  let err = driver
    .uds_bind(vp(&live))
    .err()
    .expect("a live listener must reject a second bind");
  assert_eq!(err.kind(), ErrorKind::AddrInUse);
  assert!(
    live.exists(),
    "a rejected bind must keep the live socket file"
  );

  // A regular file is never mistaken for a stale socket and is left untouched.
  let file_path = dir.join("plain");
  fs::write(&file_path, b"keep").expect("write the regular file");
  let err = driver
    .uds_bind(vp(&file_path))
    .err()
    .expect("a regular file must reject a bind");
  assert!(
    matches!(err.kind(), ErrorKind::AddrInUse | ErrorKind::AlreadyExists),
    "a regular file must report a taken name, got {:?}",
    err.kind()
  );
  assert_eq!(
    fs::read(&file_path).expect("read the regular file"),
    b"keep",
    "a rejected bind must not touch the regular file"
  );

  // A directory is kept as well.
  let dir_path = dir.join("sub");
  fs::create_dir(&dir_path).expect("create the directory");
  let err = driver
    .uds_bind(vp(&dir_path))
    .err()
    .expect("a directory must reject a bind");
  // Windows `AF_UNIX` rejects a bind onto a directory-backed path with
  // `WSAEINVAL` instead of the address-in-use error a regular file yields.
  assert!(
    matches!(
      err.kind(),
      ErrorKind::AddrInUse | ErrorKind::AlreadyExists | ErrorKind::InvalidInput
    ),
    "a directory must report a taken name, got {:?}",
    err.kind()
  );
  assert!(dir_path.is_dir(), "a rejected bind must keep the directory");

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the reclaimed server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the reclaimed client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the reclaimed listener");
  block_on(&driver, &wake, driver.sock_close(live_listener)).expect("close the live listener");
  assert_eq!(driver.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(driver.orphan_cnt(), 0, "no orphan may leak");
  drop(driver);
  drop(wake);
}

#[test]
fn uds_path_validation() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();

  let too_long = "s".repeat(MAX_PATH_LEN + 1);
  let path_li = [
    Path::new(""),
    Path::new("\0abstract"),
    Path::new("bad\0path"),
    Path::new(&too_long),
  ];
  for path in path_li {
    let err = driver
      .uds_bind(vp(path))
      .err()
      .expect("an unencodable path was bound");
    assert_eq!(err.kind(), ErrorKind::InvalidInput, "path {path:?}");
    let err = block_on(&driver, &wake, driver.uds_connect(vp(path)))
      .err()
      .expect("an unencodable path was connected");
    assert_eq!(err.kind(), ErrorKind::InvalidInput, "path {path:?}");
  }
  assert_eq!(driver.live_slot_cnt(), 0, "a rejected path owns no slot");

  drop(driver);
  drop(wake);
}

#[test]
fn uds_pending_accept_cancel_no_leak() {
  let _guard = process_guard();
  let dir = TempDir::new("cancel");
  let path = dir.join("s");
  let (driver, wake) = new_driver();
  let listener = driver.uds_bind(vp(&path)).expect("bind the listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");
  assert_eq!(driver.live_slot_cnt(), 0, "an idle listener owns no slot");

  // A pending accept is cancelled, and neither its slot nor its payload
  // survives the drain.
  assert!(
    poll_once(&wake, driver.uds_accept_unbound(&listener)).is_pending(),
    "an empty backlog must park the accept"
  );
  drain_orphan(&driver);
  assert_eq!(driver.orphan_cnt(), 0, "no orphan may leak");

  // The listener stays usable after the cancellation.
  let client = block_on(&driver, &wake, driver.uds_connect(vp(&path))).expect("connect the client");
  let unbound =
    block_on(&driver, &wake, driver.uds_accept_unbound(&listener)).expect("accept the client");
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");

  // A pending receive is cancelled and the stream stays usable.
  assert!(
    poll_once(&wake, driver.uds_recv(&server, vec![0u8; 16])).is_pending(),
    "an empty stream must park the receive"
  );
  drain_orphan(&driver);
  let ping = b"ping".to_vec();
  send_all(&driver, &wake, &client, &ping);
  assert_eq!(
    recv_len(&driver, &wake, &server, ping.len()),
    ping,
    "the stream must stay byte exact after the cancellation"
  );

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(driver.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(driver.orphan_cnt(), 0, "no orphan may leak");
  drop(driver);
  drop(wake);
}

#[test]
fn uds_foreign_and_closed_handle() {
  let _guard = process_guard();
  let dir = TempDir::new("foreign");
  let (driver, wake) = new_driver();

  // A handle adopted by another loop is rejected before any descriptor use.
  let (other, other_wake) = new_driver();
  let foreign_path = dir.join("foreign");
  let foreign = other
    .uds_bind(vp(&foreign_path))
    .expect("bind on the foreign loop");
  let err = driver
    .uds_listen(&foreign, BACKLOG)
    .expect_err("a foreign listener was accepted");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = block_on(&driver, &wake, driver.uds_accept_unbound(&foreign))
    .err()
    .expect("a foreign listener was accepted");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let (res, _buf) = block_on(&driver, &wake, driver.uds_recv(&foreign, vec![0u8; 4]));
  assert_eq!(
    res.expect_err("a foreign handle was received on").kind(),
    ErrorKind::InvalidInput
  );
  let (res, _buf) = block_on(&driver, &wake, driver.uds_send(&foreign, b"x".to_vec()));
  assert_eq!(
    res.expect_err("a foreign handle was sent on").kind(),
    ErrorKind::InvalidInput
  );
  let err = block_on(
    &driver,
    &wake,
    driver.uds_shutdown(&foreign, Shutdown::Both),
  )
  .expect_err("a foreign handle was shut down");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  block_on(&other, &other_wake, other.sock_close(foreign)).expect("close the foreign socket");
  drop(other);
  drop(other_wake);

  // A closed listener releases its descriptor: the path it named can be
  // reclaimed, and the close leaves neither a slot nor an orphan behind.
  let closed_path = dir.join("closed");
  let closed_listener = driver
    .uds_bind(vp(&closed_path))
    .expect("bind the closed listener");
  block_on(&driver, &wake, driver.sock_close(closed_listener)).expect("close the listener");
  assert_eq!(driver.live_slot_cnt(), 0, "a close must release its slot");
  assert_eq!(driver.orphan_cnt(), 0, "a close must leave no orphan");
  let reclaimed = driver
    .uds_bind(vp(&closed_path))
    .expect("a closed listener must release its path");
  block_on(&driver, &wake, driver.sock_close(reclaimed)).expect("close the reclaimed listener");

  drop(driver);
  drop(wake);
}

/// A dropped local handshake keeps its destination address alive until the
/// cancelled `ConnectEx` completes and then releases both slot and pool cell.
#[test]
fn uds_connect_cancel_no_leak() {
  let _guard = process_guard();
  let dir = TempDir::new("connect_cancel");
  let (driver, wake) = new_driver();
  let path = dir.join("sock");
  let listener = driver.uds_bind(vp(&path)).expect("bind the listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");

  for _ in 0..64 {
    // The future is dropped inside the block: only then does the abandoned
    // slot reach the cancellation completion the drain below waits for, and an
    // inline success simply drops its socket.
    {
      let future = driver.uds_connect(vp(&path));
      let mut future = pin!(future);
      // A listener without a concurrent accept parks the handshake often
      // enough that the drop path runs.
      let _ = poll_once(&wake, future.as_mut());
    }
    drain_orphan(&driver);
  }

  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a cancelled connect must free its slot"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a cancelled connect must drain its orphan"
  );
  drop(driver);
  drop(wake);
}

#[test]
fn cancelled_stream_calls_keep_kernel_descriptors_alive() {
  let _guard = process_guard();
  let dir = TempDir::new("cancel_stream");
  let path = dir.join("s");
  let (driver, wake) = new_driver();
  let (listener, client, server) = loopback_pair(&driver, &wake, &path);

  // Each pending receive is dropped right after its first poll, so the kernel
  // descriptor and the byte-count cell must stay at their addresses until the
  // cancellation completion is harvested.
  for _ in 0..CANCEL_ROUND {
    assert!(
      poll_once(&wake, driver.uds_recv(&server, vec![0u8; 16])).is_pending(),
      "an empty stream must park the receive"
    );
  }
  drain_orphan(&driver);

  // Fill the send path first: only a send that cannot move a byte is
  // guaranteed to park, and its pooled descriptor cell then has to outlive the
  // cancelled future. The peer never reads, so the buffer stays full.
  let chunk = vec![0x5au8; PENDING_SEND_LEN];
  for _ in 0..CANCEL_ROUND {
    match poll_once(&wake, driver.uds_send(&client, chunk.clone())) {
      Poll::Ready((Ok(n), _back)) => assert!(n > 0, "a partial send must move bytes"),
      Poll::Ready((Err(err), _back)) => panic!("send failed while filling: {err}"),
      Poll::Pending => break,
    }
  }
  for _ in 0..CANCEL_ROUND {
    assert!(
      poll_once(
        &wake,
        driver.uds_send(&client, vec![0x5au8; PENDING_SEND_LEN])
      )
      .is_pending(),
      "a full send buffer must park the send"
    );
  }
  drain_orphan(&driver);

  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a cancelled stream call leaks no slot"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a cancelled stream call leaks no orphan"
  );
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}

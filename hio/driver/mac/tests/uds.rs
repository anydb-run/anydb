#![cfg(all(target_os = "macos", feature = "uds"))]

//! Integration tests of the macOS Unix-domain socket layer.
//!
//! Each test runs one driver on one thread and drives it with a real waker:
//! the future parks inside `submit_wait`, and the readiness event collected by
//! `kevent64` wakes the very task that is waiting.
//!
//! The suite pins the observable contracts: a loopback stream carries data in
//! both directions and surfaces a half-close as EOF, a write after the peer
//! closed fails with `BrokenPipe` without raising `SIGPIPE`, path validation
//! rejects every unencodable name, a stale socket file is reclaimed while a
//! live listener and a regular file are preserved, and cancelled futures leave
//! neither a readiness slot nor a descriptor behind.

use std::{
  env, fs, io,
  mem::{offset_of, size_of},
  os::unix::{ffi::OsStrExt, fs::symlink},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  sync::atomic::{AtomicU64, Ordering},
  task::Poll,
};

use hio_mac::{MacDriver, MacWake};
use hio_trait::{Domain, DriverCfg, NetDriver, Shutdown, SockType, UdsDriver};
use libc::sockaddr_un;

#[path = "support/net.rs"]
mod net;
mod support;

use net::{block_on, poll_once};
use support::{open_fd_cnt, process_guard};

/// Listener backlog used by every test.
const BACKLOG: i32 = 128;

/// Bytes available to `sun_path` on Darwin, trailing NUL included.
const SUN_PATH_LEN: usize = size_of::<sockaddr_un>() - offset_of!(sockaddr_un, sun_path);

/// Longest path the kernel accepts, in bytes.
const MAX_PATH_LEN: usize = SUN_PATH_LEN - 1;

/// Shortest socket name the maximum-path test accepts.
const MIN_SOCK_NAME_LEN: usize = 8;

/// Bytes reserved for the two separators and the generated directory name.
const DIR_RESERVE: usize = 2 + 24;

/// Largest payload one fill poll offers the socket.
const FILL_CHUNK_LEN: usize = 1 << 20;

/// Fill polls allowed before the send buffer must park.
const FILL_POLL_CNT: usize = 64;

/// Receive buffer used while draining the peer.
const DRAIN_BUF_LEN: usize = 1 << 16;

/// Counter that keeps temporary directory names unique.
#[expect(
  clippy::disallowed_types,
  reason = "test threads need unique temporary paths"
)]
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Temporary directory removed when the test ends.
struct TempDir {
  /// Directory holding every socket path of one test.
  dir: PathBuf,
}

impl TempDir {
  /// Creates one empty directory under the system temporary root.
  fn new(tag: &str) -> Self {
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    Self::at(
      &env::temp_dir(),
      &format!("hio_mac_uds_{}_{tag}_{seq}", process::id()),
    )
  }

  /// Creates one empty directory named `name` under `root`.
  fn at(root: &Path, name: &str) -> Self {
    let dir = root.join(name);
    fs::create_dir_all(&dir).expect("create the temporary directory");
    Self { dir }
  }

  /// Path of this directory itself.
  fn path(&self) -> &Path {
    &self.dir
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

/// Socket handle of the macOS driver.
type Sock = <MacDriver as NetDriver>::Sock;

/// Creates one driver with the default configuration.
fn new_driver() -> (Rc<MacDriver>, MacWake) {
  MacDriver::new(&DriverCfg::new()).expect("create the macOS driver")
}

/// Binds, listens, connects and accepts one loopback pair.
fn loopback_pair(driver: &MacDriver, wake: &MacWake, path: &Path) -> (Sock, Sock, Sock) {
  let listener = driver.uds_bind(vp(path)).expect("bind the listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");
  let client = block_on(driver, wake, driver.uds_connect(vp(path))).expect("connect the client");
  let unbound =
    block_on(driver, wake, driver.uds_accept_unbound(&listener)).expect("accept the client");
  assert_eq!(unbound.domain(), Domain::V4);
  assert_eq!(unbound.sock_type(), SockType::Stream);
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");
  (listener, client, server)
}

#[test]
fn uds_loopback_roundtrip_and_eof() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let dir = TempDir::new("loop");
  let path = dir.join("s");
  let (driver, wake) = new_driver();
  let (listener, client, server) = loopback_pair(&driver, &wake, &path);
  assert_eq!(
    driver.ready_live_cnt(),
    3,
    "listener, client and server own one slot each"
  );

  let request = b"uds-request".to_vec();
  let (res, sent_buf) = block_on(&driver, &wake, driver.uds_send(&client, request.clone()));
  assert_eq!(res.expect("send the request"), request.len());
  assert_eq!(sent_buf, request, "the send must hand the buffer back");
  let (res, recv_buf) = block_on(&driver, &wake, driver.uds_recv(&server, vec![0u8; 64]));
  let n = res.expect("receive the request");
  assert_eq!(&recv_buf[..n], request.as_slice());

  let answer = b"uds-answer".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.uds_send(&server, answer.clone()));
  assert_eq!(res.expect("send the answer"), answer.len());
  let (res, recv_buf) = block_on(&driver, &wake, driver.uds_recv(&client, vec![0u8; 64]));
  let n = res.expect("receive the answer");
  assert_eq!(&recv_buf[..n], answer.as_slice());

  // Empty buffers complete without a system call.
  let (res, empty_buf) = block_on(&driver, &wake, driver.uds_send(&client, Vec::new()));
  assert_eq!(res.expect("send an empty buffer"), 0);
  assert!(empty_buf.is_empty());
  let (res, empty_buf) = block_on(&driver, &wake, driver.uds_recv(&server, Vec::new()));
  assert_eq!(res.expect("receive into an empty buffer"), 0);
  assert!(empty_buf.is_empty());

  // A write shutdown surfaces as a clean zero-byte read on the peer.
  block_on(
    &driver,
    &wake,
    driver.uds_shutdown(&client, Shutdown::Write),
  )
  .expect("shutdown the write half");
  let (res, _) = block_on(&driver, &wake, driver.uds_recv(&server, vec![0u8; 16]));
  assert_eq!(res.expect("receive the end of stream"), 0);

  // A write after the peer closed fails with `EPIPE`; `SO_NOSIGPIPE` keeps the
  // failure a value instead of a signal that would end the test process.
  let close_path = dir.join("c");
  let (close_listener, close_client, close_server) = loopback_pair(&driver, &wake, &close_path);
  block_on(&driver, &wake, driver.sock_close(close_server)).expect("close the peer");
  let (res, _) = block_on(
    &driver,
    &wake,
    driver.uds_send(&close_client, b"late".to_vec()),
  );
  let err = res.expect_err("a write after the peer close must fail");
  assert_eq!(
    err.kind(),
    io::ErrorKind::BrokenPipe,
    "the closed peer must surface as a broken pipe"
  );

  block_on(&driver, &wake, driver.sock_close(close_client)).expect("close the second client");
  block_on(&driver, &wake, driver.sock_close(close_listener)).expect("close the second listener");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(
    driver.ready_live_cnt(),
    0,
    "every readiness slot must be released"
  );
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn uds_path_validation_and_stale_reclaim() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let dir = TempDir::new("path");
  let (driver, wake) = new_driver();

  let long = "x".repeat(SUN_PATH_LEN);
  let longer = "y".repeat(SUN_PATH_LEN * 2);
  let path_li = [
    Path::new(""),
    Path::new("\0abstract"),
    Path::new("bad\0path"),
    Path::new(&long),
    Path::new(&longer),
  ];
  for path in path_li {
    let err = driver
      .uds_bind(vp(path))
      .err()
      .expect("an unencodable path was bound");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "path {path:?}");
    let err = block_on(&driver, &wake, driver.uds_connect(vp(path)))
      .err()
      .expect("an unencodable path was connected");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "path {path:?}");
  }

  // A dropped handle leaves its socket file behind, and the next bind of the
  // same path reclaims it.
  let stale = dir.join("stale");
  let stale_sock = driver.uds_bind(vp(&stale)).expect("first bind");
  block_on(&driver, &wake, driver.sock_close(stale_sock)).expect("close the first bind");
  assert!(stale.exists(), "a closed handle must leave its socket file");
  let listener = driver
    .uds_bind(vp(&stale))
    .expect("a stale socket file must be reclaimed");
  driver.uds_listen(&listener, BACKLOG).expect("listen");

  // The reclaimed path serves a fresh connection.
  let reclaimed_client =
    block_on(&driver, &wake, driver.uds_connect(vp(&stale))).expect("connect the reclaimed path");
  let unbound = block_on(&driver, &wake, driver.uds_accept_unbound(&listener))
    .expect("accept on the reclaimed listener");
  let reclaimed_server = driver
    .sock_adopt(unbound)
    .expect("adopt the reclaimed socket");
  let (res, _) = block_on(
    &driver,
    &wake,
    driver.uds_send(&reclaimed_client, b"stale-ok".to_vec()),
  );
  assert_eq!(res.expect("send over the reclaimed socket"), 8);
  let (res, recv_buf) = block_on(
    &driver,
    &wake,
    driver.uds_recv(&reclaimed_server, vec![0u8; 16]),
  );
  let n = res.expect("receive over the reclaimed socket");
  assert_eq!(&recv_buf[..n], b"stale-ok".as_slice());
  block_on(&driver, &wake, driver.sock_close(reclaimed_client))
    .expect("close the reclaimed client");
  block_on(&driver, &wake, driver.sock_close(reclaimed_server))
    .expect("close the reclaimed server");

  // A live listener keeps its path and still serves new connections.
  let live = dir.join("live");
  let live_listener = driver.uds_bind(vp(&live)).expect("bind the live listener");
  driver.uds_listen(&live_listener, BACKLOG).expect("listen");
  let err = driver
    .uds_bind(vp(&live))
    .err()
    .expect("a live listener must reject a second bind");
  assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
  assert!(
    live.exists(),
    "a rejected bind must keep the live socket file"
  );
  let client =
    block_on(&driver, &wake, driver.uds_connect(vp(&live))).expect("connect the live path");
  let unbound = block_on(&driver, &wake, driver.uds_accept_unbound(&live_listener))
    .expect("accept on the live listener");
  let server = driver.sock_adopt(unbound).expect("adopt the live socket");
  let (res, _) = block_on(&driver, &wake, driver.uds_send(&client, b"ok".to_vec()));
  assert_eq!(res.expect("send over the live socket"), 2);
  let (res, recv_buf) = block_on(&driver, &wake, driver.uds_recv(&server, vec![0u8; 4]));
  let n = res.expect("receive over the live socket");
  assert_eq!(&recv_buf[..n], b"ok".as_slice());
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the live client");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the live server");
  block_on(&driver, &wake, driver.sock_close(live_listener)).expect("close the live listener");

  // A handle bound but not yet listening is still live: the datagram probe must
  // read the socket-type mismatch instead of treating it as a stale file.
  let held_path = dir.join("held");
  let held = driver
    .uds_bind(vp(&held_path))
    .expect("bind the held handle");
  let err = driver
    .uds_bind(vp(&held_path))
    .err()
    .expect("a held socket must reject a second bind");
  assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
  assert!(
    held_path.exists(),
    "a rejected bind must keep the held socket file"
  );
  driver
    .uds_listen(&held, BACKLOG)
    .expect("listen on the held handle");
  let held_client =
    block_on(&driver, &wake, driver.uds_connect(vp(&held_path))).expect("connect the held path");
  let unbound =
    block_on(&driver, &wake, driver.uds_accept_unbound(&held)).expect("accept the held path");
  let held_server = driver.sock_adopt(unbound).expect("adopt the held socket");
  let (res, _) = block_on(
    &driver,
    &wake,
    driver.uds_send(&held_client, b"held".to_vec()),
  );
  assert_eq!(res.expect("send over the held socket"), 4);
  let (res, recv_buf) = block_on(&driver, &wake, driver.uds_recv(&held_server, vec![0u8; 8]));
  let n = res.expect("receive over the held socket");
  assert_eq!(&recv_buf[..n], b"held".as_slice());
  block_on(&driver, &wake, driver.sock_close(held_client)).expect("close the held client");
  block_on(&driver, &wake, driver.sock_close(held_server)).expect("close the held server");
  block_on(&driver, &wake, driver.sock_close(held)).expect("close the held listener");

  // A regular file at the path is never mistaken for a stale socket.
  let file_path = dir.join("plain");
  fs::write(&file_path, b"keep").expect("write the regular file");
  let err = driver
    .uds_bind(vp(&file_path))
    .err()
    .expect("a regular file must reject bind");
  assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
  assert_eq!(
    fs::read(&file_path).expect("read the regular file"),
    b"keep".as_slice(),
    "a rejected bind must not remove or change the regular file"
  );

  // A symlink is inspected without following it, so neither the link nor its
  // target is touched.
  let link_target = dir.join("link-target");
  let link = dir.join("link");
  let target_sock = driver
    .uds_bind(vp(&link_target))
    .expect("bind the link target");
  symlink(&link_target, &link).expect("create the symlink");
  let err = driver
    .uds_bind(vp(&link))
    .err()
    .expect("a symlink must reject bind");
  assert_eq!(err.kind(), io::ErrorKind::AddrInUse);
  assert!(
    link
      .symlink_metadata()
      .expect("read the symlink metadata")
      .file_type()
      .is_symlink(),
    "a rejected bind must keep the symlink"
  );
  assert!(
    link_target.exists(),
    "a rejected bind must keep the link target"
  );
  block_on(&driver, &wake, driver.sock_close(target_sock)).expect("close the link target");

  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the reclaimed listener");
  assert_eq!(
    driver.ready_live_cnt(),
    0,
    "every readiness slot must be released"
  );
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn uds_cancel_and_foreign_handle() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let dir = TempDir::new("cancel");
  let path = dir.join("s");
  let (driver, wake) = new_driver();

  let listener = driver.uds_bind(vp(&path)).expect("bind the listener");
  driver.uds_listen(&listener, BACKLOG).expect("listen");
  assert_eq!(driver.ready_live_cnt(), 1, "the listener owns one slot");

  // A pending accept must vanish without touching loop state.
  assert!(
    poll_once(&wake, driver.uds_accept_unbound(&listener)).is_pending(),
    "an empty backlog must park the accept"
  );
  assert_eq!(
    driver.ready_live_cnt(),
    1,
    "the cancelled accept must not leak"
  );

  // The listener stays usable after the cancellation.
  let client = block_on(&driver, &wake, driver.uds_connect(vp(&path))).expect("connect the client");
  let unbound =
    block_on(&driver, &wake, driver.uds_accept_unbound(&listener)).expect("accept the client");
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");
  assert_eq!(driver.ready_live_cnt(), 3, "each handle owns one slot");

  // A pending receive must leave the socket usable and the buffer reusable.
  assert!(
    poll_once(&wake, driver.uds_recv(&server, vec![0u8; 16])).is_pending(),
    "an empty stream must park the receive"
  );
  assert_eq!(
    driver.ready_live_cnt(),
    3,
    "the cancelled receive must not leak"
  );
  let ping = b"ping".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.uds_send(&client, ping.clone()));
  assert_eq!(res.expect("send the ping"), ping.len());
  let (res, recv_buf) = block_on(&driver, &wake, driver.uds_recv(&server, vec![0u8; 16]));
  let n = res.expect("receive the ping");
  assert_eq!(&recv_buf[..n], ping.as_slice());

  // A handle adopted by another loop is rejected before any descriptor use.
  let (other, other_wake) = new_driver();
  let foreign_path = dir.join("foreign");
  let foreign = other
    .uds_bind(vp(&foreign_path))
    .expect("bind on the foreign loop");
  let err = driver
    .uds_listen(&foreign, BACKLOG)
    .expect_err("a foreign listener was accepted");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let (res, _buf) = block_on(&driver, &wake, driver.uds_recv(&foreign, vec![0u8; 4]));
  assert_eq!(
    res.expect_err("a foreign handle was received on").kind(),
    io::ErrorKind::InvalidInput
  );
  let (res, _buf) = block_on(&driver, &wake, driver.uds_send(&foreign, b"x".to_vec()));
  assert_eq!(
    res.expect_err("a foreign handle was sent on").kind(),
    io::ErrorKind::InvalidInput
  );
  let err = block_on(
    &driver,
    &wake,
    driver.uds_shutdown(&foreign, Shutdown::Both),
  )
  .expect_err("a foreign handle was shut down");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  block_on(&other, &other_wake, other.sock_close(foreign)).expect("close the foreign socket");
  drop(other);
  drop(other_wake);

  // A path that names no socket reports the missing entry and leaks no fd.
  let missing = dir.join("missing");
  let err = block_on(&driver, &wake, driver.uds_connect(vp(&missing)))
    .err()
    .expect("connect to a missing path succeeded");
  assert_eq!(err.kind(), io::ErrorKind::NotFound);

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(
    driver.ready_live_cnt(),
    0,
    "every readiness slot must be released"
  );
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn uds_max_path_roundtrip() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  // The system temporary root may be long enough to leave no room for a name,
  // so fall back to a short root that always fits the kernel field.
  let tmp = env::temp_dir();
  let root = if tmp.as_os_str().as_bytes().len() + DIR_RESERVE < MAX_PATH_LEN {
    tmp
  } else {
    PathBuf::from("/tmp")
  };
  let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = TempDir::at(&root, &format!("q{}_{seq:x}", process::id()));
  let dir_len = dir.path().as_os_str().as_bytes().len();
  let name_len = MAX_PATH_LEN - dir_len - 1;
  assert!(
    name_len >= MIN_SOCK_NAME_LEN,
    "the temporary root leaves too little room for a socket name"
  );
  let path = dir.join(&"s".repeat(name_len));
  assert_eq!(
    path.as_os_str().as_bytes().len(),
    MAX_PATH_LEN,
    "the test path must fill the kernel field exactly"
  );

  let (driver, wake) = new_driver();
  let (listener, client, server) = loopback_pair(&driver, &wake, &path);
  assert_eq!(driver.ready_live_cnt(), 3, "each handle owns one slot");

  let payload = b"max-path".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.uds_send(&client, payload.clone()));
  assert_eq!(res.expect("send over the longest path"), payload.len());
  let (res, recv_buf) = block_on(&driver, &wake, driver.uds_recv(&server, vec![0u8; 16]));
  let n = res.expect("receive over the longest path");
  assert_eq!(&recv_buf[..n], payload.as_slice());

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(
    driver.ready_live_cnt(),
    0,
    "every readiness slot must be released"
  );
  drop(driver);
  drop(wake);
  // The socket file lives at the maximum path, so the directory removal also
  // proves the entry is reachable and can be cleaned up.
  drop(dir);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn uds_cancel_pending_send() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let dir = TempDir::new("send");
  let path = dir.join("s");
  let (driver, wake) = new_driver();
  let (listener, client, server) = loopback_pair(&driver, &wake, &path);
  assert_eq!(driver.ready_live_cnt(), 3, "each handle owns one slot");

  // A payload far larger than one socket buffer makes the send answer `EAGAIN`
  // and park. Every poll either moves a prefix or arms the cancelled future.
  let chunk = vec![7u8; FILL_CHUNK_LEN];
  let mut parked = false;
  for _ in 0..FILL_POLL_CNT {
    match poll_once(&wake, driver.uds_send(&client, chunk.clone())) {
      Poll::Ready((Ok(_), _)) => {}
      Poll::Ready((Err(err), _)) => panic!("fill the send buffer: {err}"),
      Poll::Pending => {
        parked = true;
        break;
      }
    }
  }
  assert!(parked, "the send buffer must fill and park the send");
  assert_eq!(
    driver.ready_live_cnt(),
    3,
    "the cancelled send must not leak a slot"
  );

  // Drain the peer so neither side keeps a blocked queue behind the test.
  loop {
    match poll_once(&wake, driver.uds_recv(&server, vec![0u8; DRAIN_BUF_LEN])) {
      Poll::Ready((Ok(0), _)) | Poll::Pending => break,
      Poll::Ready((Ok(_), _)) => {}
      Poll::Ready((Err(err), _)) => panic!("drain the peer: {err}"),
    }
  }
  assert_eq!(
    driver.ready_live_cnt(),
    3,
    "the drain must not change the slot count"
  );

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(
    driver.ready_live_cnt(),
    0,
    "every readiness slot must be released"
  );
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn uds_cancel_pending_connect() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let dir = TempDir::new("conn");
  let path = dir.join("s");
  let (driver, wake) = new_driver();

  let listener = driver.uds_bind(vp(&path)).expect("bind the listener");
  driver
    .uds_listen(&listener, 1)
    .expect("listen with one backlog slot");
  assert_eq!(driver.ready_live_cnt(), 1, "the listener owns one slot");

  // The first connection fills the single backlog slot without being accepted.
  let first =
    block_on(&driver, &wake, driver.uds_connect(vp(&path))).expect("queue the first client");
  assert_eq!(
    driver.ready_live_cnt(),
    2,
    "the queued client owns one slot"
  );

  // A second non-blocking connect on a saturated backlog either parks or fails;
  // Darwin does not promise `EINPROGRESS` here, so the test accepts every
  // outcome and only pins the cleanup contract: the cancelled future must
  // release the descriptor and the readiness slot it adopted.
  let second = match poll_once(&wake, driver.uds_connect(vp(&path))) {
    Poll::Pending => None,
    Poll::Ready(Ok(sock)) => Some(sock),
    Poll::Ready(Err(_)) => None,
  };
  if let Some(sock) = second {
    assert_eq!(
      driver.ready_live_cnt(),
      3,
      "the completed connect must own its slot until it is closed"
    );
    block_on(&driver, &wake, driver.sock_close(sock)).expect("close the second client");
    assert_eq!(
      driver.ready_live_cnt(),
      2,
      "closing the second client must release its slot"
    );
  } else {
    assert_eq!(
      driver.ready_live_cnt(),
      2,
      "the cancelled connect must not leak a slot"
    );
  }

  // The listener stays usable after the cancellation.
  let unbound = block_on(&driver, &wake, driver.uds_accept_unbound(&listener))
    .expect("accept the first client");
  let server = driver
    .sock_adopt(unbound)
    .expect("adopt the accepted socket");
  let payload = b"after".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.uds_send(&first, payload.clone()));
  assert_eq!(
    res.expect("send after the cancelled connect"),
    payload.len()
  );
  let (res, recv_buf) = block_on(&driver, &wake, driver.uds_recv(&server, vec![0u8; 8]));
  let n = res.expect("receive after the cancelled connect");
  assert_eq!(&recv_buf[..n], payload.as_slice());

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the server");
  block_on(&driver, &wake, driver.sock_close(first)).expect("close the first client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(
    driver.ready_live_cnt(),
    0,
    "every readiness slot must be released"
  );
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

use std::path::Path as StdPath;

use hio_trait::PathView;

/// Borrows `path` as the contract view.
fn vp<T: AsRef<StdPath> + ?Sized>(path: &T) -> PathView<'_> {
  PathView::from(path.as_ref())
}

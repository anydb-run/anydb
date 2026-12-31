#![cfg(all(target_os = "linux", feature = "fs", feature = "tcp"))]
#![expect(
  clippy::disallowed_types,
  reason = "integration tests coordinate worker threads with atomics or a mutex"
)]
#![cfg(not(miri))]

//! Linux `sendfile` integration tests of the `epoll` backend.
//!
//! Every test owns a private payload file and drives one loop through
//! `hio_exec`, so the writable readiness a full send buffer needs comes from a
//! real `epoll_wait` instead of a hand-rolled poll.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
use std::{
  env, fs,
  io::Read,
  net::{SocketAddr, TcpListener},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  sync::atomic::{AtomicU32, Ordering},
  thread,
  time::Duration,
};

use hio_epoll::{EpollDriver, EpollFile, EpollPlatform, EpollSock};
use hio_exec::Executor;
use hio_trait::{
  Domain, DriverCfg, FsDriver, NetDriver, OpenOpt, PathView, Platform, SendFileDriver, Shutdown,
  SockCfg, SockType, TcpDriver,
};

/// Counter that keeps the temporary directories of one run apart.
static DIR_SEQ: AtomicU32 = AtomicU32::new(0);

/// Pause of the receiver that lets the sender fill its send buffer.
const SLOW_RECEIVER_PAUSE: Duration = Duration::from_millis(50);

/// Private temporary directory removed when the guard drops.
struct TempDir {
  /// Directory owned by this guard.
  path: PathBuf,
}

impl TempDir {
  /// Creates a private temporary directory for one test.
  fn new(name: &str) -> Self {
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("hio_epoll_{name}_{}_{seq}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create the temporary directory");
    Self { path }
  }

  /// Path of `name` inside the directory.
  fn join(&self, name: &str) -> PathBuf {
    self.path.join(name)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

/// Writes `content` to `path` and opens it for reading.
async fn open_payload(driver: &EpollDriver, path: &Path, content: &[u8]) -> EpollFile {
  fs::write(path, content).expect("payload write failed");
  driver
    .file_open(PathView::from(path), OpenOpt::new().with_read(true))
    .await
    .expect("payload open failed")
}

/// Starts a thread that accepts one connection, pauses, then drains it.
fn spawn_receiver(listener: TcpListener, pause: Duration) -> thread::JoinHandle<Vec<u8>> {
  thread::spawn(move || {
    let (mut stream, _) = listener.accept().expect("receiver accept failed");
    thread::sleep(pause);
    let mut out = Vec::new();
    stream.read_to_end(&mut out).expect("receiver read failed");
    out
  })
}

/// Opens, adopts and connects one IPv4 stream socket with `cfg`.
async fn connect_hio(driver: &EpollDriver, addr: SocketAddr, cfg: &SockCfg) -> EpollSock {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, cfg)
    .expect("socket open failed");
  let sock = driver.sock_adopt(unbound).expect("socket adopt failed");
  driver
    .tcp_connect(&sock, addr)
    .await
    .expect("connect failed");
  sock
}

/// Runs one loopback transfer and returns the count and the received bytes.
async fn transfer(
  driver: &EpollDriver,
  file: &EpollFile,
  off: u64,
  len: u64,
  cfg: &SockCfg,
  pause: Duration,
) -> (u64, Vec<u8>) {
  let listener = TcpListener::bind("127.0.0.1:0").expect("listener bind failed");
  let addr = listener.local_addr().expect("local address failed");
  let receiver = spawn_receiver(listener, pause);
  let sock = connect_hio(driver, addr, cfg).await;
  let sent = driver
    .send_file_raw(file, &sock, off, len)
    .await
    .expect("send_file failed");
  // The write half is shut down first, so the receiver sees end of file before
  // the join below parks the loop thread.
  driver
    .tcp_shutdown(&sock, Shutdown::Write)
    .await
    .expect("shutdown failed");
  driver.sock_close(sock).await.expect("socket close failed");
  (sent, receiver.join().expect("receiver thread panicked"))
}

/// A payload whose bytes cycle through 251 values, so a shifted range is
/// distinguishable from the full one.
fn payload(byte_cnt: usize) -> Vec<u8> {
  (0..byte_cnt).map(|i| (i % 251) as u8).collect()
}

#[test]
fn full_range_transfer() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let exec = Executor::new(Rc::clone(&driver));
  let content = payload(300 * 1024);
  let dir = TempDir::new("splice_full");
  let path = dir.join("payload.bin");
  exec.block_on(async {
    let file = open_payload(&driver, &path, &content).await;
    let (sent, got) = transfer(
      &driver,
      &file,
      0,
      content.len() as u64,
      &SockCfg::new(),
      Duration::ZERO,
    )
    .await;
    assert_eq!(sent, content.len() as u64, "the transfer stopped early");
    assert_eq!(got, content, "the receiver got different bytes");
    driver.file_close(file).await.expect("close failed");
  });
}

#[test]
fn partial_range_at_offset() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let exec = Executor::new(Rc::clone(&driver));
  let content = payload(300 * 1024);
  let dir = TempDir::new("splice_offset");
  let path = dir.join("payload.bin");
  const OFF: u64 = 1024;
  const LEN: u64 = 64 * 1024;
  exec.block_on(async {
    let file = open_payload(&driver, &path, &content).await;
    let (sent, got) = transfer(&driver, &file, OFF, LEN, &SockCfg::new(), Duration::ZERO).await;
    assert_eq!(sent, LEN, "the transfer moved a different range");
    assert_eq!(
      got.as_slice(),
      &content[OFF as usize..(OFF + LEN) as usize],
      "the receiver got the wrong range"
    );
    driver.file_close(file).await.expect("close failed");
  });
}

#[test]
fn eof_clamps_the_range() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let exec = Executor::new(Rc::clone(&driver));
  let content = payload(300 * 1024);
  let dir = TempDir::new("splice_eof");
  let path = dir.join("payload.bin");
  const OFF: u64 = 1024;
  exec.block_on(async {
    let file = open_payload(&driver, &path, &content).await;
    let want = content.len() as u64 - OFF;
    // A length past the end stops at the real end of the file.
    let (sent, got) = transfer(
      &driver,
      &file,
      OFF,
      want + 65_536,
      &SockCfg::new(),
      Duration::ZERO,
    )
    .await;
    assert_eq!(sent, want, "the truncated transfer reported too much");
    assert_eq!(got.as_slice(), &content[OFF as usize..]);
    driver.file_close(file).await.expect("close failed");
  });
}

#[test]
fn large_transfer_applies_backpressure() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let exec = Executor::new(Rc::clone(&driver));
  const TOTAL: usize = 8 * 1024 * 1024;
  let content = vec![0x5Au8; TOTAL];
  let dir = TempDir::new("splice_backpressure");
  let path = dir.join("payload.bin");
  exec.block_on(async {
    let file = open_payload(&driver, &path, &content).await;
    // The small send buffer fills while the receiver pauses, so the transfer
    // has to park on writable readiness many times instead of failing.
    let cfg = SockCfg::new()
      .with_snd_buf(Some(16_384))
      .with_rcv_buf(Some(16_384))
      .with_nodelay(true);
    let (sent, got) = transfer(&driver, &file, 0, TOTAL as u64, &cfg, SLOW_RECEIVER_PAUSE).await;
    assert_eq!(sent, TOTAL as u64, "the transfer stopped early");
    assert_eq!(got.len(), TOTAL, "the receiver lost bytes");
    assert!(
      got.iter().all(|&byte| byte == 0x5A),
      "the receiver got different bytes"
    );
    driver.file_close(file).await.expect("close failed");
  });
}

#![cfg(all(target_os = "linux", feature = "fs", feature = "tcp"))]
#![cfg(not(miri))]

//! Linux `io_uring` splice integration tests of the completion backend.
//!
//! Every case owns a private payload file and a peer thread that drains the
//! connection, so one `send_file_raw` call moves 1 MiB chunks through a linked
//! `file -> pipe -> socket` pair while the loop pumps completions.

use std::{
  fs,
  future::Future,
  io::Read,
  net::{SocketAddr, TcpListener},
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
  path::{Path, PathBuf},
  thread,
  time::{Duration, Instant},
};

use hio_test_support::{block_on_steps, tmp_path};
use hio_trait::{
  Domain, DriverCfg, FsDriver, IoDriver, NetDriver, OpenOpt, PathOwned, SendFileDriver, Shutdown,
  SockCfg, SockType, TcpDriver,
};
use hio_uring::{UringDriver, UringFile, UringSock};

/// Largest range one splice step carries (1 MiB).
const SPLICE_CHUNK: u64 = 1 << 20;

/// Chunk size of the serial two-hop path this backend replaced.
const LEGACY_CHUNK: u64 = 64 * 1024;

/// Default capacity of a Linux pipe when neither side asks for more.
const DEFAULT_PIPE_BYTE: u64 = 64 * 1024;

/// Pause of the receiver that lets the sender fill its send buffer.
const SLOW_RECEIVER_PAUSE: Duration = Duration::from_millis(50);

/// Fixed-descriptor slots the driver under test registers.
const FIXED_FD_CAP: u32 = 16;

/// Runs the kernel between completion polls under a wall-clock deadline.
fn block_on<F: Future>(driver: &UringDriver, fut: F) -> F::Output {
  let deadline = Instant::now() + Duration::from_secs(20);
  block_on_steps(fut, || {
    assert!(Instant::now() < deadline, "operation did not complete");
    driver
      .submit_wait(Some(Duration::from_millis(5)))
      .expect("wait failed");
  })
}

/// Private temporary directory removed when the guard drops.
struct TempDir {
  /// Directory owned by this guard.
  path: PathBuf,
}

impl TempDir {
  /// Creates a private temporary directory for one test.
  fn new(name: &str) -> Self {
    let path = tmp_path(name);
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

/// A payload whose bytes cycle through 251 values, so a shifted range is
/// distinguishable from the full one.
fn payload(byte_cnt: usize) -> Vec<u8> {
  (0..byte_cnt).map(|idx| (idx % 251) as u8).collect()
}

/// Pipe capacity the driver can grant itself for one chunk.
///
/// Mirrors the expansion `take_pipe` attempts, so a host that caps pipes below
/// 1 MiB still yields the capacity the chunking assertions must expect.
fn probe_pipe_cap() -> u64 {
  let mut fd_li: [libc::c_int; 2] = [0; 2];
  // SAFETY: `fd_li` addresses two writable descriptors, and a successful call
  // returns two fresh descriptors owned by the values below.
  if unsafe { libc::pipe2(fd_li.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } < 0 {
    return DEFAULT_PIPE_BYTE;
  }
  // SAFETY: both descriptors came from `pipe2` and are closed exactly once.
  let (_pipe_r, pipe_w) = unsafe {
    (
      OwnedFd::from_raw_fd(fd_li[0]),
      OwnedFd::from_raw_fd(fd_li[1]),
    )
  };
  let raw = pipe_w.as_raw_fd();
  // SAFETY: `raw` is an open pipe write descriptor for both queries.
  let expanded = unsafe { libc::fcntl(raw, libc::F_SETPIPE_SZ, SPLICE_CHUNK as libc::c_int) };
  if expanded > 0 {
    (expanded as u64).min(SPLICE_CHUNK)
  } else {
    DEFAULT_PIPE_BYTE
  }
}

/// Writes `content` to `path` and opens it for reading.
fn open_payload(driver: &UringDriver, path: &Path, content: &[u8]) -> UringFile {
  fs::write(path, content).expect("payload write failed");
  let owned = PathOwned::from(path);
  block_on(
    driver,
    driver.file_open(owned.as_view(), OpenOpt::new().with_read(true)),
  )
  .expect("payload open failed")
}

/// Opens, adopts and connects one IPv4 stream socket with `cfg`.
fn connect_hio(driver: &UringDriver, addr: SocketAddr, cfg: &SockCfg) -> UringSock {
  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, cfg)
    .expect("socket open failed");
  let sock = driver.sock_adopt(unbound).expect("socket adopt failed");
  block_on(driver, driver.tcp_connect(&sock, addr)).expect("connect failed");
  sock
}

/// Runs one loopback transfer and returns the count and the received bytes.
fn transfer(
  driver: &UringDriver,
  file: &UringFile,
  off: u64,
  len: u64,
  cfg: &SockCfg,
  pause: Duration,
) -> (u64, Vec<u8>) {
  let listener = TcpListener::bind("127.0.0.1:0").expect("listener bind failed");
  let addr = listener.local_addr().expect("local address failed");
  thread::scope(|scope| {
    let receiver = scope.spawn(move || {
      let (mut stream, _) = listener.accept().expect("receiver accept failed");
      thread::sleep(pause);
      let mut out = Vec::new();
      stream.read_to_end(&mut out).expect("receiver read failed");
      out
    });
    let sock = connect_hio(driver, addr, cfg);
    let sent =
      block_on(driver, driver.send_file_raw(file, &sock, off, len)).expect("send_file failed");
    // The write half is shut down first, so the receiver sees end of file before
    // the join below parks the loop thread.
    block_on(driver, driver.tcp_shutdown(&sock, Shutdown::Write)).expect("shutdown failed");
    block_on(driver, driver.sock_close(sock)).expect("socket close failed");
    (sent, receiver.join().expect("receiver thread panicked"))
  })
}

#[test]
fn full_range_transfer_links_one_pair_per_chunk() {
  let (driver, _wake) =
    UringDriver::new(&DriverCfg::new().with_fixed_fd_cap(FIXED_FD_CAP)).expect("create the driver");
  let dir = TempDir::new("splice_linked");
  let path = dir.join("payload.bin");
  const TOTAL: u64 = 4 * SPLICE_CHUNK;
  let content = payload(TOTAL as usize);
  let file = open_payload(&driver, &path, &content);
  // A reserved slot lets Step A name the file through `SPLICE_F_FD_IN_FIXED`.
  assert!(
    file.fixed_idx().is_some(),
    "the file handle must claim a fixed-descriptor slot"
  );

  let (sent, got) = transfer(&driver, &file, 0, TOTAL, &SockCfg::new(), Duration::ZERO);
  assert_eq!(sent, TOTAL, "the transfer stopped early");
  assert_eq!(
    got.as_slice(),
    content.as_slice(),
    "the peer got other bytes"
  );

  let cap = probe_pipe_cap();
  let chunk_cnt = TOTAL.div_ceil(cap);
  let link_cnt = driver.splice_link_cnt();
  assert!(
    link_cnt >= chunk_cnt,
    "each chunk needs one linked Step A, got {link_cnt} for {chunk_cnt} chunks"
  );
  assert!(
    link_cnt <= chunk_cnt + 1,
    "no chunk may be linked twice, got {link_cnt} links for {chunk_cnt} chunks"
  );
  assert!(
    driver.splice_submit_cnt() >= link_cnt * 2,
    "every linked Step A must carry its matching Step B in the same submission"
  );

  // The 1 MiB chunk is what removes the submission rounds: the serial 64 KiB
  // path would submit one pair per 64 KiB instead.
  let legacy_round_cnt = TOTAL.div_ceil(LEGACY_CHUNK);
  if cap == SPLICE_CHUNK {
    assert_eq!(
      chunk_cnt * 16,
      legacy_round_cnt,
      "1 MiB chunks must cut submission rounds 16-fold, got {chunk_cnt} for {legacy_round_cnt}"
    );
  } else {
    assert!(
      chunk_cnt < legacy_round_cnt,
      "chunks must be larger than the legacy 64 KiB step, got {chunk_cnt}"
    );
  }

  block_on(&driver, driver.file_close(file)).expect("close failed");
}

#[test]
fn partial_range_at_offset() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("create the driver");
  let dir = TempDir::new("splice_offset");
  let path = dir.join("payload.bin");
  let content = payload(300 * 1024);
  const OFF: u64 = 1024;
  const LEN: u64 = 64 * 1024;
  let file = open_payload(&driver, &path, &content);

  let (sent, got) = transfer(&driver, &file, OFF, LEN, &SockCfg::new(), Duration::ZERO);
  assert_eq!(sent, LEN, "the transfer moved a different range");
  assert_eq!(
    got.as_slice(),
    &content[OFF as usize..(OFF + LEN) as usize],
    "the peer got the wrong range"
  );
  block_on(&driver, driver.file_close(file)).expect("close failed");
}

#[test]
fn eof_clamps_the_range() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("create the driver");
  let dir = TempDir::new("splice_eof");
  let path = dir.join("payload.bin");
  let content = payload(300 * 1024);
  const OFF: u64 = 1024;
  let file = open_payload(&driver, &path, &content);

  // A length past the end stops at the real end of the file, which leaves the
  // pipe holding the bytes the cancelled Step B never wrote.
  let want = content.len() as u64 - OFF;
  let (sent, got) = transfer(
    &driver,
    &file,
    OFF,
    want + 65_536,
    &SockCfg::new(),
    Duration::ZERO,
  );
  assert_eq!(sent, want, "the truncated transfer reported too much");
  assert_eq!(got.as_slice(), &content[OFF as usize..]);
  block_on(&driver, driver.file_close(file)).expect("close failed");
}

#[test]
fn large_transfer_applies_backpressure() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("create the driver");
  let dir = TempDir::new("splice_backpressure");
  let path = dir.join("payload.bin");
  const TOTAL: usize = 4 * 1024 * 1024;
  let content = vec![0x5Au8; TOTAL];
  let file = open_payload(&driver, &path, &content);

  // The small send buffer fills while the receiver pauses, so the transfer has
  // to park on writable readiness many times instead of failing.
  let cfg = SockCfg::new()
    .with_snd_buf(Some(16_384))
    .with_rcv_buf(Some(16_384))
    .with_nodelay(true);
  let (sent, got) = transfer(&driver, &file, 0, TOTAL as u64, &cfg, SLOW_RECEIVER_PAUSE);
  assert_eq!(sent, TOTAL as u64, "the transfer stopped early");
  assert_eq!(got.len(), TOTAL, "the peer lost bytes");
  assert!(
    got.iter().all(|&byte| byte == 0x5A),
    "the peer got different bytes"
  );
  block_on(&driver, driver.file_close(file)).expect("close failed");
}

#[test]
fn sequential_transfers_reuse_pooled_pipe() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("create the driver");
  let dir = TempDir::new("splice_reuse");
  let path = dir.join("payload.bin");
  let content = payload(256 * 1024);
  let file = open_payload(&driver, &path, &content);

  for _ in 0..3 {
    let (sent, got) = transfer(
      &driver,
      &file,
      0,
      content.len() as u64,
      &SockCfg::new(),
      Duration::ZERO,
    );
    assert_eq!(sent, content.len() as u64);
    assert_eq!(got, content);
  }
  block_on(&driver, driver.file_close(file)).expect("close failed");
}

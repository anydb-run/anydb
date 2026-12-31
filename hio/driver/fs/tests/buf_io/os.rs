#![expect(
  clippy::disallowed_methods,
  reason = "the operating-system half moves a transfer over a loopback helper thread"
)]

use std::{
  env, fs,
  io::Read,
  net::{Ipv4Addr, SocketAddr, TcpListener},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread,
  time::Duration,
};

use hio_buf::{AlignedBuf, BufPool, SizeClass};
use hio_fs::{
  DirectBufWriter, File as HioFsFile, FileBufReader, FileBufWriter, FlushMode, OpenOpt, send_file,
  send_file_fallback, write as write_file,
};
#[cfg(target_os = "linux")]
use hio_linux::LinuxPlatform as OsPlatform;
#[cfg(target_os = "macos")]
use hio_mac::MacPlatform as OsPlatform;
use hio_trait::{
  AsDriverSock, AsyncWriteRent, BufResult, Domain, DriverCfg, ErrorKind as HioTraitErrorKind,
  IoBuf, IoDriver, IoResult, NetDriver, Platform, Shutdown, SockCfg, SockType, TcpDriver,
};
#[cfg(target_os = "windows")]
use hio_win::WinPlatform as OsPlatform;

use super::os_driver::block_on_os;

/// Driver of the operating system under test.
type OsDriver = <OsPlatform as Platform>::Driver;

/// Socket of the operating system under test.
type OsSock = <OsDriver as NetDriver>::Sock;

/// Bytes produced by the odd-chunk stream.
const STREAM_LEN: usize = 8192 + 512;

/// Bytes transferred by the loopback send-file test.
const SEND_LEN: u64 = 4096;

/// Sector the aligned read-back uses.
const SECTOR: usize = 4096;

/// Offset the loopback send-file test starts from.
const SEND_OFF: u64 = 4096;

/// Bound the receiver puts on its single read.
const RECV_TIMEOUT: Duration = Duration::from_secs(10);

/// Socket wrapper that hands its driver and handle to [`send_file`].
struct SockBridge {
  /// Driver that owns the handle.
  driver: Rc<OsDriver>,
  /// Connected handle.
  sock: OsSock,
}

impl AsDriverSock<OsDriver> for SockBridge {
  #[inline]
  fn driver(&self) -> &Rc<OsDriver> {
    &self.driver
  }

  #[inline]
  fn driver_sock(&self) -> &OsSock {
    &self.sock
  }
}

/// Stream endpoint that offers only the sequential sink half of its driver.
struct OsSink {
  /// Driver that owns the handle.
  driver: Rc<OsDriver>,
  /// Connected handle.
  sock: OsSock,
}

impl AsyncWriteRent for OsSink {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    self.driver.tcp_send(&self.sock, buf).await
  }

  async fn flush(&mut self) -> IoResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    self.driver.tcp_shutdown(&self.sock, Shutdown::Write).await
  }
}

/// Tree removed when the test that owns it ends.
struct TempDir {
  /// Root of the tree.
  path: PathBuf,
}

impl TempDir {
  /// Creates one empty tree named after `tag`.
  fn new(tag: &str) -> Self {
    let path = env::temp_dir().join(format!("hio_fs_buf_{tag}_{}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create the temporary directory");
    Self { path }
  }

  /// Root of the tree.
  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

/// Creates one driver of the operating system under test.
fn new_driver() -> Rc<OsDriver> {
  OsPlatform::new_driver(&DriverCfg::new())
    .expect("create the operating-system driver")
    .0
}

/// Opens `path` for reading and writing, creating and truncating it.
fn open_rw(driver: &Rc<OsDriver>, path: &Path, direct: bool) -> IoResult<hio_fs::File<OsDriver>> {
  block_on_os(
    driver,
    OpenOpt::new(Rc::clone(driver))
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .direct(direct)
      .open(path),
  )
}

/// Payload produced by the odd-chunk stream.
fn odd_payload() -> Vec<u8> {
  let mut body = vec![0x11u8; 13];
  body.extend_from_slice(&[0x22u8; 317]);
  body.extend_from_slice(&[0x33u8; STREAM_LEN - 13 - 317]);
  body
}

/// Full sector used to seed the read-modify-write case.
fn seed_sector() -> Vec<u8> {
  vec![0xaau8; 4096]
}

/// Reads the whole file through one aligned sector at a time.
///
/// The offset advances by whole sectors so an unbuffered open stays legal, and
/// a short sector ends the loop at the file end.
fn read_aligned(driver: &Rc<OsDriver>, path: &Path, direct: bool) -> Vec<u8> {
  let file = block_on_os(
    driver,
    OpenOpt::new(Rc::clone(driver))
      .read(true)
      .direct(direct)
      .open(path),
  )
  .expect("open the file for reading");
  let mut got = Vec::new();
  let mut off = 0u64;
  loop {
    let buf = AlignedBuf::with_zeroed(SECTOR);
    let (res, buf) = block_on_os(driver, file.read_at(buf, off));
    let cnt = res.expect("read one sector");
    if cnt == 0 {
      break;
    }
    got.extend_from_slice(&buf.as_slice()[..cnt]);
    if cnt < SECTOR {
      break;
    }
    off += SECTOR as u64;
  }
  block_on_os(driver, file.close()).expect("close the reader");
  got
}

#[test]
fn real_direct_writer_matches_an_aligned_read() {
  let driver = new_driver();
  let dir = TempDir::new("direct_writer");
  let path = dir.path().join("odd.bin");
  let direct = match open_rw(&driver, &path, true) {
    Ok(file) => {
      assert!(
        file.driver().cap().direct_io,
        "an unbuffered open implies support"
      );
      block_on_os(&driver, file.close()).expect("close the probe handle");
      true
    }
    Err(err) => {
      assert!(
        matches!(
          err.kind(),
          HioTraitErrorKind::Unsupported | HioTraitErrorKind::InvalidInput
        ),
        "an unbuffered open may only fail as unsupported or invalid input, got {err}"
      );
      false
    }
  };

  // Zero padding completes the last sector and trims it back to the logical end.
  let body = odd_payload();
  let file = open_rw(&driver, &path, direct).expect("open the file");
  let mut writer = DirectBufWriter::new(file);
  writer.exact_len(true);
  for piece in body.chunks(1000) {
    block_on_os(&driver, writer.write(piece)).expect("stage one piece");
  }
  block_on_os(&driver, writer.close()).expect("flush and close the writer");
  let stored = read_aligned(&driver, &path, direct);
  assert_eq!(stored, body, "every staged byte must reach the file");

  // Read-modify-write keeps the stored bytes of the patched sector.
  let seed = seed_sector();
  let file = open_rw(&driver, &path, direct).expect("open the seed file");
  let mut writer = DirectBufWriter::new(file);
  writer.exact_len(true);
  block_on_os(&driver, writer.write(&seed)).expect("store the seed sector");
  block_on_os(&driver, writer.close()).expect("flush the seed sector");

  let stored = read_aligned(&driver, &path, direct);
  assert_eq!(stored, seed, "the seed sector must reach the file");
  let file = block_on_os(
    &driver,
    OpenOpt::new(Rc::clone(&driver))
      .read(true)
      .write(true)
      .direct(direct)
      .open(&path),
  )
  .expect("reopen without truncating");
  let mut writer = DirectBufWriter::new(file);
  writer.flush_mode(FlushMode::ReadModifyWrite);
  block_on_os(&driver, writer.write(&[0x55u8; 13])).expect("stage the patch");
  block_on_os(&driver, writer.close()).expect("flush the patch");
  let stored = read_aligned(&driver, &path, direct);
  assert_eq!(&stored[..13], &[0x55u8; 13]);
  assert_eq!(
    &stored[13..4096],
    &seed[13..],
    "the bytes past the patch must be unchanged"
  );
}

#[test]
fn real_send_file_moves_the_range_over_loopback() {
  let driver = new_driver();
  let dir = TempDir::new("send_file");
  let path = dir.path().join("payload.bin");
  let body: Vec<u8> = (0..SEND_OFF as usize + SEND_LEN as usize)
    .map(|idx| (idx as u8).wrapping_mul(13))
    .collect();
  block_on_os(&driver, write_file(&driver, &path, &body)).expect("seed the file");

  let listener =
    TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("bind the receiver");
  let addr = listener.local_addr().expect("read the receiver address");
  let receiver = thread::spawn(move || {
    let (mut stream, _) = listener.accept().expect("accept the sender");
    stream
      .set_read_timeout(Some(RECV_TIMEOUT))
      .expect("bound the receiver read");
    let mut got = vec![0u8; SEND_LEN as usize];
    stream
      .read_exact(&mut got)
      .expect("read the transferred range");
    got
  });

  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open the sender socket");
  let sock = driver.sock_adopt(unbound).expect("adopt the sender socket");
  block_on_os(&driver, driver.tcp_connect(&sock, addr)).expect("connect the receiver");
  let file = block_on_os(&driver, HioFsFile::open(Rc::clone(&driver), &path))
    .expect("open the payload file");
  let bridge = SockBridge {
    driver: Rc::clone(&driver),
    sock,
  };
  let sent = block_on_os(
    &driver,
    send_file::<OsDriver, _, _>(&file, &bridge, SEND_OFF, SEND_LEN),
  )
  .expect("send the file range");
  assert_eq!(sent, SEND_LEN, "the whole range must reach the socket");
  let got = receiver.join().expect("receiver thread panicked");
  assert_eq!(
    got.as_slice(),
    &body[SEND_OFF as usize..][..SEND_LEN as usize],
    "the received bytes must be the requested range"
  );
  block_on_os(&driver, file.close()).expect("close the file");
  block_on_os(&driver, driver.sock_close(bridge.sock)).expect("close the socket");
}

#[test]
fn real_pooled_stream_moves_the_stored_payload() {
  let driver = new_driver();
  let dir = TempDir::new("pooled_stream");
  let path = dir.path().join("stream.bin");
  let body: Vec<u8> = (0..STREAM_LEN)
    .map(|idx| (idx as u8).wrapping_mul(9))
    .collect();
  block_on_os(&driver, write_file(&driver, &path, &body)).expect("seed the file");

  let pool = Rc::new(BufPool::new());
  let class = SizeClass::K4;
  let file =
    block_on_os(&driver, HioFsFile::open(Rc::clone(&driver), &path)).expect("open the file");
  let mut reader = FileBufReader::with_class(file, Rc::clone(&pool), class);
  let mut got = vec![0u8; STREAM_LEN];
  block_on_os(&driver, reader.read_exact(&mut got)).expect("read the whole file");
  assert_eq!(got, body, "the reader must reproduce the stored bytes");
  reader.release_idle();
  block_on_os(&driver, reader.close()).expect("close the reader");

  let out = dir.path().join("out.bin");
  let file = open_rw(&driver, &out, false).expect("open the output file");
  let mut writer = FileBufWriter::with_class(file, Rc::clone(&pool), class);
  block_on_os(&driver, writer.write_all(&body)).expect("stage the whole payload");
  block_on_os(&driver, writer.close()).expect("close the writer");
  let stored = block_on_os(&driver, hio_fs::read(&driver, &out)).expect("read the output file");
  assert_eq!(stored, body, "the writer must store every staged byte");
  assert_eq!(pool.live_block_cnt(class), 0, "every block returned");
}

#[test]
fn real_fallback_moves_the_range_over_loopback() {
  let driver = new_driver();
  let dir = TempDir::new("fallback");
  let path = dir.path().join("payload.bin");
  let body: Vec<u8> = (0..SEND_LEN as usize)
    .map(|idx| (idx as u8).wrapping_mul(17))
    .collect();
  block_on_os(&driver, write_file(&driver, &path, &body)).expect("seed the file");

  let listener =
    TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("bind the receiver");
  let addr = listener.local_addr().expect("read the receiver address");
  let receiver = thread::spawn(move || {
    let (mut stream, _) = listener.accept().expect("accept the sender");
    stream
      .set_read_timeout(Some(RECV_TIMEOUT))
      .expect("bound the receiver read");
    let mut got = vec![0u8; SEND_LEN as usize];
    stream
      .read_exact(&mut got)
      .expect("read the transferred range");
    got
  });

  let unbound = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .expect("open the sender socket");
  let sock = driver.sock_adopt(unbound).expect("adopt the sender socket");
  block_on_os(&driver, driver.tcp_connect(&sock, addr)).expect("connect the receiver");
  let file = block_on_os(&driver, HioFsFile::open(Rc::clone(&driver), &path))
    .expect("open the payload file");
  let mut sink = OsSink {
    driver: Rc::clone(&driver),
    sock,
  };
  let pool = BufPool::new();
  let sent = block_on_os(
    &driver,
    send_file_fallback::<OsDriver, _, _>(&file, &mut sink, 0, SEND_LEN, &pool),
  )
  .expect("copy the file range");
  assert_eq!(sent, SEND_LEN, "the whole range must reach the socket");
  let got = receiver.join().expect("receiver thread panicked");
  assert_eq!(
    got.as_slice(),
    body.as_slice(),
    "the received bytes must be the requested range"
  );
  block_on_os(&driver, file.close()).expect("close the file");
  block_on_os(&driver, driver.sock_close(sink.sock)).expect("close the socket");
}

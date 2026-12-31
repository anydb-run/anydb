//! Integration coverage for `send_file` and `send_file_exact` across mock
//! short-write loops, truncated files, driver mismatch, and Linux cancellation.

use core::{
  cell::Cell,
  error,
  future::Future,
  net::{Ipv4Addr, SocketAddr},
  time::Duration,
};
use std::{io, rc::Rc};

use hio_fs::{File, OpenOpt, create_dir_all, send_file_exact};
use hio_mock::{MockDriver, MockFile, MockSock, MockUnboundSock, MockWake};
use hio_trait::{
  Advise, AsDriverSock, BufResult, Cap, DirEntry, Domain, DriverCfg, ErrorKind as TraitErrorKind,
  FileStat, FsDriver, IntoPathView, IoBuf, IoBufMut, IoDriver, IoError, IoResult, IoVecBuf,
  IoVecBufMut, NetDriver, OpenOpt as DriverOpenOpt, PathView, SendFileDriver, Shutdown, SockCfg,
  SockType, SyncMode, TcpDriver,
};

#[cfg(all(target_os = "linux", not(miri)))]
#[path = "support/os.rs"]
mod os_driver;
#[path = "support/mod.rs"]
mod support;

use support::block_on_mock;

type TestResult = Result<(), Box<dyn error::Error>>;
type TcpPair<D> = (TestSock<D>, <D as NetDriver>::Sock);

const MOCK_ROOT: &str = "/sf_test";

/// Generic socket adapter implementing [`AsDriverSock<D>`] for tests.
struct TestSock<D: NetDriver> {
  driver: Rc<D>,
  raw: D::Sock,
}

impl<D: NetDriver> TestSock<D> {
  fn new(driver: Rc<D>, raw: D::Sock) -> Self {
    Self { driver, raw }
  }

  fn into_raw(self) -> D::Sock {
    self.raw
  }
}

impl<D: NetDriver> AsDriverSock<D> for TestSock<D> {
  fn driver(&self) -> &Rc<D> {
    &self.driver
  }

  fn driver_sock(&self) -> &D::Sock {
    &self.raw
  }
}

fn new_mock_driver() -> Result<Rc<MockDriver>, Box<dyn error::Error>> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  block_on_mock(&driver, create_dir_all(&*driver, MOCK_ROOT))?;
  Ok(driver)
}

fn open_mock_tcp_pair(
  driver: &Rc<MockDriver>,
) -> Result<TcpPair<MockDriver>, Box<dyn error::Error>> {
  let listener_raw =
    driver.sock_adopt(driver.sock_open(Domain::V4, SockType::Stream, &SockCfg::default())?)?;
  driver.tcp_bind(&listener_raw, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))?;
  driver.tcp_listen(&listener_raw, 8)?;
  let addr = driver.tcp_local_addr(&listener_raw)?;

  let client_raw =
    driver.sock_adopt(driver.sock_open(Domain::V4, SockType::Stream, &SockCfg::default())?)?;
  block_on_mock(driver, driver.tcp_connect(&client_raw, addr))?;
  let (accepted_unbound, _peer) = block_on_mock(driver, driver.tcp_accept_unbound(&listener_raw))?;
  let accepted_raw = driver.sock_adopt(accepted_unbound)?;
  block_on_mock(driver, driver.sock_close(listener_raw))?;
  Ok((TestSock::new(Rc::clone(driver), client_raw), accepted_raw))
}

async fn write_mock_payload(
  driver: &Rc<MockDriver>,
  path: &str,
  data: &[u8],
) -> IoResult<File<MockDriver>> {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .create(true)
    .truncate(true)
    .open(path)
    .await?;
  let (res, _) = file.write_all_at(data.to_vec(), 0).await;
  res?;
  Ok(file)
}

async fn drain_mock_sock(driver: &MockDriver, sock: &MockSock) -> IoResult<Vec<u8>> {
  let mut out = Vec::new();
  loop {
    let (res, buf) = driver.tcp_recv(sock, vec![0u8; 4096]).await;
    let n = res?;
    if n == 0 {
      break;
    }
    out.extend_from_slice(&buf[..n]);
  }
  Ok(out)
}

/// Wrapper capping `send_file_raw` transfers and injecting `Interrupted` retries.
struct ShortWriteDriver {
  inner: Rc<MockDriver>,
  max_step: u64,
  calls: Cell<usize>,
}

impl ShortWriteDriver {
  fn new(inner: Rc<MockDriver>, max_step: u64) -> Rc<Self> {
    Rc::new(Self {
      inner,
      max_step,
      calls: Cell::new(0),
    })
  }
}

impl IoDriver for ShortWriteDriver {
  type Wake = MockWake;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl NetDriver for ShortWriteDriver {
  type UnboundSock = MockUnboundSock;
  type Sock = MockSock;
  type BufPool = <MockDriver as NetDriver>::BufPool;
  type ManagedBuf = <MockDriver as NetDriver>::ManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    self.inner.sock_open(domain, ty, cfg)
  }

  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    self.inner.sock_adopt(unbound)
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    self.inner.buf_pool_new(buf_cap, buf_len)
  }

  fn buf_acquire(&self, pool: &Self::BufPool) -> IoResult<Self::ManagedBuf> {
    self.inner.buf_acquire(pool)
  }

  fn sock_close<'a>(&'a self, sock: Self::Sock) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.sock_close(sock)
  }

  fn sock_drop(&self, sock: Self::Sock) {
    self.inner.sock_drop(sock);
  }
}

impl TcpDriver for ShortWriteDriver {
  fn tcp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self.inner.tcp_bind(sock, addr)
  }

  fn tcp_listen(&self, sock: &Self::Sock, backlog: i32) -> IoResult<()> {
    self.inner.tcp_listen(sock, backlog)
  }

  fn tcp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.tcp_local_addr(sock)
  }

  fn tcp_peer_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.tcp_peer_addr(sock)
  }

  fn tcp_set_nodelay(&self, sock: &Self::Sock, nodelay: bool) -> IoResult<()> {
    self.inner.tcp_set_nodelay(sock, nodelay)
  }

  fn tcp_accept_unbound<'a>(
    &'a self,
    listener: &'a Self::Sock,
  ) -> impl Future<Output = IoResult<(Self::UnboundSock, SocketAddr)>> + use<'a> {
    self.inner.tcp_accept_unbound(listener)
  }

  fn tcp_connect<'a>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.tcp_connect(sock, addr)
  }

  fn tcp_connect_with<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    addr: SocketAddr,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_connect_with(sock, addr, buf)
  }

  fn tcp_recv<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_recv(sock, buf)
  }

  fn tcp_recv_managed<'a>(
    &'a self,
    sock: &'a Self::Sock,
    pool: &'a Self::BufPool,
  ) -> impl Future<Output = IoResult<Self::ManagedBuf>> + use<'a> {
    self.inner.tcp_recv_managed(sock, pool)
  }

  fn tcp_recv_vec<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_recv_vec(sock, buf)
  }

  fn tcp_send<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_send(sock, buf)
  }

  fn tcp_send_zc<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_send_zc(sock, buf)
  }

  fn tcp_send_vec<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.tcp_send_vec(sock, buf)
  }

  fn tcp_shutdown<'a>(
    &'a self,
    sock: &'a Self::Sock,
    how: Shutdown,
  ) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.tcp_shutdown(sock, how)
  }
}

impl FsDriver for ShortWriteDriver {
  type File = MockFile;

  async fn file_open(&self, path: PathView<'_>, opt: DriverOpenOpt) -> IoResult<MockFile> {
    self.inner.file_open(path, opt).await
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_read_at(file, buf, off).await
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    file: &MockFile,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    self.inner.file_write_at(file, buf, off).await
  }

  async fn file_sync(&self, file: &MockFile, mode: SyncMode) -> IoResult<()> {
    self.inner.file_sync(file, mode).await
  }

  async fn file_set_len(&self, file: &MockFile, len: u64) -> IoResult<()> {
    self.inner.file_set_len(file, len).await
  }

  async fn file_alloc(&self, file: &MockFile, off: u64, len: u64) -> IoResult<()> {
    self.inner.file_alloc(file, off, len).await
  }

  async fn file_advise(&self, file: &MockFile, off: u64, len: u64, mode: Advise) -> IoResult<()> {
    self.inner.file_advise(file, off, len, mode).await
  }

  async fn file_stat(&self, file: &MockFile) -> IoResult<FileStat> {
    self.inner.file_stat(file).await
  }

  async fn file_close(&self, file: MockFile) -> IoResult<()> {
    self.inner.file_close(file).await
  }

  fn file_drop(&self, file: MockFile) {
    self.inner.file_drop(file);
  }

  async fn fs_stat(&self, path: PathView<'_>) -> IoResult<FileStat> {
    self.inner.fs_stat(path).await
  }

  async fn fs_mkdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_mkdir(path).await
  }

  async fn fs_mkdir_all(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_mkdir_all(path).await
  }

  async fn fs_unlink(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_unlink(path).await
  }

  async fn fs_rmdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_rmdir(path).await
  }

  async fn fs_rename(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self.inner.fs_rename(src, dst).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.inner.fs_sync_dir(path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    self.inner.fs_read_dir(path).await
  }
}

impl SendFileDriver for ShortWriteDriver {
  async fn send_file_raw(
    &self,
    file: &Self::File,
    sock: &Self::Sock,
    off: u64,
    len: u64,
  ) -> IoResult<u64> {
    let step = self.calls.get().saturating_add(1);
    self.calls.set(step);
    if step.is_multiple_of(3) {
      return Err(IoError::new(TraitErrorKind::Interrupted));
    }
    let want = len.min(self.max_step);
    self.inner.send_file_raw(file, sock, off, want).await
  }
}

#[test]
fn send_file_exact_transfers_full_range_and_zero_len() -> TestResult {
  let driver = new_mock_driver()?;
  let payload: Vec<u8> = (0..32_768usize).map(|idx| (idx % 251) as u8).collect();
  let file = block_on_mock(
    &driver,
    write_mock_payload(&driver, "/sf_test/full.bin", &payload),
  )?;
  let (client, accepted) = open_mock_tcp_pair(&driver)?;

  block_on_mock(&driver, send_file_exact(&file, &client, 0, 0))?;
  const OFF: u64 = 1024;
  let want = payload.len() as u64 - OFF;
  block_on_mock(&driver, send_file_exact(&file, &client, OFF, want))?;
  block_on_mock(
    &driver,
    driver.tcp_shutdown(client.driver_sock(), Shutdown::Write),
  )?;

  let got = block_on_mock(&driver, drain_mock_sock(&driver, &accepted))?;
  assert_eq!(got.as_slice(), &payload[OFF as usize..]);

  block_on_mock(&driver, driver.sock_close(client.into_raw()))?;
  block_on_mock(&driver, driver.sock_close(accepted))?;
  block_on_mock(&driver, file.close())?;
  Ok(())
}

#[test]
fn send_file_exact_returns_unexpected_eof_on_truncated_file() -> TestResult {
  let driver = new_mock_driver()?;
  let payload: Vec<u8> = (0..4096usize).map(|idx| (idx % 239) as u8).collect();
  let file = block_on_mock(
    &driver,
    write_mock_payload(&driver, "/sf_test/trunc.bin", &payload),
  )?;
  let (client, accepted) = open_mock_tcp_pair(&driver)?;

  let err = block_on_mock(&driver, send_file_exact(&file, &client, 1024, 4096))
    .err()
    .ok_or("request past EOF must fail")?;
  assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

  block_on_mock(&driver, file.set_len(512))?;
  let err = block_on_mock(&driver, send_file_exact(&file, &client, 0, 1024))
    .err()
    .ok_or("truncated file must return UnexpectedEof")?;
  assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

  block_on_mock(&driver, driver.sock_close(client.into_raw()))?;
  block_on_mock(&driver, driver.sock_close(accepted))?;
  block_on_mock(&driver, file.close())?;
  Ok(())
}

#[test]
fn send_file_exact_resumes_short_writes_and_interrupted() -> TestResult {
  let inner = new_mock_driver()?;
  let payload: Vec<u8> = (0..1024usize).map(|idx| (idx % 223) as u8).collect();
  let inner_file = block_on_mock(
    &inner,
    write_mock_payload(&inner, "/sf_test/short.bin", &payload),
  )?;
  let (client_inner, accepted) = open_mock_tcp_pair(&inner)?;
  let raw_file = inner.file_open(
    "/sf_test/short.bin".into_path_view(),
    DriverOpenOpt::new().with_read(true),
  );
  let raw_file = block_on_mock(&inner, raw_file)?;
  block_on_mock(&inner, inner_file.close())?;

  let short = ShortWriteDriver::new(Rc::clone(&inner), 17);
  let wrapped_file = File::from_raw(Rc::clone(&short), raw_file);
  let wrapped_sock = TestSock::new(Rc::clone(&short), client_inner.into_raw());

  const OFF: u64 = 19;
  const WANT: u64 = 250;
  block_on_mock(
    &inner,
    send_file_exact(&wrapped_file, &wrapped_sock, OFF, WANT),
  )?;
  assert!(
    short.calls.get() > 15,
    "expected multiple short-write + Interrupted steps, got {}",
    short.calls.get()
  );

  // Short-write loop past EOF must hit UnexpectedEof rather than Ok.
  let remaining = payload.len() as u64 - OFF;
  let err = block_on_mock(
    &inner,
    send_file_exact(&wrapped_file, &wrapped_sock, OFF, remaining + 5),
  )
  .err()
  .ok_or("short-write loop past EOF must return UnexpectedEof")?;
  assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);

  block_on_mock(
    &inner,
    inner.tcp_shutdown(wrapped_sock.driver_sock(), Shutdown::Write),
  )?;
  let got = block_on_mock(&inner, drain_mock_sock(&inner, &accepted))?;
  let mut expected = payload[OFF as usize..OFF as usize + WANT as usize].to_vec();
  expected.extend_from_slice(&payload[OFF as usize..]);
  assert_eq!(got, expected);

  block_on_mock(&inner, inner.sock_close(wrapped_sock.into_raw()))?;
  block_on_mock(&inner, inner.sock_close(accepted))?;
  block_on_mock(&inner, wrapped_file.close())?;
  Ok(())
}

#[test]
fn send_file_exact_rejects_driver_mismatch() -> TestResult {
  let driver_a = new_mock_driver()?;
  let driver_b = new_mock_driver()?;
  let file_a = block_on_mock(
    &driver_a,
    write_mock_payload(&driver_a, "/sf_test/a.bin", b"abc"),
  )?;
  let (client_b, accepted_b) = open_mock_tcp_pair(&driver_b)?;

  let err = block_on_mock(&driver_a, send_file_exact(&file_a, &client_b, 0, 3))
    .err()
    .ok_or("different drivers must be rejected")?;
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  block_on_mock(&driver_b, driver_b.sock_close(client_b.into_raw()))?;
  block_on_mock(&driver_b, driver_b.sock_close(accepted_b))?;
  block_on_mock(&driver_a, file_a.close())?;
  Ok(())
}

#[cfg(all(target_os = "linux", not(miri)))]
mod linux_send_file {
  use core::{
    future::poll_fn,
    pin::pin,
    task::{Context, Poll, Waker},
  };
  use std::{env, fs, path::PathBuf, process, time::Instant};

  use hio_linux::{LinuxBackend, LinuxDriver, LinuxPlatform, LinuxSock};
  use hio_trait::{DriverCfg, Platform};

  use super::{os_driver::block_on_os, *};

  struct TempDir {
    path: PathBuf,
  }

  impl TempDir {
    fn new(tag: &str) -> Result<Self, Box<dyn error::Error>> {
      let path = env::temp_dir().join(format!("hio_fs_sf_{tag}_{}", process::id()));
      let _ = fs::remove_dir_all(&path);
      fs::create_dir_all(&path)?;
      Ok(Self { path })
    }
  }

  impl Drop for TempDir {
    fn drop(&mut self) {
      let _ = fs::remove_dir_all(&self.path);
    }
  }

  fn open_fd_cnt() -> Result<usize, Box<dyn error::Error>> {
    Ok(fs::read_dir("/proc/self/fd")?.count())
  }

  fn pump_until_idle(driver: &LinuxDriver) -> Result<(), Box<dyn error::Error>> {
    let deadline = Instant::now() + Duration::from_secs(2);
    while driver.flush_submit()? > 0 || driver.submit_wait(Some(Duration::from_millis(5)))? > 0 {
      if Instant::now() >= deadline {
        return Err("driver did not drain completions before deadline".into());
      }
    }
    Ok(())
  }

  fn open_linux_tcp_pair(
    driver: &Rc<LinuxDriver>,
    cfg: &SockCfg,
  ) -> Result<TcpPair<LinuxDriver>, Box<dyn error::Error>> {
    let listener = driver.sock_adopt(driver.sock_open(Domain::V4, SockType::Stream, cfg)?)?;
    driver.tcp_bind(&listener, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))?;
    driver.tcp_listen(&listener, 8)?;
    let addr = driver.tcp_local_addr(&listener)?;

    let client = driver.sock_adopt(driver.sock_open(Domain::V4, SockType::Stream, cfg)?)?;
    let (conn_res, acc_res) = block_on_os(
      driver,
      drive_pair(
        driver.tcp_connect(&client, addr),
        driver.tcp_accept_unbound(&listener),
      ),
    );
    conn_res?;
    let (accepted_unbound, _peer) = acc_res?;
    let accepted = driver.sock_adopt(accepted_unbound)?;
    block_on_os(driver, driver.sock_close(listener))?;
    Ok((TestSock::new(Rc::clone(driver), client), accepted))
  }

  async fn drive_pair<F1, F2>(f1: F1, f2: F2) -> (F1::Output, F2::Output)
  where
    F1: Future,
    F2: Future,
  {
    let mut f1 = pin!(f1);
    let mut f2 = pin!(f2);
    let mut out1 = None;
    let mut out2 = None;
    poll_fn(|cx| {
      if out1.is_none()
        && let Poll::Ready(val) = f1.as_mut().poll(cx)
      {
        out1 = Some(val);
      }
      if out2.is_none()
        && let Poll::Ready(val) = f2.as_mut().poll(cx)
      {
        out2 = Some(val);
      }
      if let (Some(v1), Some(v2)) = (out1.take(), out2.take()) {
        Poll::Ready((v1, v2))
      } else {
        Poll::Pending
      }
    })
    .await
  }

  async fn send_and_drain(
    driver: &Rc<LinuxDriver>,
    file: &File<LinuxDriver>,
    client: &TestSock<LinuxDriver>,
    accepted: &LinuxSock,
    off: u64,
    len: u64,
  ) -> IoResult<(IoResult<()>, Vec<u8>)> {
    let mut got = Vec::new();
    let mut send_out: Option<IoResult<()>> = None;
    let mut send_fut = pin!(send_file_exact(file, client, off, len));
    let mut recv_fut = pin!(driver.tcp_recv(accepted, vec![0u8; 32_768]));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);

    loop {
      if send_out.is_none()
        && let Poll::Ready(res) = send_fut.as_mut().poll(&mut cx)
      {
        send_out = Some(res);
        driver
          .tcp_shutdown(client.driver_sock(), Shutdown::Write)
          .await?;
      }
      if let Poll::Ready((res, buf)) = recv_fut.as_mut().poll(&mut cx) {
        let n = res?;
        if n == 0 {
          break;
        }
        got.extend_from_slice(&buf[..n]);
        recv_fut.set(driver.tcp_recv(accepted, buf));
        continue;
      }
      driver.submit_wait(Some(Duration::from_millis(10)))?;
    }
    let res = match send_out {
      Some(res) => res,
      None => Ok(()),
    };
    Ok((res, got))
  }

  #[test]
  fn linux_send_file_exact_transfer_eof_and_cancel_leak_free() -> TestResult {
    let baseline = open_fd_cnt()?;
    let dir = TempDir::new("linux_exact")?;

    // Phase 1: default Linux driver equal-length transfer and EOF truncation.
    {
      let (driver, _wake) = LinuxPlatform::new_driver(&DriverCfg::new())?;
      let path = dir.path.join("payload.bin");
      let payload: Vec<u8> = (0..256 * 1024usize).map(|idx| (idx % 251) as u8).collect();
      fs::write(&path, &payload)?;
      let file = block_on_os(&driver, File::open(Rc::clone(&driver), &path))?;
      let (client, accepted) = open_linux_tcp_pair(&driver, &SockCfg::default())?;

      const OFF: u64 = 4096;
      let want = payload.len() as u64 - OFF;
      let (send_res, got) = block_on_os(
        &driver,
        send_and_drain(&driver, &file, &client, &accepted, OFF, want),
      )?;
      send_res?;
      assert_eq!(got.as_slice(), &payload[OFF as usize..]);
      block_on_os(&driver, driver.sock_close(client.into_raw()))?;
      block_on_os(&driver, driver.sock_close(accepted))?;

      let (client_eof, accepted_eof) = open_linux_tcp_pair(&driver, &SockCfg::default())?;
      let (eof_res, eof_got) = block_on_os(
        &driver,
        send_and_drain(&driver, &file, &client_eof, &accepted_eof, OFF, want + 8192),
      )?;
      let err = eof_res
        .err()
        .ok_or("truncated span on Linux must return UnexpectedEof")?;
      assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
      assert_eq!(eof_got.as_slice(), &payload[OFF as usize..]);

      block_on_os(&driver, driver.sock_close(client_eof.into_raw()))?;
      block_on_os(&driver, driver.sock_close(accepted_eof))?;
      block_on_os(&driver, file.close())?;
      drop(driver);
    }

    // Phase 2: io_uring future cancellation under send-buffer pressure must not leak fds.
    if let Ok((driver, _wake)) = LinuxDriver::with_backend(&DriverCfg::new(), LinuxBackend::IoUring)
    {
      let path = dir.path.join("cancel.bin");
      fs::write(&path, vec![0x5Au8; 512 * 1024])?;
      let file = block_on_os(&driver, File::open(Rc::clone(&driver), &path))?;
      let small_cfg = SockCfg::new()
        .with_snd_buf(Some(16_384))
        .with_rcv_buf(Some(16_384))
        .with_nodelay(true);
      let (client, accepted) = open_linux_tcp_pair(&driver, &small_cfg)?;

      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      {
        let mut fut = pin!(send_file_exact(&file, &client, 0, 512 * 1024));
        if fut.as_mut().poll(&mut cx).is_pending() {
          let _ = driver.submit_wait(Some(Duration::from_millis(5)));
          let _ = fut.as_mut().poll(&mut cx);
        }
      }
      pump_until_idle(&driver)?;
      block_on_os(&driver, driver.sock_close(client.into_raw()))?;
      block_on_os(&driver, driver.sock_close(accepted))?;
      block_on_os(&driver, file.close())?;
      drop(driver);
    }

    assert_eq!(
      open_fd_cnt()?,
      baseline,
      "send_file_exact leaked a file or splice pipe descriptor"
    );
    Ok(())
  }
}

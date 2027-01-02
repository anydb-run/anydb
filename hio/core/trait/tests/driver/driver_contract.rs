//! Contract checks for the driver and network traits.
//!
//! Every mock below is `!Send`: it is backed by `Rc<Cell<...>>`, exactly like a
//! real driver that belongs to one core thread. That is the point of this file.
//! `Platform::new_driver`, the `sock_close` future and both standard socket
//! conversions must all work with no `Send` bound, while the unbound socket
//! handle is the one item that legally crosses a thread.
//!
//! The file stays usable under Miri: a loopback socket is only created in the
//! test gated on `not(miri)`.

#![expect(
  clippy::disallowed_methods,
  reason = "the contract test crosses a real thread boundary to exercise a !Send driver"
)]

#[cfg(all(feature = "std", not(miri)))]
pub(super) use std::net::TcpListener;
#[cfg(feature = "std")]
pub(super) use std::net::{TcpStream, UdpSocket};
pub(super) use std::{
  cell::Cell,
  future::Future,
  mem::{MaybeUninit, offset_of},
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  pin::pin,
  ptr,
  rc::Rc,
  sync::mpsc::{self, Receiver, Sender},
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};

pub(super) use hio_test_support::block_on_once;
#[cfg(feature = "std")]
pub(super) use hio_trait::NetStdDriver;
pub(super) use hio_trait::{
  Advise, AsDriverFile, AsDriverSock, AsKtlsFd, BufResult, CpuInfo, DirEntry, Domain, DriverCfg,
  ErrorKind, FileStat, FsDriver, IoBuf, IoBufMut, IoDriver, IoError, IoResult, IoVecBuf,
  IoVecBufMut, KtlsCipher, KtlsKey, KtlsVersion, NetDriver, OpenOpt, PathOwned, PathView, Platform,
  RemoteWake, SendFileDriver, Shutdown, SockCfg, SockType, SyncMode, TcpDriver, Topology, UdpBatch,
  UdpBatchMut, UdpDriver, UdpPktMeta, UdsDriver,
};

/// Per-driver call counters, reachable only from the owning thread.
#[derive(Default)]
pub(super) struct MockLog {
  /// Submission flushes observed.
  flush_cnt: Cell<u32>,
  /// Waits observed.
  wait_cnt: Cell<u32>,
  /// Timeout of the last wait, once one ran.
  wait_timeout: Cell<Option<Duration>>,
  /// Descriptors opened.
  open_cnt: Cell<u32>,
  /// Descriptors closed.
  close_cnt: Cell<u32>,
  /// Tag of the last closed socket.
  close_tag: Cell<u32>,
  /// Family of the last adopted socket.
  adopt_domain: Cell<Option<Domain>>,
  /// Configuration the driver was created with.
  cfg: Cell<Option<DriverCfg>>,
  /// Bytes handed to the mock send-file path.
  send_file_len: Cell<u64>,
  /// Batched sends that targeted one shared address.
  broadcast_cnt: Cell<u32>,
  /// Batched sends that paired one address per packet.
  per_packet_cnt: Cell<u32>,
  /// Datagrams handed to the last batched send.
  pkt_cnt: Cell<usize>,
  /// Segment size of the last coalesced send.
  gso_seg: Cell<Option<u16>>,
  /// Segments handed to the last coalesced send.
  gso_pkt_cnt: Cell<usize>,
  /// Source path length of the last rename.
  rename_src_len: Cell<usize>,
  /// Destination path length of the last rename.
  rename_dst_len: Cell<usize>,
}

/// Wake handle that reports every notification through a channel.
#[derive(Clone)]
pub(super) struct MockWake {
  tx: Sender<()>,
}

impl RemoteWake for MockWake {
  fn wake(&self) -> IoResult<()> {
    self
      .tx
      .send(())
      .map_err(|_| IoError::new(ErrorKind::BrokenPipe))
  }
}

/// Driver that stays on its creating thread, so it is `!Send` by construction.
pub(super) struct MockDriver {
  log: Rc<MockLog>,
  wake: MockWake,
  /// Receiving end of the wake channel, held like a real loop's event source.
  wake_rx: Receiver<()>,
}

impl IoDriver for MockDriver {
  type Wake = MockWake;

  fn flush_submit(&self) -> IoResult<usize> {
    self.log.flush_cnt.set(self.log.flush_cnt.get() + 1);
    Ok(1)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.log.wait_cnt.set(self.log.wait_cnt.get() + 1);
    self.log.wait_timeout.set(timeout);
    Ok(0)
  }

  fn local_wake(&self) -> MockWake {
    self.wake.clone()
  }
}

/// Opened handle with no loop ownership yet: plain data, so moving it is free.
pub(super) struct UnboundToken {
  /// Family requested at open time.
  domain: Domain,
  /// Transport requested at open time.
  ty: SockType,
  /// Whether address reuse was requested.
  reuse_addr: bool,
  /// Position in the open order, reused as the socket tag.
  tag: u32,
}

/// Driver-side handle minted by adoption or by a standard socket conversion.
pub(super) struct SockHandle {
  /// Value read back after a close.
  tag: u32,
}

impl NetDriver for MockDriver {
  type UnboundSock = UnboundToken;
  type Sock = SockHandle;
  type BufPool = (u16, u32);
  type ManagedBuf = Vec<u8>;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<UnboundToken> {
    let tag = self.log.open_cnt.get() + 1;
    self.log.open_cnt.set(tag);
    Ok(UnboundToken {
      domain,
      ty,
      reuse_addr: cfg.reuse_addr,
      tag,
    })
  }

  fn sock_adopt(&self, unbound: UnboundToken) -> IoResult<SockHandle> {
    self.log.adopt_domain.set(Some(unbound.domain));
    Ok(SockHandle { tag: unbound.tag })
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<(u16, u32)> {
    Ok((buf_cap, buf_len))
  }

  // The trait declares `impl Future + use<'a, Self>`; an impl may still spell
  // the body as `async fn`, which captures exactly that set.
  async fn sock_close(&self, sock: SockHandle) -> IoResult<()> {
    self.log.close_cnt.set(self.log.close_cnt.get() + 1);
    self.log.close_tag.set(sock.tag);
    Ok(())
  }
}

#[cfg(feature = "std")]
impl NetStdDriver for MockDriver {
  fn sock_from_std_tcp(&self, sock: TcpStream) -> IoResult<SockHandle> {
    Ok(SockHandle {
      tag: u32::from(sock.local_addr()?.port()),
    })
  }

  fn sock_from_std_udp(&self, sock: UdpSocket) -> IoResult<SockHandle> {
    Ok(SockHandle {
      tag: u32::from(sock.local_addr()?.port()),
    })
  }
}

/// Loopback address on `port`, used by every mock that has to report one.
pub(super) fn mock_addr(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

/// Opaque file handle minted by the mock driver.
pub(super) struct MockFile;

impl TcpDriver for MockDriver {
  fn tcp_bind(&self, _sock: &SockHandle, _addr: SocketAddr) -> IoResult<()> {
    Ok(())
  }

  fn tcp_listen(&self, _sock: &SockHandle, _backlog: i32) -> IoResult<()> {
    Ok(())
  }

  fn tcp_local_addr(&self, _sock: &SockHandle) -> IoResult<SocketAddr> {
    Ok(mock_addr(9_500))
  }

  fn tcp_peer_addr(&self, _sock: &SockHandle) -> IoResult<SocketAddr> {
    Ok(mock_addr(9_501))
  }

  fn tcp_set_nodelay(&self, _sock: &SockHandle, _nodelay: bool) -> IoResult<()> {
    Ok(())
  }

  async fn tcp_accept_unbound(
    &self,
    _listener: &SockHandle,
  ) -> IoResult<(UnboundToken, SocketAddr)> {
    let unbound = UnboundToken {
      domain: Domain::V4,
      ty: SockType::Stream,
      reuse_addr: false,
      tag: 0,
    };
    Ok((unbound, mock_addr(9_502)))
  }

  async fn tcp_connect(&self, _sock: &SockHandle, _addr: SocketAddr) -> IoResult<()> {
    Ok(())
  }

  async fn tcp_connect_with<B: IoBuf>(
    &self,
    _sock: &SockHandle,
    _addr: SocketAddr,
    buf: B,
  ) -> BufResult<usize, B> {
    let len = buf.buf_len();
    (Ok(len), buf)
  }

  async fn tcp_recv<B: IoBufMut>(&self, _sock: &SockHandle, buf: B) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn tcp_recv_managed(&self, _sock: &SockHandle, pool: &(u16, u32)) -> IoResult<Vec<u8>> {
    let cap = usize::try_from(pool.1).unwrap_or(0);
    Ok(vec![0u8; cap])
  }

  async fn tcp_recv_vec<B: IoVecBufMut>(&self, _sock: &SockHandle, buf: B) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn tcp_send<B: IoBuf>(&self, _sock: &SockHandle, buf: B) -> BufResult<usize, B> {
    let len = buf.buf_len();
    (Ok(len), buf)
  }

  async fn tcp_send_zc<B: IoBuf>(&self, _sock: &SockHandle, buf: B) -> BufResult<usize, B> {
    let len = buf.buf_len();
    (Ok(len), buf)
  }

  async fn tcp_send_vec<B: IoVecBuf>(&self, _sock: &SockHandle, buf: B) -> BufResult<usize, B> {
    let len = buf.total_len();
    (Ok(len), buf)
  }

  async fn tcp_shutdown(&self, _sock: &SockHandle, _how: Shutdown) -> IoResult<()> {
    Ok(())
  }
}

impl UdpDriver for MockDriver {
  fn udp_bind(&self, _sock: &SockHandle, _addr: SocketAddr) -> IoResult<()> {
    Ok(())
  }

  fn udp_connect(&self, _sock: &SockHandle, _addr: SocketAddr) -> IoResult<()> {
    Ok(())
  }

  fn udp_local_addr(&self, _sock: &SockHandle) -> IoResult<SocketAddr> {
    Ok(mock_addr(9_600))
  }

  fn set_gro(&self, _sock: &SockHandle, _enabled: bool) -> IoResult<()> {
    Ok(())
  }

  fn gso_max_seg(&self, _sock: &SockHandle) -> u16 {
    64
  }

  fn set_tos_ecn(&self, _sock: &SockHandle, _tos: u8) -> IoResult<()> {
    Ok(())
  }

  async fn udp_recv_from<B: IoBufMut>(
    &self,
    _sock: &SockHandle,
    buf: B,
  ) -> BufResult<(usize, SocketAddr), B> {
    (Ok((0, mock_addr(9_601))), buf)
  }

  async fn udp_recv_connected<B: IoBufMut>(
    &self,
    _sock: &SockHandle,
    buf: B,
  ) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn udp_send_to<B: IoBuf>(
    &self,
    _sock: &SockHandle,
    buf: B,
    _addr: SocketAddr,
  ) -> BufResult<usize, B> {
    let len = buf.buf_len();
    (Ok(len), buf)
  }

  async fn udp_recv_batch<B: UdpBatchMut>(
    &self,
    _sock: &SockHandle,
    batch: B,
  ) -> BufResult<usize, B> {
    (Ok(0), batch)
  }

  async fn udp_send_batch<B: UdpBatch>(&self, _sock: &SockHandle, batch: B) -> BufResult<usize, B> {
    let len = batch.batch_len();
    (Ok(len), batch)
  }

  async fn udp_send_gso<B: IoBuf>(
    &self,
    _sock: &SockHandle,
    buf: B,
    _addr: SocketAddr,
    _seg_size: u16,
  ) -> BufResult<usize, B> {
    let len = buf.buf_len();
    (Ok(len), buf)
  }

  fn try_recv_from(
    &self,
    _sock: &SockHandle,
    _buf: &mut [u8],
  ) -> Option<IoResult<(usize, SocketAddr)>> {
    None
  }

  fn try_recv_connected(&self, _sock: &SockHandle, _buf: &mut [u8]) -> Option<IoResult<usize>> {
    None
  }

  fn try_send_to(
    &self,
    _sock: &SockHandle,
    buf: &[u8],
    _addr: SocketAddr,
  ) -> Option<IoResult<usize>> {
    Some(Ok(buf.len()))
  }

  fn try_recv_batch(
    &self,
    _sock: &SockHandle,
    _buf_li: &mut [&mut [u8]],
    _meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    None
  }

  fn try_send_batch(
    &self,
    _sock: &SockHandle,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    self.log.pkt_cnt.set(pkt_li.len());
    let sent = if addr_li.len() == 1 {
      self.log.broadcast_cnt.set(self.log.broadcast_cnt.get() + 1);
      pkt_li.len()
    } else {
      self
        .log
        .per_packet_cnt
        .set(self.log.per_packet_cnt.get() + 1);
      pkt_li.len().min(addr_li.len())
    };
    Some(Ok(sent))
  }

  fn try_send_gso(
    &self,
    _sock: &SockHandle,
    seg_li: &[&[u8]],
    _addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    self.log.gso_seg.set(Some(seg_size));
    self.log.gso_pkt_cnt.set(seg_li.len());
    Some(Ok(seg_li.iter().map(|seg| seg.len()).sum()))
  }
}

impl UdsDriver for MockDriver {
  fn uds_bind(&self, _path: PathView<'_>) -> IoResult<SockHandle> {
    Ok(SockHandle { tag: 0 })
  }

  fn uds_listen(&self, _sock: &SockHandle, _backlog: i32) -> IoResult<()> {
    Ok(())
  }

  async fn uds_accept_unbound(&self, _listener: &SockHandle) -> IoResult<UnboundToken> {
    Ok(UnboundToken {
      domain: Domain::V4,
      ty: SockType::Stream,
      reuse_addr: false,
      tag: 0,
    })
  }

  async fn uds_connect(&self, _path: PathView<'_>) -> IoResult<SockHandle> {
    Ok(SockHandle { tag: 0 })
  }

  async fn uds_recv<B: IoBufMut>(&self, _sock: &SockHandle, buf: B) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn uds_send<B: IoBuf>(&self, _sock: &SockHandle, buf: B) -> BufResult<usize, B> {
    let len = buf.buf_len();
    (Ok(len), buf)
  }

  async fn uds_shutdown(&self, _sock: &SockHandle, _how: Shutdown) -> IoResult<()> {
    Ok(())
  }
}

impl FsDriver for MockDriver {
  type File = MockFile;

  async fn file_open(&self, _path: PathView<'_>, _opt: OpenOpt) -> IoResult<MockFile> {
    Ok(MockFile)
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    _file: &MockFile,
    buf: B,
    _off: u64,
  ) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    _file: &MockFile,
    buf: B,
    _off: u64,
  ) -> BufResult<usize, B> {
    let len = buf.buf_len();
    (Ok(len), buf)
  }

  async fn file_sync(&self, _file: &MockFile, _mode: SyncMode) -> IoResult<()> {
    Ok(())
  }

  async fn file_set_len(&self, _file: &MockFile, _len: u64) -> IoResult<()> {
    Ok(())
  }

  async fn file_alloc(&self, _file: &MockFile, _off: u64, _len: u64) -> IoResult<()> {
    Ok(())
  }

  async fn file_advise(
    &self,
    _file: &MockFile,
    _off: u64,
    _len: u64,
    _mode: Advise,
  ) -> IoResult<()> {
    Ok(())
  }

  async fn file_stat(&self, _file: &MockFile) -> IoResult<FileStat> {
    Ok(FileStat {
      size: 0,
      is_file: true,
      is_dir: false,
      mtime_ns: 0,
      birthtime_ns: None,
      atime_ns: 0,
      ctime_ns: 0,
      ino: 1,
      mode: 0o100644,
      nlink: 1,
    })
  }

  async fn file_close(&self, _file: MockFile) -> IoResult<()> {
    Ok(())
  }

  async fn fs_stat(&self, _path: PathView<'_>) -> IoResult<FileStat> {
    Ok(FileStat {
      size: 0,
      is_file: false,
      is_dir: true,
      mtime_ns: 0,
      birthtime_ns: None,
      atime_ns: 0,
      ctime_ns: 0,
      ino: 2,
      mode: 0o040755,
      nlink: 2,
    })
  }

  async fn fs_mkdir(&self, _path: PathView<'_>) -> IoResult<()> {
    Ok(())
  }

  async fn fs_mkdir_all(&self, _path: PathView<'_>) -> IoResult<()> {
    Ok(())
  }

  async fn fs_unlink(&self, _path: PathView<'_>) -> IoResult<()> {
    Ok(())
  }

  async fn fs_rmdir(&self, _path: PathView<'_>) -> IoResult<()> {
    Ok(())
  }

  async fn fs_rename(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self.log.rename_src_len.set(src.len());
    self.log.rename_dst_len.set(dst.len());
    Ok(())
  }

  async fn fs_sync_dir(&self, _path: PathView<'_>) -> IoResult<()> {
    Ok(())
  }

  async fn fs_read_dir(&self, _path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    Ok(vec![DirEntry {
      name: PathOwned::from("seg-0001.log"),
      is_file: true,
      is_dir: false,
    }])
  }
}

impl SendFileDriver for MockDriver {
  async fn send_file_raw(
    &self,
    _file: &MockFile,
    _sock: &SockHandle,
    _off: u64,
    len: u64,
  ) -> IoResult<u64> {
    self.log.send_file_len.set(len);
    Ok(len)
  }
}

/// Socket wrapper that hands out its driver beside the handle.
pub(super) struct MockSockHandle {
  /// Driver that owns the handle.
  driver: Rc<MockDriver>,
  /// Wrapped socket handle.
  sock: SockHandle,
}

impl AsDriverSock<MockDriver> for MockSockHandle {
  fn driver(&self) -> &Rc<MockDriver> {
    &self.driver
  }

  fn driver_sock(&self) -> &SockHandle {
    &self.sock
  }
}

impl AsKtlsFd for MockSockHandle {}

/// Wrapper that overrides both offload hooks, so forwarding is observable.
pub(super) struct MockKtlsFd {
  /// Descriptor the wrapper reports.
  fd: i32,
  /// Number of install calls that reached the wrapper.
  install_cnt: Cell<u32>,
}

impl AsKtlsFd for MockKtlsFd {
  fn ktls_raw_fd(&self) -> Option<i32> {
    Some(self.fd)
  }

  fn install_ktls(&self, _tx: &KtlsKey, _rx: &KtlsKey) -> IoResult<()> {
    self.install_cnt.set(self.install_cnt.get() + 1);
    Ok(())
  }
}

/// File wrapper that hands out its driver beside the handle.
pub(super) struct MockFileHandle {
  /// Driver that owns the handle.
  driver: Rc<MockDriver>,
  /// Wrapped file handle.
  file: MockFile,
}

impl AsDriverFile<MockDriver> for MockFileHandle {
  fn driver(&self) -> &Rc<MockDriver> {
    &self.driver
  }

  fn driver_file(&self) -> &MockFile {
    &self.file
  }
}

/// Topology the driver contract never consults beyond the probe.
pub(super) struct MockTopo;

impl Topology for MockTopo {
  fn probe() -> IoResult<Self> {
    Ok(Self)
  }

  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &[]
  }

  fn pin_current(_cpu: &CpuInfo) -> IoResult<()> {
    Ok(())
  }

  fn pin_verify(_cpu: u16) -> bool {
    false
  }
}

/// Backend whose driver, wake channel and counters all belong to one thread.
pub(super) struct MockPlatform;

impl Platform for MockPlatform {
  type Topo = MockTopo;
  type Wake = MockWake;
  type Driver = MockDriver;

  fn probe_topo() -> IoResult<MockTopo> {
    MockTopo::probe()
  }

  fn new_driver(cfg: &DriverCfg) -> IoResult<(Rc<MockDriver>, MockWake)> {
    let log = Rc::new(MockLog {
      cfg: Cell::new(Some(*cfg)),
      ..MockLog::default()
    });
    let (tx, wake_rx) = mpsc::channel();
    let wake = MockWake { tx: tx.clone() };
    let driver = MockDriver {
      log,
      wake: MockWake { tx },
      wake_rx,
    };
    Ok((Rc::new(driver), wake))
  }
}

/// Static proof that the unbound handle crosses a thread by plain move.
const _: fn() = || {
  fn require_send<T: Send>() {}
  require_send::<<MockDriver as NetDriver>::UnboundSock>();
};

#[test]
fn driver_cfg_builder_round_trip() {
  let cfg = DriverCfg::new();
  assert_eq!(cfg, DriverCfg::default());
  assert_eq!(cfg.sq_cap, 256);
  assert_eq!(cfg.cq_mult, 2);
  assert_eq!(cfg.fixed_fd_cap, 0);
  assert!(cfg.submit_all);

  let full = cfg
    .with_sq_cap(4096)
    .with_cq_mult(8)
    .with_fixed_fd_cap(1024)
    .with_submit_all(false);
  assert_eq!(full.sq_cap, 4096);
  assert_eq!(full.cq_mult, 8);
  assert_eq!(full.fixed_fd_cap, 1024);
  assert!(!full.submit_all);
  // Builders take `self` by value, so the original keeps its defaults.
  assert_eq!(cfg, DriverCfg::new());
}

#[test]
fn sock_cfg_builder_round_trip() {
  let cfg = SockCfg::new();
  assert_eq!(cfg, SockCfg::default());
  assert!(!cfg.reuse_addr);
  assert!(!cfg.reuse_port);
  assert!(!cfg.nodelay);
  assert_eq!(cfg.snd_buf, None);
  assert_eq!(cfg.rcv_buf, None);
  assert_eq!(cfg.v6_only, None);

  let full = cfg
    .with_reuse_addr(true)
    .with_reuse_port(true)
    .with_nodelay(true)
    .with_snd_buf(Some(65_536))
    .with_rcv_buf(Some(131_072))
    .with_v6_only(Some(false));
  assert!(full.reuse_addr);
  assert!(full.reuse_port);
  assert!(full.nodelay);
  assert_eq!(full.snd_buf, Some(65_536));
  assert_eq!(full.rcv_buf, Some(131_072));
  assert_eq!(full.v6_only, Some(false));
  assert_eq!(cfg, SockCfg::new());
}

#[test]
fn domain_from_addr_matches_family() {
  let v4 = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 80);
  let v6 = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 443);
  assert_eq!(Domain::from_addr(v4), Domain::V4);
  assert_eq!(Domain::from_addr(v6), Domain::V6);
}

mod part2;

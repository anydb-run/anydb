//! Contract compilation and lifetime checks for extended openos substrate traits.

#[cfg(feature = "std")]
pub(super) use std::net::{TcpStream, UdpSocket};
pub(super) use std::{
  cell::UnsafeCell,
  future::Future,
  net::{Ipv4Addr, SocketAddr},
  pin::pin,
  rc::Rc,
  sync::atomic::{AtomicBool, AtomicU32, Ordering},
  task::{Context, Poll, Waker},
  time::Duration,
};

#[cfg(feature = "std")]
pub(super) use hio_trait::NetStdDriver;
pub(super) use hio_trait::{
  Advise, BufResult, BulkDirEntry, Cap, CpuInfo, DirEntry, DirEvent, DirEventKind, Domain,
  DriverCfg, DriverPair, ErrorKind, FileStat, FsBulkDirDriver, FsDriver, FsExtDriver, IoBuf,
  IoBufMut, IoDriver, IoError, IoResult, IoVecBuf, IoVecBufMut, MountEvent, MountEventKind,
  MountWatchDriver, NetDriver, NetExtDriver, OpenOpt, PathOwned, PathView, Platform,
  ProcExitStatus, ProcSignal, ProcSpawnDriver, RawPollKind, RawPollReady, ReactorKind, RemoteWake,
  SharedPark, ShmDriver, ShmRegion, Shutdown, SignalDriver, SignalKind, SignalSet, SignalSetIter,
  SockCfg, SockKeepAlive, SockType, SpawnOpt, SpawnedProc, StdioMode, SyncMode, SyncScope,
  Topology, TtyDriver, TtyInfo, UdsDriver, UdsHandlePassDriver, UiWakeAdapter, VolumeInfo,
  WaitOutcome, WatchDriver, WatchFilter,
};

#[derive(Clone)]
pub(super) struct DummyWake;

impl RemoteWake for DummyWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

#[expect(
  clippy::disallowed_types,
  reason = "test fixture verifying UiWakeAdapter Send+Sync signaling"
)]
pub(super) struct DummyUiWake(AtomicBool);

impl UiWakeAdapter for DummyUiWake {
  fn wake_ui(&self) {
    self.0.store(true, Ordering::Release);
  }
}

pub(super) struct DummyTopo;

impl Topology for DummyTopo {
  fn probe() -> IoResult<Self> {
    Ok(Self)
  }

  fn allowed_cpu_li(&self) -> &[CpuInfo] {
    &[]
  }

  fn pin_current(_cpu: &CpuInfo) -> IoResult<()> {
    Ok(())
  }

  fn pin_verify(_cpu_id: u16) -> bool {
    true
  }
}

pub(super) struct DummyDriver;

impl Platform for DummyDriver {
  type Topo = DummyTopo;
  type Wake = DummyWake;
  type Driver = Self;

  fn probe_topo() -> IoResult<Self::Topo> {
    Ok(DummyTopo)
  }

  fn new_driver(_cfg: &DriverCfg) -> IoResult<DriverPair<Self::Driver>> {
    Ok((Rc::new(Self), DummyWake))
  }
}

impl IoDriver for DummyDriver {
  type Wake = DummyWake;

  const CAP: Cap = Cap::new(ReactorKind::Mock).with_signal(
    SignalSet::SHUTDOWN
      .with(SignalKind::WindowResize)
      .with(SignalKind::Child),
  );

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, _timeout: Option<Duration>) -> IoResult<usize> {
    Ok(0)
  }

  fn raw_poll_handle(&self) -> Option<usize> {
    Some(42)
  }

  fn local_wake(&self) -> Self::Wake {
    DummyWake
  }
}

pub(super) struct DummyShm(UnsafeCell<Vec<u8>>);

impl ShmRegion for DummyShm {
  fn as_ptr(&self) -> *const u8 {
    // SAFETY: test-only single-thread access to the inner Vec buffer.
    unsafe { (*self.0.get()).as_ptr() }
  }

  fn as_mut_ptr(&self) -> *mut u8 {
    // SAFETY: test-only single-thread access to the inner Vec buffer.
    unsafe { (*self.0.get()).as_mut_ptr() }
  }

  fn len(&self) -> usize {
    // SAFETY: test-only single-thread access to the inner Vec buffer.
    unsafe { (*self.0.get()).len() }
  }
}

pub(super) struct DummyPark;

impl SharedPark for DummyPark {
  fn wait_u32(
    &self,
    _scope: SyncScope,
    atom: &AtomicU32,
    expected: u32,
    _timeout: Option<Duration>,
  ) -> IoResult<WaitOutcome> {
    if atom.load(Ordering::Acquire) != expected {
      return Ok(WaitOutcome::ValueMismatch);
    }
    Ok(WaitOutcome::TimedOut)
  }

  fn wake_one(&self, _scope: SyncScope, _atom: &AtomicU32) -> IoResult<()> {
    Ok(())
  }

  fn wake_all(&self, _scope: SyncScope, _atom: &AtomicU32) -> IoResult<()> {
    Ok(())
  }
}

impl ShmDriver for DummyDriver {
  type Shm = DummyShm;
  type RawHandle = u32;

  fn shm_create(&self, len: usize) -> IoResult<Self::Shm> {
    Ok(DummyShm(UnsafeCell::new(vec![0u8; len])))
  }

  unsafe fn shm_from_raw(&self, _raw: Self::RawHandle, len: usize) -> IoResult<Self::Shm> {
    Ok(DummyShm(UnsafeCell::new(vec![0u8; len])))
  }

  fn shm_raw_handle(&self, shm: &Self::Shm) -> Self::RawHandle {
    shm.len() as u32
  }
}

impl WatchDriver for DummyDriver {
  type DirWatch = u32;
  type WatchRawHandle = u32;

  fn dir_watch_open(&self, _path: PathView<'_>, _filter: WatchFilter) -> IoResult<Self::DirWatch> {
    Ok(1)
  }

  async fn dir_watch_next(
    &self,
    _watch: &Self::DirWatch,
    out_li: &mut Vec<DirEvent>,
  ) -> IoResult<usize> {
    out_li.push(DirEvent {
      kind: DirEventKind::Create,
      name: PathOwned::from("probe"),
    });
    Ok(1)
  }

  fn dir_watch_close(&self, _watch: Self::DirWatch) -> IoResult<()> {
    Ok(())
  }

  async fn proc_wait_exit(&self, _pid: u32) -> IoResult<ProcExitStatus> {
    Ok(ProcExitStatus::Exited(0))
  }

  async fn raw_fd_wait(
    &self,
    _handle: Self::WatchRawHandle,
    _kind: RawPollKind,
  ) -> IoResult<RawPollReady> {
    Ok(RawPollReady {
      readable: true,
      writable: false,
      hup: false,
      err: false,
    })
  }
}

pub(super) struct DummyFile;

impl FsDriver for DummyDriver {
  type File = DummyFile;

  async fn file_open(&self, _path: PathView<'_>, _opt: OpenOpt) -> IoResult<Self::File> {
    Ok(DummyFile)
  }

  async fn file_read_at<B: IoBufMut>(
    &self,
    _file: &Self::File,
    buf: B,
    _off: u64,
  ) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn file_write_at<B: IoBuf>(
    &self,
    _file: &Self::File,
    buf: B,
    _off: u64,
  ) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn file_sync(&self, _file: &Self::File, _mode: SyncMode) -> IoResult<()> {
    Ok(())
  }

  async fn file_set_len(&self, _file: &Self::File, _len: u64) -> IoResult<()> {
    Ok(())
  }

  async fn file_alloc(&self, _file: &Self::File, _off: u64, _len: u64) -> IoResult<()> {
    Ok(())
  }

  async fn file_advise(
    &self,
    _file: &Self::File,
    _off: u64,
    _len: u64,
    _mode: Advise,
  ) -> IoResult<()> {
    Ok(())
  }

  async fn file_stat(&self, _file: &Self::File) -> IoResult<FileStat> {
    Ok(FileStat::default())
  }

  async fn file_close(&self, _file: Self::File) -> IoResult<()> {
    Ok(())
  }

  async fn fs_stat(&self, _path: PathView<'_>) -> IoResult<FileStat> {
    Ok(FileStat::default())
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

  async fn fs_rename(&self, _src: PathView<'_>, _dst: PathView<'_>) -> IoResult<()> {
    Ok(())
  }

  async fn fs_sync_dir(&self, _path: PathView<'_>) -> IoResult<()> {
    Ok(())
  }

  async fn fs_read_dir(&self, _path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    Ok(Vec::new())
  }
}

impl FsExtDriver for DummyDriver {
  type RawHandle = i32;

  unsafe fn file_from_raw(&self, _raw: Self::RawHandle) -> IoResult<Self::File> {
    Ok(DummyFile)
  }

  async fn file_readv_at<B: IoVecBufMut>(
    &self,
    _file: &Self::File,
    buf: B,
    _off: u64,
  ) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn file_writev_at<B: IoVecBuf>(
    &self,
    _file: &Self::File,
    buf: B,
    _off: u64,
  ) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn file_try_lock_range(
    &self,
    _file: &Self::File,
    _off: u64,
    _len: u64,
    _exclusive: bool,
  ) -> IoResult<bool> {
    Ok(true)
  }

  async fn file_unlock_range(&self, _file: &Self::File, _off: u64, _len: u64) -> IoResult<()> {
    Ok(())
  }

  async fn fs_read_link(&self, _path: PathView<'_>) -> IoResult<PathOwned> {
    Ok(PathOwned::from("target"))
  }

  async fn fs_symlink(&self, _src: PathView<'_>, _dst: PathView<'_>) -> IoResult<()> {
    Ok(())
  }

  async fn fs_hard_link(&self, _src: PathView<'_>, _dst: PathView<'_>) -> IoResult<()> {
    Ok(())
  }

  async fn fs_set_time(
    &self,
    _path: PathView<'_>,
    _atime_ns: Option<i64>,
    _mtime_ns: Option<i64>,
  ) -> IoResult<()> {
    Ok(())
  }
}

impl FsBulkDirDriver for DummyDriver {
  async fn fs_read_dir_bulk(&self, _path: PathView<'_>) -> IoResult<Vec<BulkDirEntry>> {
    Ok(vec![BulkDirEntry {
      name: PathOwned::from("entry"),
      size: 64,
      mtime_ns: 1,
      birthtime_ns: Some(1),
      ino: 9,
      mode: 0o100_644,
      is_file: true,
      is_dir: false,
      is_symlink: false,
    }])
  }

  async fn fs_volume_info(&self, _path: PathView<'_>) -> IoResult<VolumeInfo> {
    Ok(VolumeInfo {
      case_insensitive: true,
      block_size: 4096,
      total_byte: 1024,
      avail_byte: 512,
    })
  }
}

pub(super) struct DummySock;

impl NetDriver for DummyDriver {
  type UnboundSock = ();
  type Sock = DummySock;
  type BufPool = ();
  type ManagedBuf = Vec<u8>;

  fn sock_open(&self, _domain: Domain, _ty: SockType, _cfg: &SockCfg) -> IoResult<()> {
    Ok(())
  }

  fn sock_adopt(&self, _unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    Ok(DummySock)
  }

  fn buf_pool_new(&self, _buf_cap: u16, _buf_len: u32) -> IoResult<()> {
    Ok(())
  }

  async fn sock_close(&self, _sock: Self::Sock) -> IoResult<()> {
    Ok(())
  }
}

#[cfg(feature = "std")]
impl NetStdDriver for DummyDriver {
  fn sock_from_std_tcp(&self, _sock: TcpStream) -> IoResult<Self::Sock> {
    Ok(DummySock)
  }

  fn sock_from_std_udp(&self, _sock: UdpSocket) -> IoResult<Self::Sock> {
    Ok(DummySock)
  }
}

impl NetExtDriver for DummyDriver {
  fn sock_keepalive(&self, _sock: &Self::Sock) -> IoResult<SockKeepAlive> {
    Ok(SockKeepAlive::default())
  }

  fn set_keepalive(&self, _sock: &Self::Sock, _cfg: SockKeepAlive) -> IoResult<()> {
    Ok(())
  }

  fn sock_linger(&self, _sock: &Self::Sock) -> IoResult<Option<Duration>> {
    Ok(None)
  }

  fn set_linger(&self, _sock: &Self::Sock, _dur: Option<Duration>) -> IoResult<()> {
    Ok(())
  }

  fn sock_broadcast(&self, _sock: &Self::Sock) -> IoResult<bool> {
    Ok(false)
  }

  fn set_broadcast(&self, _sock: &Self::Sock, _enabled: bool) -> IoResult<()> {
    Ok(())
  }

  fn sock_ip_ttl(&self, _sock: &Self::Sock) -> IoResult<u32> {
    Ok(64)
  }

  fn set_ip_ttl(&self, _sock: &Self::Sock, _ttl: u32) -> IoResult<()> {
    Ok(())
  }

  fn sock_join_multicast_v4(
    &self,
    _sock: &Self::Sock,
    _group: Ipv4Addr,
    _iface: Ipv4Addr,
  ) -> IoResult<()> {
    Ok(())
  }

  fn sock_leave_multicast_v4(
    &self,
    _sock: &Self::Sock,
    _group: Ipv4Addr,
    _iface: Ipv4Addr,
  ) -> IoResult<()> {
    Ok(())
  }

  fn sock_fionread(&self, _sock: &Self::Sock) -> IoResult<usize> {
    Ok(0)
  }

  async fn sock_recv_peek<B: IoBufMut>(&self, _sock: &Self::Sock, buf: B) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn udp_recv_vec_from<B: IoVecBufMut>(
    &self,
    _sock: &Self::Sock,
    buf: B,
  ) -> BufResult<(usize, SocketAddr), B> {
    (Ok((0, SocketAddr::from(([127, 0, 0, 1], 0)))), buf)
  }

  async fn udp_send_vec_to<B: IoVecBuf>(
    &self,
    _sock: &Self::Sock,
    buf: B,
    _addr: SocketAddr,
  ) -> BufResult<usize, B> {
    (Ok(0), buf)
  }
}

impl UdsDriver for DummyDriver {
  fn uds_bind(&self, _path: PathView<'_>) -> IoResult<Self::Sock> {
    Ok(DummySock)
  }

  fn uds_listen(&self, _sock: &Self::Sock, _backlog: i32) -> IoResult<()> {
    Ok(())
  }

  async fn uds_accept_unbound(&self, _listener: &Self::Sock) -> IoResult<Self::UnboundSock> {
    Ok(())
  }

  async fn uds_connect(&self, _path: PathView<'_>) -> IoResult<Self::Sock> {
    Ok(DummySock)
  }

  async fn uds_recv<B: IoBufMut>(&self, _sock: &Self::Sock, buf: B) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn uds_send<B: IoBuf>(&self, _sock: &Self::Sock, buf: B) -> BufResult<usize, B> {
    (Ok(0), buf)
  }

  async fn uds_shutdown(&self, _sock: &Self::Sock, _how: Shutdown) -> IoResult<()> {
    Ok(())
  }
}

impl UdsHandlePassDriver for DummyDriver {
  type RawHandle = i32;

  async fn uds_send_with_handle<B: IoBuf>(
    &self,
    _sock: &Self::Sock,
    buf: B,
    handle_li: &[Self::RawHandle],
  ) -> BufResult<usize, B> {
    (Ok(handle_li.len()), buf)
  }

  async fn uds_recv_with_handle<B: IoBufMut>(
    &self,
    _sock: &Self::Sock,
    buf: B,
    out_handle_li: &mut Vec<Self::RawHandle>,
  ) -> BufResult<usize, B> {
    out_handle_li.push(7);
    (Ok(1), buf)
  }
}

impl ProcSpawnDriver for DummyDriver {
  type RawHandle = i32;

  fn proc_spawn(
    &self,
    _program: PathView<'_>,
    opt: &SpawnOpt<'_>,
    inherit_li: &[Self::RawHandle],
  ) -> IoResult<SpawnedProc<Self::RawHandle>> {
    let pipe_in = matches!(opt.stdin, StdioMode::Pipe).then_some(10);
    let _ = inherit_li.len();
    Ok(SpawnedProc {
      pid: 99,
      stdin: pipe_in,
      stdout: None,
      stderr: None,
    })
  }

  fn proc_kill(&self, _pid: u32, _sig: ProcSignal) -> IoResult<()> {
    Ok(())
  }
}

impl TtyDriver for DummyDriver {
  type RawHandle = i32;
  type RawGuard = ();

  fn tty_info(&self, _handle: Self::RawHandle) -> IoResult<TtyInfo> {
    Ok(TtyInfo {
      is_tty: true,
      col: 120,
      row: 40,
    })
  }

  fn tty_set_raw(&self, _handle: Self::RawHandle) -> IoResult<Self::RawGuard> {
    Ok(())
  }
}

impl MountWatchDriver for DummyDriver {
  type MountWatch = u32;

  fn mount_watch_open(&self) -> IoResult<Self::MountWatch> {
    Ok(1)
  }

  async fn mount_watch_next(
    &self,
    _watch: &Self::MountWatch,
    out_li: &mut Vec<MountEvent>,
  ) -> IoResult<usize> {
    out_li.push(MountEvent {
      kind: MountEventKind::Mounted,
      mount_point: PathOwned::from("/"),
      fs_type: String::from("apfs"),
      vol_info: VolumeInfo::default(),
    });
    Ok(1)
  }

  fn mount_watch_close(&self, _watch: Self::MountWatch) -> IoResult<()> {
    Ok(())
  }

  async fn mount_list(&self) -> IoResult<Vec<MountEvent>> {
    Ok(vec![MountEvent {
      kind: MountEventKind::Mounted,
      mount_point: PathOwned::from("/"),
      fs_type: String::from("apfs"),
      vol_info: VolumeInfo::default(),
    }])
  }
}

impl SignalDriver for DummyDriver {
  type Signal = u32;

  fn signal_open(&self, set: SignalSet) -> IoResult<Self::Signal> {
    Ok(set.raw() as u32)
  }

  async fn signal_next(&self, sig: &Self::Signal) -> IoResult<SignalKind> {
    SignalSet::from_raw(*sig as u16)
      .first()
      .ok_or_else(|| IoError::new(ErrorKind::InvalidInput))
  }
}

/// Polls an immediately-ready future once without an external runtime.
pub(super) fn poll_ready<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("dummy future must be ready immediately"),
  }
}

#[test]
fn ext_traits_compile_and_filter_bitmask() {
  let drv = DummyDriver;
  assert_eq!(drv.raw_poll_handle(), Some(42));

  #[expect(
    clippy::disallowed_types,
    reason = "test fixture verifying UiWakeAdapter signaling"
  )]
  let ui = DummyUiWake(AtomicBool::new(false));
  ui.wake_ui();
  assert!(ui.0.load(Ordering::Acquire));

  let filter = WatchFilter::CREATE | WatchFilter::RENAME;
  assert!(filter.contains_create());
  assert!(filter.contains_rename());
  assert!(!filter.contains_write());
  assert_eq!(WatchFilter::from_raw(u32::MAX), WatchFilter::ALL);

  let atom = AtomicU32::new(5);
  let park = DummyPark;
  assert_eq!(
    park
      .wait_u32(SyncScope::CrossProcessShared, &atom, 6, None)
      .expect("mismatch"),
    WaitOutcome::ValueMismatch
  );
  assert_eq!(
    park
      .wait_u32(
        SyncScope::ProcessLocal,
        &atom,
        5,
        Some(Duration::from_millis(1))
      )
      .expect("timeout"),
    WaitOutcome::TimedOut
  );

  let shm = drv.shm_create(64).expect("shm");
  assert_eq!(shm.len(), 64);
  assert!(!shm.is_empty());
  assert_eq!(drv.shm_raw_handle(&shm), 64);

  let opt = SpawnOpt::new()
    .with_stdin(StdioMode::Pipe)
    .with_stdout(StdioMode::Inherit);
  let child = drv
    .proc_spawn(PathView::new(b"/bin/echo"), &opt, &[3])
    .expect("spawn");
  assert_eq!(child.pid, 99);
  assert_eq!(child.stdin, Some(10));
  drv
    .proc_kill(child.pid, ProcSignal::Suspend)
    .expect("suspend");
  drv
    .proc_kill(child.pid, ProcSignal::Resume)
    .expect("resume");
  drv
    .proc_kill(child.pid, ProcSignal::Terminate)
    .expect("kill");

  let mwatch = drv.mount_watch_open().expect("mount watch open");
  let mut mount_ev_li = Vec::new();
  let mount_cnt = poll_ready(drv.mount_watch_next(&mwatch, &mut mount_ev_li)).expect("mount next");
  assert_eq!(mount_cnt, 1);
  assert_eq!(mount_ev_li[0].kind, MountEventKind::Mounted);
  drv.mount_watch_close(mwatch).expect("mount watch close");
  let mounted = poll_ready(drv.mount_list()).expect("mount list");
  assert_eq!(mounted.len(), 1);

  let info = drv.tty_info(0).expect("tty");
  assert!(info.is_tty);
  assert_eq!((info.col, info.row), (120, 40));
  drv.tty_set_raw(0).expect("raw mode");
}

mod part2;

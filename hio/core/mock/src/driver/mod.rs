//! Completion-based event loop driver of the chaos backend.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  io,
  net::SocketAddr,
  path::PathBuf,
  ptr,
  rc::Rc,
  task::{Poll, Waker},
  thread::{self, Thread},
  time::Duration,
};

use hio_exec::advance_current_time;
use hio_slab::{PagedSlab, SlotKey};
use hio_trait::{
  Advise, Cap, CoreId, DirEntry, DriverCfg, ErrorKind, FileStat, IoError, IoResult, IoSliceMutRaw,
  IoSliceRaw, OpenOpt, PathOwned, ReactorKind, SetLen, Shutdown, SignalKind, SignalSet,
  TXT_FOREIGN_SIGNAL, Topology, UdpPktMeta, foreign_handle,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  chaos::{ChaosCfg, ChaosEngine, ChaosStat},
  clock::MockClock,
  error::err,
  ext::{ExtChaosCfg, ExtChaosStat},
  fs::MockFs,
  mount::MountState,
  net as net_mod,
  net::{MockNet, MockSock, MockUnboundSock},
  proc::ProcState,
  shm::ShmState,
  signal::{MockSignal, SignalState},
  tty::TtyState,
  wake::{MockWake, next_driver_id, register, take_wake_record},
  watch::WatchState,
};

mod driver_ops;
mod fs;
mod fut;
mod inner;
mod inner_op;
mod inner_poll;
mod net;
mod platform;
mod signal;
mod tcp;
mod udp;
mod uds;

pub(crate) use fut::wake_all;
pub use platform::MockPlatform;

/// An operation was abandoned before it completed.
const TXT_CANCELED: &str = "operation abandoned";
/// A buffered future was polled after it had already completed.
const TXT_POLLED_TWICE: &str = "buffered future polled after completion";
/// A completion carried a payload of the wrong shape.
const TXT_INVALID_DATA: &str = "completion payload does not match the operation";

/// Capabilities of the default mock backend.
///
/// The mock mirrors every feature so tests can exercise a capability without a
/// host kernel that implements it.
const MOCK_CAP: Cap = Cap::new(ReactorKind::Mock)
  .with_direct_io(true)
  .with_fixed_fd(true)
  .with_fixed_buf(true)
  .with_send_file(true)
  .with_uds_pass(true)
  .with_shm(true)
  .with_watch(true)
  .with_mount_watch(true)
  .with_proc_spawn(true)
  .with_tty(true)
  .with_signal(SignalSet::ALL);

/// Builds the payload-mismatch error.
#[inline]
fn invalid_data() -> IoError {
  err(io::ErrorKind::InvalidData, TXT_INVALID_DATA)
}

/// Builds the abandoned-operation error.
#[inline]
fn interrupted() -> IoError {
  err(io::ErrorKind::Interrupted, TXT_CANCELED)
}

/// Operation requested from the mock backend.
pub(crate) enum OpData {
  Open {
    path: PathBuf,
    opt: OpenOpt,
  },
  Read {
    file_id: u64,
    off: u64,
  },
  Write {
    file_id: u64,
    off: u64,
  },
  Sync {
    file_id: u64,
  },
  SetLen {
    file_id: u64,
    len: u64,
  },
  Alloc {
    file_id: u64,
    off: u64,
    len: u64,
  },
  Advise {
    file_id: u64,
    off: u64,
    len: u64,
    mode: Advise,
  },
  StatFile {
    file_id: u64,
  },
  StatPath {
    path: PathBuf,
  },
  Mkdir {
    path: PathBuf,
  },
  MkdirAll {
    path: PathBuf,
  },
  Unlink {
    path: PathBuf,
  },
  Rmdir {
    path: PathBuf,
  },
  Rename {
    src: PathBuf,
    dst: PathBuf,
  },
  SyncDir {
    path: PathBuf,
  },
  ReadDir {
    path: PathBuf,
  },
  Accept {
    ep_id: u64,
  },
  ConnectTcp {
    ep_id: u64,
    addr: SocketAddr,
  },
  ConnectUds {
    ep_id: u64,
    path: PathBuf,
  },
  Recv {
    ep_id: u64,
  },
  RecvVec {
    ep_id: u64,
    slice_li: Vec<IoSliceMutRaw>,
  },
  Send {
    ep_id: u64,
  },
  SendVec {
    ep_id: u64,
    slice_li: Vec<IoSliceRaw>,
  },
  SendZc {
    ep_id: u64,
  },
  Shutdown {
    ep_id: u64,
    how: Shutdown,
  },
  UdpRecv {
    ep_id: u64,
  },
  UdpRecvConnected {
    ep_id: u64,
  },
  UdpRecvBatch {
    ep_id: u64,
    slice_li: Vec<IoSliceMutRaw>,
  },
  UdpSend {
    ep_id: u64,
    addr: SocketAddr,
  },
  UdpSendBatch {
    ep_id: u64,
    slice_li: Vec<IoSliceRaw>,
    addr_li: Vec<SocketAddr>,
  },
  UdpSendGso {
    ep_id: u64,
    addr: SocketAddr,
    seg_size: u16,
  },
  SendFile {
    file_id: u64,
    ep_id: u64,
    off: u64,
  },
  FileReadVec {
    file_id: u64,
    off: u64,
    slice_li: Vec<IoSliceMutRaw>,
  },
  FileWriteVec {
    file_id: u64,
    off: u64,
    slice_li: Vec<IoSliceRaw>,
  },
  FileTryLock {
    file_id: u64,
    off: u64,
    len: u64,
    exclusive: bool,
  },
  FileUnlock {
    file_id: u64,
    off: u64,
    len: u64,
  },
  ReadLink {
    path: PathBuf,
  },
  Symlink {
    src: PathBuf,
    dst: PathBuf,
  },
  HardLink {
    src: PathBuf,
    dst: PathBuf,
  },
  SetTime {
    path: PathBuf,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  },
  ReadDirBulk {
    path: PathBuf,
  },
  VolumeInfo {
    path: PathBuf,
  },
  RecvPeek {
    ep_id: u64,
  },
  UdpRecvVec {
    ep_id: u64,
    slice_li: Vec<IoSliceMutRaw>,
  },
  UdpSendVec {
    ep_id: u64,
    addr: SocketAddr,
    slice_li: Vec<IoSliceRaw>,
  },
  UdsSendHandle {
    ep_id: u64,
    handle_li: Vec<u64>,
  },
  UdsRecvHandle {
    ep_id: u64,
  },
}

impl OpData {
  /// Whether a short-transfer fault may truncate this operation.
  fn is_transfer(&self) -> bool {
    matches!(
      self,
      Self::Read { .. }
        | Self::Write { .. }
        | Self::FileReadVec { .. }
        | Self::FileWriteVec { .. }
        | Self::Recv { .. }
        | Self::RecvVec { .. }
        | Self::Send { .. }
        | Self::SendVec { .. }
        | Self::SendZc { .. }
        | Self::SendFile { .. }
    )
  }

  /// Whether the op writes stream bytes and can hit the pipe high-water mark.
  fn is_stream_write(&self) -> bool {
    matches!(
      self,
      Self::Send { .. } | Self::SendZc { .. } | Self::SendVec { .. } | Self::SendFile { .. }
    )
  }
}

/// Payload produced by a completed operation.
pub(crate) enum OpDone {
  Unit,
  Bool(bool),
  Len(usize),
  File(u64),
  Stat(FileStat),
  Entry(Vec<DirEntry>),
  BulkEntry(Vec<hio_trait::BulkDirEntry>),
  VolInfo(hio_trait::VolumeInfo),
  Link(PathOwned),
  Accept(u64, SocketAddr),
  RecvFrom(UdpPktMeta),
  Batch(Vec<UdpPktMeta>),
  Pass(usize, Vec<u64>),
}

impl OpDone {
  /// Narrows the payload to a unit result.
  pub(crate) fn into_unit(self) -> IoResult<()> {
    match self {
      Self::Unit => Ok(()),
      _ => Err(invalid_data()),
    }
  }

  /// Narrows the payload to a boolean result.
  pub(crate) fn into_bool(self) -> IoResult<bool> {
    match self {
      Self::Bool(v) => Ok(v),
      _ => Err(invalid_data()),
    }
  }

  /// Narrows the payload to a file handle.
  fn into_file(self) -> IoResult<u64> {
    match self {
      Self::File(id) => Ok(id),
      _ => Err(invalid_data()),
    }
  }

  /// Narrows the payload to file metadata.
  fn into_stat(self) -> IoResult<FileStat> {
    match self {
      Self::Stat(stat) => Ok(stat),
      _ => Err(invalid_data()),
    }
  }

  /// Narrows the payload to a directory listing.
  fn into_entry(self) -> IoResult<Vec<DirEntry>> {
    match self {
      Self::Entry(entry_li) => Ok(entry_li),
      _ => Err(invalid_data()),
    }
  }

  /// Narrows the payload to a bulk directory listing.
  pub(crate) fn into_bulk_entry(self) -> IoResult<Vec<hio_trait::BulkDirEntry>> {
    match self {
      Self::BulkEntry(entry_li) => Ok(entry_li),
      _ => Err(invalid_data()),
    }
  }

  /// Narrows the payload to volume capability info.
  pub(crate) fn into_vol_info(self) -> IoResult<hio_trait::VolumeInfo> {
    match self {
      Self::VolInfo(info) => Ok(info),
      _ => Err(invalid_data()),
    }
  }

  /// Narrows the payload to a symbolic link target.
  pub(crate) fn into_link(self) -> IoResult<PathOwned> {
    match self {
      Self::Link(target) => Ok(target),
      _ => Err(invalid_data()),
    }
  }

  /// Narrows the payload to an accepted endpoint and its peer address.
  fn into_accept(self) -> IoResult<(u64, SocketAddr)> {
    match self {
      Self::Accept(ep_id, addr) => Ok((ep_id, addr)),
      _ => Err(invalid_data()),
    }
  }

  /// Narrows the payload to a byte count.
  fn into_len(self) -> IoResult<u64> {
    match self {
      // Widening: `usize` is at most 64 bits wide, so no byte is lost here.
      Self::Len(len) => Ok(len as u64),
      _ => Err(invalid_data()),
    }
  }
}

/// One submitted operation waiting for its completion.
struct PendingOp {
  key: SlotKey,
  data: OpData,
  ptr: *mut u8,
  len: usize,
  due_ns: u64,
  canceled: bool,
}

/// Zero-copy notification waiting for its second completion.
struct PendingNotif {
  key: SlotKey,
  ptr: *const u8,
  len: usize,
  due_ns: u64,
}

/// Late completion injected for a generation that may have been recycled.
struct PendingStale {
  key: SlotKey,
  due_ns: u64,
}

/// Payload stored beside a slot until its future harvests it.
type SideResult = IoResult<OpDone>;

/// State shared by the driver and every future it created.
pub(crate) struct MockInner {
  driver_id: u64,
  owner_thread: Thread,
  cfg: DriverCfg,
  slab: PagedSlab,
  pub(crate) chaos: ChaosEngine,
  pub(crate) ext_cfg: ExtChaosCfg,
  pub(crate) ext_stat: ExtChaosStat,
  clock: MockClock,
  pub(crate) fs: MockFs,
  pub(crate) net: MockNet,
  /// Endpoints released by unbound handles dropped on any thread.
  unadopted: net_mod::ReleaseQueue,
  staged_sq: VecDeque<PendingOp>,
  in_flight_li: Vec<PendingOp>,
  /// Maps the key of every entry of `in_flight_li` to its list index, so the
  /// completion loop resolves a candidate without a linear scan.
  op_pos_map: HashMap<SlotKey, usize>,
  notif_li: Vec<PendingNotif>,
  stale_li: Vec<PendingStale>,
  side_res_map: HashMap<SlotKey, SideResult>,
  /// Tasks parked on a stream or idle-batch readiness wait.
  read_waker_li: Vec<Waker>,
  pub(crate) signal: SignalState,
  pub(crate) watch: WatchState,
  pub(crate) mount: MountState,
  pub(crate) shm: ShmState,
  pub(crate) proc: ProcState,
  pub(crate) tty: TtyState,
  /// Accept failures a test injects, handed out before the fabric is consulted.
  pub(crate) accept_err_li: VecDeque<IoError>,
}

/// Completion-based event loop of the chaos backend.
pub struct MockDriver {
  pub(crate) inner: Rc<RefCell<MockInner>>,
  cap: Cell<Cap>,
}

impl MockDriver {
  /// Creates a calm driver together with its wake handle.
  pub fn new(cfg: &DriverCfg) -> IoResult<(Rc<Self>, MockWake)> {
    Self::with_cap(cfg, MOCK_CAP)
  }

  /// Creates a driver with an explicit chaos configuration.
  pub fn with_chaos(cfg: &DriverCfg, chaos: ChaosCfg) -> IoResult<(Rc<Self>, MockWake)> {
    Self::build(cfg, chaos, MOCK_CAP)
  }

  /// Creates a calm driver reporting `cap` as its effective capabilities.
  ///
  /// A test injects any capability combination here, including one no host
  /// backend provides, and the layers above then take the matching path.
  pub fn with_cap(cfg: &DriverCfg, cap: Cap) -> IoResult<(Rc<Self>, MockWake)> {
    Self::build(cfg, ChaosCfg::default(), cap)
  }

  /// Creates a driver from one chaos configuration and capability value.
  fn build(cfg: &DriverCfg, chaos: ChaosCfg, cap: Cap) -> IoResult<(Rc<Self>, MockWake)> {
    // Reject a geometry no backend can honour before touching the thread-local
    // driver id and wake registry, matching every host backend.
    cfg
      .validate()
      .map_err(|_| IoError::invalid_input("invalid driver configuration"))?;
    let driver_id = next_driver_id();
    let owner_thread = thread::current();
    register(driver_id);
    let pipe_cap = chaos.pipe_cap;
    let mut inner = MockInner {
      driver_id,
      owner_thread: owner_thread.clone(),
      cfg: *cfg,
      slab: PagedSlab::new(),
      chaos: ChaosEngine::new(chaos),
      ext_cfg: ExtChaosCfg::default(),
      ext_stat: ExtChaosStat::default(),
      clock: MockClock::new(),
      fs: MockFs::new(),
      net: MockNet::new(pipe_cap),
      unadopted: net_mod::new_release_queue(),
      staged_sq: VecDeque::new(),
      in_flight_li: Vec::new(),
      op_pos_map: HashMap::new(),
      notif_li: Vec::new(),
      stale_li: Vec::new(),
      side_res_map: HashMap::new(),
      read_waker_li: Vec::new(),
      signal: SignalState::default(),
      watch: WatchState::new(),
      mount: MountState::new(),
      shm: ShmState::new(),
      proc: ProcState::new(),
      tty: TtyState::default(),
      accept_err_li: VecDeque::new(),
    };
    // The internal gates mirror the reported capability, so a caller that reads
    // `cap()` never sees a promise the file or signal layer does not honour.
    inner.fs.set_direct_io(cap.direct_io);
    inner.signal.set_supported(cap.signal);
    let driver = Rc::new(Self {
      inner: Rc::new(RefCell::new(inner)),
      cap: Cell::new(cap),
    });
    let wake = MockWake::new(driver_id, owner_thread);
    Ok((driver, wake))
  }

  /// Replaces the effective capabilities reported by this driver.
  ///
  /// The file and signal gates follow the replacement, so the promises read
  /// through [`hio_trait::IoDriver::cap`] and the behaviour of the layers agree.
  pub fn set_cap(&self, cap: Cap) {
    self.cap.set(cap);
    let mut inner = self.inner.borrow_mut();
    inner.fs.set_direct_io(cap.direct_io);
    inner.signal.set_supported(cap.signal);
  }

  /// Identifier of this driver inside its owning thread.
  #[inline]
  pub(crate) fn driver_id(&self) -> u64 {
    self.inner.borrow().driver_id
  }

  /// Snapshot of the chaos counters.
  pub fn chaos_stat(&self) -> ChaosStat {
    self.inner.borrow().chaos.stat
  }

  /// Caps datagram size, mirroring a host's maximum datagram setting.
  ///
  /// A send above `max` fails with [`hio_trait::ErrorKind::MessageTooLong`]; a
  /// zero removes the cap.
  pub fn set_udp_max_dgram(&self, max: usize) {
    self.inner.borrow_mut().net.set_udp_max_dgram(max);
  }

  /// Current simulated time.
  pub fn now_ns(&self) -> u64 {
    self.inner.borrow().clock.now_ns()
  }

  /// Advances the simulated clock by `dur`.
  pub fn advance_clock(&self, dur: Duration) {
    let now_ns = {
      let mut inner = self.inner.borrow_mut();
      inner.clock.advance(dur);
      inner.clock.now_ns()
    };
    advance_current_time(now_ns);
  }

  /// Flushes the staged queue and runs one loop step.
  pub fn tick(&self) -> usize {
    let (done_cnt, waker_li) = self.inner.borrow_mut().tick();
    wake_all(waker_li);
    done_cnt
  }

  /// Number of slots currently owned by an operation.
  pub fn live_slot_cnt(&self) -> usize {
    self.inner.borrow().slab.live_slot_cnt()
  }

  /// Number of endpoints currently registered in the network fabric.
  pub fn live_ep_cnt(&self) -> usize {
    self.inner.borrow().net.live_ep_cnt()
  }

  /// Number of live raw-readiness wait slots; zero means no leaked slot.
  pub fn raw_wait_slot_cnt(&self) -> usize {
    self.inner.borrow().watch.raw_slot_cnt()
  }

  /// Length of the file-handle table; open/close cycles reuse freed slots.
  pub fn handle_table_len(&self) -> usize {
    self.inner.borrow().fs.handle_li.len()
  }

  /// Number of inodes still referenced by the tree or an open handle.
  pub fn inode_cnt(&self) -> usize {
    self.inner.borrow().fs.inode_map.len()
  }

  /// Number of 4KB pages currently allocated.
  pub fn live_page_cnt(&self) -> usize {
    self.inner.borrow().slab.live_page_cnt()
  }

  /// Generation floor of the slot table.
  pub fn slab_gen_floor(&self) -> u32 {
    self.inner.borrow().slab.gen_floor()
  }

  /// Pages returned to the allocator so far.
  pub fn reclaim_idle_cnt(&self) -> usize {
    self.inner.borrow().chaos.stat.reclaim_page_cnt as usize
  }

  /// Selects whether unbuffered opens are accepted.
  ///
  /// The reported [`Cap::direct_io`] follows the selection, so the two views of
  /// the capability cannot drift apart.
  pub fn set_direct_io(&self, enabled: bool) {
    self.inner.borrow_mut().fs.set_direct_io(enabled);
    let mut cap = self.cap.get();
    cap.direct_io = enabled;
    self.cap.set(cap);
  }

  /// Replaces the signal kinds the backend reports as supported.
  ///
  /// The reported [`Cap::signal`] follows the replacement, so the two views of
  /// the capability cannot drift apart.
  pub fn set_signal_cap(&self, set: SignalSet) {
    self.inner.borrow_mut().signal.set_supported(set);
    let mut cap = self.cap.get();
    cap.signal = set;
    self.cap.set(cap);
  }

  /// Delivers `kind` to every watch covering it and wakes their tasks.
  pub fn inject_signal(&self, kind: SignalKind) {
    let waker_li = self.inner.borrow_mut().signal.inject(kind);
    wake_all(waker_li);
  }

  /// Delivers an error to every watch covering `kind` and wakes their tasks.
  pub fn inject_signal_err(&self, kind: SignalKind, err_kind: io::ErrorKind) {
    let waker_li = self.inner.borrow_mut().signal.inject_err(kind, err_kind);
    wake_all(waker_li);
  }

  /// Queues one accept failure consumed by the next accept on this driver.
  ///
  /// The listener is not touched, so the failure exercises the transient
  /// accept path exactly like a kernel error bubbling out of `accept`.
  pub fn inject_accept_err(&self, kind: ErrorKind) {
    self
      .inner
      .borrow_mut()
      .accept_err_li
      .push_back(IoError::new(kind));
  }

  /// Union of the kinds covered by every live watch handle.
  pub fn signal_armed_set(&self) -> SignalSet {
    self.inner.borrow().signal.armed_set()
  }

  /// Whether `sig` was opened by this driver.
  fn owns(&self, sig: &MockSignal) -> bool {
    sig
      .upgrade()
      .is_some_and(|inner| Rc::ptr_eq(&inner, &self.inner))
  }

  /// Polls one watch handle, borrowing the shared state for the poll only.
  ///
  /// The returned waker is the one the slot retired and must be dropped by the
  /// caller once this borrow ends.
  fn poll_signal_next(
    &self,
    sig: &MockSignal,
    waker: &Waker,
  ) -> (Poll<IoResult<SignalKind>>, Option<Waker>) {
    if sig.closed.get() {
      return (Poll::Ready(Err(IoError::closed())), None);
    }
    if !self.owns(sig) {
      return (Poll::Ready(Err(foreign_handle(TXT_FOREIGN_SIGNAL))), None);
    }
    self.inner.borrow_mut().signal.poll_next(sig.key, waker)
  }

  /// Drops the waker of a cancelled await when the slot still holds it.
  fn clear_signal_waker(&self, sig: &MockSignal, own: &Waker) {
    if !self.owns(sig) {
      return;
    }
    let mut inner = self.inner.borrow_mut();
    let stale = inner.signal.clear_waker(sig.key, own);
    drop(inner);
    drop(stale);
  }

  /// Reads and resets the local wake counter.
  pub fn take_wake_cnt(&self) -> usize {
    take_wake_record(self.driver_id()).0
  }

  /// Reads and resets the wake counter together with the last source core.
  pub fn take_wake_record(&self) -> (usize, Option<CoreId>) {
    take_wake_record(self.driver_id())
  }
}

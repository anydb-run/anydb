//! Asynchronous durable storage trait, `hio` filesystem WAL/checkpoint log, and suspendable test log.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::{Future, poll_fn},
  io::{Error as StdIoError, ErrorKind},
  mem::take,
  path::{Path, PathBuf},
  rc::Rc,
  task::{Poll, Waker},
};

use hio_trait::{FsDriver, IntoPathView, OpenOpt, SyncMode};
use quepaxa_io::{ConsensusErr, PersistRecord};

use crate::{
  codec::{decode_checkpoint, decode_wal_stream, encode_frame},
  error::{DriverErr, DriverResult},
  spool::{
    FsSnapSpoolStore, MemSnapSpoolStore, SNAP_TMP_DIR, SnapSpoolStore, cleanup_snap_tmp_dir,
  },
};

const CKPT_FILE: &str = "checkpoint.bin";
const CKPT_TMP_FILE: &str = "checkpoint.tmp";
const WAL_FILE: &str = "wal.log";
const READ_CHUNK_BYTE: usize = 64 * 1024;

/// Asynchronous per-core durable write-ahead log and atomic checkpoint store.
pub trait DurableLog {
  /// Static snapshot temporary spool backend paired with this durable log.
  type Spool: SnapSpoolStore;

  /// Loads all durable records starting from the latest verified checkpoint.
  fn load(&mut self) -> impl Future<Output = DriverResult<Vec<PersistRecord>>>;

  /// Appends an incremental batch durably before any dependent reply is sent.
  fn append_batch(&mut self, records: &[PersistRecord]) -> impl Future<Output = DriverResult<()>>;

  /// Atomically replaces the checkpoint with `records` and truncates older WAL entries.
  fn replace_checkpoint(
    &mut self,
    records: &[PersistRecord],
  ) -> impl Future<Output = DriverResult<()>>;

  /// Returns the static asynchronous snapshot temporary spool paired with this log.
  fn snap_spool(&self) -> Self::Spool;
}

/// Validates every embedded snapshot checksum before writing to durable storage.
pub(crate) fn verify_records_snapshots(records: &[PersistRecord]) -> DriverResult<()> {
  for rec in records {
    if let PersistRecord::Snapshot(snap) = rec
      && !snap.verify()
    {
      return Err(DriverErr::CorruptSnapshot);
    }
  }
  Ok(())
}

pub(crate) fn map_io(err: impl Into<StdIoError>) -> DriverErr {
  DriverErr::Io(err.into().to_string().into())
}

pub(crate) async fn stat_exists<D: FsDriver>(driver: &D, path: &Path) -> DriverResult<bool> {
  match driver.fs_stat(path.into_path_view()).await {
    Ok(_) => Ok(true),
    Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
    Err(err) => Err(map_io(err)),
  }
}

async fn read_file_all<D: FsDriver>(driver: &D, file: &D::File) -> DriverResult<Vec<u8>> {
  let stat = driver.file_stat(file).await.map_err(map_io)?;
  let hint = usize::try_from(stat.size)
    .map_err(|_| DriverErr::CorruptRecord("durable file size overflows usize".into()))?;
  let mut out = Vec::with_capacity(hint);
  let mut chunk = Vec::with_capacity(READ_CHUNK_BYTE);
  let mut off = 0_u64;
  loop {
    chunk.clear();
    let (res, returned) = driver.file_read_at(file, chunk, off).await;
    chunk = returned;
    let n = res.map_err(map_io)?;
    if n == 0 {
      return Ok(out);
    }
    out.extend_from_slice(&chunk[..n]);
    off = off.saturating_add(n as u64);
  }
}

pub(crate) async fn write_all_at<D: FsDriver>(
  driver: &D,
  file: &D::File,
  mut buf: Vec<u8>,
  mut off: u64,
) -> DriverResult<()> {
  while !buf.is_empty() {
    let (res, returned) = driver.file_write_at(file, buf, off).await;
    let n = res.map_err(map_io)?;
    if n == 0 {
      return Err(DriverErr::Io("short write of zero bytes".into()));
    }
    off = off.saturating_add(n as u64);
    if n >= returned.len() {
      break;
    }
    buf = returned[n..].to_vec();
  }
  Ok(())
}

/// Asynchronous `hio_trait::FsDriver`-backed WAL and atomic checkpoint store.
///
/// Keeps the active `wal.log` descriptor open across incremental `append_batch` calls
/// without blocking the per-core event loop, and self-fences on any post-rename error.
pub struct HioFsDurableLog<D: FsDriver> {
  driver: Rc<D>,
  dir: PathBuf,
  wal_file: Option<D::File>,
  wal_len: u64,
  epoch: u64,
  loaded: bool,
  fenced: bool,
}

struct PersistCancelFence<'a, D: FsDriver> {
  fenced: &'a mut bool,
  driver: &'a D,
  tmp_file: Option<D::File>,
  armed: bool,
}

impl<'a, D: FsDriver> PersistCancelFence<'a, D> {
  #[inline]
  fn new(fenced: &'a mut bool, driver: &'a D) -> Self {
    Self {
      fenced,
      driver,
      tmp_file: None,
      armed: true,
    }
  }

  #[inline]
  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<D: FsDriver> Drop for PersistCancelFence<'_, D> {
  fn drop(&mut self) {
    if self.armed {
      *self.fenced = true;
      if let Some(file) = self.tmp_file.take() {
        self.driver.file_drop(file);
      }
    }
  }
}

/// Platform-default asynchronous durable log specialized onto [`hio::PlatDriver`].
pub type FsDurableLog = HioFsDurableLog<hio::PlatDriver>;

impl<D: FsDriver> Drop for HioFsDurableLog<D> {
  fn drop(&mut self) {
    if let Some(file) = self.wal_file.take() {
      self.driver.file_drop(file);
    }
  }
}

impl<D: FsDriver> HioFsDurableLog<D> {
  /// Opens or initializes a witness log directory on `driver`, keeping `wal.log` open.
  pub async fn open(driver: Rc<D>, dir: PathBuf) -> DriverResult<Self> {
    driver
      .fs_mkdir_all(dir.as_path().into_path_view())
      .await
      .map_err(map_io)?;

    let tmp_path = dir.join(CKPT_TMP_FILE);
    if stat_exists(&*driver, &tmp_path).await? {
      driver
        .fs_unlink(tmp_path.as_path().into_path_view())
        .await
        .map_err(map_io)?;
      driver
        .fs_sync_dir(dir.as_path().into_path_view())
        .await
        .map_err(map_io)?;
    }

    cleanup_snap_tmp_dir(&*driver, &dir).await?;

    let wal_path = dir.join(WAL_FILE);
    let wal_existed = stat_exists(&*driver, &wal_path).await?;
    let wal_opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create(!wal_existed);
    let wal_file = driver
      .file_open(wal_path.as_path().into_path_view(), wal_opt)
      .await
      .map_err(map_io)?;
    if !wal_existed && let Err(err) = driver.fs_sync_dir(dir.as_path().into_path_view()).await {
      driver.file_drop(wal_file);
      return Err(map_io(err));
    }

    Ok(Self {
      driver,
      dir,
      wal_file: Some(wal_file),
      wal_len: 0,
      epoch: 0,
      loaded: false,
      fenced: false,
    })
  }

  /// Returns the current checkpoint epoch tag.
  pub const fn epoch(&self) -> u64 {
    self.epoch
  }

  /// Returns `true` when a fatal persistence failure permanently fenced this log.
  pub const fn is_fenced(&self) -> bool {
    self.fenced
  }

  /// Returns the path of the atomic checkpoint file.
  pub fn checkpoint_path(&self) -> PathBuf {
    self.dir.join(CKPT_FILE)
  }

  /// Returns the path of the write-ahead log file.
  pub fn wal_path(&self) -> PathBuf {
    self.dir.join(WAL_FILE)
  }

  /// Asynchronously closes the persistent WAL file handle.
  pub async fn close(mut self) -> DriverResult<()> {
    if let Some(file) = self.wal_file.take() {
      self.driver.file_close(file).await.map_err(map_io)?;
    }
    Ok(())
  }
}

impl HioFsDurableLog<hio::PlatDriver> {
  /// Opens or initializes a witness log directory on the current `hio` runtime driver.
  pub async fn open_current(dir: PathBuf) -> DriverResult<Self> {
    Self::open(hio::current_driver(), dir).await
  }
}

impl<D: FsDriver + 'static> DurableLog for HioFsDurableLog<D> {
  type Spool = FsSnapSpoolStore<D>;

  fn snap_spool(&self) -> Self::Spool {
    FsSnapSpoolStore::new(Rc::clone(&self.driver), self.dir.join(SNAP_TMP_DIR))
  }

  async fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    let mut records = Vec::new();
    let mut ckpt_epoch = 0_u64;
    let ckpt_path = self.checkpoint_path();
    if stat_exists(&*self.driver, &ckpt_path).await? {
      let ckpt_file = self
        .driver
        .file_open(
          ckpt_path.as_path().into_path_view(),
          OpenOpt::new().with_read(true),
        )
        .await
        .map_err(map_io)?;
      let read_res = read_file_all(&*self.driver, &ckpt_file).await;
      let close_res = self.driver.file_close(ckpt_file).await.map_err(map_io);
      let bytes = read_res?;
      close_res?;
      let (epoch, ckpt_recs) = decode_checkpoint(&bytes)?;
      ckpt_epoch = epoch;
      records.extend(ckpt_recs);
    }
    self.epoch = ckpt_epoch;

    let wal_file = self
      .wal_file
      .as_ref()
      .ok_or_else(|| DriverErr::InvalidState("wal handle closed".into()))?;
    let bytes = read_file_all(&*self.driver, wal_file).await?;
    let (wal_recs, valid_len) = decode_wal_stream(&bytes, ckpt_epoch)?;
    records.extend(wal_recs);
    if valid_len < bytes.len() {
      self
        .driver
        .file_set_len(wal_file, valid_len as u64)
        .await
        .map_err(map_io)?;
      self
        .driver
        .file_sync(wal_file, SyncMode::Full)
        .await
        .map_err(map_io)?;
    }
    self.wal_len = valid_len as u64;
    self.loaded = true;
    Ok(records)
  }

  async fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if !self.loaded {
      return Err(DriverErr::InvalidState(
        "durable log must be loaded before append_batch".into(),
      ));
    }
    verify_records_snapshots(records)?;
    let frame = encode_frame(self.epoch, records)?;
    let frame_len = frame.len() as u64;
    let wal_off = self.wal_len;
    let Some(wal_file) = self.wal_file.as_ref() else {
      return Err(DriverErr::InvalidState("wal handle closed".into()));
    };
    let mut fence = PersistCancelFence::new(&mut self.fenced, &*self.driver);
    write_all_at(&*self.driver, wal_file, frame, wal_off).await?;
    self
      .driver
      .file_sync(wal_file, SyncMode::Full)
      .await
      .map_err(map_io)?;
    self.wal_len = wal_off.saturating_add(frame_len);
    fence.disarm();
    Ok(())
  }

  async fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if !self.loaded {
      return Err(DriverErr::InvalidState(
        "durable log must be loaded before replace_checkpoint".into(),
      ));
    }
    if self.wal_file.is_none() {
      return Err(DriverErr::InvalidState("wal handle closed".into()));
    }
    verify_records_snapshots(records)?;
    let next_epoch = self.epoch.saturating_add(1);
    let frame = encode_frame(next_epoch, records)?;
    let tmp_path = self.dir.join(CKPT_TMP_FILE);
    let ckpt_path = self.checkpoint_path();
    let tmp_opt = OpenOpt::new()
      .with_write(true)
      .with_create(true)
      .with_truncate(true);

    let mut fence = PersistCancelFence::new(&mut self.fenced, &*self.driver);
    let tmp_file = self
      .driver
      .file_open(tmp_path.as_path().into_path_view(), tmp_opt)
      .await
      .map_err(map_io)?;
    fence.tmp_file = Some(tmp_file);
    if let Some(ref f) = fence.tmp_file {
      write_all_at(&*self.driver, f, frame, 0).await?;
      self
        .driver
        .file_sync(f, SyncMode::Full)
        .await
        .map_err(map_io)?;
    }
    if let Some(f) = fence.tmp_file.take() {
      self.driver.file_close(f).await.map_err(map_io)?;
    }
    self
      .driver
      .fs_rename(
        tmp_path.as_path().into_path_view(),
        ckpt_path.as_path().into_path_view(),
      )
      .await
      .map_err(map_io)?;
    self
      .driver
      .fs_sync_dir(self.dir.as_path().into_path_view())
      .await
      .map_err(map_io)?;

    let Some(wal_file) = self.wal_file.as_ref() else {
      return Err(DriverErr::InvalidState("wal handle closed".into()));
    };
    self
      .driver
      .file_set_len(wal_file, 0)
      .await
      .map_err(map_io)?;
    self
      .driver
      .file_sync(wal_file, SyncMode::Full)
      .await
      .map_err(map_io)?;

    self.wal_len = 0;
    self.epoch = next_epoch;
    fence.disarm();
    Ok(())
  }
}

/// Fault injection point modeling power loss during WAL or checkpoint transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
  /// Power loss before appending bytes to the WAL.
  BeforeWalWrite,
  /// Partial truncated frame written to WAL tail before power loss.
  TornWalTail,
  /// WAL frame synced durably, then power loss occurs before releasing outbound reply.
  AfterWalSyncBeforeReply,
  /// Checkpoint written to temp file, then power loss occurs before atomic rename.
  BeforeSnapRename,
  /// Checkpoint renamed atomically, then power loss occurs before WAL truncation.
  AfterSnapRenameBeforeWalTruncate,
}

#[derive(Default)]
struct PersistGate {
  paused: bool,
  in_flight: usize,
  resume_wakers: VecDeque<Waker>,
  arrived_wakers: VecDeque<Waker>,
}

#[derive(Default)]
struct MemState {
  checkpoint: Vec<u8>,
  wal: Vec<u8>,
  epoch: u64,
}

/// Deterministic async in-memory durable log supporting power-loss and suspension injection.
#[derive(Clone)]
pub struct CrashableMemLog {
  state: Rc<RefCell<MemState>>,
  gate: Rc<RefCell<PersistGate>>,
  epoch: u64,
  armed: Rc<Cell<Option<CrashPoint>>>,
  fenced: bool,
}

impl Default for CrashableMemLog {
  fn default() -> Self {
    Self::new()
  }
}

impl CrashableMemLog {
  /// Creates an empty crash-injectable async durable log.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(MemState::default())),
      gate: Rc::new(RefCell::new(PersistGate::default())),
      epoch: 0,
      armed: Rc::new(Cell::new(None)),
      fenced: false,
    }
  }

  /// Arms a single-shot simulated power loss at `point`.
  pub fn arm_crash(&self, point: CrashPoint) {
    self.armed.set(Some(point));
  }

  /// Pauses future `append_batch` / `replace_checkpoint` completions until [`Self::resume_persist`].
  pub fn pause_persist(&self) {
    self.gate.borrow_mut().paused = true;
  }

  /// Resumes all paused persistence operations and wakes waiting futures.
  pub fn resume_persist(&self) {
    let wakers = {
      let mut g = self.gate.borrow_mut();
      g.paused = false;
      take(&mut g.resume_wakers)
    };
    for w in wakers {
      w.wake();
    }
  }

  /// Waits until at least one persistence call is suspended inside the pause gate.
  pub async fn wait_persist_paused(&self) {
    poll_fn(|cx| {
      let mut g = self.gate.borrow_mut();
      if g.in_flight > 0 {
        return Poll::Ready(());
      }
      g.arrived_wakers.push_back(cx.waker().clone());
      Poll::Pending
    })
    .await;
  }

  /// Creates a fresh log handle observing only previously durable bytes.
  pub fn reboot(&self) -> Self {
    Self {
      state: Rc::clone(&self.state),
      gate: Rc::new(RefCell::new(PersistGate::default())),
      epoch: 0,
      armed: Rc::new(Cell::new(None)),
      fenced: false,
    }
  }

  /// Returns current durable WAL byte length.
  pub fn wal_len(&self) -> usize {
    self.state.borrow().wal.len()
  }

  /// Returns `true` when a durable checkpoint image exists.
  pub fn has_checkpoint(&self) -> bool {
    !self.state.borrow().checkpoint.is_empty()
  }

  /// Returns the current durable checkpoint epoch.
  pub const fn epoch(&self) -> u64 {
    self.epoch
  }

  /// Returns `true` when this log handle self-fenced on a persistence error.
  pub const fn is_fenced(&self) -> bool {
    self.fenced
  }

  fn take_crash(&self, point: CrashPoint) -> bool {
    if self.armed.get() == Some(point) {
      self.armed.set(None);
      true
    } else {
      false
    }
  }

  async fn wait_gate(&self) {
    let need_wait = self.gate.borrow().paused;
    if !need_wait {
      return;
    }
    {
      let mut g = self.gate.borrow_mut();
      if !g.paused {
        return;
      }
      g.in_flight += 1;
      for w in take(&mut g.arrived_wakers) {
        w.wake();
      }
    }
    struct GateGuard<'a>(&'a Rc<RefCell<PersistGate>>);
    impl Drop for GateGuard<'_> {
      fn drop(&mut self) {
        let mut g = self.0.borrow_mut();
        g.in_flight = g.in_flight.saturating_sub(1);
      }
    }
    let _guard = GateGuard(&self.gate);
    poll_fn(|cx| {
      let mut g = self.gate.borrow_mut();
      if !g.paused {
        return Poll::Ready(());
      }
      g.resume_wakers.push_back(cx.waker().clone());
      Poll::Pending
    })
    .await;
  }
}

impl DurableLog for CrashableMemLog {
  type Spool = MemSnapSpoolStore;

  fn snap_spool(&self) -> Self::Spool {
    MemSnapSpoolStore
  }

  async fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    let mut records = Vec::new();
    let mut st = self.state.borrow_mut();
    let ckpt_epoch = if st.checkpoint.is_empty() {
      0
    } else {
      let (epoch, ckpt_recs) = decode_checkpoint(&st.checkpoint)?;
      records.extend(ckpt_recs);
      epoch
    };
    st.epoch = ckpt_epoch;
    self.epoch = ckpt_epoch;
    if !st.wal.is_empty() {
      let (wal_recs, valid_len) = decode_wal_stream(&st.wal, ckpt_epoch)?;
      records.extend(wal_recs);
      if valid_len < st.wal.len() {
        st.wal.truncate(valid_len);
      }
    }
    Ok(records)
  }

  async fn append_batch(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    verify_records_snapshots(records)?;
    self.wait_gate().await;
    if self.take_crash(CrashPoint::BeforeWalWrite) {
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    let frame = encode_frame(self.epoch, records)?;
    if self.take_crash(CrashPoint::TornWalTail) {
      let half = (frame.len() / 2).max(1);
      self
        .state
        .borrow_mut()
        .wal
        .extend_from_slice(&frame[..half]);
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    self.state.borrow_mut().wal.extend_from_slice(&frame);
    if self.take_crash(CrashPoint::AfterWalSyncBeforeReply) {
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    Ok(())
  }

  async fn replace_checkpoint(&mut self, records: &[PersistRecord]) -> DriverResult<()> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    verify_records_snapshots(records)?;
    self.wait_gate().await;
    let next_epoch = self.epoch.saturating_add(1);
    let frame = encode_frame(next_epoch, records)?;
    if self.take_crash(CrashPoint::BeforeSnapRename) {
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    {
      let mut st = self.state.borrow_mut();
      st.checkpoint = frame;
      st.epoch = next_epoch;
    }
    if self.take_crash(CrashPoint::AfterSnapRenameBeforeWalTruncate) {
      self.fenced = true;
      return Err(DriverErr::Io("simulated power loss".into()));
    }
    self.state.borrow_mut().wal.clear();
    self.epoch = next_epoch;
    Ok(())
  }
}

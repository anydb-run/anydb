use core::ptr;
use std::{fs::remove_file, io::ErrorKind as StdIoErrorKind};

use hio_exec::try_spawn_local;
use hio_fs::{ActiveDriver, ActiveFile, ActiveOpenOpt, IoClass, IoOpKind, IoSched};
use hio_trait::{ErrorKind, IoError};
use log::warn;

/// Container magic of one sealed run.
const RUN_MAGIC: [u8; 4] = *b"PSPR";
/// Container version.
const RUN_VERSION: u8 = 2;
/// Header size of the run container.
const RUN_HEADER_LEN: usize = 24;
/// Flag bit marking an attached filter.
const FLAG_FILTER: u8 = 1;
/// Rows encoded into one independently compressed block.
pub(crate) const SPILL_BLOCK_ROW_CNT: usize = 1024;

thread_local! {
  /// Monotonic tag separating spill files of concurrent managers.
  ///
  /// Seeded from `(pid, boot_nanos, slot_addr)` and re-seeded across `fork`
  /// so concurrent processes sharing a common spill directory never collide.
  static SPILL_DEVICE_TAG: Cell<u64> = const { Cell::new(0) };
  /// Process id owning the current `SPILL_DEVICE_TAG` seed.
  static SPILL_DEVICE_PID: Cell<u32> = const { Cell::new(0) };
  /// Shared per-core spill I/O scheduler when the caller does not supply one.
  static CORE_IO_SCHED: Rc<IoSched> = Rc::new(IoSched::with_default());
}

fn core_io_sched() -> Rc<IoSched> {
  CORE_IO_SCHED.with(Rc::clone)
}

/// Hashes `(pid, timestamp_nanos, slot_addr)` into a non-zero integer seed.
fn thread_tag_seed(slot: &Cell<u64>, pid: u32) -> u64 {
  let addr = ptr::from_ref(slot).addr() as u64;
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u64, |dur| dur.as_nanos() as u64);
  let mut buf = [0_u8; 20];
  buf[..4].copy_from_slice(&pid.to_le_bytes());
  buf[4..12].copy_from_slice(&nanos.to_le_bytes());
  buf[12..20].copy_from_slice(&addr.to_le_bytes());
  hash64(&buf) | 1
}

/// Allocates a device tag unique across every process and core.
fn next_device_tag() -> u64 {
  let pid = process::id();
  SPILL_DEVICE_TAG.with(|tag| {
    let current = SPILL_DEVICE_PID.with(|last_pid| {
      if tag.get() == 0 || last_pid.get() != pid {
        last_pid.set(pid);
        thread_tag_seed(tag, pid)
      } else {
        tag.get()
      }
    });
    let next = current.wrapping_add(1);
    tag.set(if next == 0 { 1 } else { next });
    current
  })
}

/// Selects the static filter attached to a sealed run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunFilterKind {
  /// No filter; every read scans the run.
  None,
  /// Hash-partition filter over one join key.
  Hash {
    /// Key column.
    key_col: usize,
    /// Common join type.
    ty: SqlType,
  },
}

/// One probe passed to a sealed run.
#[derive(Debug, Clone, PartialEq)]
pub enum RunProbe {
  /// Canonical hash probe of a hash-partition run.
  Hash {
    /// Probe key.
    key: OwnedDatum,
    /// Common join type.
    ty: SqlType,
  },
}

/// One sealed run tracked by the manager.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpillRun {
  /// Device-local run identifier.
  pub id: u64,
  /// Hash partition this run belongs to.
  pub part: u16,
  /// Whether the run carries a filter.
  pub has_filter: bool,
  /// Filter blob tag, or zero when absent.
  pub filter_tag: u8,
  /// Rows in the run.
  pub row_cnt: usize,
  /// Encoded run bytes, including filtering overhead.
  pub byte_len: usize,
}

/// Upper preallocation hint for reading one whole sealed spill run.
const MAX_SPILL_READ_PREALLOC: u64 = 1024 * 1024 * 1024;

/// Synchronous discard plus asynchronous transfer contract of one spill device.
pub trait SpillDevice {
  /// Writes one sealed run.
  fn write(&mut self, id: u64, raw: &[u8]) -> impl Future<Output = Result<()>>;

  /// Writes one sealed run by moving an owned buffer without extra copying.
  fn write_owned(&mut self, id: u64, raw: Vec<u8>) -> impl Future<Output = Result<()>> {
    async move { self.write(id, &raw).await }
  }

  /// Reads one sealed run.
  fn read(&self, id: u64) -> impl Future<Output = Result<Vec<u8>>>;

  /// Reads one byte range of a sealed run without loading the whole run.
  fn read_range(
    &self,
    id: u64,
    offset: usize,
    len: usize,
  ) -> impl Future<Output = Result<Vec<u8>>> {
    async move {
      let raw = self.read(id).await?;
      let end = offset
        .checked_add(len)
        .ok_or(Error::CorruptSpill("run range overflows"))?;
      raw
        .get(offset..end)
        .map(<[u8]>::to_vec)
        .ok_or(Error::CorruptSpill("run range is truncated"))
    }
  }

  /// Drops one run without awaiting, used by `Drop` cleanup.
  fn discard(&mut self, id: u64);

  /// Encoded bytes currently held.
  fn byte_cnt(&self) -> usize;
}

/// Default upper bound on cached open run descriptors per spill device.
const DEFAULT_MAX_OPEN_SPILL_FD: usize = 32;

struct SpillDiscardInner {
  pending: Cell<usize>,
  err_cnt: Cell<u64>,
  done: Notify,
}

/// Tracks in-flight async file-unlink tasks spawned by [`HioSpillDevice::discard`].
#[derive(Clone)]
pub struct SpillDiscardTracker {
  inner: Rc<SpillDiscardInner>,
}

impl SpillDiscardTracker {
  pub(crate) fn new() -> Self {
    Self {
      inner: Rc::new(SpillDiscardInner {
        pending: Cell::new(0),
        err_cnt: Cell::new(0),
        done: Notify::new(),
      }),
    }
  }

  /// Number of in-flight asynchronous close/unlink discard tasks.
  #[inline]
  pub fn pending_cnt(&self) -> usize {
    self.inner.pending.get()
  }

  /// Number of asynchronous close or unlink errors observed by this tracker.
  #[inline]
  pub fn err_cnt(&self) -> u64 {
    self.inner.err_cnt.get()
  }

  fn record_err(&self) {
    self
      .inner
      .err_cnt
      .set(self.inner.err_cnt.get().saturating_add(1));
  }

  fn enter(&self) -> SpillDiscardGuard {
    self
      .inner
      .pending
      .set(self.inner.pending.get().saturating_add(1));
    SpillDiscardGuard {
      inner: Rc::clone(&self.inner),
    }
  }

  /// Waits until every in-flight asynchronous discard task completes.
  pub async fn wait_empty(&self) {
    while self.inner.pending.get() > 0 {
      let mut fut = pin!(self.inner.done.notified());
      if fut.as_mut().enable() {
        continue;
      }
      if self.inner.pending.get() == 0 {
        break;
      }
      fut.await;
    }
  }
}

struct SpillDiscardGuard {
  inner: Rc<SpillDiscardInner>,
}

impl Drop for SpillDiscardGuard {
  fn drop(&mut self) {
    let next = self.inner.pending.get().saturating_sub(1);
    self.inner.pending.set(next);
    if next == 0 {
      self.inner.done.notify_waiter_li();
    }
  }
}

/// `hio::fs` device keeping a bounded cache of open [`hio::fs::File`] handles.
///
/// Handles stay open across sequential appends and random block reads up to
/// `max_open_fd` so `io_uring` reuses fixed descriptor slots while guaranteeing
/// a single high-cardinality query never exhausts process file descriptors.
/// Writes consume owned `Vec<u8>` buffers via [`SpillDevice::write_owned`]
/// without copying into a temporary `AlignedBuf`, and every transfer acquires
/// admission from [`hio::fs::IoSched`] under the configured [`hio::fs::IoClass`].
pub struct HioSpillDevice {
  root: PathBuf,
  tag: u64,
  path_li: HashMap<u64, PathBuf>,
  file_map: RefCell<HashMap<u64, Rc<dyn ActiveFile>>>,
  open_order: RefCell<VecDeque<u64>>,
  max_open_fd: usize,
  byte_map: HashMap<u64, usize>,
  byte_cnt: usize,
  io_sched: Rc<IoSched>,
  io_class: IoClass,
  open_cnt: Cell<u64>,
  close_cnt: Cell<u64>,
  discard_tracker: SpillDiscardTracker,
}

impl HioSpillDevice {
  /// Creates a device rooted at an existing temporary directory.
  pub fn new(root: impl Into<PathBuf>) -> Self {
    Self {
      root: root.into(),
      // Two managers may share one directory; the tag keeps their run
      // identifiers from colliding on the same physical file.
      tag: next_device_tag(),
      path_li: HashMap::default(),
      file_map: RefCell::new(HashMap::default()),
      open_order: RefCell::new(VecDeque::new()),
      max_open_fd: DEFAULT_MAX_OPEN_SPILL_FD,
      byte_map: HashMap::default(),
      byte_cnt: 0,
      io_sched: core_io_sched(),
      io_class: IoClass::BACKGROUND,
      open_cnt: Cell::new(0),
      close_cnt: Cell::new(0),
      discard_tracker: SpillDiscardTracker::new(),
    }
  }

  /// Attaches a shared discard tracker across worker spill devices.
  #[must_use]
  pub(crate) fn with_discard_tracker(mut self, discard_tracker: SpillDiscardTracker) -> Self {
    self.discard_tracker = discard_tracker;
    self
  }

  /// Handle tracking in-flight asynchronous close/unlink tasks on this device.
  #[inline]
  pub const fn discard_tracker(&self) -> &SpillDiscardTracker {
    &self.discard_tracker
  }

  /// Overrides the upper bound on cached open run file descriptors.
  #[must_use]
  pub fn with_max_open_fd(mut self, max_open_fd: usize) -> Self {
    self.max_open_fd = max_open_fd.max(1);
    self
  }

  /// Configured upper bound on cached open run file descriptors.
  #[inline]
  pub const fn max_open_fd(&self) -> usize {
    self.max_open_fd
  }

  /// Attaches a shared per-core [`hio::fs::IoSched`] to arbitrate spill I/O.
  #[must_use]
  pub fn with_io_sched(mut self, io_sched: Rc<IoSched>) -> Self {
    self.io_sched = io_sched;
    self
  }

  /// Selects the [`hio::fs::IoClass`] used for spill reads and writes.
  #[must_use]
  pub const fn with_io_class(mut self, io_class: IoClass) -> Self {
    self.io_class = io_class;
    self
  }

  /// Shared scheduler backing this device.
  #[inline]
  pub fn io_sched(&self) -> &Rc<IoSched> {
    &self.io_sched
  }

  /// Configured I/O priority class of this device.
  #[inline]
  pub const fn io_class(&self) -> IoClass {
    self.io_class
  }

  /// Number of `open` calls issued by this device.
  #[inline]
  pub fn open_cnt(&self) -> u64 {
    self.open_cnt.get()
  }

  /// Number of asynchronous `file.close()` calls completed by this device.
  #[inline]
  pub fn close_cnt(&self) -> u64 {
    self.close_cnt.get()
  }

  /// Number of persistent run handles currently cached open.
  #[inline]
  pub fn open_file_cnt(&self) -> usize {
    self.file_map.borrow().len()
  }

  /// Number of asynchronous close or unlink errors observed during spill discard.
  #[inline]
  pub fn discard_err_cnt(&self) -> u64 {
    self.discard_tracker.err_cnt()
  }

  /// Waits until all asynchronous discard tasks spawned by this device finish.
  pub async fn drain_discards(&self) {
    self.discard_tracker.wait_empty().await;
  }

  /// Builds an independent empty device over the same storage configuration.
  ///
  /// Recursive overflow stages need a fresh manager; the file-backed device
  /// clones its root directory without sharing sealed runs.
  pub fn fresh(&self) -> Self {
    Self::new(self.root.clone())
      .with_io_sched(Rc::clone(&self.io_sched))
      .with_io_class(self.io_class)
      .with_max_open_fd(self.max_open_fd)
      .with_discard_tracker(self.discard_tracker.clone())
  }

  /// Device root.
  pub fn root(&self) -> &PathBuf {
    &self.root
  }

  fn path_of(&self, id: u64) -> PathBuf {
    self.root.join(format!("spill-{}-{id}.run", self.tag))
  }

  fn active_driver() -> Result<Rc<dyn ActiveDriver>> {
    hio_fs::try_active_driver()
      .ok_or_else(|| Error::Io(Box::new(IoError::new(ErrorKind::Unsupported))))
  }

  async fn evict_open_fd_to(&self, limit: usize) -> Result<()> {
    loop {
      let victim = {
        let mut map = self.file_map.borrow_mut();
        if map.len() <= limit {
          return Ok(());
        }
        let mut order = self.open_order.borrow_mut();
        let mut found = None;
        let len = order.len();
        for _ in 0..len {
          let Some(id) = order.pop_front() else {
            break;
          };
          match map.get(&id) {
            Some(file) if Rc::strong_count(file) == 1 => {
              found = map.remove(&id);
              break;
            }
            Some(_) => order.push_back(id),
            None => {}
          }
        }
        if found.is_none() {
          while let Some(id) = order.pop_front() {
            if let Some(file) = map.remove(&id) {
              found = Some(file);
              break;
            }
          }
        }
        if found.is_none()
          && let Some(id) = map.keys().next().copied()
        {
          found = map.remove(&id);
        }
        found
      };
      let Some(file) = victim else {
        return Ok(());
      };
      if Rc::strong_count(&file) == 1 {
        file.close().await?;
        self.close_cnt.set(self.close_cnt.get().saturating_add(1));
      }
    }
  }

  async fn get_or_open_file(&self, id: u64) -> Result<Rc<dyn ActiveFile>> {
    if let Some(file) = self.file_map.borrow().get(&id).cloned() {
      return Ok(file);
    }
    self
      .evict_open_fd_to(self.max_open_fd.saturating_sub(1))
      .await?;
    let driver = Self::active_driver()?;
    let path = self.path_of(id);
    let file = driver
      .open(
        path,
        ActiveOpenOpt {
          read: true,
          ..ActiveOpenOpt::default()
        },
      )
      .await?;
    self.open_cnt.set(self.open_cnt.get().saturating_add(1));
    self.file_map.borrow_mut().insert(id, Rc::clone(&file));
    self.open_order.borrow_mut().push_back(id);
    Ok(file)
  }

  /// Asynchronously closes one run's persistent handle when unshared.
  pub async fn close_run(&mut self, id: u64) -> Result<()> {
    self.open_order.borrow_mut().retain(|&entry| entry != id);
    let Some(file) = self.file_map.borrow_mut().remove(&id) else {
      return Ok(());
    };
    if Rc::strong_count(&file) == 1 {
      file.close().await?;
      self.close_cnt.set(self.close_cnt.get().saturating_add(1));
    }
    Ok(())
  }

  /// Asynchronously closes every persistent run handle owned by this device.
  pub async fn close_all(&mut self) -> Result<()> {
    let id_li: Vec<u64> = self.file_map.borrow().keys().copied().collect();
    self.open_order.borrow_mut().clear();
    for id in id_li {
      self.close_run(id).await?;
    }
    Ok(())
  }
}

impl SpillDevice for HioSpillDevice {
  fn write(&mut self, id: u64, raw: &[u8]) -> impl Future<Output = Result<()>> {
    let owned = raw.to_vec();
    self.write_owned(id, owned)
  }

  fn write_owned(&mut self, id: u64, raw: Vec<u8>) -> impl Future<Output = Result<()>> {
    let path = self.path_of(id);
    let len = raw.len();
    // Register the path before the write so a cancelled or failed write still
    // has a teardown record and never leaks a file.
    self.path_li.insert(id, path.clone());
    let prev_file = self.file_map.borrow_mut().remove(&id);
    async move {
      if let Some(prev) = prev_file
        && Rc::strong_count(&prev) == 1
      {
        prev.close().await?;
        self.close_cnt.set(self.close_cnt.get().saturating_add(1));
      }
      let driver = Self::active_driver()?;
      self
        .evict_open_fd_to(self.max_open_fd.saturating_sub(1))
        .await?;
      let _permit = self
        .io_sched
        .acquire(self.io_class, IoOpKind::Write, len)
        .await;
      let file = driver
        .open(
          path.clone(),
          ActiveOpenOpt {
            read: true,
            write: true,
            create: true,
            truncate: true,
          },
        )
        .await?;
      self.open_cnt.set(self.open_cnt.get().saturating_add(1));
      let mut write_guard = WriteOpenFileGuard {
        file: Some(Rc::clone(&file)),
        tracker: self.discard_tracker.clone(),
      };
      let (result, _) = file.write_all_at(raw, 0).await;
      if let Err(err) = result {
        drop(file);
        if let Some(unclosed) = write_guard.file.take() {
          if let Err(close_err) = unclosed.close().await {
            warn!(
              "spill file close failed after write error for {}: {close_err}",
              path.display()
            );
          } else {
            self.close_cnt.set(self.close_cnt.get().saturating_add(1));
          }
        }
        return Err(Error::Io(Box::new(err)));
      }
      write_guard.file = None;
      self.file_map.borrow_mut().insert(id, file);
      self.open_order.borrow_mut().push_back(id);
      if let Some(previous) = self.byte_map.insert(id, len) {
        self.byte_cnt = self.byte_cnt.saturating_sub(previous);
      }
      self.byte_cnt = self.byte_cnt.saturating_add(len);
      Ok(())
    }
  }

  fn read(&self, id: u64) -> impl Future<Output = Result<Vec<u8>>> {
    let size_hint = self.byte_map.get(&id).copied().unwrap_or(0);
    async move {
      let file = self.get_or_open_file(id).await?;
      let guard = BorrowedFileGuard {
        device: self,
        id,
        file: Some(Rc::clone(&file)),
      };
      let _permit = self
        .io_sched
        .acquire(self.io_class, IoOpKind::Read, size_hint)
        .await;
      let res = file.read_to_end(0, MAX_SPILL_READ_PREALLOC).await;
      drop(file);
      let finish_res = guard.finish().await;
      let data = res?;
      finish_res?;
      Ok(data)
    }
  }

  async fn read_range(&self, id: u64, offset: usize, len: usize) -> Result<Vec<u8>> {
    let offset_u64 =
      u64::try_from(offset).map_err(|_| Error::CorruptSpill("run range overflows"))?;
    if len == 0 {
      return Ok(Vec::new());
    }
    let file = self.get_or_open_file(id).await?;
    let guard = BorrowedFileGuard {
      device: self,
      id,
      file: Some(Rc::clone(&file)),
    };
    let _permit = self
      .io_sched
      .acquire(self.io_class, IoOpKind::Read, len)
      .await;
    let mut buf = Vec::with_capacity(len);
    if buf.capacity() != len {
      buf.resize(len, 0);
    }
    let (result, buf) = file.read_exact_at(buf, offset_u64).await;
    drop(file);
    let finish_res = guard.finish().await;
    result?;
    finish_res?;
    Ok(buf)
  }

  fn discard(&mut self, id: u64) {
    self.open_order.borrow_mut().retain(|&entry| entry != id);
    let file = self.file_map.borrow_mut().remove(&id);
    if let Some(path) = self.path_li.remove(&id) {
      let len = self.byte_map.remove(&id).unwrap_or_default();
      self.byte_cnt = self.byte_cnt.saturating_sub(len);
      // Close and unlink asynchronously on the reactor so hot-path operator
      // teardowns never block the event loop on synchronous filesystem calls,
      // falling back to `std::fs::remove_file` if teardown outlives the runtime.
      let guard = self.discard_tracker.enter();
      let tracker = self.discard_tracker.clone();
      let path_for_spawn = path.clone();
      if let Err(spawn_err) = try_spawn_local(async move {
        let _guard = guard;
        if let Some(file) = file
          && Rc::strong_count(&file) == 1
          && let Err(err) = file.close().await
        {
          tracker.record_err();
          warn!("spill file close failed during discard of run {id}: {err}");
        }
        match hio_fs::try_active_driver() {
          Some(driver) => {
            if let Err(err) = driver.remove_file(path.clone()).await
              && err.kind() != ErrorKind::NotFound
            {
              tracker.record_err();
              warn!("spill file remove failed for {}: {err}", path.display());
            }
          }
          None => {
            if let Err(err) = remove_file(&path)
              && err.kind() != StdIoErrorKind::NotFound
            {
              tracker.record_err();
              warn!("spill file remove failed for {}: {err}", path.display());
            }
          }
        }
      }) {
        self.discard_tracker.record_err();
        if let Err(err) = remove_file(&path_for_spawn)
          && err.kind() != StdIoErrorKind::NotFound
        {
          warn!(
            "spill discard fallback remove failed for run {id} ({}): {err} (spawn: {spawn_err})",
            path_for_spawn.display()
          );
        } else {
          warn!(
            "spill discard task spawn failed for run {id} ({}): {spawn_err}",
            path_for_spawn.display()
          );
        }
      }
    } else if let Some(file) = file {
      let guard = self.discard_tracker.enter();
      let tracker = self.discard_tracker.clone();
      if let Err(spawn_err) = try_spawn_local(async move {
        let _guard = guard;
        if Rc::strong_count(&file) == 1
          && let Err(err) = file.close().await
        {
          tracker.record_err();
          warn!("spill file close failed during discard of run {id}: {err}");
        }
      }) {
        self.discard_tracker.record_err();
        warn!("spill close task spawn failed for run {id}: {spawn_err}");
      }
    }
  }

  fn byte_cnt(&self) -> usize {
    self.byte_cnt
  }
}

struct BorrowedFileGuard<'a> {
  device: &'a HioSpillDevice,
  id: u64,
  file: Option<Rc<dyn ActiveFile>>,
}

impl BorrowedFileGuard<'_> {
  async fn finish(mut self) -> Result<()> {
    if let Some(file) = self.file.take() {
      let is_cached = self
        .device
        .file_map
        .borrow()
        .get(&self.id)
        .is_some_and(|cached| Rc::ptr_eq(cached, &file));
      if !is_cached && Rc::strong_count(&file) == 1 {
        file.close().await?;
        self
          .device
          .close_cnt
          .set(self.device.close_cnt.get().saturating_add(1));
      }
    }
    Ok(())
  }
}

impl Drop for BorrowedFileGuard<'_> {
  fn drop(&mut self) {
    if let Some(file) = self.file.take() {
      let is_cached = self
        .device
        .file_map
        .borrow()
        .get(&self.id)
        .is_some_and(|cached| Rc::ptr_eq(cached, &file));
      if !is_cached && Rc::strong_count(&file) == 1 {
        let tracker = self.device.discard_tracker.clone();
        let guard = tracker.enter();
        if let Err(err) = try_spawn_local(async move {
          let _guard = guard;
          if let Err(close_err) = file.close().await {
            tracker.record_err();
            warn!("spill file close failed after cancelled read: {close_err}");
          }
        }) {
          warn!("spill cancelled read close spawn failed: {err}");
        }
      }
    }
  }
}

struct WriteOpenFileGuard {
  file: Option<Rc<dyn ActiveFile>>,
  tracker: SpillDiscardTracker,
}

impl Drop for WriteOpenFileGuard {
  fn drop(&mut self) {
    if let Some(file) = self.file.take()
      && Rc::strong_count(&file) == 1
    {
      let tracker = self.tracker.clone();
      let guard = tracker.enter();
      if let Err(err) = try_spawn_local(async move {
        let _guard = guard;
        if let Err(close_err) = file.close().await {
          tracker.record_err();
          warn!("spill file close failed after cancelled write: {close_err}");
        }
      }) {
        warn!("spill cancelled write close spawn failed: {err}");
      }
    }
  }
}

impl Drop for HioSpillDevice {
  fn drop(&mut self) {
    let id_li: Vec<u64> = self.path_li.keys().copied().collect();
    for id in id_li {
      self.discard(id);
    }
  }
}

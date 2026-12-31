//! Disk-backed transition spill device.

use core::future::Future;
use std::path::Path;

use anydb_trigger::TransitionBuffer;
use hio_exec::{now_instant, try_spawn_local};
use hio_fs::{ActiveDriver, ActiveOpenOpt};
use hio_trait::{ErrorKind as IoErrorKind, IoError};

use super::*;

mod liveness;
mod sweep;

pub use liveness::{PidLiveness, probe_pid_liveness, probe_pid_liveness_at};
use sweep::{SweepRegistry, SweepTaskGuard};

/// Default per-instance spill byte budget (128 MiB).
const DEFAULT_SPILL_MAX_BYTES: usize = 128 << 20;
/// Default per-tenant spill byte budget on one core (256 MiB).
const DEFAULT_TENANT_SPILL_MAX_BYTES: usize = 256 << 20;
/// Default total spill byte budget across one core (512 MiB).
const DEFAULT_CORE_SPILL_MAX_BYTES: usize = 512 << 20;
/// PostgreSQL SQLSTATE reported when spill storage exceeds its quota.
const SPILL_SQLSTATE_DISK_FULL: &str = "53100";
/// Core-local spill quota accounting, live handles, and startup sweep state.
struct CoreSpillQuota {
  used_bytes: usize,
  limit_bytes: usize,
  tenant_used_map: HashMap<u64, usize>,
  live_handle_map: HashMap<u64, usize>,
  sweep_registry: SweepRegistry,
}

impl CoreSpillQuota {
  fn new() -> Self {
    Self {
      used_bytes: 0,
      limit_bytes: DEFAULT_CORE_SPILL_MAX_BYTES,
      tenant_used_map: HashMap::default(),
      live_handle_map: HashMap::default(),
      sweep_registry: SweepRegistry::new(),
    }
  }
}

thread_local! {
  /// Monotonic tag separating spill files of instances on one core.
  static SPILL_TAG: Cell<u64> = const { Cell::new(1) };
  /// Per-core spill quota and active handle registry.
  static CORE_SPILL_QUOTA: RefCell<CoreSpillQuota> = RefCell::new(CoreSpillQuota::new());
}

/// Returns total spill bytes currently accounted on the calling core.
pub fn core_spill_used_bytes() -> usize {
  CORE_SPILL_QUOTA.with(|cell| cell.borrow().used_bytes)
}

/// Returns the configured spill byte limit on the calling core.
pub fn core_spill_limit_bytes() -> usize {
  CORE_SPILL_QUOTA.with(|cell| cell.borrow().limit_bytes)
}

/// Overrides the spill byte limit on the calling core and returns the prior limit.
pub fn set_core_spill_limit_bytes(limit_bytes: usize) -> usize {
  CORE_SPILL_QUOTA.with(|cell| {
    let mut quota = cell.borrow_mut();
    let prev = quota.limit_bytes;
    quota.limit_bytes = limit_bytes;
    prev
  })
}

/// Returns spill bytes currently accounted for `tenant_id` on the calling core.
pub fn tenant_spill_used_bytes(tenant_id: u64) -> usize {
  CORE_SPILL_QUOTA.with(|cell| {
    cell
      .borrow()
      .tenant_used_map
      .get(&tenant_id)
      .copied()
      .unwrap_or(0)
  })
}

/// Allocates one non-zero instance tag unique on this core.
fn next_spill_tag() -> u64 {
  SPILL_TAG.with(|tag| {
    let next = tag.get().max(1);
    let advance = next.wrapping_add(1);
    tag.set(advance.max(1));
    next
  })
}

fn register_live_handle(handle: u64) {
  CORE_SPILL_QUOTA.with(|cell| {
    let mut quota = cell.borrow_mut();
    let cnt = quota.live_handle_map.entry(handle).or_insert(0);
    *cnt = cnt.saturating_add(1);
  });
}

fn unregister_live_handle(handle: u64) {
  CORE_SPILL_QUOTA.with(|cell| {
    let mut quota = cell.borrow_mut();
    if let Some(cnt) = quota.live_handle_map.get_mut(&handle) {
      if *cnt <= 1 {
        quota.live_handle_map.remove(&handle);
      } else {
        *cnt -= 1;
      }
    }
  });
}

fn is_live_handle(handle: u64) -> bool {
  CORE_SPILL_QUOTA.with(|cell| cell.borrow().live_handle_map.contains_key(&handle))
}

fn try_reserve_quota(
  inst_used: usize,
  inst_limit: usize,
  tenant_id: Option<u64>,
  tenant_limit: usize,
  bytes: usize,
) -> Result<(), Tier2Error> {
  let Some(next_inst) = inst_used.checked_add(bytes) else {
    return Err(Tier2Error::sql(
      SPILL_SQLSTATE_DISK_FULL,
      format!("spill instance quota exceeded: cannot allocate {bytes} bytes"),
    ));
  };
  if next_inst > inst_limit {
    return Err(Tier2Error::sql(
      SPILL_SQLSTATE_DISK_FULL,
      format!("spill instance quota exceeded: {next_inst} bytes exceeds limit {inst_limit}"),
    ));
  }
  CORE_SPILL_QUOTA.with(|cell| {
    let mut quota = cell.borrow_mut();
    let Some(next_core) = quota.used_bytes.checked_add(bytes) else {
      return Err(Tier2Error::sql(
        SPILL_SQLSTATE_DISK_FULL,
        "core spill quota overflow",
      ));
    };
    if next_core > quota.limit_bytes {
      return Err(Tier2Error::sql(
        SPILL_SQLSTATE_DISK_FULL,
        format!(
          "core spill quota exceeded: {next_core} bytes exceeds limit {}",
          quota.limit_bytes
        ),
      ));
    }
    if let Some(tid) = tenant_id {
      let cur_tenant = quota.tenant_used_map.get(&tid).copied().unwrap_or(0);
      let Some(next_tenant) = cur_tenant.checked_add(bytes) else {
        return Err(Tier2Error::sql(
          SPILL_SQLSTATE_DISK_FULL,
          format!("tenant {tid} spill quota overflow"),
        ));
      };
      if next_tenant > tenant_limit {
        return Err(Tier2Error::sql(
          SPILL_SQLSTATE_DISK_FULL,
          format!(
            "tenant {tid} spill quota exceeded: {next_tenant} bytes exceeds limit {tenant_limit}"
          ),
        ));
      }
      if next_tenant > 0 {
        quota.tenant_used_map.insert(tid, next_tenant);
      }
    }
    quota.used_bytes = next_core;
    Ok(())
  })
}

fn release_quota(tenant_id: Option<u64>, bytes: usize) {
  if bytes == 0 {
    return;
  }
  CORE_SPILL_QUOTA.with(|cell| {
    let mut quota = cell.borrow_mut();
    quota.used_bytes = quota.used_bytes.saturating_sub(bytes);
    if let Some(tid) = tenant_id
      && let Some(used) = quota.tenant_used_map.get_mut(&tid)
    {
      *used = used.saturating_sub(bytes);
      if *used == 0 {
        quota.tenant_used_map.remove(&tid);
      }
    }
  });
}

/// Resolves the active hio runtime driver that owns spill disk I/O.
fn active_driver() -> Result<Rc<dyn ActiveDriver>, Tier2Error> {
  hio_fs::try_active_driver()
    .ok_or_else(|| Tier2Error::message("spill disk I/O requires an active hio runtime driver"))
}

/// Maps a driver I/O failure into a tier-2 error message.
fn fs_error(err: IoError) -> Tier2Error {
  Tier2Error::message(err.to_string())
}

async fn write_disk_bytes(path: PathBuf, raw: Vec<u8>) -> Result<(), Tier2Error> {
  let driver = active_driver()?;
  if let Some(dir) = path.parent() {
    driver
      .create_dir_all(dir.to_path_buf())
      .await
      .map_err(fs_error)?;
  }
  let file = driver
    .open(
      path,
      ActiveOpenOpt {
        write: true,
        create: true,
        truncate: true,
        ..ActiveOpenOpt::default()
      },
    )
    .await
    .map_err(fs_error)?;
  let (res, _raw) = file.write_all_at(raw, 0).await;
  let close_res = file.close().await;
  res.map_err(fs_error)?;
  close_res.map_err(fs_error)
}

async fn read_disk_bytes(path: PathBuf) -> Result<Vec<u8>, Tier2Error> {
  let driver = active_driver()?;
  let file = driver
    .open(
      path,
      ActiveOpenOpt {
        read: true,
        ..ActiveOpenOpt::default()
      },
    )
    .await
    .map_err(fs_error)?;
  let res = file.read_to_end(0, u64::MAX).await;
  let close_res = file.close().await;
  let raw = res.map_err(fs_error)?;
  close_res.map_err(fs_error)?;
  Ok(raw)
}

async fn remove_disk_file(path: &Path) -> Result<(), String> {
  let driver = active_driver().map_err(|err| err.to_string())?;
  match driver.remove_file(path.to_path_buf()).await {
    Ok(()) => Ok(()),
    Err(err) if err.kind() == IoErrorKind::NotFound => Ok(()),
    Err(err) => Err(err.to_string()),
  }
}

fn schedule_remove_paths(paths: Vec<PathBuf>) {
  if paths.is_empty() {
    return;
  }
  let Ok(driver) = active_driver() else {
    // Out-of-runtime teardown cannot issue asynchronous unlinks; the startup
    // orphan sweep reclaims these files once a runtime is active again.
    log::debug!("transition spill cleanup deferred: no active hio runtime driver");
    return;
  };
  let spawned = try_spawn_local(async move {
    for path in paths {
      match driver.remove_file(path.clone()).await {
        Ok(()) => {}
        Err(err) if err.kind() == IoErrorKind::NotFound => {}
        Err(err) => log::warn!("transition spill cleanup failed for {path:?}: {err}"),
      }
    }
  });
  if let Err(err) = spawned {
    log::debug!("transition spill cleanup deferred: {err}");
  }
}

fn schedule_orphan_sweep(dir: &Path) {
  let Some(token) =
    CORE_SPILL_QUOTA.with(|cell| cell.borrow_mut().sweep_registry.begin(dir, now_instant()))
  else {
    return;
  };
  let guard = SweepTaskGuard::new(dir.to_path_buf(), token);
  let spawned = try_spawn_local(async move {
    let res = HioSpill::sweep_orphans(&guard.dir).await;
    match res {
      Ok(_) => guard.finish(),
      Err(err) => log::warn!("orphan spill sweep failed for {:?}: {err}", guard.dir),
    }
  });
  if let Err(err) = spawned {
    // Dropping the unspawned future runs the guard rollback into retry backoff.
    log::debug!("orphan spill sweep deferred: {err}");
  }
}

struct ParsedSpillName<'a> {
  pid: u32,
  tid: &'a str,
  tag: u64,
  local: u64,
}

fn parse_spill_filename(name: &str) -> Option<ParsedSpillName<'_>> {
  let body = name.strip_prefix("transition-")?.strip_suffix(".spill")?;
  let (pid_str, rest) = body.split_once('-')?;
  let pid = pid_str.parse::<u32>().ok()?;
  let (tid_tag, local_str) = rest.rsplit_once('-')?;
  let local = local_str.parse::<u64>().ok()?;
  let (tid_str, tag_str) = tid_tag.rsplit_once('-')?;
  let tag = tag_str.parse::<u64>().ok()?;
  Some(ParsedSpillName {
    pid,
    tid: tid_str,
    tag,
    local,
  })
}

async fn list_dir_file_names(dir: &Path) -> Result<Vec<String>, Tier2Error> {
  let driver = active_driver()?;
  match driver.list_file_li(dir.to_path_buf()).await {
    Ok(name_li) => Ok(
      name_li
        .into_iter()
        .filter_map(|name| name.into_string().ok())
        .collect(),
    ),
    Err(err) if err.kind() == IoErrorKind::NotFound => Ok(Vec::new()),
    Err(err) => Err(fs_error(err)),
  }
}

async fn remove_orphan_batch(paths: Vec<PathBuf>) -> Result<usize, Tier2Error> {
  if paths.is_empty() {
    return Ok(0);
  }
  let driver = active_driver()?;
  let mut removed = 0usize;
  let mut first_err: Option<String> = None;
  for path in paths {
    match driver.remove_file(path.clone()).await {
      Ok(()) => removed = removed.saturating_add(1),
      Err(err) if err.kind() == IoErrorKind::NotFound => {}
      Err(err) => {
        log::warn!("orphan spill cleanup failed for {path:?}: {err}");
        if first_err.is_none() {
          first_err = Some(format!("orphan spill cleanup failed for {path:?}: {err}"));
        }
      }
    }
  }
  match first_err {
    Some(err) => Err(Tier2Error::message(err)),
    None => Ok(removed),
  }
}

/// Drop guard that rolls back quota and cleans up files if an async write aborts or fails.
struct SpillWriteGuard {
  committed: bool,
  tenant_id: Option<u64>,
  byte_len: usize,
  handle: u64,
  path: Option<PathBuf>,
}

impl Drop for SpillWriteGuard {
  fn drop(&mut self) {
    if self.committed {
      return;
    }
    release_quota(self.tenant_id, self.byte_len);
    unregister_live_handle(self.handle);
    if let Some(path) = self.path.take() {
      schedule_remove_paths(vec![path]);
    }
  }
}

/// One sealed transition segment stored in RAM or on disk.
enum SpillLoc {
  /// Segment kept below the transition buffer's `work_mem`.
  Memory(Rc<Vec<u8>>),
  /// Segment written under the spill root.
  Disk(PathBuf),
}

/// Owned read descriptor extracted synchronously before awaiting disk I/O.
pub(crate) enum SpillReadPlan {
  /// Segment kept in RAM.
  Memory(Rc<Vec<u8>>),
  /// Segment persisted at a spill path.
  Disk(PathBuf),
}

/// Disk-backed transition, cursor, and COPY staging spill.
///
/// `TransitionBuffer` keeps rows in RAM until its `work_mem` is reached and
/// only then seals a segment, so every segment handed to this device is already
/// above the budget. Disk transfers use the active runtime's `hio_fs` driver
/// positional operations so the single-core event loop never blocks on
/// filesystem I/O. Only an explicit `None` root keeps segments in memory. Byte
/// budgets are bounded at the instance, tenant, and core levels, and
/// dead-process or unowned spill files are swept asynchronously on startup.
pub struct HioSpill {
  /// Root directory of spill files; `None` keeps every segment in RAM.
  dir: Option<PathBuf>,
  /// Instance tag embedded in every handle.
  tag: u64,
  /// Next local segment index.
  next: u64,
  /// Optional tenant identifier for per-tenant quota accounting.
  tenant_id: Option<u64>,
  /// Per-instance byte cap.
  max_bytes: usize,
  /// Per-tenant per-core byte cap when `tenant_id` is set.
  tenant_max_bytes: usize,
  /// Bytes currently charged to this instance.
  used_bytes: usize,
  /// Segments written by this instance.
  page_map: HashMap<u64, SpillLoc>,
  /// Byte size recorded for each committed handle.
  size_map: HashMap<u64, usize>,
}

impl Default for HioSpill {
  fn default() -> Self {
    Self::new(default_spill_dir())
  }
}

impl HioSpill {
  /// Creates a spill device rooted at `dir`; `None` keeps segments in RAM.
  ///
  /// When a directory root is given inside an active `hio` runtime, a one-time
  /// non-blocking orphan sweep is scheduled for that root.
  pub fn new(dir: Option<PathBuf>) -> Self {
    if let Some(root) = dir.as_deref() {
      schedule_orphan_sweep(root);
    }
    Self {
      dir,
      tag: next_spill_tag(),
      next: 0,
      tenant_id: None,
      max_bytes: DEFAULT_SPILL_MAX_BYTES,
      tenant_max_bytes: DEFAULT_TENANT_SPILL_MAX_BYTES,
      used_bytes: 0,
      page_map: HashMap::default(),
      size_map: HashMap::default(),
    }
  }

  /// Associates this spill device with a tenant identifier for quota accounting.
  #[must_use]
  pub const fn with_tenant_id(mut self, tenant_id: u64) -> Self {
    self.tenant_id = Some(tenant_id);
    self
  }

  /// Overrides the maximum spill bytes allowed on this instance.
  #[must_use]
  pub const fn with_max_bytes(mut self, max_bytes: usize) -> Self {
    self.max_bytes = max_bytes;
    self
  }

  /// Overrides the per-tenant spill byte cap enforced on this core.
  #[must_use]
  pub const fn with_tenant_max_bytes(mut self, tenant_max_bytes: usize) -> Self {
    self.tenant_max_bytes = tenant_max_bytes;
    self
  }

  /// Number of segments written by this instance.
  pub fn segment_cnt(&self) -> usize {
    self.page_map.len()
  }

  /// Bytes currently occupied by segments owned by this instance.
  pub const fn used_bytes(&self) -> usize {
    self.used_bytes
  }

  /// Asynchronously sweeps orphan spill files in `dir` left by dead processes
  /// or unregistered handles on the calling core.
  pub async fn sweep_orphans(dir: &Path) -> Result<usize, Tier2Error> {
    Self::sweep_orphans_with(dir, probe_pid_liveness).await
  }

  /// Asynchronously sweeps orphan spill files in `dir`, asking `probe` for the
  /// liveness of every foreign process recorded in a spill file name.
  ///
  /// Files are removed only when their owner is confirmed exited; files of
  /// live or undecidable owners stay on disk.
  pub async fn sweep_orphans_with<F, Fut>(dir: &Path, probe: F) -> Result<usize, Tier2Error>
  where
    F: Fn(u32) -> Fut,
    Fut: Future<Output = PidLiveness>,
  {
    let name_li = list_dir_file_names(dir).await?;
    if name_li.is_empty() {
      return Ok(0);
    }
    let cur_pid = process::id();
    let cur_tid = format!("{:?}", thread::current().id());
    let mut dead_li = Vec::new();
    let mut unknown_cnt = 0usize;
    for name in name_li {
      let Some(parsed) = parse_spill_filename(&name) else {
        continue;
      };
      let is_orphan = if parsed.pid != cur_pid {
        match probe(parsed.pid).await {
          PidLiveness::Exited => true,
          PidLiveness::Alive => false,
          PidLiveness::Unknown => {
            unknown_cnt = unknown_cnt.saturating_add(1);
            log::debug!(
              "orphan spill sweep kept {name:?}: owner pid {} liveness unknown",
              parsed.pid
            );
            false
          }
        }
      } else if parsed.tid == cur_tid {
        let handle = (parsed.tag << 32) | (parsed.local & u64::from(u32::MAX));
        !is_live_handle(handle)
      } else {
        false
      };
      if is_orphan {
        dead_li.push(dir.join(name));
      }
    }
    if unknown_cnt > 0 {
      log::warn!("orphan spill sweep kept {unknown_cnt} file(s) with unverified owner in {dir:?}");
    }
    remove_orphan_batch(dead_li).await
  }

  /// Asynchronously sweeps orphan spill files in the process default spill directory.
  pub async fn sweep_default_orphans() -> Result<usize, Tier2Error> {
    let Some(dir) = default_spill_dir() else {
      return Ok(0);
    };
    Self::sweep_orphans(&dir).await
  }

  /// Allocates the next handle of this instance.
  fn next_handle(&mut self) -> u64 {
    let local = self.next & u64::from(u32::MAX);
    self.next = self.next.saturating_add(1);
    (self.tag << 32) | local
  }

  /// File holding one sealed segment, when a spill root is configured.
  fn path_of(&self, handle: u64) -> Option<PathBuf> {
    let dir = self.dir.as_ref()?;
    let tag = handle >> 32;
    let local = handle & u64::from(u32::MAX);
    Some(dir.join(format!(
      "transition-{}-{:?}-{tag}-{local}.spill",
      process::id(),
      thread::current().id()
    )))
  }

  /// Extracts an owned read descriptor so callers never hold `RefCell` across `.await`.
  pub(crate) fn read_plan(&self, handle: SpillHandle) -> Result<SpillReadPlan, Tier2Error> {
    if let Some(path) = self.path_of(handle.0) {
      return Ok(SpillReadPlan::Disk(path));
    }
    match self.page_map.get(&handle.0) {
      Some(SpillLoc::Memory(raw)) => Ok(SpillReadPlan::Memory(Rc::clone(raw))),
      Some(SpillLoc::Disk(path)) => Ok(SpillReadPlan::Disk(path.clone())),
      None => Err(Tier2Error::message("unknown transition spill segment")),
    }
  }

  /// Reads one framed segment asynchronously from a resolved [`SpillReadPlan`].
  pub(crate) async fn read_plan_bytes(plan: SpillReadPlan) -> Result<Rc<Vec<u8>>, Tier2Error> {
    match plan {
      SpillReadPlan::Memory(raw) => Ok(raw),
      SpillReadPlan::Disk(path) => read_disk_bytes(path).await.map(Rc::new),
    }
  }
}

/// Cached decoded segment `(seg_idx, rows)` kept within one `work_mem` segment.
type CachedSegment = (usize, Rc<Vec<RowImage>>);

/// Read-only transition table source shared across all `AFTER` triggers of one
/// statement.
///
/// Spilled segments remain on disk and are decoded on demand one segment at a
/// time (bounded by `work_mem`), so neither `AFTER ROW` nor `AFTER STATEMENT`
/// materializes the whole transition relation into RAM.
pub(crate) struct SharedTransitionSource {
  buffer: TransitionBuffer,
  spill: Rc<RefCell<HioSpill>>,
  /// Single-segment decoded cache bounded by one `work_mem` segment.
  cached_seg: RefCell<Option<CachedSegment>>,
}

impl SharedTransitionSource {
  /// Wraps a completed `TransitionBuffer` and its backing spill device.
  pub(crate) fn new(buffer: TransitionBuffer, spill: Rc<RefCell<HioSpill>>) -> Self {
    Self {
      buffer,
      spill,
      cached_seg: RefCell::new(None),
    }
  }

  /// Number of sealed spill segments.
  pub(crate) fn segment_cnt(&self) -> usize {
    self.buffer.segment_cnt()
  }

  /// Resident unspilled tail rows kept in RAM.
  pub(crate) fn ram_li(&self) -> &[RowImage] {
    self.buffer.ram_li()
  }

  /// Reads and decodes one spill segment asynchronously, caching at most one segment in RAM.
  pub(crate) async fn read_segment(&self, seg_idx: usize) -> Result<Rc<Vec<RowImage>>, Tier2Error> {
    if let Some((cached_idx, rows)) = self.cached_seg.borrow().as_ref()
      && *cached_idx == seg_idx
    {
      return Ok(Rc::clone(rows));
    }
    let handle = self
      .buffer
      .handle_li()
      .get(seg_idx)
      .copied()
      .ok_or_else(|| Tier2Error::message("transition segment index out of bounds"))?;
    let plan = self.spill.borrow().read_plan(handle)?;
    let raw = HioSpill::read_plan_bytes(plan).await?;
    let rows = TransitionBuffer::decode_segment_raw(raw.as_ref())
      .map_err(|err| Tier2Error::sql(err.sqlstate(), err.to_string()))?;
    let rc = Rc::new(rows);
    *self.cached_seg.borrow_mut() = Some((seg_idx, Rc::clone(&rc)));
    Ok(rc)
  }

  /// Discards all sealed spill segments when this source is exclusively owned.
  pub(crate) async fn clear_owned(rc: Rc<Self>) -> Result<(), String> {
    let Ok(mut inner) = Rc::try_unwrap(rc) else {
      return Ok(());
    };
    *inner.cached_seg.borrow_mut() = None;
    let mut spill = take(&mut *inner.spill.borrow_mut());
    let res = inner.buffer.clear(&mut spill).await;
    *inner.spill.borrow_mut() = spill;
    res.map_err(|err| err.to_string())
  }
}

impl TransitionSpill for HioSpill {
  type Error = Tier2Error;

  async fn write(&mut self, raw: Vec<u8>) -> Result<SpillHandle, Self::Error> {
    let byte_len = raw.len();
    try_reserve_quota(
      self.used_bytes,
      self.max_bytes,
      self.tenant_id,
      self.tenant_max_bytes,
      byte_len,
    )?;
    let handle = self.next_handle();
    let path_opt = self.path_of(handle);
    register_live_handle(handle);
    let mut guard = SpillWriteGuard {
      committed: false,
      tenant_id: self.tenant_id,
      byte_len,
      handle,
      path: path_opt.clone(),
    };
    let loc = match path_opt {
      Some(path) => {
        write_disk_bytes(path.clone(), raw).await?;
        SpillLoc::Disk(path)
      }
      None => SpillLoc::Memory(Rc::new(raw)),
    };
    guard.committed = true;
    self.used_bytes = self.used_bytes.saturating_add(byte_len);
    self.size_map.insert(handle, byte_len);
    self.page_map.insert(handle, loc);
    Ok(SpillHandle(handle))
  }

  async fn read(&self, handle: SpillHandle) -> Result<Vec<u8>, Self::Error> {
    match self.read_plan(handle)? {
      SpillReadPlan::Memory(raw) => Ok((*raw).clone()),
      SpillReadPlan::Disk(path) => read_disk_bytes(path).await,
    }
  }

  async fn discard(&mut self, handle: SpillHandle) -> Result<(), Self::Error> {
    let loc = self.page_map.remove(&handle.0);
    if let Some(bytes) = self.size_map.remove(&handle.0) {
      self.used_bytes = self.used_bytes.saturating_sub(bytes);
      release_quota(self.tenant_id, bytes);
      unregister_live_handle(handle.0);
    }
    let path = self.path_of(handle.0).or(match loc {
      Some(SpillLoc::Disk(path)) => Some(path),
      Some(SpillLoc::Memory(_)) | None => None,
    });
    if let Some(path) = path
      && let Err(err) = remove_disk_file(&path).await
    {
      // Cleanup is best-effort: the original trigger failure is more useful
      // than a removal error.
      log::warn!("transition spill cleanup failed for {path:?}: {err}");
    }
    Ok(())
  }
}

impl Drop for HioSpill {
  fn drop(&mut self) {
    let mut paths = Vec::new();
    for (_, loc) in self.page_map.drain() {
      if let SpillLoc::Disk(path) = loc {
        paths.push(path);
      }
    }
    for (handle, _) in self.size_map.drain() {
      unregister_live_handle(handle);
    }
    release_quota(self.tenant_id, take(&mut self.used_bytes));
    schedule_remove_paths(paths);
  }
}

/// Default spill root of this process.
fn default_spill_dir() -> Option<PathBuf> {
  Some(env::temp_dir().join("anydb-spill"))
}

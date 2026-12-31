//! Shared single-node symmetric storage stack assembly.
//!
//! This module owns the single assembly entry over a real `DiskObjStore +
//! HybridCache + ShardMgr` stack. The daemon boot path reuses `open_disk_obj`,
//! `open_hybrid_cache` and `new_shard_mgr`, while `open_local` wires a
//! single-node lease authority and durable epoch fence on top of them.

#[cfg(feature = "role-kv")]
pub use anydb_kv_txn::{CommitUsageMeter, KvNamespace, NamespaceUsageDelta};
use thiserror::Error;
#[cfg(feature = "role-obj")]
use {
  super::obj_adapter::LocalDiskObj,
  anydb_obj_disk::{DiskCfg, DiskObjStore},
  std::path::PathBuf,
};
#[cfg(feature = "role-kv")]
use {
  anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache},
  anydb_kv_shard::{HotCfg, ShardMgr},
  anydb_spi_obj::ObjStore,
  anydb_spi_type::NodeId,
  hio_cache::{HybridCfg, RegionCfg},
  hio_trait::FsExtDriver,
  std::rc::Rc,
};
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
use {
  anydb_kv_shard::{LeaseAuthority, RemoteLeaseClient, ShardAuthView},
  anydb_kv_txn::LsmKvStore,
  anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi},
  anydb_spi_type::{DeadlineMs, Epoch, ShardId},
  hio::{PlatDriver, try_current_driver},
  hio_exec::try_now_ms,
  hio_fs::File as HioFile,
  hio_trait::ErrorKind,
  hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, SysWallClock},
  ihash::{HashMap, HashMapExt},
  std::{cell::RefCell, path::Path, str},
};

/// Failure raised while opening, flushing, sealing or closing a `LocalNode`.
#[derive(Debug, Error)]
pub enum LocalError {
  /// No active `hio` runtime driver exists on the current thread.
  #[error("open_local requires an active hio runtime on the current thread")]
  NoRuntime,
  /// The persisted local fencing epoch file could not be decoded.
  #[error("invalid local epoch file content")]
  InvalidEpoch,
  /// Runtime filesystem operation failed.
  #[error(transparent)]
  Io(#[from] hio_trait::IoError),
  /// Disk object store failure.
  #[error(transparent)]
  Obj(#[from] anydb_spi_obj::ObjErr),
  /// Region cache failure.
  #[cfg(feature = "role-kv")]
  #[error(transparent)]
  Cache(#[from] hio_cache::DiskCacheErr),
  /// Shard lease manager failure.
  #[cfg(feature = "role-kv")]
  #[error(transparent)]
  Shard(#[from] anydb_kv_shard::ShardErr),
  /// LSM engine failure.
  #[cfg(feature = "role-kv")]
  #[error(transparent)]
  Lsm(#[from] anydb_kv_lsm::LsmErr),
  /// Key-value transaction or routing failure.
  #[cfg(feature = "role-kv")]
  #[error(transparent)]
  Kv(#[from] anydb_spi_kv::KvErr),
  /// Hybrid logical clock initialization failure.
  #[cfg(feature = "role-kv")]
  #[error(transparent)]
  Hlc(#[from] hlc_clock::HlcErr),
  /// Local lease authority protocol failure.
  #[cfg(feature = "role-kv")]
  #[error(transparent)]
  Driver(#[from] anydb_spi_cluster::DriverErr),
  /// Tenant control plane failure.
  #[cfg(feature = "role-kv")]
  #[error(transparent)]
  Tenant(#[from] anydb_tenant::Error),
  /// PostgreSQL engine context construction failure.
  #[cfg(feature = "role-sql")]
  #[error(transparent)]
  Engine(#[from] anydb_pg_engine::Error),
}

/// Opens a segment-append `DiskObjStore` under `root`.
///
/// # Errors
///
/// Returns an object store open or volume format failure.
#[cfg(feature = "role-obj")]
pub async fn open_disk_obj(root: PathBuf) -> Result<LocalDiskObj, LocalError> {
  let disk = DiskObjStore::open_dir(DiskCfg::new(root)).await?;
  Ok(LocalDiskObj::new(disk))
}

/// Opens one NVMe region cache and wraps it in a hybrid memory/disk cache.
///
/// # Errors
///
/// Returns a region cache open or hybrid cache initialization failure.
#[cfg(feature = "role-kv")]
pub async fn open_hybrid_cache<D: FsExtDriver>(
  driver: Rc<D>,
  region_cfg: RegionCfg,
  cache_cfg: HybridCfg,
  admit: HybridAdmit,
) -> Result<HybridCache<D, HybridAdmit>, LocalError> {
  let region = open_region_cache(driver, region_cfg).await?;
  Ok(HybridCache::try_with_cfg(cache_cfg, region, admit)?)
}

/// Creates a shard manager for `node_id` over the shared object store and cache.
///
/// # Errors
///
/// Returns a shard manager configuration failure.
#[cfg(feature = "role-kv")]
pub fn new_shard_mgr<O, D>(
  node_id: NodeId,
  lease_ttl_ms: u64,
  obj: O,
  cache: HybridCache<D>,
  hot_cfg: HotCfg,
) -> Result<ShardMgr<O, D, HybridCache<D>>, LocalError>
where
  O: ObjStore + Clone + 'static,
  D: FsExtDriver,
{
  Ok(ShardMgr::new(node_id, lease_ttl_ms, obj, cache, hot_cfg)?)
}

/// Subdirectory holding the segment-append object store.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
pub const OBJ_DIR: &str = "obj";
/// Subdirectory holding the NVMe region cache files.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
pub const CACHE_DIR: &str = "cache";
/// File persisting the monotonic local fencing epoch.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
pub const EPOCH_FILE: &str = "local_epoch";

// A single embedded process owns its data directory exclusively, so the lease
// spans the process lifetime instead of expiring under a short renewal window.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
const DEFAULT_LEASE_TTL_MS: u64 = 10 * 365 * 24 * 60 * 60 * 1_000;
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
const DEFAULT_CACHE_MEM_BYTE: usize = 8 * 1024 * 1024;
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
const DEFAULT_REGION_CNT: usize = 2;
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
const DEFAULT_REGION_BYTE: u64 = 4 * 1024 * 1024;

/// Cloneable shared handle around one [`DiskObjStore`] instance.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
pub type LocalObjStore = LocalDiskObj;

/// Static `KvStore` backend produced by [`open_local`].
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
pub type LocalKvStore = LsmKvStore<LocalObjStore, SysWallClock, PlatDriver>;

#[cfg(all(feature = "role-kv", feature = "role-obj"))]
type LocalShardMgr = ShardMgr<LocalObjStore, PlatDriver>;

/// Configuration of one embedded single-node storage stack.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalCfg {
  /// In-memory hybrid cache byte budget.
  pub cache_mem_byte: usize,
  /// Number of NVMe cache regions (`2..=1024`).
  pub region_cnt: usize,
  /// Aligned byte size of each NVMe cache region.
  pub region_byte: u64,
  /// Local shard lease TTL in milliseconds.
  pub lease_ttl_ms: u64,
  /// Node identifier recorded on shard fences.
  pub node_id: NodeId,
  /// Owned shard identifier.
  pub shard_id: ShardId,
}

#[cfg(all(feature = "role-kv", feature = "role-obj"))]
impl Default for LocalCfg {
  fn default() -> Self {
    Self {
      cache_mem_byte: DEFAULT_CACHE_MEM_BYTE,
      region_cnt: DEFAULT_REGION_CNT,
      region_byte: DEFAULT_REGION_BYTE,
      lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
      node_id: NodeId::new(1),
      shard_id: ShardId::new(0),
    }
  }
}

/// Live single-node storage stack owning one leased shard.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
pub struct LocalNode {
  kv: LocalKvStore,
  obj: LocalObjStore,
  mgr: Rc<LocalShardMgr>,
  cache: HybridCache<PlatDriver>,
  grant: LeaseGrant,
  commit_meter: Rc<CommitUsageMeter>,
}

#[cfg(all(feature = "role-kv", feature = "role-obj"))]
impl LocalNode {
  /// Returns a cloneable `KvStore` handle over the leased shard engine.
  #[must_use]
  pub fn kv_store(&self) -> LocalKvStore {
    self.kv.clone()
  }

  /// Returns the shared object store backing the shard.
  #[must_use]
  pub fn obj_store(&self) -> LocalObjStore {
    self.obj.clone()
  }

  /// Returns the active local shard lease.
  #[must_use]
  pub fn lease(&self) -> LeaseGrant {
    self.grant
  }

  /// Returns the commit-boundary namespace usage meter shared with the store.
  #[must_use]
  pub fn commit_meter(&self) -> &Rc<CommitUsageMeter> {
    &self.commit_meter
  }

  /// Returns the accumulated namespace byte and row totals across commits.
  #[must_use]
  pub fn usage_snapshot(&self) -> NamespaceUsageDelta {
    self.commit_meter.snapshot()
  }

  /// Flushes every pending memtable into durable SST objects.
  ///
  /// # Errors
  ///
  /// Returns a shard lease or LSM flush failure.
  pub async fn flush(&self) -> Result<(), LocalError> {
    let _ = self.mgr.engine_live(self.grant.shard)?.flush().await?;
    Ok(())
  }

  /// Seals the shard engine, releases the local lease and drains the cache.
  ///
  /// # Errors
  ///
  /// Returns a shard lease, LSM close or cache drain failure.
  pub async fn close(self) -> Result<(), LocalError> {
    let Self {
      kv,
      obj,
      mgr,
      cache,
      grant,
      commit_meter: _,
    } = self;
    let engine = mgr.engine_live(grant.shard)?;
    drop((kv, obj));
    engine.close().await?;
    mgr.remove_held_if_revoked(grant.shard, grant.epoch);
    drop(mgr);
    cache.close().await?;
    Ok(())
  }
}

/// Opens a persistent single-node storage stack under `data_dir`.
///
/// # Errors
///
/// Returns a driver, filesystem, object store, cache, lease, LSM or clock
/// initialization failure.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
pub async fn open_local(
  data_dir: impl AsRef<Path>,
  cfg: LocalCfg,
) -> Result<LocalNode, LocalError> {
  let root = data_dir.as_ref().to_path_buf();
  let driver = try_current_driver().ok_or(LocalError::NoRuntime)?;
  hio_fs::create_dir_all(&*driver, &root).await?;
  let epoch = next_local_epoch(&root).await?;

  let obj = open_disk_obj(root.join(OBJ_DIR)).await?;
  let region_cfg = RegionCfg::new(root.join(CACHE_DIR), cfg.region_cnt, cfg.region_byte);
  let cache = open_hybrid_cache(
    driver,
    region_cfg,
    HybridCfg::new(cfg.cache_mem_byte),
    HybridAdmit::default(),
  )
  .await?;
  let mgr = Rc::new(new_shard_mgr(
    cfg.node_id,
    cfg.lease_ttl_ms,
    obj.clone(),
    cache.clone(),
    HotCfg::default(),
  )?);

  let mut lease_cli = RemoteLeaseClient::new(Rc::clone(&mgr), LocalLeaseAuthority::new(epoch));
  let grant = lease_cli.acquire(cfg.shard_id).await?;
  let engine = mgr.engine_live(grant.shard)?;
  let clock = HlcClock::system(DEFAULT_MAX_DRIFT_MS)?;
  let kv = LsmKvStore::new(clock, vec![engine], grant.epoch.get())?;
  kv.set_owner(cfg.node_id);
  let commit_meter = Rc::new(CommitUsageMeter::new());
  kv.set_commit_meter(Rc::clone(&commit_meter));

  Ok(LocalNode {
    kv,
    obj,
    mgr,
    cache,
    grant,
    commit_meter,
  })
}

#[cfg(all(feature = "role-kv", feature = "role-obj"))]
async fn next_local_epoch(root: &Path) -> Result<Epoch, LocalError> {
  let path = root.join(EPOCH_FILE);
  let prev = match hio_fs::read(&hio::current_driver(), &path).await {
    Ok(raw) => parse_epoch(&raw)?,
    Err(err) if err.kind() == ErrorKind::NotFound => 0,
    Err(err) => return Err(LocalError::Io(err)),
  };
  let next = prev.saturating_add(1);
  write_epoch_atomic(root, &path, next).await?;
  Ok(Epoch::new(next))
}

#[cfg(all(feature = "role-kv", feature = "role-obj"))]
async fn write_epoch_atomic(root: &Path, path: &Path, epoch: u64) -> Result<(), LocalError> {
  let tmp_path = root.join(format!("{EPOCH_FILE}.tmp"));
  let driver = hio::current_driver();
  let file = HioFile::create(driver.clone(), &tmp_path).await?;
  let write_res = async {
    let (res, _) = file.write_all_at(epoch.to_string().into_bytes(), 0).await;
    res?;
    file.sync_all().await?;
    Ok::<(), hio_trait::IoError>(())
  }
  .await;
  let close_res = file.close().await;
  if let Err(err) = write_res.and(close_res) {
    let _ = hio_fs::remove_file(&*driver, &tmp_path).await;
    return Err(LocalError::Io(err));
  }
  if let Err(err) = hio_fs::rename(&*driver, &tmp_path, path).await {
    let _ = hio_fs::remove_file(&*driver, &tmp_path).await;
    return Err(LocalError::Io(err));
  }
  hio_fs::sync_dir(&*driver, root).await?;
  Ok(())
}

#[cfg(all(feature = "role-kv", feature = "role-obj"))]
fn parse_epoch(raw: &[u8]) -> Result<u64, LocalError> {
  str::from_utf8(raw)
    .ok()
    .and_then(|text| text.trim().parse::<u64>().ok())
    .ok_or(LocalError::InvalidEpoch)
}

/// Per-shard fencing state tracked by the single-node authority.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
struct LocalShardLease {
  fenced_epoch: Epoch,
  serviceable: Option<LeaseGrant>,
  seq: u64,
}

/// Mutable state of the in-process lease authority.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
struct LocalLeaseState {
  next_epoch: Epoch,
  shard_li: HashMap<ShardId, LocalShardLease>,
}

/// Lightweight lease authority owning every shard of a single embedded process.
///
/// The epoch sequence is seeded from a durable counter in the data directory so
/// every reopen fences the previous owner with a strictly higher epoch. The
/// published view mirrors the witness state machine closely enough for
/// `RemoteLeaseClient` to acquire, renew and revoke local ownership without a
/// consensus network.
#[cfg(all(feature = "role-kv", feature = "role-obj"))]
#[derive(Clone)]
struct LocalLeaseAuthority {
  state: Rc<RefCell<LocalLeaseState>>,
}

#[cfg(all(feature = "role-kv", feature = "role-obj"))]
impl LocalLeaseAuthority {
  /// Creates an authority whose first issued epoch is `epoch`.
  fn new(epoch: Epoch) -> Self {
    Self {
      state: Rc::new(RefCell::new(LocalLeaseState {
        next_epoch: epoch,
        shard_li: HashMap::new(),
      })),
    }
  }

  fn grant(shard: ShardId, owner: NodeId, epoch: Epoch, ttl_ms: u64) -> DriverResult<LeaseGrant> {
    let expire_ms = local_now_ms()?.saturating_add(ttl_ms);
    Ok(LeaseGrant {
      shard,
      owner,
      epoch,
      expire_ms: DeadlineMs(expire_ms),
    })
  }
}

#[cfg(all(feature = "role-kv", feature = "role-obj"))]
fn local_now_ms() -> DriverResult<u64> {
  try_now_ms().map_err(|_| DriverErr::Internal(Box::from("active hio runtime clock unavailable")))
}

#[cfg(all(feature = "role-kv", feature = "role-obj"))]
impl LeaseAuthority for LocalLeaseAuthority {
  async fn begin_handoff(&mut self, shard: ShardId, owner: NodeId) -> DriverResult<LeaseGrant> {
    let mut state = self.state.borrow_mut();
    let epoch = match state.shard_li.get(&shard) {
      Some(entry) => Epoch(entry.fenced_epoch.get().saturating_add(1)),
      None => state.next_epoch,
    };
    state.next_epoch = Epoch(state.next_epoch.get().max(epoch.get().saturating_add(1)));
    state.shard_li.insert(
      shard,
      LocalShardLease {
        fenced_epoch: epoch,
        serviceable: None,
        seq: 0,
      },
    );
    Ok(LeaseGrant {
      shard,
      owner,
      epoch,
      expire_ms: DeadlineMs(0),
    })
  }

  async fn publish(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let mut state = self.state.borrow_mut();
    let entry = state.shard_li.get_mut(&shard).ok_or(DriverErr::Fenced)?;
    if entry.fenced_epoch != epoch {
      return Err(DriverErr::StaleEpoch {
        expected: entry.fenced_epoch,
        actual: epoch,
      });
    }
    entry.seq = entry.seq.saturating_add(1);
    let grant = Self::grant(shard, owner, epoch, ttl_ms)?;
    entry.serviceable = Some(grant);
    Ok(grant)
  }

  async fn renew(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    prev_gen: u64,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let mut state = self.state.borrow_mut();
    let entry = state.shard_li.get_mut(&shard).ok_or(DriverErr::Fenced)?;
    if entry.fenced_epoch != epoch || entry.seq != prev_gen {
      return Err(DriverErr::StaleEpoch {
        expected: entry.fenced_epoch,
        actual: epoch,
      });
    }
    entry.seq = entry.seq.saturating_add(1);
    let grant = Self::grant(shard, owner, epoch, ttl_ms)?;
    entry.serviceable = Some(grant);
    Ok(grant)
  }

  async fn revoke(
    &mut self,
    shard: ShardId,
    _owner: NodeId,
    epoch: Epoch,
    seq: u64,
  ) -> DriverResult<()> {
    let mut state = self.state.borrow_mut();
    let entry = state.shard_li.get_mut(&shard).ok_or(DriverErr::Fenced)?;
    if entry.fenced_epoch != epoch || entry.seq != seq {
      return Err(DriverErr::StaleEpoch {
        expected: entry.fenced_epoch,
        actual: epoch,
      });
    }
    entry.serviceable = None;
    Ok(())
  }

  async fn sync_view(&self, shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let state = self.state.borrow();
    let Some(entry) = state.shard_li.get(&shard) else {
      return Ok(None);
    };
    Ok(Some((
      ShardAuthView {
        fenced_epoch: entry.fenced_epoch,
        serviceable: entry.serviceable,
      },
      entry.seq,
    )))
  }
}

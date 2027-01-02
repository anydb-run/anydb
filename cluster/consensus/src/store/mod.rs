//! Asynchronous durable storage trait, `hio` filesystem WAL/checkpoint log, and log identity anchoring.

mod identity;
mod snap;
mod stream;

use std::{
  cell::Cell,
  future::Future,
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
  rc::Rc,
};

use hio_fs::{AtomicSyncMode, write_atomic_with};
use hio_trait::{FsDriver, IntoPathView, OpenOpt, SyncMode};
use ihash::{HashMap, HashMapExt};
use quepaxa_io::{ConsensusErr, PersistRecord, ValueKey};

pub use self::snap::{FsSnapReader, FsSnapStore, SnapPayloadReader, SnapPayloadStore};
pub(crate) use self::stream::write_all_at;
use self::{
  identity::{cleanup_stale_tmps, ensure_bound_dir_anchor, verify_dir_anchor_on_load},
  snap::{
    SNAP_FILE_SUFFIX, cleanup_snapshot_files, stream_spool_to_snapshot_file,
    verify_external_snapshot_aligned,
  },
  stream::read_stream_aligned,
};
use crate::{
  codec::{
    DataDigest, FrameSpec, MAX_WAL_DEDUP_KEYS, WalIdentity, WalWriteDedup, encode_wal_frame,
    encode_wal_frame_with_dedup,
  },
  error::{DriverErr, DriverResult},
  spool::{
    FsSnapSpoolStore, SNAP_TMP_DIR, SnapSpoolStore, cleanup_snap_tmp_dir, finish_spool_cleanup,
  },
};

const CKPT_FILE: &str = "checkpoint.bin";
const CKPT_TMP_FILE: &str = "checkpoint.tmp";
const WAL_FILE: &str = "wal.log";
pub(super) const STREAM_READ_WINDOW_BYTE: usize = 64 * 1024;

/// Asynchronous per-core durable write-ahead log and atomic checkpoint store.
pub trait DurableLog {
  /// Static snapshot temporary spool backend paired with this durable log.
  type Spool: SnapSpoolStore;
  /// Static external snapshot payload store paired with this durable log.
  type SnapStore: SnapPayloadStore;

  /// Loads all durable records starting from the latest verified checkpoint.
  fn load(&mut self) -> impl Future<Output = DriverResult<Vec<PersistRecord>>>;

  /// Appends an incremental batch durably before any dependent reply is sent.
  fn append_batch(&mut self, records: &[PersistRecord]) -> impl Future<Output = DriverResult<()>>;

  /// Atomically replaces the checkpoint with `records` and truncates older WAL entries.
  fn replace_checkpoint(
    &mut self,
    records: &[PersistRecord],
  ) -> impl Future<Output = DriverResult<()>>;

  /// Atomically replaces the checkpoint while streaming an external snapshot from `reader`,
  /// then closes and unlinks `reader`.
  fn replace_checkpoint_spooled(
    &mut self,
    records: &[PersistRecord],
    reader: <Self::Spool as SnapSpoolStore>::Reader,
    cleanup_errs: &Cell<u64>,
  ) -> impl Future<Output = DriverResult<()>>;

  /// Returns the static asynchronous snapshot temporary spool paired with this log.
  fn snap_spool(&self) -> Self::Spool;

  /// Returns the static external snapshot payload store paired with this log.
  fn snap_store(&self) -> Self::SnapStore;

  /// Returns the current checkpoint epoch tag.
  fn epoch(&self) -> u64;

  /// Returns the cluster and replica identity bound to this durable log.
  fn identity(&self) -> WalIdentity;
}

/// Validates every embedded snapshot checksum or metadata header before writing to durable storage.
pub(crate) fn verify_records_snapshots(records: &[PersistRecord]) -> DriverResult<()> {
  for rec in records {
    match rec {
      PersistRecord::Snapshot(snap) if !snap.verify() => return Err(DriverErr::CorruptSnapshot),
      PersistRecord::SnapshotMeta(meta) if !meta.verify_meta() => {
        return Err(DriverErr::CorruptSnapshot);
      }
      _ => {}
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

/// Asynchronous `hio_trait::FsDriver`-backed WAL and atomic checkpoint store.
///
/// Keeps the active `wal.log` descriptor open across incremental `append_batch` calls
/// without blocking the per-core event loop, and self-fences on any post-rename error.
pub struct HioFsDurableLog<D: FsDriver> {
  driver: Rc<D>,
  dir: PathBuf,
  wal_file: Option<D::File>,
  wal_len: u64,
  wal_next_seq: u64,
  wal_parent_crc: u32,
  wal_dedup: HashMap<ValueKey, DataDigest>,
  identity: WalIdentity,
  require_anchor: bool,
  epoch: u64,
  loaded: bool,
  fenced: bool,
}

struct PersistCancelFence<'a, D: FsDriver> {
  fenced: &'a mut bool,
  _driver: &'a D,
  armed: bool,
}

impl<'a, D: FsDriver> PersistCancelFence<'a, D> {
  #[inline]
  fn new(fenced: &'a mut bool, driver: &'a D) -> Self {
    Self {
      fenced,
      _driver: driver,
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
    }
  }
}

/// Platform-default asynchronous durable log specialized onto `hio::PlatDriver`.
#[cfg(feature = "test-hooks")]
pub type FsDurableLog = HioFsDurableLog<hio::PlatDriver>;

impl<D: FsDriver> Drop for HioFsDurableLog<D> {
  fn drop(&mut self) {
    if let Some(file) = self.wal_file.take() {
      self.driver.file_drop(file);
    }
  }
}

impl<D: FsDriver> HioFsDurableLog<D> {
  async fn open_wal_handle(driver: &D, dir: &Path) -> DriverResult<D::File> {
    let wal_path = dir.join(WAL_FILE);
    let wal_existed = stat_exists(driver, &wal_path).await?;
    let wal_opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create(!wal_existed);
    let wal_file = driver
      .file_open(wal_path.as_path().into_path_view(), wal_opt)
      .await
      .map_err(map_io)?;
    if !wal_existed && let Err(err) = driver.fs_sync_dir(dir.into_path_view()).await {
      driver.file_drop(wal_file);
      return Err(map_io(err));
    }
    Ok(wal_file)
  }

  /// Opens or initializes a witness log directory on `driver`, keeping `wal.log` open.
  pub async fn open(driver: Rc<D>, dir: PathBuf) -> DriverResult<Self> {
    driver
      .fs_mkdir_all(dir.as_path().into_path_view())
      .await
      .map_err(map_io)?;

    cleanup_stale_tmps(&*driver, &dir).await?;
    cleanup_snap_tmp_dir(&*driver, &dir).await?;

    let wal_file = Self::open_wal_handle(&*driver, &dir).await?;

    Ok(Self {
      driver,
      dir,
      wal_file: Some(wal_file),
      wal_len: 0,
      wal_next_seq: 0,
      wal_parent_crc: 0,
      wal_dedup: HashMap::new(),
      identity: WalIdentity::default(),
      require_anchor: false,
      epoch: 0,
      loaded: false,
      fenced: false,
    })
  }

  /// Opens or initializes a witness log directory strictly bound to `identity` via `witness.id`.
  ///
  /// Rejects unbound/half-zero identities, legacy `(0,0)` logs, and any directory or frame
  /// identity mismatch before returning.
  pub async fn open_bound(
    driver: Rc<D>,
    dir: PathBuf,
    identity: WalIdentity,
  ) -> DriverResult<Self> {
    if !identity.is_bound() {
      return Err(DriverErr::InvalidState(
        "bound durable log requires non-zero cluster_id and replica_id".into(),
      ));
    }
    driver
      .fs_mkdir_all(dir.as_path().into_path_view())
      .await
      .map_err(map_io)?;

    cleanup_stale_tmps(&*driver, &dir).await?;
    cleanup_snap_tmp_dir(&*driver, &dir).await?;
    ensure_bound_dir_anchor(&driver, &dir, identity).await?;

    let wal_file = Self::open_wal_handle(&*driver, &dir).await?;

    Ok(Self {
      driver,
      dir,
      wal_file: Some(wal_file),
      wal_len: 0,
      wal_next_seq: 0,
      wal_parent_crc: 0,
      wal_dedup: HashMap::new(),
      identity,
      require_anchor: true,
      epoch: 0,
      loaded: false,
      fenced: false,
    })
  }

  /// Binds explicit cluster and replica identity enforced across all checkpoint and WAL frames.
  #[must_use]
  pub const fn with_identity(mut self, identity: WalIdentity) -> Self {
    self.identity = identity;
    self
  }

  /// Returns the current checkpoint epoch tag.
  pub const fn epoch(&self) -> u64 {
    self.epoch
  }

  /// Returns the next chained WAL `frame_seq` to be written.
  pub const fn wal_next_seq(&self) -> u64 {
    self.wal_next_seq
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

  async fn commit_checkpoint_frame(&mut self, next_epoch: u64, frame: Vec<u8>) -> DriverResult<()> {
    let ckpt_path = self.checkpoint_path();
    let mut fence = PersistCancelFence::new(&mut self.fenced, &*self.driver);
    write_atomic_with(
      &self.driver,
      ckpt_path.as_path(),
      Some(CKPT_TMP_FILE),
      AtomicSyncMode::Full,
      frame,
    )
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
    self.wal_next_seq = 0;
    self.wal_parent_crc = 0;
    self.wal_dedup.clear();
    self.epoch = next_epoch;
    fence.disarm();
    Ok(())
  }
}

#[cfg(feature = "test-hooks")]
impl HioFsDurableLog<hio::PlatDriver> {
  /// Opens or initializes a witness log directory on the current `hio` runtime driver.
  pub async fn open_current(dir: PathBuf) -> DriverResult<Self> {
    Self::open(hio::current_driver(), dir).await
  }

  /// Opens or initializes a bound witness log directory on the current `hio` runtime driver.
  pub async fn open_bound_current(dir: PathBuf, identity: WalIdentity) -> DriverResult<Self> {
    Self::open_bound(hio::current_driver(), dir, identity).await
  }
}

impl<D: FsDriver + 'static> DurableLog for HioFsDurableLog<D> {
  type Spool = FsSnapSpoolStore<D>;
  type SnapStore = FsSnapStore<D>;

  fn snap_spool(&self) -> Self::Spool {
    FsSnapSpoolStore::new(Rc::clone(&self.driver), self.dir.join(SNAP_TMP_DIR))
  }

  fn snap_store(&self) -> Self::SnapStore {
    FsSnapStore::new(Rc::clone(&self.driver), self.dir.clone())
  }

  fn epoch(&self) -> u64 {
    self.epoch
  }

  fn identity(&self) -> WalIdentity {
    self.identity
  }

  async fn load(&mut self) -> DriverResult<Vec<PersistRecord>> {
    if self.fenced {
      return Err(DriverErr::Consensus(ConsensusErr::Fenced));
    }
    if self.identity.is_half_zero() {
      return Err(DriverErr::InvalidState(
        "half-zero wal identity is forbidden".into(),
      ));
    }
    if self.identity.is_bound() {
      verify_dir_anchor_on_load(&*self.driver, &self.dir, self.identity, self.require_anchor)
        .await?;
    }
    let mut records = Vec::new();
    let mut ckpt_epoch = 0_u64;
    let mut ext_meta = None;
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
      let read_res = read_stream_aligned(&*self.driver, &ckpt_file, 0, self.identity, true).await;
      let close_res = self.driver.file_close(ckpt_file).await.map_err(map_io);
      let ckpt_out = read_res?;
      close_res?;
      ckpt_epoch = ckpt_out.last_epoch;
      for rec in &ckpt_out.records {
        if let PersistRecord::SnapshotMeta(meta) = rec {
          ext_meta = Some(meta.clone());
        }
      }
      records.extend(ckpt_out.records);
    }
    if let Some(ref meta) = ext_meta {
      verify_external_snapshot_aligned(&*self.driver, &self.dir, ckpt_epoch, meta).await?;
      cleanup_snapshot_files(&*self.driver, &self.dir, Some(ckpt_epoch), SNAP_FILE_SUFFIX).await?;
    } else {
      cleanup_snapshot_files(&*self.driver, &self.dir, None, SNAP_FILE_SUFFIX).await?;
    }
    self.epoch = ckpt_epoch;

    let wal_file = self
      .wal_file
      .as_ref()
      .ok_or_else(|| DriverErr::InvalidState("wal handle closed".into()))?;
    let stat = self.driver.file_stat(wal_file).await.map_err(map_io)?;
    let wal_out =
      read_stream_aligned(&*self.driver, wal_file, ckpt_epoch, self.identity, false).await?;
    records.extend(wal_out.records);
    if wal_out.all_obsolete {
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
      self.wal_next_seq = 0;
      self.wal_parent_crc = 0;
      self.wal_dedup.clear();
    } else {
      if wal_out.valid_len < stat.size {
        self
          .driver
          .file_set_len(wal_file, wal_out.valid_len)
          .await
          .map_err(map_io)?;
        self
          .driver
          .file_sync(wal_file, SyncMode::Full)
          .await
          .map_err(map_io)?;
      }
      self.wal_len = wal_out.valid_len;
      self.wal_next_seq = wal_out.next_seq;
      self.wal_parent_crc = wal_out.tail_crc;
      self.wal_dedup = wal_out.dedup_digests;
    }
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
    let mut dedup = WalWriteDedup::new(&self.wal_dedup);
    let (frame, hdr_crc) = encode_wal_frame_with_dedup(
      FrameSpec {
        epoch: self.epoch,
        frame_seq: self.wal_next_seq,
        parent_crc: self.wal_parent_crc,
        identity: self.identity,
        is_checkpoint: false,
      },
      records,
      &mut dedup,
    )?;
    let staged_dedup = dedup.into_staged();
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
    self.wal_next_seq = self.wal_next_seq.saturating_add(1);
    self.wal_parent_crc = hdr_crc;
    for (key, digest) in staged_dedup {
      if self.wal_dedup.len() < MAX_WAL_DEDUP_KEYS {
        self.wal_dedup.insert(key, digest);
      }
    }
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
    let (frame, _) = encode_wal_frame(
      FrameSpec {
        epoch: next_epoch,
        frame_seq: 0,
        parent_crc: 0,
        identity: self.identity,
        is_checkpoint: true,
      },
      records,
    )?;
    self.commit_checkpoint_frame(next_epoch, frame).await?;
    Ok(())
  }

  async fn replace_checkpoint_spooled(
    &mut self,
    records: &[PersistRecord],
    mut reader: <Self::Spool as SnapSpoolStore>::Reader,
    cleanup_errs: &Cell<u64>,
  ) -> DriverResult<()> {
    let pre_err = if self.fenced {
      Some(DriverErr::Consensus(ConsensusErr::Fenced))
    } else if !self.loaded {
      Some(DriverErr::InvalidState(
        "durable log must be loaded before replace_checkpoint".into(),
      ))
    } else if self.wal_file.is_none() {
      Some(DriverErr::InvalidState("wal handle closed".into()))
    } else {
      None
    };
    if let Some(err) = pre_err {
      finish_spool_cleanup(reader, cleanup_errs).await;
      return Err(err);
    }
    if let Err(err) = verify_records_snapshots(records) {
      finish_spool_cleanup(reader, cleanup_errs).await;
      return Err(err);
    }
    let Some(meta) = records.iter().find_map(|rec| match rec {
      PersistRecord::SnapshotMeta(m) => Some(m.clone()),
      _ => None,
    }) else {
      finish_spool_cleanup(reader, cleanup_errs).await;
      return Err(DriverErr::InvalidState(
        "spooled checkpoint missing SnapshotMeta".into(),
      ));
    };
    let next_epoch = self.epoch.saturating_add(1);
    let (frame, _) = match encode_wal_frame(
      FrameSpec {
        epoch: next_epoch,
        frame_seq: 0,
        parent_crc: 0,
        identity: self.identity,
        is_checkpoint: true,
      },
      records,
    ) {
      Ok(encoded) => encoded,
      Err(err) => {
        finish_spool_cleanup(reader, cleanup_errs).await;
        return Err(err);
      }
    };

    // Scope the cancel fence so a mid-stream drop fences the log before later self uses.
    let stream_res = {
      let mut fence = PersistCancelFence::new(&mut self.fenced, &*self.driver);
      let res = stream_spool_to_snapshot_file(
        &self.driver,
        &self.dir,
        next_epoch,
        &meta,
        &mut reader,
        cleanup_errs,
      )
      .await;
      fence.disarm();
      res
    };
    if let Err(err) = stream_res {
      self.fenced = true;
      finish_spool_cleanup(reader, cleanup_errs).await;
      return Err(err);
    }
    let commit_res = self.commit_checkpoint_frame(next_epoch, frame).await;
    finish_spool_cleanup(reader, cleanup_errs).await;
    commit_res?;
    Ok(())
  }
}

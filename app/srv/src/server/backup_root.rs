//! Runtime cross-shard backup root assembly, restore preflight, and replication attachment
//! (`ST1_15`).
//!
//! The coordinator turns live shard spans plus the catalog watermark into one immutable
//! [`BackupRootManifest`], exports incremental deltas through `db/pg/repl`, and enforces the
//! zero-write guarantee of restore preflight before a target node starts serving.

use std::{
  env, fs,
  path::{Path, PathBuf},
};

#[cfg(feature = "role-kv")]
use anydb_kv_format::ShardBackupSpanMeta;
use anydb_pg_proto::PgResult;
use anydb_pg_repl::{
  BACKUP_ROOT_FORMAT_VER, BackupRootExport, BackupRootManifest, BackupRootUpgrade, BackupSlotPin,
  CAP_DICT_KEY_PIN, CAP_LOG_SPAN, CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark,
  Error as ReplError, PgReplService, ReplBackend, RestoreEnv, RestorePlan, RestorePreflightSink,
  Result as ReplResult, ShardBackupSpan, export_backup_root, preflight_restore,
  upgrade_and_reexport,
};
use anydb_pg_server::SessionOpenSpi;
use anydb_spi_rel::CatalogBackupScan;
use anydb_spi_tenant::SessionIdentity;

use crate::error::{Error, Result};

/// Environment variable naming an optional runtime backup root manifest file.
const BACKUP_ROOT_ENV: &str = "ANYDB_BACKUP_ROOT";

/// Inputs for assembling one runtime backup root from live shard spans and catalog state.
#[derive(Debug, Clone)]
pub struct RuntimeBackupInput {
  /// Monotonic root epoch; every new or incremental root increments it.
  pub root_epoch: u64,
  /// Epoch of the parent root when this root is incremental.
  pub parent_root_epoch: Option<u64>,
  /// Commit timestamp every restored reader must observe.
  pub consistent_read_ts: u64,
  /// Cluster identifier the backup is taken from.
  pub cluster_id: u64,
  /// Keyspace identifier the backup is taken from.
  pub keyspace_id: u32,
  /// Logical replication slot positions pinned by this root.
  pub slot_li: Vec<BackupSlotPin>,
  /// One verified span per live storage shard.
  pub shard_li: Vec<ShardBackupSpan>,
  /// Catalog watermark of this root.
  pub catalog: CatalogWatermark,
}

/// Derives the capability bits a runtime root actually requires.
fn derived_cap_mask(shard_cnt: usize, catalog: &CatalogWatermark) -> u64 {
  let mut cap_mask = CAP_LOG_SPAN | CAP_DICT_KEY_PIN;
  if shard_cnt > 0 {
    cap_mask |= CAP_MULTI_SHARD;
  }
  let mut id_li = catalog.preserved_phys_id_li.clone();
  id_li.sort_unstable();
  if id_li
    .windows(2)
    .any(|pair| pair[1] != pair[0].saturating_add(1))
  {
    cap_mask |= CAP_NON_CONTIGUOUS_PHYS_ID;
  }
  cap_mask
}

/// Assembles one validated-shape runtime backup root manifest from live inputs.
///
/// Shard spans are sorted by shard identifier and duplicate shard identifiers are rejected, so
/// a root never publishes two conflicting spans for one independent storage shard.
pub fn assemble_backup_root(mut input: RuntimeBackupInput) -> ReplResult<BackupRootManifest> {
  if input.shard_li.is_empty() {
    return Err(ReplError::Corrupt("backup root shard list is empty"));
  }
  input.shard_li.sort_by_key(|span| span.shard_id);
  if input
    .shard_li
    .windows(2)
    .any(|pair| pair[0].shard_id == pair[1].shard_id)
  {
    return Err(ReplError::Corrupt("backup root duplicate shard id"));
  }
  let cap_mask = derived_cap_mask(input.shard_li.len(), &input.catalog);
  Ok(BackupRootManifest {
    format_ver: BACKUP_ROOT_FORMAT_VER,
    min_reader_ver: BACKUP_ROOT_FORMAT_VER,
    cap_mask,
    root_epoch: input.root_epoch,
    parent_root_epoch: input.parent_root_epoch,
    consistent_read_ts: input.consistent_read_ts,
    cluster_id: input.cluster_id,
    keyspace_id: input.keyspace_id,
    slot_li: input.slot_li,
    shard_li: input.shard_li,
    catalog: input.catalog,
  })
}

/// Assembles and incrementally exports one runtime backup root.
///
/// Every validation runs before the returned export list is meaningful, so unchanged immutable
/// SST objects already covered by `prev` are never exported twice.
pub fn export_runtime_backup_root(
  input: RuntimeBackupInput,
  prev: Option<&BackupRootManifest>,
) -> ReplResult<BackupRootExport> {
  let root = assemble_backup_root(input)?;
  export_backup_root(&root, prev)
}

/// Builds one runtime catalog watermark from a committed catalog scan and allocator ceilings.
///
/// Rejects ceilings that fall at or below an already committed identity so a restore can never
/// reuse a physical table id or PostgreSQL OID, while preserving every non-contiguous physical
/// table identifier observed in the catalog.
pub fn catalog_watermark_from_scan(
  scan: &CatalogBackupScan,
  next_phys_table_id: i64,
  next_phys_index_id: i64,
  next_pg_oid: u32,
  dict_ver: u64,
  key_ref: String,
) -> ReplResult<CatalogWatermark> {
  if next_phys_table_id <= scan.max_phys_table_id || next_pg_oid <= scan.max_pg_oid {
    return Err(ReplError::Corrupt(
      "backup catalog watermark below committed maximum",
    ));
  }
  if key_ref.trim().is_empty() {
    return Err(ReplError::Corrupt("backup root key reference missing"));
  }
  Ok(CatalogWatermark {
    next_phys_table_id,
    next_phys_index_id,
    next_pg_oid,
    preserved_phys_id_li: scan.preserved_phys_id_li.clone(),
    dict_ver,
    key_ref,
  })
}

/// Upgrades a restorable runtime root and re-exports only objects newly added to its shards.
pub fn upgrade_runtime_backup_root(
  prev: &BackupRootManifest,
  env: &RestoreEnv,
  spec: BackupRootUpgrade<'_>,
) -> ReplResult<BackupRootManifest> {
  upgrade_and_reexport(prev, env, spec)
}

/// Staging sink recording every validated restore write of one preflight.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RuntimeRestoreSink {
  shard_li: Vec<ShardBackupSpan>,
  catalog: Option<CatalogWatermark>,
}

impl RuntimeRestoreSink {
  /// Returns the number of state writes staged by restore preflight.
  #[must_use]
  pub fn write_cnt(&self) -> usize {
    self.shard_li.len() + usize::from(self.catalog.is_some())
  }

  /// Returns the validated shard spans applied in manifest order.
  #[must_use]
  pub fn shard_li(&self) -> &[ShardBackupSpan] {
    &self.shard_li
  }

  /// Returns the validated catalog watermark, if preflight applied one.
  #[must_use]
  pub fn catalog(&self) -> Option<&CatalogWatermark> {
    self.catalog.as_ref()
  }
}

impl RestorePreflightSink for RuntimeRestoreSink {
  fn apply_shard_span(&mut self, span: &ShardBackupSpan) -> ReplResult<()> {
    if self
      .shard_li
      .iter()
      .any(|applied| applied.shard_id == span.shard_id)
    {
      return Err(ReplError::Corrupt("duplicate restore shard span"));
    }
    self.shard_li.push(span.clone());
    Ok(())
  }

  fn apply_catalog_watermark(&mut self, watermark: &CatalogWatermark) -> ReplResult<()> {
    if self.catalog.is_some() {
      return Err(ReplError::Corrupt("duplicate restore catalog watermark"));
    }
    self.catalog = Some(watermark.clone());
    Ok(())
  }
}

/// Runs fail-closed restore preflight and proves that a rejected root wrote zero state.
pub fn preflight_runtime_restore(
  root: &BackupRootManifest,
  env: &RestoreEnv,
  sink: &mut RuntimeRestoreSink,
) -> ReplResult<RestorePlan> {
  match preflight_restore(root, env, sink) {
    Ok(plan) => Ok(plan),
    Err(err) => {
      if sink.write_cnt() != 0 {
        return Err(ReplError::Corrupt(
          "restore preflight wrote state before failing",
        ));
      }
      Err(err)
    }
  }
}

/// Delegating session opener that attaches the configured backup root to every replication
/// connection so `BASE_BACKUP` serves the live runtime root instead of being rejected.
pub struct BackupRootOpener<O> {
  inner: O,
  backup_root: Option<BackupRootManifest>,
}

impl<O> BackupRootOpener<O> {
  /// Wraps `inner` with an optional runtime backup root.
  #[must_use]
  pub fn new(inner: O, backup_root: Option<BackupRootManifest>) -> Self {
    Self { inner, backup_root }
  }

  /// Returns the attached runtime backup root, if any.
  #[must_use]
  pub fn backup_root(&self) -> Option<&BackupRootManifest> {
    self.backup_root.as_ref()
  }
}

impl<O, R> SessionOpenSpi for BackupRootOpener<O>
where
  O: SessionOpenSpi<Repl = PgReplService<R>>,
  R: ReplBackend + 'static,
{
  type Session = O::Session;
  type Repl = PgReplService<R>;

  async fn open_session(
    &self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    self.inner.open_session(auth, bypass_rls).await
  }

  async fn open_repl(&self, auth: &SessionIdentity) -> PgResult<Self::Repl> {
    let service = self.inner.open_repl(auth).await?;
    Ok(match &self.backup_root {
      Some(root) => service.with_backup_root(root.clone()),
      None => service,
    })
  }
}

/// Loads and validates one binary runtime backup root manifest from `path`.
pub fn load_backup_root(path: &Path) -> ReplResult<BackupRootManifest> {
  let raw =
    fs::read(path).map_err(|err| ReplError::Backend(format!("backup root read failed: {err}")))?;
  let root = BackupRootManifest::decode(&raw)?;
  let _ = export_backup_root(&root, None)?;
  Ok(root)
}

/// Loads the optional runtime backup root named by `BACKUP_ROOT_ENV`.
pub fn runtime_backup_root_from_env() -> Result<Option<BackupRootManifest>> {
  let Some(raw) = env::var_os(BACKUP_ROOT_ENV) else {
    return Ok(None);
  };
  let path = PathBuf::from(raw);
  if path.as_os_str().is_empty() {
    return Ok(None);
  }
  load_backup_root(&path)
    .map(Some)
    .map_err(|err| Error::Invalid(format!("{BACKUP_ROOT_ENV}: {err}")))
}

/// Converts one live LSM shard span into the backup root span shape.
#[cfg(feature = "role-kv")]
pub fn shard_span_from_meta(meta: &ShardBackupSpanMeta) -> ShardBackupSpan {
  ShardBackupSpan {
    shard_id: meta.shard_id,
    manifest_seq: meta.manifest_seq,
    wal_replay_start_seq: meta.wal_replay_start_seq,
    wal_retained_min_seq: meta.wal_retained_min_seq,
    wal_flushed_seq: meta.wal_flushed_seq,
    sst_obj_li: meta.sst_obj_li.clone(),
  }
}

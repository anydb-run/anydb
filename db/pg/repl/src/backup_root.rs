//! Backup root manifest re-export, capability negotiation, and restore preflight (`ST1_15`).
//!
//! The manifest model and its hand-rolled, bounds-checked big-endian codec are
//! defined once in `anydb_base`; this module maps codec failures onto the
//! replication error type and implements the restore preflight and upgrade
//! rules. Logical backup exporters diff a new root against its parent so
//! unchanged immutable SST objects are never copied twice, while restore
//! preflight fails closed before any state is touched.

use anydb_base::BackupManifestError;
pub use anydb_base::{
  BACKUP_ROOT_FORMAT_VER, BackupRootManifest, BackupSlotPin, CAP_DICT_KEY_PIN, CAP_LOG_SPAN,
  CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, ShardBackupSpan,
};
use ihash::{HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  lsn::LsnTsoCodec,
};

impl From<BackupManifestError> for Error {
  fn from(err: BackupManifestError) -> Self {
    match err {
      BackupManifestError::UnsupportedVersion(_) => {
        Error::Unsupported("backup root format version")
      }
      BackupManifestError::InvalidMinReaderVer { .. } => {
        Error::Corrupt("backup root min_reader_ver")
      }
      BackupManifestError::Truncated(label) | BackupManifestError::InvalidUtf8(label) => {
        Error::Corrupt(label)
      }
      BackupManifestError::InvalidParentFlag => Error::Corrupt("backup root parent flag"),
      BackupManifestError::TrailingBytes => Error::Corrupt("backup root trailing bytes"),
      BackupManifestError::EntryCountOverflow(label) => {
        Error::Syntax(format!("{label} exceeds {} entries", u16::MAX))
      }
      BackupManifestError::StringLenOverflow(label) => {
        Error::Syntax(format!("{label} exceeds {} bytes", u16::MAX))
      }
    }
  }
}

/// Result of exporting one backup root manifest.
///
/// The export carries the manifest that was validated, its encoded bytes, and
/// only the immutable SST objects a restore target still has to receive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupRootExport {
  /// Root manifest that was exported.
  pub root: BackupRootManifest,
  /// Encoded manifest bytes of `root`.
  pub encoded: Vec<u8>,
  /// Immutable SST objects this export has to publish.
  pub export_obj_li: Vec<String>,
}

fn validate_manifest_basics(root: &BackupRootManifest) -> Result<()> {
  if root.format_ver == 0 {
    return Err(Error::Unsupported("backup root format version"));
  }
  if root.min_reader_ver == 0 || root.min_reader_ver > root.format_ver {
    return Err(Error::Corrupt("backup root min_reader_ver"));
  }
  if root.consistent_read_ts == 0 {
    return Err(Error::Corrupt("backup root consistent_read_ts is zero"));
  }
  LsnTsoCodec::assert_commit_ts(root.consistent_read_ts)?;
  if root.shard_li.is_empty() {
    return Err(Error::Corrupt("backup root shard list is empty"));
  }
  let mut shard_set: HashSet<u64> = HashSet::new();
  for span in &root.shard_li {
    if !shard_set.insert(span.shard_id) {
      return Err(Error::Corrupt("backup root duplicate shard id"));
    }
    let replay_ceiling = span
      .wal_flushed_seq
      .checked_add(1)
      .ok_or(Error::Corrupt("shard backup wal log gap"))?;
    if span.wal_retained_min_seq > span.wal_replay_start_seq
      || span.wal_replay_start_seq > replay_ceiling
    {
      return Err(Error::Corrupt("shard backup wal log gap"));
    }
    for obj in &span.sst_obj_li {
      if obj.trim().is_empty() {
        return Err(Error::Corrupt("backup root sst object name empty"));
      }
    }
  }
  if root.catalog.key_ref.trim().is_empty() {
    return Err(Error::Corrupt("backup root key reference missing"));
  }
  let phys_ceiling = root
    .catalog
    .next_phys_table_id
    .max(root.catalog.next_phys_index_id);
  for id in &root.catalog.preserved_phys_id_li {
    if *id <= 0 || *id >= phys_ceiling {
      return Err(Error::Corrupt(
        "backup root preserved physical id out of range",
      ));
    }
  }
  Ok(())
}

/// Validates `root` against `prev` and encodes it for one backup export.
///
/// A parent chain is only accepted when `root` names `prev` as its parent,
/// advances the root epoch, and stays inside the same cluster and keyspace.
/// The root must carry a usable commit timestamp, at least one shard, continuous
/// WAL replay bounds, and no duplicate shard identifiers. The returned object
/// list is the delta over `prev`, so unchanged immutable SST objects are never
/// exported twice.
pub fn export_backup_root(
  root: &BackupRootManifest,
  prev: Option<&BackupRootManifest>,
) -> Result<BackupRootExport> {
  if let Some(prev) = prev {
    if root.parent_root_epoch != Some(prev.root_epoch) {
      return Err(Error::Corrupt("backup root parent epoch mismatch"));
    }
    if root.root_epoch <= prev.root_epoch {
      return Err(Error::Corrupt("backup root epoch must increase"));
    }
    if root.cluster_id != prev.cluster_id || root.keyspace_id != prev.keyspace_id {
      return Err(Error::Corrupt("backup root identity mismatch"));
    }
  }
  validate_manifest_basics(root)?;
  let encoded = root.encode()?;
  let export_obj_li = root.incremental_export_objs(prev);
  Ok(BackupRootExport {
    root: root.clone(),
    encoded,
    export_obj_li,
  })
}

/// Restore-side environment a reader can satisfy while replaying one root.
#[derive(Debug, Clone, Default)]
pub struct RestoreEnv {
  /// Reader version performing the restore.
  pub reader_ver: u16,
  /// Highest manifest format version this reader understands.
  pub max_supported_ver: u16,
  /// Capability bits this restore target can honour.
  pub supported_caps: u64,
  /// Immutable SST objects available in the restore target.
  pub available_objs: HashSet<String>,
  /// Dictionary versions available in the restore target.
  pub available_dicts: HashSet<u64>,
  /// Key references available in the restore target.
  pub available_keys: HashSet<String>,
}

/// Destination of a restore preflight that already passed every check.
pub trait RestorePreflightSink {
  /// Applies one validated shard backup span.
  fn apply_shard_span(&mut self, span: &ShardBackupSpan) -> Result<()>;
  /// Applies the validated catalog watermark.
  fn apply_catalog_watermark(&mut self, watermark: &CatalogWatermark) -> Result<()>;
}

/// Validated restore plan produced once every preflight check passed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestorePlan {
  /// Manifest format version that was restored.
  pub format_ver: u16,
  /// Capability bits required by the restored root.
  pub cap_mask: u64,
  /// Root epoch that was restored.
  pub root_epoch: u64,
  /// Commit timestamp the restored reader must observe.
  pub consistent_read_ts: u64,
  /// Validated shard spans in manifest order.
  pub shard_li: Vec<ShardBackupSpan>,
  /// Validated catalog watermark.
  pub catalog: CatalogWatermark,
  /// Distinct immutable SST objects the restored root references.
  pub obj_li: Vec<String>,
}

fn check_restorable(root: &BackupRootManifest, env: &RestoreEnv) -> Result<()> {
  validate_manifest_basics(root)?;
  if root.format_ver > env.max_supported_ver {
    return Err(Error::Unsupported("backup root format version"));
  }
  if env.reader_ver < root.min_reader_ver {
    return Err(Error::Unsupported("backup reader version"));
  }
  if root.cap_mask & !env.supported_caps != 0 {
    return Err(Error::Unsupported("backup root capability"));
  }
  for span in &root.shard_li {
    for obj in &span.sst_obj_li {
      if !env.available_objs.contains(obj) {
        return Err(Error::Corrupt("backup root sst object missing"));
      }
    }
  }
  if !env.available_dicts.contains(&root.catalog.dict_ver) {
    return Err(Error::Corrupt("backup root dictionary missing"));
  }
  if !env.available_keys.contains(&root.catalog.key_ref) {
    return Err(Error::Corrupt("backup root key reference missing"));
  }
  Ok(())
}

/// Validates `root` against `env` and only then applies it to `sink`.
///
/// Every compatibility, integrity, WAL-span, object, catalog, and physical-ID
/// check runs before the first sink call, so a rejected root leaves the sink
/// untouched.
pub fn preflight_restore(
  root: &BackupRootManifest,
  env: &RestoreEnv,
  sink: &mut impl RestorePreflightSink,
) -> Result<RestorePlan> {
  check_restorable(root, env)?;
  let mut obj_li = Vec::new();
  let mut seen: HashSet<String> = HashSet::new();
  for span in &root.shard_li {
    for obj in &span.sst_obj_li {
      if seen.insert(obj.clone()) {
        obj_li.push(obj.clone());
      }
    }
  }
  let plan = RestorePlan {
    format_ver: root.format_ver,
    cap_mask: root.cap_mask,
    root_epoch: root.root_epoch,
    consistent_read_ts: root.consistent_read_ts,
    shard_li: root.shard_li.clone(),
    catalog: root.catalog.clone(),
    obj_li,
  };
  for span in &plan.shard_li {
    sink.apply_shard_span(span)?;
  }
  sink.apply_catalog_watermark(&plan.catalog)?;
  Ok(plan)
}

/// Target parameters for upgrading and re-exporting a backup root manifest.
#[derive(Debug, Clone, Copy)]
pub struct BackupRootUpgrade<'a> {
  /// Format version written to the upgraded manifest.
  pub format_ver: u16,
  /// Capability flags advertised by the upgraded manifest.
  pub cap_mask: u64,
  /// Monotonically increasing root epoch.
  pub root_epoch: u64,
  /// Consistent read timestamp pinned by the upgraded root.
  pub consistent_read_ts: u64,
  /// Per-shard new SST object names appended in this upgrade.
  pub added_objs: &'a [(u64, Vec<String>)],
}

/// Resumes from a restorable `prev` root, upgrades it, and re-exports only new objects.
///
/// The upgraded manifest inherits every pinned catalog field, including
/// non-contiguous preserved physical IDs, records `prev.root_epoch` as its
/// parent, and appends `spec.added_objs` per shard without duplicating an object
/// the span already references.
pub fn upgrade_and_reexport(
  prev: &BackupRootManifest,
  env: &RestoreEnv,
  spec: BackupRootUpgrade<'_>,
) -> Result<BackupRootManifest> {
  check_restorable(prev, env)?;
  if spec.format_ver < prev.format_ver {
    return Err(Error::Unsupported("backup root format downgrade"));
  }
  if spec.root_epoch <= prev.root_epoch {
    return Err(Error::Corrupt("backup root epoch must increase"));
  }
  if spec.consistent_read_ts == 0 {
    return Err(Error::Corrupt("backup root consistent_read_ts is zero"));
  }
  LsnTsoCodec::assert_commit_ts(spec.consistent_read_ts)?;
  if spec.consistent_read_ts < prev.consistent_read_ts {
    return Err(Error::Corrupt(
      "backup root consistent_read_ts must not decrease",
    ));
  }
  let mut shard_li = prev.shard_li.clone();
  for (shard_id, obj_li) in spec.added_objs {
    let Some(span) = shard_li.iter_mut().find(|span| span.shard_id == *shard_id) else {
      return Err(Error::Corrupt("upgrade shard id not found"));
    };
    for obj in obj_li {
      if obj.trim().is_empty() {
        return Err(Error::Corrupt("backup root sst object name empty"));
      }
      if !span.sst_obj_li.contains(obj) {
        span.sst_obj_li.push(obj.clone());
      }
    }
  }
  Ok(BackupRootManifest {
    format_ver: spec.format_ver,
    min_reader_ver: spec.format_ver,
    cap_mask: spec.cap_mask,
    root_epoch: spec.root_epoch,
    parent_root_epoch: Some(prev.root_epoch),
    consistent_read_ts: spec.consistent_read_ts,
    cluster_id: prev.cluster_id,
    keyspace_id: prev.keyspace_id,
    slot_li: prev.slot_li.clone(),
    shard_li,
    catalog: prev.catalog.clone(),
  })
}

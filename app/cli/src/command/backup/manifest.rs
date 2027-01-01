//! `ST1_15` backup root manifest restore preflight, JSON/NestedText wrapper,
//! and chained upgrade re-export for the operations CLI.
//!
//! The manifest model and its binary codec are defined once in `anydb_base`
//! and reused here, so the CLI and `db/pg/repl` can never drift apart on the
//! wire layout. Manifests may also be read from JSON or NestedText through the
//! local serde wrappers, and every restore check fails closed before any file
//! is created or replaced.

use core::{cell::Cell, result::Result as CoreResult, str};
use std::{
  fs,
  io::{self, Write as _},
  path::{Path, PathBuf},
  process,
};

use anydb_base::BackupManifestError;
pub use anydb_base::{
  BACKUP_ROOT_FORMAT_VER, BackupRootManifest, BackupSlotPin, CAP_DICT_KEY_PIN, CAP_LOG_SPAN,
  CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, ShardBackupSpan,
};
use ihash::{HashSet, HashSetExt};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// Largest commit timestamp the LSN mapping can represent.
pub const TSO_ORDER_MASK: u64 = u64::MAX >> 1;

/// Restore-side environment a reader can satisfy while replaying one root.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreEnv {
  /// Reader version performing the restore.
  pub reader_ver: u16,
  /// Highest manifest format version this reader understands.
  pub max_supported_ver: u16,
  /// Capability bits this restore target can honour.
  pub supported_caps: u64,
  /// Immutable SST objects available in the restore target.
  pub available_objs: Vec<String>,
  /// Dictionary versions available in the restore target.
  pub available_dicts: Vec<u64>,
  /// Key references available in the restore target.
  pub available_keys: Vec<String>,
}

/// Validated restore plan produced once every preflight check passed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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

/// Serde view of one logical replication slot pin.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupSlotPinJson {
  name: String,
  confirmed_flush_lsn: u64,
  restart_lsn: u64,
}

impl From<&BackupSlotPin> for BackupSlotPinJson {
  fn from(pin: &BackupSlotPin) -> Self {
    Self {
      name: pin.name.clone(),
      confirmed_flush_lsn: pin.confirmed_flush_lsn,
      restart_lsn: pin.restart_lsn,
    }
  }
}

impl From<BackupSlotPinJson> for BackupSlotPin {
  fn from(pin: BackupSlotPinJson) -> Self {
    Self {
      name: pin.name,
      confirmed_flush_lsn: pin.confirmed_flush_lsn,
      restart_lsn: pin.restart_lsn,
    }
  }
}

/// Serde view of one shard backup span.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ShardBackupSpanJson {
  shard_id: u64,
  manifest_seq: u64,
  wal_replay_start_seq: u64,
  wal_retained_min_seq: u64,
  wal_flushed_seq: u64,
  sst_obj_li: Vec<String>,
}

impl From<&ShardBackupSpan> for ShardBackupSpanJson {
  fn from(span: &ShardBackupSpan) -> Self {
    Self {
      shard_id: span.shard_id,
      manifest_seq: span.manifest_seq,
      wal_replay_start_seq: span.wal_replay_start_seq,
      wal_retained_min_seq: span.wal_retained_min_seq,
      wal_flushed_seq: span.wal_flushed_seq,
      sst_obj_li: span.sst_obj_li.clone(),
    }
  }
}

impl From<ShardBackupSpanJson> for ShardBackupSpan {
  fn from(span: ShardBackupSpanJson) -> Self {
    Self {
      shard_id: span.shard_id,
      manifest_seq: span.manifest_seq,
      wal_replay_start_seq: span.wal_replay_start_seq,
      wal_retained_min_seq: span.wal_retained_min_seq,
      wal_flushed_seq: span.wal_flushed_seq,
      sst_obj_li: span.sst_obj_li,
    }
  }
}

/// Serde view of the catalog watermark.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogWatermarkJson {
  next_phys_table_id: i64,
  next_phys_index_id: i64,
  next_pg_oid: u32,
  preserved_phys_id_li: Vec<i64>,
  dict_ver: u64,
  key_ref: String,
}

impl From<&CatalogWatermark> for CatalogWatermarkJson {
  fn from(catalog: &CatalogWatermark) -> Self {
    Self {
      next_phys_table_id: catalog.next_phys_table_id,
      next_phys_index_id: catalog.next_phys_index_id,
      next_pg_oid: catalog.next_pg_oid,
      preserved_phys_id_li: catalog.preserved_phys_id_li.clone(),
      dict_ver: catalog.dict_ver,
      key_ref: catalog.key_ref.clone(),
    }
  }
}

impl From<CatalogWatermarkJson> for CatalogWatermark {
  fn from(catalog: CatalogWatermarkJson) -> Self {
    Self {
      next_phys_table_id: catalog.next_phys_table_id,
      next_phys_index_id: catalog.next_phys_index_id,
      next_pg_oid: catalog.next_pg_oid,
      preserved_phys_id_li: catalog.preserved_phys_id_li,
      dict_ver: catalog.dict_ver,
      key_ref: catalog.key_ref,
    }
  }
}

/// Serde view of one complete backup root manifest.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BackupRootManifestJson {
  format_ver: u16,
  min_reader_ver: u16,
  cap_mask: u64,
  root_epoch: u64,
  parent_root_epoch: Option<u64>,
  consistent_read_ts: u64,
  cluster_id: u64,
  keyspace_id: u32,
  slot_li: Vec<BackupSlotPinJson>,
  shard_li: Vec<ShardBackupSpanJson>,
  catalog: CatalogWatermarkJson,
}

impl From<&BackupRootManifest> for BackupRootManifestJson {
  fn from(root: &BackupRootManifest) -> Self {
    Self {
      format_ver: root.format_ver,
      min_reader_ver: root.min_reader_ver,
      cap_mask: root.cap_mask,
      root_epoch: root.root_epoch,
      parent_root_epoch: root.parent_root_epoch,
      consistent_read_ts: root.consistent_read_ts,
      cluster_id: root.cluster_id,
      keyspace_id: root.keyspace_id,
      slot_li: root.slot_li.iter().map(BackupSlotPinJson::from).collect(),
      shard_li: root
        .shard_li
        .iter()
        .map(ShardBackupSpanJson::from)
        .collect(),
      catalog: CatalogWatermarkJson::from(&root.catalog),
    }
  }
}

impl From<BackupRootManifestJson> for BackupRootManifest {
  fn from(root: BackupRootManifestJson) -> Self {
    Self {
      format_ver: root.format_ver,
      min_reader_ver: root.min_reader_ver,
      cap_mask: root.cap_mask,
      root_epoch: root.root_epoch,
      parent_root_epoch: root.parent_root_epoch,
      consistent_read_ts: root.consistent_read_ts,
      cluster_id: root.cluster_id,
      keyspace_id: root.keyspace_id,
      slot_li: root.slot_li.into_iter().map(BackupSlotPin::from).collect(),
      shard_li: root
        .shard_li
        .into_iter()
        .map(ShardBackupSpan::from)
        .collect(),
      catalog: CatalogWatermark::from(root.catalog),
    }
  }
}

/// Serde view of one validated restore plan.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RestorePlanJson {
  format_ver: u16,
  cap_mask: u64,
  root_epoch: u64,
  consistent_read_ts: u64,
  shard_li: Vec<ShardBackupSpanJson>,
  catalog: CatalogWatermarkJson,
  obj_li: Vec<String>,
}

impl From<&RestorePlan> for RestorePlanJson {
  fn from(plan: &RestorePlan) -> Self {
    Self {
      format_ver: plan.format_ver,
      cap_mask: plan.cap_mask,
      root_epoch: plan.root_epoch,
      consistent_read_ts: plan.consistent_read_ts,
      shard_li: plan
        .shard_li
        .iter()
        .map(ShardBackupSpanJson::from)
        .collect(),
      catalog: CatalogWatermarkJson::from(&plan.catalog),
      obj_li: plan.obj_li.clone(),
    }
  }
}

impl From<RestorePlanJson> for RestorePlan {
  fn from(plan: RestorePlanJson) -> Self {
    Self {
      format_ver: plan.format_ver,
      cap_mask: plan.cap_mask,
      root_epoch: plan.root_epoch,
      consistent_read_ts: plan.consistent_read_ts,
      shard_li: plan
        .shard_li
        .into_iter()
        .map(ShardBackupSpan::from)
        .collect(),
      catalog: CatalogWatermark::from(plan.catalog),
      obj_li: plan.obj_li,
    }
  }
}

impl Serialize for RestorePlan {
  fn serialize<S>(&self, serializer: S) -> CoreResult<S::Ok, S::Error>
  where
    S: serde::Serializer,
  {
    RestorePlanJson::from(self).serialize(serializer)
  }
}

impl<'de> Deserialize<'de> for RestorePlan {
  fn deserialize<D>(deserializer: D) -> CoreResult<Self, D::Error>
  where
    D: serde::Deserializer<'de>,
  {
    RestorePlanJson::deserialize(deserializer).map(RestorePlan::from)
  }
}

fn invalid(message: impl Into<String>) -> Error {
  Error::Invalid(message.into())
}

impl From<BackupManifestError> for Error {
  fn from(err: BackupManifestError) -> Self {
    match err {
      BackupManifestError::UnsupportedVersion(ver) => invalid(format!(
        "backup root format version {ver} is not supported by this build"
      )),
      BackupManifestError::InvalidMinReaderVer { .. } => {
        invalid("backup root min_reader_ver is out of range")
      }
      BackupManifestError::Truncated(label) | BackupManifestError::InvalidUtf8(label) => {
        invalid(format!("backup root truncated at {label}"))
      }
      BackupManifestError::InvalidParentFlag => invalid("backup root parent flag is invalid"),
      BackupManifestError::TrailingBytes => invalid("backup root has trailing bytes"),
      BackupManifestError::EntryCountOverflow(label) => {
        invalid(format!("{label} exceeds {} entries", u16::MAX))
      }
      BackupManifestError::StringLenOverflow(label) => {
        invalid(format!("{label} exceeds {} bytes", u16::MAX))
      }
    }
  }
}

/// Rejects a commit timestamp outside the advertised 63-bit LSN window.
fn assert_commit_ts(commit_ts: u64) -> Result<u64> {
  if commit_ts > TSO_ORDER_MASK {
    return Err(invalid(
      "backup root consistent_read_ts exceeds the 63-bit LSN window",
    ));
  }
  Ok(commit_ts)
}

/// Validates one root against a restore environment.
///
/// Every compatibility, integrity, WAL-span, object, catalog, and physical-ID
/// check runs here, and the first failure aborts the restore.
pub fn check_restorable(root: &BackupRootManifest, env: &RestoreEnv) -> Result<()> {
  if root.format_ver == 0 || root.format_ver > env.max_supported_ver {
    return Err(invalid(format!(
      "backup root format version {} is not supported by a restore target at version {}",
      root.format_ver, env.max_supported_ver
    )));
  }
  if root.min_reader_ver == 0 || root.min_reader_ver > root.format_ver {
    return Err(invalid("backup root min_reader_ver is out of range"));
  }
  if env.reader_ver < root.min_reader_ver {
    return Err(invalid(format!(
      "backup reader version {} is older than the required {}",
      env.reader_ver, root.min_reader_ver
    )));
  }
  if root.cap_mask & !env.supported_caps != 0 {
    return Err(invalid(format!(
      "backup root requires unsupported capability bits 0x{:x}",
      root.cap_mask & !env.supported_caps
    )));
  }
  if root.consistent_read_ts == 0 {
    return Err(invalid("backup root consistent_read_ts is zero"));
  }
  let _ = assert_commit_ts(root.consistent_read_ts)?;
  if root.shard_li.is_empty() {
    return Err(invalid("backup root shard list is empty"));
  }
  let mut shard_set: HashSet<u64> = HashSet::new();
  for span in &root.shard_li {
    if !shard_set.insert(span.shard_id) {
      return Err(invalid(format!(
        "backup root lists shard {} twice",
        span.shard_id
      )));
    }
    let replay_ceiling = span
      .wal_flushed_seq
      .checked_add(1)
      .ok_or_else(|| invalid("shard backup wal log gap"))?;
    if span.wal_retained_min_seq > span.wal_replay_start_seq
      || span.wal_replay_start_seq > replay_ceiling
    {
      return Err(invalid(format!(
        "shard {} backup wal log gap: retained {} replay {} flushed {}",
        span.shard_id, span.wal_retained_min_seq, span.wal_replay_start_seq, span.wal_flushed_seq
      )));
    }
    for obj in &span.sst_obj_li {
      if obj.trim().is_empty() {
        return Err(invalid("backup root sst object name is empty"));
      }
      if !env.available_objs.iter().any(|available| available == obj) {
        return Err(invalid(format!(
          "backup root sst object `{obj}` is missing"
        )));
      }
    }
  }
  if root.catalog.key_ref.trim().is_empty() {
    return Err(invalid("backup root key reference is empty"));
  }
  if !env.available_dicts.contains(&root.catalog.dict_ver) {
    return Err(invalid(format!(
      "backup root dictionary version {} is missing",
      root.catalog.dict_ver
    )));
  }
  if !env
    .available_keys
    .iter()
    .any(|key| key == &root.catalog.key_ref)
  {
    return Err(invalid(format!(
      "backup root key reference `{}` is missing",
      root.catalog.key_ref
    )));
  }
  let phys_ceiling = root
    .catalog
    .next_phys_table_id
    .max(root.catalog.next_phys_index_id);
  for id in &root.catalog.preserved_phys_id_li {
    if *id <= 0 || *id >= phys_ceiling {
      return Err(invalid(format!(
        "backup root preserved physical id {id} is out of range"
      )));
    }
  }
  Ok(())
}

/// Validates `root` against `env` and returns the restore plan.
///
/// Nothing is written anywhere: a rejected root produces no plan and touches
/// no file or directory.
pub fn preflight_restore(root: &BackupRootManifest, env: &RestoreEnv) -> Result<RestorePlan> {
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
  Ok(RestorePlan {
    format_ver: root.format_ver,
    cap_mask: root.cap_mask,
    root_epoch: root.root_epoch,
    consistent_read_ts: root.consistent_read_ts,
    shard_li: root.shard_li.clone(),
    catalog: root.catalog.clone(),
    obj_li,
  })
}

/// Upgrade inputs for one backup root re-export.
#[derive(Debug, Clone)]
pub struct BackupRootUpgrade<'a> {
  /// Format version of the upgraded manifest.
  pub format_ver: u16,
  /// Capability mask of the upgraded manifest.
  pub cap_mask: u64,
  /// Root epoch of the upgraded manifest.
  pub root_epoch: u64,
  /// Consistent read timestamp of the upgraded manifest.
  pub consistent_read_ts: u64,
  /// New immutable SST objects appended to known shards.
  pub added_objs: &'a [(u64, Vec<String>)],
}

/// Resumes from a restorable `prev` root, upgrades it, and re-exports only new objects.
///
/// The upgraded manifest inherits every pinned catalog field, including
/// non-contiguous preserved physical IDs, records `prev.root_epoch` as its
/// parent, and appends `added_objs` per shard without duplicating an object the
/// span already references.
pub fn upgrade_and_reexport(
  prev: &BackupRootManifest,
  env: &RestoreEnv,
  spec: BackupRootUpgrade<'_>,
) -> Result<BackupRootManifest> {
  check_restorable(prev, env)?;
  if spec.format_ver < prev.format_ver {
    return Err(invalid(format!(
      "backup root format downgrade from {} to {} is rejected",
      prev.format_ver, spec.format_ver
    )));
  }
  if spec.root_epoch <= prev.root_epoch {
    return Err(invalid(format!(
      "backup root epoch must increase above {}",
      prev.root_epoch
    )));
  }
  if spec.consistent_read_ts == 0 {
    return Err(invalid("backup root consistent_read_ts is zero"));
  }
  let _ = assert_commit_ts(spec.consistent_read_ts)?;
  if spec.consistent_read_ts < prev.consistent_read_ts {
    return Err(invalid(format!(
      "backup root consistent_read_ts {} regresses prior {}",
      spec.consistent_read_ts, prev.consistent_read_ts
    )));
  }
  let mut shard_li = prev.shard_li.clone();
  for (shard_id, obj_li) in spec.added_objs {
    let Some(span) = shard_li.iter_mut().find(|span| span.shard_id == *shard_id) else {
      return Err(invalid(format!(
        "upgrade shard id {shard_id} is not in the root"
      )));
    };
    for obj in obj_li {
      if obj.trim().is_empty() {
        return Err(invalid("backup root sst object name is empty"));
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

/// Decodes one manifest from binary bytes, JSON, or NestedText.
pub fn decode_manifest(raw: &[u8]) -> Result<BackupRootManifest> {
  let Some(text) = str::from_utf8(raw).ok() else {
    return Ok(BackupRootManifest::decode(raw)?);
  };
  let trimmed = text.trim_start();
  if trimmed.is_empty() {
    return Err(invalid("backup root manifest is empty"));
  }
  // A binary manifest version always starts with a zero byte, which no JSON or
  // NestedText document can, so the two families never overlap.
  if raw.first() == Some(&0) {
    return Ok(BackupRootManifest::decode(raw)?);
  }
  let dto: BackupRootManifestJson = if trimmed.starts_with('{') {
    sonic_rs::from_str(trimmed)
      .map_err(|err| invalid(format!("backup root manifest JSON is invalid: {err}")))?
  } else {
    serde_nt::from_str(trimmed)
      .map_err(|err| invalid(format!("backup root manifest NestedText is invalid: {err}")))?
  };
  Ok(BackupRootManifest::from(dto))
}

/// Reads one manifest file in binary, JSON, or NestedText form.
pub fn load_manifest(path: &Path) -> Result<BackupRootManifest> {
  let raw = fs::read(path)?;
  decode_manifest(&raw).map_err(|err| invalid(format!("manifest `{}`: {err}", path.display())))
}

/// Reads one restore environment file in JSON or NestedText form.
///
/// A missing path yields the empty environment, so every capability and object
/// check then has to be satisfied by explicit flags.
pub fn load_env(path: Option<&Path>) -> Result<RestoreEnv> {
  let Some(path) = path else {
    return Ok(RestoreEnv::default());
  };
  let raw = fs::read(path)?;
  let text = str::from_utf8(&raw).map_err(|_| {
    invalid(format!(
      "restore env `{}` is not UTF-8 text",
      path.display()
    ))
  })?;
  let trimmed = text.trim_start();
  if trimmed.is_empty() {
    return Err(invalid("restore env is empty"));
  }
  if trimmed.starts_with('{') {
    return sonic_rs::from_str::<RestoreEnv>(trimmed)
      .map_err(|err| invalid(format!("restore env JSON is invalid: {err}")));
  }
  serde_nt::from_str::<RestoreEnv>(trimmed)
    .map_err(|err| invalid(format!("restore env NestedText is invalid: {err}")))
}

/// Buffer size used when streaming one object file into its destination.
const COPY_BUF_LEN: usize = 64 * 1024;

/// Writes `data` to `path` through a synced temporary file and a rename.
///
/// The parent directory is created only here, so callers that validate before
/// committing leave no directory, file, or partial payload behind on failure.
/// The parent directory is synced after the rename so the directory entry
/// survives a crash.
pub fn write_atomic_bytes(path: &Path, data: &[u8]) -> Result<()> {
  write_atomic_with(path, |file| {
    file.write_all(data)?;
    Ok(())
  })
}

/// Streams `source` into `path` through a synced temporary file and a rename.
///
/// The copy uses a bounded buffer so large objects are never loaded into
/// memory as a whole.
pub fn write_atomic_file(path: &Path, source: &Path) -> Result<()> {
  write_atomic_with(path, |file| {
    let mut reader = io::BufReader::with_capacity(COPY_BUF_LEN, fs::File::open(source)?);
    io::copy(&mut reader, file)?;
    Ok(())
  })
}

/// Runs `fill` into a synced temporary file, renames it onto `path`, then
/// syncs the parent directory on Unix platforms.
fn write_atomic_with(path: &Path, fill: impl FnOnce(&mut fs::File) -> Result<()>) -> Result<()> {
  thread_local! {
    static TEMP_SEQ: Cell<u64> = const { Cell::new(0) };
  }
  let parent = path
    .parent()
    .filter(|dir| !dir.as_os_str().is_empty())
    .map(Path::to_path_buf);
  let dir = match parent {
    Some(dir) => {
      fs::create_dir_all(&dir)?;
      dir
    }
    None => PathBuf::from("."),
  };
  let name = path
    .file_name()
    .ok_or_else(|| invalid(format!("output path `{}` has no file name", path.display())))?;
  let temp_path = loop {
    let seq = TEMP_SEQ.with(|cell| {
      let seq = cell.get();
      cell.set(seq.wrapping_add(1));
      seq
    });
    let mut temp_name = name.to_os_string();
    temp_name.push(format!(".tmp.{}.{seq}", process::id()));
    let candidate = dir.join(temp_name);
    match fs::OpenOptions::new()
      .write(true)
      .create_new(true)
      .open(&candidate)
    {
      Ok(mut file) => {
        let write_result = (|| -> Result<()> {
          fill(&mut file)?;
          file.sync_all()?;
          Ok(())
        })();
        if let Err(err) = write_result {
          let _ = fs::remove_file(&candidate);
          return Err(err);
        }
        break candidate;
      }
      Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
      Err(err) => return Err(Error::Io(err)),
    }
  };
  if let Err(err) = fs::rename(&temp_path, path) {
    let _ = fs::remove_file(&temp_path);
    return Err(Error::Io(err));
  }
  sync_parent_dir(&dir)?;
  Ok(())
}

/// Syncs a directory so a completed rename survives a crash on Unix.
#[cfg(unix)]
fn sync_parent_dir(dir: &Path) -> Result<()> {
  let handle = fs::File::open(dir)?;
  handle.sync_all()?;
  Ok(())
}

/// Leaves the parent directory untouched on platforms without directory sync.
#[cfg(not(unix))]
fn sync_parent_dir(_dir: &Path) -> Result<()> {
  Ok(())
}

/// Serializes one manifest as pretty JSON bytes.
pub fn encode_manifest_json(root: &BackupRootManifest) -> Result<Vec<u8>> {
  let dto = BackupRootManifestJson::from(root);
  let mut text = sonic_rs::to_string_pretty(&dto)?;
  text.push('\n');
  Ok(text.into_bytes())
}

/// Serializes one manifest as NestedText.
pub fn encode_manifest_nested_text(root: &BackupRootManifest) -> Result<String> {
  let dto = BackupRootManifestJson::from(root);
  serde_nt::to_string(&dto)
    .map_err(|err| invalid(format!("backup root manifest NestedText is invalid: {err}")))
}

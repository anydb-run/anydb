//! Shared `ST1_15` backup root manifest model and big-endian codec.
//!
//! A backup root is one immutable manifest that pins the consistent read
//! timestamp, the per-shard WAL span and SST object list, and the catalog
//! watermark. Both the operations CLI and the replication engine encode and
//! decode this exact layout, so the model and codec live here as the single
//! authoritative definition.
//!
//! The layout is a hand-rolled, bounds-checked big-endian encoding: version
//! first, length-prefixed strings, then every field in declaration order.
//! Decoding rejects unknown versions, truncated payloads, non-UTF-8 strings,
//! and trailing bytes.

use core::str;

use ihash::{HashSet, HashSetExt};

/// Binary layout version of a backup root manifest known to this build.
pub const BACKUP_ROOT_FORMAT_VER: u16 = 1;

/// Capability bit: the root carries one span per independent storage shard.
pub const CAP_MULTI_SHARD: u64 = 1 << 0;

/// Capability bit: every shard span records a bounded WAL replay window.
pub const CAP_LOG_SPAN: u64 = 1 << 1;

/// Capability bit: the catalog watermark may preserve non-contiguous physical IDs.
pub const CAP_NON_CONTIGUOUS_PHYS_ID: u64 = 1 << 2;

/// Capability bit: the catalog watermark pins dictionary and key reference versions.
pub const CAP_DICT_KEY_PIN: u64 = 1 << 3;

/// One shard's immutable objects and WAL span inside a backup root.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShardBackupSpan {
  /// Storage shard identifier.
  pub shard_id: u64,
  /// Manifest sequence number this span was captured from.
  pub manifest_seq: u64,
  /// First WAL sequence that replay must apply.
  pub wal_replay_start_seq: u64,
  /// Oldest WAL sequence still retained by the source shard.
  pub wal_retained_min_seq: u64,
  /// Highest WAL sequence already flushed into immutable SST objects.
  pub wal_flushed_seq: u64,
  /// Immutable SST objects referenced by this span.
  pub sst_obj_li: Vec<String>,
}

/// Catalog watermark needed to resume writes after a restore.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogWatermark {
  /// Next physical table identifier allocator value.
  pub next_phys_table_id: i64,
  /// Next physical index identifier allocator value.
  pub next_phys_index_id: i64,
  /// Next PostgreSQL object identifier allocator value.
  pub next_pg_oid: u32,
  /// Explicitly preserved physical identifiers, which may be non-contiguous.
  pub preserved_phys_id_li: Vec<i64>,
  /// Pinned dictionary version identifier.
  pub dict_ver: u64,
  /// Pinned key reference name.
  pub key_ref: String,
}

/// Logical replication slot position pinned by one backup root.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupSlotPin {
  /// Slot name.
  pub name: String,
  /// Last LSN acknowledged by the subscriber when the root was taken.
  pub confirmed_flush_lsn: u64,
  /// Oldest WAL position the slot still needs.
  pub restart_lsn: u64,
}

/// Complete backup root manifest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackupRootManifest {
  /// Layout version of this manifest.
  pub format_ver: u16,
  /// Oldest reader version able to restore this manifest.
  pub min_reader_ver: u16,
  /// Capability bits required to interpret this manifest.
  pub cap_mask: u64,
  /// Monotonic root epoch; every re-export increments it.
  pub root_epoch: u64,
  /// Epoch of the manifest this root was incrementally derived from.
  pub parent_root_epoch: Option<u64>,
  /// Commit timestamp every restored reader must observe.
  pub consistent_read_ts: u64,
  /// Cluster identifier the backup was taken from.
  pub cluster_id: u64,
  /// Keyspace identifier the backup was taken from.
  pub keyspace_id: u32,
  /// Logical replication slot positions pinned by this root.
  pub slot_li: Vec<BackupSlotPin>,
  /// One span per storage shard.
  pub shard_li: Vec<ShardBackupSpan>,
  /// Catalog watermark of this root.
  pub catalog: CatalogWatermark,
}

/// Failure of the backup root manifest binary codec.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BackupManifestError {
  /// The manifest format version is not supported by this build.
  #[error("backup root format version {0} is not supported by this build")]
  UnsupportedVersion(u16),
  /// The minimum reader version is zero or above the manifest format version.
  #[error(
    "backup root min_reader_ver {min_reader_ver} is out of range for format version {format_ver}"
  )]
  InvalidMinReaderVer {
    /// Declared minimum reader version.
    min_reader_ver: u16,
    /// Declared manifest format version.
    format_ver: u16,
  },
  /// The payload ended before the labelled field.
  #[error("backup root truncated at {0}")]
  Truncated(&'static str),
  /// A length-prefixed string field is not valid UTF-8.
  #[error("backup root string {0} is not valid UTF-8")]
  InvalidUtf8(&'static str),
  /// The parent epoch presence byte is neither zero nor one.
  #[error("backup root parent flag is invalid")]
  InvalidParentFlag,
  /// Bytes remain after the last manifest field.
  #[error("backup root has trailing bytes")]
  TrailingBytes,
  /// A collection has more entries than its `u16` count field can express.
  #[error("{0} exceeds the 65535 entry limit")]
  EntryCountOverflow(&'static str),
  /// A string is longer than its `u16` length field can express.
  #[error("{0} exceeds the 65535 byte limit")]
  StringLenOverflow(&'static str),
}

fn push_u16(out: &mut Vec<u8>, value: u16) {
  out.extend_from_slice(&value.to_be_bytes());
}

fn push_u32(out: &mut Vec<u8>, value: u32) {
  out.extend_from_slice(&value.to_be_bytes());
}

fn push_u64(out: &mut Vec<u8>, value: u64) {
  out.extend_from_slice(&value.to_be_bytes());
}

fn push_i64(out: &mut Vec<u8>, value: i64) {
  out.extend_from_slice(&value.to_be_bytes());
}

fn push_count(
  out: &mut Vec<u8>,
  len: usize,
  label: &'static str,
) -> Result<(), BackupManifestError> {
  let count = u16::try_from(len).map_err(|_| BackupManifestError::EntryCountOverflow(label))?;
  out.extend_from_slice(&count.to_be_bytes());
  Ok(())
}

fn push_len_str(
  out: &mut Vec<u8>,
  text: &str,
  label: &'static str,
) -> Result<(), BackupManifestError> {
  let len = u16::try_from(text.len()).map_err(|_| BackupManifestError::StringLenOverflow(label))?;
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(text.as_bytes());
  Ok(())
}

/// Bounds-checked big-endian cursor over one decoded manifest payload.
struct Reader<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  fn take(&mut self, len: usize) -> Option<&'a [u8]> {
    let end = self.pos.checked_add(len)?;
    let chunk = self.raw.get(self.pos..end)?;
    self.pos = end;
    Some(chunk)
  }

  fn u8(&mut self) -> Option<u8> {
    Some(self.take(1)?[0])
  }

  fn u16(&mut self) -> Option<u16> {
    Some(u16::from_be_bytes(self.take(2)?.try_into().ok()?))
  }

  fn u32(&mut self) -> Option<u32> {
    Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))
  }

  fn u64(&mut self) -> Option<u64> {
    Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
  }

  fn i64(&mut self) -> Option<i64> {
    Some(i64::from_be_bytes(self.take(8)?.try_into().ok()?))
  }

  fn u16_string(&mut self, label: &'static str) -> Result<String, BackupManifestError> {
    let len = usize::from(self.u16().ok_or(BackupManifestError::Truncated(label))?);
    let raw = self
      .take(len)
      .ok_or(BackupManifestError::Truncated(label))?;
    str::from_utf8(raw)
      .map(str::to_owned)
      .map_err(|_| BackupManifestError::InvalidUtf8(label))
  }

  fn is_empty(&self) -> bool {
    self.pos == self.raw.len()
  }
}

fn next_u16(r: &mut Reader<'_>, label: &'static str) -> Result<u16, BackupManifestError> {
  r.u16().ok_or(BackupManifestError::Truncated(label))
}

fn next_u32(r: &mut Reader<'_>, label: &'static str) -> Result<u32, BackupManifestError> {
  r.u32().ok_or(BackupManifestError::Truncated(label))
}

fn next_u64(r: &mut Reader<'_>, label: &'static str) -> Result<u64, BackupManifestError> {
  r.u64().ok_or(BackupManifestError::Truncated(label))
}

fn next_i64(r: &mut Reader<'_>, label: &'static str) -> Result<i64, BackupManifestError> {
  r.i64().ok_or(BackupManifestError::Truncated(label))
}

fn next_count(r: &mut Reader<'_>, label: &'static str) -> Result<usize, BackupManifestError> {
  Ok(usize::from(next_u16(r, label)?))
}

impl BackupRootManifest {
  /// Encodes the manifest into its versioned binary layout.
  ///
  /// Only the layout version this build can also decode is accepted, so an
  /// exporter never writes bytes no reader in this build could verify.
  pub fn encode(&self) -> Result<Vec<u8>, BackupManifestError> {
    if self.format_ver != BACKUP_ROOT_FORMAT_VER {
      return Err(BackupManifestError::UnsupportedVersion(self.format_ver));
    }
    if self.min_reader_ver == 0 || self.min_reader_ver > self.format_ver {
      return Err(BackupManifestError::InvalidMinReaderVer {
        min_reader_ver: self.min_reader_ver,
        format_ver: self.format_ver,
      });
    }
    let mut out = Vec::new();
    push_u16(&mut out, self.format_ver);
    push_u16(&mut out, self.min_reader_ver);
    push_u64(&mut out, self.cap_mask);
    push_u64(&mut out, self.root_epoch);
    match self.parent_root_epoch {
      Some(parent) => {
        out.push(1);
        push_u64(&mut out, parent);
      }
      None => out.push(0),
    }
    push_u64(&mut out, self.consistent_read_ts);
    push_u64(&mut out, self.cluster_id);
    push_u32(&mut out, self.keyspace_id);
    push_count(&mut out, self.slot_li.len(), "backup root slot list")?;
    for slot in &self.slot_li {
      push_len_str(&mut out, &slot.name, "backup slot name")?;
      push_u64(&mut out, slot.confirmed_flush_lsn);
      push_u64(&mut out, slot.restart_lsn);
    }
    push_count(&mut out, self.shard_li.len(), "backup root shard list")?;
    for span in &self.shard_li {
      push_u64(&mut out, span.shard_id);
      push_u64(&mut out, span.manifest_seq);
      push_u64(&mut out, span.wal_replay_start_seq);
      push_u64(&mut out, span.wal_retained_min_seq);
      push_u64(&mut out, span.wal_flushed_seq);
      push_count(&mut out, span.sst_obj_li.len(), "backup root object list")?;
      for obj in &span.sst_obj_li {
        push_len_str(&mut out, obj, "backup root object name")?;
      }
    }
    push_i64(&mut out, self.catalog.next_phys_table_id);
    push_i64(&mut out, self.catalog.next_phys_index_id);
    push_u32(&mut out, self.catalog.next_pg_oid);
    push_count(
      &mut out,
      self.catalog.preserved_phys_id_li.len(),
      "backup root preserved id list",
    )?;
    for id in &self.catalog.preserved_phys_id_li {
      push_i64(&mut out, *id);
    }
    push_u64(&mut out, self.catalog.dict_ver);
    push_len_str(&mut out, &self.catalog.key_ref, "backup root key reference")?;
    Ok(out)
  }

  /// Decodes a manifest from its versioned binary layout.
  ///
  /// Unknown versions, truncated payloads, non-UTF-8 strings, and trailing
  /// bytes are rejected.
  pub fn decode(raw: &[u8]) -> Result<Self, BackupManifestError> {
    let mut r = Reader::new(raw);
    let format_ver = next_u16(&mut r, "backup root truncated")?;
    if format_ver != BACKUP_ROOT_FORMAT_VER {
      return Err(BackupManifestError::UnsupportedVersion(format_ver));
    }
    let min_reader_ver = next_u16(&mut r, "backup root truncated")?;
    if min_reader_ver == 0 || min_reader_ver > format_ver {
      return Err(BackupManifestError::InvalidMinReaderVer {
        min_reader_ver,
        format_ver,
      });
    }
    let cap_mask = next_u64(&mut r, "backup root truncated")?;
    let root_epoch = next_u64(&mut r, "backup root truncated")?;
    let parent_root_epoch = match r
      .u8()
      .ok_or(BackupManifestError::Truncated("backup root truncated"))?
    {
      0 => None,
      1 => Some(next_u64(&mut r, "backup root truncated")?),
      _ => return Err(BackupManifestError::InvalidParentFlag),
    };
    let consistent_read_ts = next_u64(&mut r, "backup root truncated")?;
    let cluster_id = next_u64(&mut r, "backup root truncated")?;
    let keyspace_id = next_u32(&mut r, "backup root truncated")?;
    let slot_cnt = next_count(&mut r, "backup root slot list")?;
    let mut slot_li = Vec::with_capacity(slot_cnt.min(64));
    for _ in 0..slot_cnt {
      let name = r.u16_string("backup slot name")?;
      let confirmed_flush_lsn = next_u64(&mut r, "backup slot position")?;
      let restart_lsn = next_u64(&mut r, "backup slot position")?;
      slot_li.push(BackupSlotPin {
        name,
        confirmed_flush_lsn,
        restart_lsn,
      });
    }
    let shard_cnt = next_count(&mut r, "backup root shard list")?;
    let mut shard_li = Vec::with_capacity(shard_cnt.min(64));
    for _ in 0..shard_cnt {
      let shard_id = next_u64(&mut r, "backup shard span")?;
      let manifest_seq = next_u64(&mut r, "backup shard span")?;
      let wal_replay_start_seq = next_u64(&mut r, "backup shard span")?;
      let wal_retained_min_seq = next_u64(&mut r, "backup shard span")?;
      let wal_flushed_seq = next_u64(&mut r, "backup shard span")?;
      let obj_cnt = next_count(&mut r, "backup root object list")?;
      let mut sst_obj_li = Vec::with_capacity(obj_cnt.min(64));
      for _ in 0..obj_cnt {
        sst_obj_li.push(r.u16_string("backup root object name")?);
      }
      shard_li.push(ShardBackupSpan {
        shard_id,
        manifest_seq,
        wal_replay_start_seq,
        wal_retained_min_seq,
        wal_flushed_seq,
        sst_obj_li,
      });
    }
    let next_phys_table_id = next_i64(&mut r, "backup catalog watermark")?;
    let next_phys_index_id = next_i64(&mut r, "backup catalog watermark")?;
    let next_pg_oid = next_u32(&mut r, "backup catalog watermark")?;
    let preserved_cnt = next_count(&mut r, "backup root preserved id list")?;
    let mut preserved_phys_id_li = Vec::with_capacity(preserved_cnt.min(64));
    for _ in 0..preserved_cnt {
      preserved_phys_id_li.push(next_i64(&mut r, "backup preserved id")?);
    }
    let dict_ver = next_u64(&mut r, "backup catalog watermark")?;
    let key_ref = r.u16_string("backup root key reference")?;
    if !r.is_empty() {
      return Err(BackupManifestError::TrailingBytes);
    }
    Ok(Self {
      format_ver,
      min_reader_ver,
      cap_mask,
      root_epoch,
      parent_root_epoch,
      consistent_read_ts,
      cluster_id,
      keyspace_id,
      slot_li,
      shard_li,
      catalog: CatalogWatermark {
        next_phys_table_id,
        next_phys_index_id,
        next_pg_oid,
        preserved_phys_id_li,
        dict_ver,
        key_ref,
      },
    })
  }

  /// Returns only the immutable SST objects this root adds over `prev`.
  ///
  /// Objects already exported by `prev` are never copied again, and an object
  /// listed by two spans of this root is exported once.
  pub fn incremental_export_objs(&self, prev: Option<&Self>) -> Vec<String> {
    let mut seen: HashSet<String> = HashSet::new();
    if let Some(prev) = prev {
      for span in &prev.shard_li {
        for obj in &span.sst_obj_li {
          let _ = seen.insert(obj.clone());
        }
      }
    }
    let mut out = Vec::new();
    for span in &self.shard_li {
      for obj in &span.sst_obj_li {
        if seen.insert(obj.clone()) {
          out.push(obj.clone());
        }
      }
    }
    out
  }
}

//! Shared `ST1_15` backup root manifest model and `AnyFrame v1`-framed codec.
//!
//! A backup root is one immutable manifest that pins the consistent read
//! timestamp, the per-shard WAL span and SST object list, and the catalog
//! watermark. Both the operations CLI and the replication engine encode and
//! decode this exact layout, so the model and codec live here as the single
//! authoritative definition.
//!
//! The wire payload is wrapped in an `AnyFrame v1` envelope (24-byte header with
//! magic, version, CRC32C header and payload checksums, and strict incompat
//! flags), uses `u32` collection/string length prefixes with anti-OOM caps,
//! stores 64-bit `keyspace_id`, rejects unknown `cap_mask` bits, and verifies
//! WAL sequence and replication slot LSN invariants on both encode and decode.

use core::{mem::size_of, str};

use anyframe::{
  Error as AnyFrameError, FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_frame, encode_frame,
};
use ihash::{HashSet, HashSetExt};

/// Binary layout version of a backup root manifest known to this build.
pub const BACKUP_ROOT_FORMAT_VER: u16 = 1;

/// `AnyFrame v1` domain magic for encoded backup root manifests.
const BACKUP_ROOT_MAGIC: [u8; 4] = *b"BKRM";

/// Maximum encoded payload size accepted by `BackupRootManifest::decode` (64 MiB).
const BACKUP_ROOT_MAX_PAYLOAD_LEN: usize = 64 * 1024 * 1024;

/// Maximum entries allowed in any manifest list to bound decode allocations.
const MAX_MANIFEST_ENTRIES: usize = 1_048_576;

/// Maximum string byte length allowed in any manifest string field.
const MAX_MANIFEST_STR_LEN: usize = 16 * 1024 * 1024;

/// Capability bit: the root carries one span per independent storage shard.
pub const CAP_MULTI_SHARD: u64 = 1 << 0;

/// Capability bit: every shard span records a bounded WAL replay window.
pub const CAP_LOG_SPAN: u64 = 1 << 1;

/// Capability bit: the catalog watermark may preserve non-contiguous physical IDs.
pub const CAP_NON_CONTIGUOUS_PHYS_ID: u64 = 1 << 2;

/// Capability bit: the catalog watermark pins dictionary and key reference versions.
pub const CAP_DICT_KEY_PIN: u64 = 1 << 3;

/// Bitmask of all defined capability bits in [`BackupRootManifest::cap_mask`].
pub const CAP_KNOWN_MASK: u64 =
  CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN;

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
  /// Keyspace identifier the backup was taken from (`u64` on wire, narrowed to `u32` until cross-crate widening).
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
  /// The payload ended before the labelled field or failed envelope integrity checks.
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
  /// A collection has more entries than the manifest limit allows.
  #[error("{0} exceeds the entry limit")]
  EntryCountOverflow(&'static str),
  /// A string is longer than the manifest limit allows.
  #[error("{0} exceeds the byte limit")]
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
  if len > MAX_MANIFEST_ENTRIES {
    return Err(BackupManifestError::EntryCountOverflow(label));
  }
  let count = u32::try_from(len).map_err(|_| BackupManifestError::EntryCountOverflow(label))?;
  out.extend_from_slice(&count.to_be_bytes());
  Ok(())
}

fn push_len_str(
  out: &mut Vec<u8>,
  text: &str,
  label: &'static str,
) -> Result<(), BackupManifestError> {
  if text.len() > MAX_MANIFEST_STR_LEN {
    return Err(BackupManifestError::StringLenOverflow(label));
  }
  let len = u32::try_from(text.len()).map_err(|_| BackupManifestError::StringLenOverflow(label))?;
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(text.as_bytes());
  Ok(())
}

fn validate_invariants(
  format_ver: u16,
  min_reader_ver: u16,
  cap_mask: u64,
  slot_li: &[BackupSlotPin],
  shard_li: &[ShardBackupSpan],
) -> Result<(), BackupManifestError> {
  if format_ver != BACKUP_ROOT_FORMAT_VER {
    return Err(BackupManifestError::UnsupportedVersion(format_ver));
  }
  if min_reader_ver == 0 || min_reader_ver > format_ver {
    return Err(BackupManifestError::InvalidMinReaderVer {
      min_reader_ver,
      format_ver,
    });
  }
  if (cap_mask & !CAP_KNOWN_MASK) != 0 {
    return Err(BackupManifestError::Truncated(
      "unknown backup root capability bits",
    ));
  }
  for slot in slot_li {
    if slot.restart_lsn > slot.confirmed_flush_lsn {
      return Err(BackupManifestError::Truncated("backup slot LSN order"));
    }
  }
  for span in shard_li {
    let Some(replay_ceiling) = span.wal_flushed_seq.checked_add(1) else {
      return Err(BackupManifestError::Truncated("shard WAL sequence bounds"));
    };
    if span.wal_retained_min_seq > span.wal_replay_start_seq
      || span.wal_replay_start_seq > replay_ceiling
    {
      return Err(BackupManifestError::Truncated("shard WAL sequence bounds"));
    }
  }
  Ok(())
}

fn map_frame_err(err: AnyFrameError) -> BackupManifestError {
  match err {
    AnyFrameError::Truncated => BackupManifestError::Truncated("backup root truncated"),
    AnyFrameError::TrailingBytes => BackupManifestError::TrailingBytes,
    AnyFrameError::HeaderChecksumMismatch => {
      BackupManifestError::Truncated("backup root header checksum")
    }
    AnyFrameError::PayloadChecksumMismatch => {
      BackupManifestError::Truncated("backup root payload checksum")
    }
    AnyFrameError::MagicMismatch => BackupManifestError::Truncated("backup root magic"),
    AnyFrameError::UnknownIncompatFlags(_) => {
      BackupManifestError::Truncated("backup root incompat flags")
    }
    AnyFrameError::UnsupportedChecksumAlg(_)
    | AnyFrameError::UnsupportedCompAlg(_)
    | AnyFrameError::UnsupportedEncAlg(_)
    | AnyFrameError::InvalidHeader
    | AnyFrameError::DetachedPayload => {
      BackupManifestError::Truncated("backup root algorithm flags")
    }
    AnyFrameError::PayloadTooLarge { .. }
    | AnyFrameError::LengthOverflow
    | AnyFrameError::OutputTooSmall => BackupManifestError::EntryCountOverflow("backup root frame"),
    _ => BackupManifestError::Truncated("backup root frame"),
  }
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

  fn remaining(&self) -> usize {
    self.raw.len().saturating_sub(self.pos)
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

  fn u32_string(&mut self, label: &'static str) -> Result<String, BackupManifestError> {
    let len_u32 = self.u32().ok_or(BackupManifestError::Truncated(label))?;
    let len =
      usize::try_from(len_u32).map_err(|_| BackupManifestError::StringLenOverflow(label))?;
    if len > MAX_MANIFEST_STR_LEN {
      return Err(BackupManifestError::StringLenOverflow(label));
    }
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

fn next_count(
  r: &mut Reader<'_>,
  min_elem_bytes: usize,
  label: &'static str,
) -> Result<usize, BackupManifestError> {
  let raw_cnt = next_u32(r, label)?;
  let cnt = usize::try_from(raw_cnt).map_err(|_| BackupManifestError::EntryCountOverflow(label))?;
  if cnt > MAX_MANIFEST_ENTRIES {
    return Err(BackupManifestError::EntryCountOverflow(label));
  }
  let min_bytes = cnt
    .checked_mul(min_elem_bytes)
    .ok_or(BackupManifestError::EntryCountOverflow(label))?;
  if min_bytes > r.remaining() {
    return Err(BackupManifestError::Truncated(label));
  }
  Ok(cnt)
}

impl BackupRootManifest {
  /// Encodes the manifest into an `AnyFrame v1`-enveloped binary layout.
  ///
  /// Only the layout version this build can also decode is accepted, unknown
  /// `cap_mask` bits are rejected, and WAL/LSN invariants are verified before
  /// sealing the frame.
  pub fn encode(&self) -> Result<Vec<u8>, BackupManifestError> {
    validate_invariants(
      self.format_ver,
      self.min_reader_ver,
      self.cap_mask,
      &self.slot_li,
      &self.shard_li,
    )?;
    let mut payload = Vec::new();
    push_u16(&mut payload, self.format_ver);
    push_u16(&mut payload, self.min_reader_ver);
    push_u64(&mut payload, self.cap_mask);
    push_u64(&mut payload, self.root_epoch);
    match self.parent_root_epoch {
      Some(parent) => {
        payload.push(1);
        push_u64(&mut payload, parent);
      }
      None => payload.push(0),
    }
    push_u64(&mut payload, self.consistent_read_ts);
    push_u64(&mut payload, self.cluster_id);
    push_u64(&mut payload, u64::from(self.keyspace_id));
    push_count(&mut payload, self.slot_li.len(), "backup root slot list")?;
    for slot in &self.slot_li {
      push_len_str(&mut payload, &slot.name, "backup slot name")?;
      push_u64(&mut payload, slot.confirmed_flush_lsn);
      push_u64(&mut payload, slot.restart_lsn);
    }
    push_count(&mut payload, self.shard_li.len(), "backup root shard list")?;
    for span in &self.shard_li {
      push_u64(&mut payload, span.shard_id);
      push_u64(&mut payload, span.manifest_seq);
      push_u64(&mut payload, span.wal_replay_start_seq);
      push_u64(&mut payload, span.wal_retained_min_seq);
      push_u64(&mut payload, span.wal_flushed_seq);
      push_count(
        &mut payload,
        span.sst_obj_li.len(),
        "backup root object list",
      )?;
      for obj in &span.sst_obj_li {
        push_len_str(&mut payload, obj, "backup root object name")?;
      }
    }
    push_i64(&mut payload, self.catalog.next_phys_table_id);
    push_i64(&mut payload, self.catalog.next_phys_index_id);
    push_u32(&mut payload, self.catalog.next_pg_oid);
    push_count(
      &mut payload,
      self.catalog.preserved_phys_id_li.len(),
      "backup root preserved id list",
    )?;
    for id in &self.catalog.preserved_phys_id_li {
      push_i64(&mut payload, *id);
    }
    push_u64(&mut payload, self.catalog.dict_ver);
    push_len_str(
      &mut payload,
      &self.catalog.key_ref,
      "backup root key reference",
    )?;
    let mut spec = FrameSpec::raw(BACKUP_ROOT_MAGIC, BACKUP_ROOT_FORMAT_VER);
    spec.incompat_flags = INCOMPAT_CANONICAL_STRICT;
    encode_frame(spec, &payload).map_err(map_frame_err)
  }

  /// Decodes and verifies a manifest from its `AnyFrame v1`-enveloped binary layout.
  ///
  /// Unknown versions, bad checksums, unknown capability/incompat bits,
  /// invalid WAL/LSN invariants, truncated payloads, non-UTF-8 strings, and
  /// trailing bytes are rejected.
  pub fn decode(raw: &[u8]) -> Result<Self, BackupManifestError> {
    let frame = decode_frame(
      raw,
      Some(BACKUP_ROOT_MAGIC),
      INCOMPAT_CANONICAL_STRICT,
      BACKUP_ROOT_MAX_PAYLOAD_LEN,
    )
    .map_err(map_frame_err)?;
    if frame.hdr.format_ver != BACKUP_ROOT_FORMAT_VER {
      return Err(BackupManifestError::UnsupportedVersion(
        frame.hdr.format_ver,
      ));
    }
    if frame.hdr.comp_and_checksum != 0 || frame.hdr.enc_alg != 0 {
      return Err(BackupManifestError::Truncated(
        "backup root algorithm flags",
      ));
    }
    let payload = frame.payload;
    let mut r = Reader::new(payload);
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
    if (cap_mask & !CAP_KNOWN_MASK) != 0 {
      return Err(BackupManifestError::Truncated(
        "unknown backup root capability bits",
      ));
    }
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
    let keyspace_id_u64 = next_u64(&mut r, "backup root truncated")?;
    let keyspace_id = u32::try_from(keyspace_id_u64)
      .map_err(|_| BackupManifestError::Truncated("backup root keyspace_id exceeds u32"))?;
    let slot_cnt = next_count(&mut r, size_of::<u32>() + 16, "backup root slot list")?;
    let mut slot_li = Vec::with_capacity(slot_cnt.min(64));
    for _ in 0..slot_cnt {
      let name = r.u32_string("backup slot name")?;
      let confirmed_flush_lsn = next_u64(&mut r, "backup slot position")?;
      let restart_lsn = next_u64(&mut r, "backup slot position")?;
      slot_li.push(BackupSlotPin {
        name,
        confirmed_flush_lsn,
        restart_lsn,
      });
    }
    let shard_cnt = next_count(&mut r, 40 + size_of::<u32>(), "backup root shard list")?;
    let mut shard_li = Vec::with_capacity(shard_cnt.min(64));
    for _ in 0..shard_cnt {
      let shard_id = next_u64(&mut r, "backup shard span")?;
      let manifest_seq = next_u64(&mut r, "backup shard span")?;
      let wal_replay_start_seq = next_u64(&mut r, "backup shard span")?;
      let wal_retained_min_seq = next_u64(&mut r, "backup shard span")?;
      let wal_flushed_seq = next_u64(&mut r, "backup shard span")?;
      let obj_cnt = next_count(&mut r, size_of::<u32>(), "backup root object list")?;
      let mut sst_obj_li = Vec::with_capacity(obj_cnt.min(64));
      for _ in 0..obj_cnt {
        sst_obj_li.push(r.u32_string("backup root object name")?);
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
    let preserved_cnt = next_count(&mut r, size_of::<i64>(), "backup root preserved id list")?;
    let mut preserved_phys_id_li = Vec::with_capacity(preserved_cnt.min(64));
    for _ in 0..preserved_cnt {
      preserved_phys_id_li.push(next_i64(&mut r, "backup preserved id")?);
    }
    let dict_ver = next_u64(&mut r, "backup catalog watermark")?;
    let key_ref = r.u32_string("backup root key reference")?;
    if !r.is_empty() {
      return Err(BackupManifestError::TrailingBytes);
    }
    validate_invariants(format_ver, min_reader_ver, cap_mask, &slot_li, &shard_li)?;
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
          // reason: HashSet::insert boolean return is unused when seeding seen objects.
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

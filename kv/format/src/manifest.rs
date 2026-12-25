//! Versioned `icode` Manifest checkpoints and incremental `VersionEdit` log with CRC32C framing.

use ihash::{HashSet, HashSetExt};

use crate::{
  codec::{Crc32cHasher, checked_u32, read_u16_le, read_u32_le, read_u64_le},
  error::{FormatErr, FormatResult},
  sst::FORMAT_VER,
};

/// Explicit Manifest checkpoint file magic bytes (`AMNF`).
pub const MANIFEST_MAGIC: [u8; 4] = *b"AMNF";
/// Explicit incremental Manifest edit file magic bytes (`AVED`).
pub const VERSION_EDIT_MAGIC: [u8; 4] = *b"AVED";
/// Fixed framed Manifest/VersionEdit header length (`magic(4) + ver(2) + len(4) + crc32c(4)`).
pub const MANIFEST_HEADER_LEN: usize = 14;
/// Fixed framed `VersionEdit` header length (`magic(4) + ver(2) + len(4) + crc32c(4)`).
pub const VERSION_EDIT_HEADER_LEN: usize = 14;
/// Default maximum SST metadata entries accepted in one Manifest.
pub const DEFAULT_MAX_MANIFEST_SSTS: usize = 1_048_576;
/// Default maximum total byte budget for a Manifest payload (64 MiB).
pub const DEFAULT_MAX_MANIFEST_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum key byte length inside [`SstMeta`].
pub const DEFAULT_MAX_MANIFEST_KEY_BYTES: usize = 64 * 1024;

/// Bounds enforced when encoding or decoding a [`Manifest`] or [`VersionEdit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManifestLimits {
  /// Maximum number of [`SstMeta`] entries.
  pub max_sst_cnt: usize,
  /// Maximum payload/expanded byte budget.
  pub max_total_bytes: usize,
  /// Maximum byte length of `min_key` or `max_key` in each [`SstMeta`].
  pub max_key_bytes: usize,
}

impl Default for ManifestLimits {
  fn default() -> Self {
    Self {
      max_sst_cnt: DEFAULT_MAX_MANIFEST_SSTS,
      max_total_bytes: DEFAULT_MAX_MANIFEST_BYTES,
      max_key_bytes: DEFAULT_MAX_MANIFEST_KEY_BYTES,
    }
  }
}

/// Compact metadata describing one SST belonging to a shard LSM (path derived from `(shard_id, sst_id)`).
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct SstMeta {
  /// Monotonic SST identifier within the shard.
  pub sst_id: u64,
  /// LSM level (`0` for freshly flushed SSTs).
  pub level: u8,
  /// Smallest key stored in this SST.
  pub min_key: Vec<u8>,
  /// Largest key stored in this SST.
  pub max_key: Vec<u8>,
  /// Total encoded object size in bytes.
  pub size_byte: u64,
  /// Number of entries inside this SST.
  pub entry_cnt: u64,
  /// Minimum MVCC/commit timestamp observed in this SST (`0` if unset).
  pub min_ts: u64,
  /// Maximum MVCC/commit timestamp observed in this SST (`0` if unset).
  pub max_ts: u64,
  /// Lowest sequence number contained in this SST (`0` if unset).
  pub smallest_seq: u64,
  /// Highest sequence number contained in this SST (`0` if unset).
  pub largest_seq: u64,
  /// Number of delete tombstones contained in this SST.
  pub tombstone_cnt: u64,
  /// Number of range deletion tombstones contained in this SST.
  pub range_del_cnt: u64,
  /// Bitflags recording SST properties (`0` default).
  pub flags: u32,
  /// Optional virtual SST backing `(backing_shard_id, backing_sst_id)` for zero-copy split/clone.
  pub backing: Option<(u64, u64)>,
  /// Storage pool identifier (`0` default; reserved for multi-pool tiering).
  pub pool_id: u32,
  /// Origin shard identifier (`0` default; reserved for cross-shard/clone provenance).
  pub origin_shard: u32,
}

impl SstMeta {
  /// Constructs compact SST metadata with extended counters initialized to `0`/`None`.
  pub fn new(
    sst_id: u64,
    level: u8,
    min_key: Vec<u8>,
    max_key: Vec<u8>,
    size_byte: u64,
    entry_cnt: u64,
  ) -> Self {
    Self {
      sst_id,
      level,
      min_key,
      max_key,
      size_byte,
      entry_cnt,
      min_ts: 0,
      max_ts: 0,
      smallest_seq: 0,
      largest_seq: 0,
      tombstone_cnt: 0,
      range_del_cnt: 0,
      flags: 0,
      backing: None,
      pool_id: 0,
      origin_shard: 0,
    }
  }

  /// Derives the canonical immutable object-storage key for this SST inside `shard_id`.
  #[inline]
  pub fn sst_obj_key(&self, shard_id: u64) -> String {
    let (target_shard, target_id) = self.backing.unwrap_or((shard_id, self.sst_id));
    format!("shard/{target_shard}/sst/{target_id:020}")
  }
}

/// Authoritative shard LSM manifest state (persisted as checkpoint + incremental [`VersionEdit`] log).
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct Manifest {
  /// Virtual shard identifier.
  pub shard_id: u64,
  /// Fencing epoch that wrote this manifest.
  pub epoch: u64,
  /// Monotonic edit log sequence folded into this manifest snapshot.
  pub edit_seq: u64,
  /// Next SST identifier to allocate on flush or compaction.
  pub next_sst_id: u64,
  /// Highest WAL sequence durably absorbed into flushed SSTs.
  pub wal_flushed_seq: u64,
  /// Lowest sequence protected from GC (e.g. active snapshot / compaction pin).
  pub low_watermark_seq: u64,
  /// Active SST tables sorted by level / flush order.
  pub sst_li: Vec<SstMeta>,
}

/// Immutable incremental Manifest delta written per flush, compaction, or watermark advance.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct VersionEdit {
  /// Virtual shard identifier owning this edit.
  pub shard_id: u64,
  /// Strictly monotonic edit sequence (`prev.edit_seq + 1`).
  pub edit_seq: u64,
  /// Authoritative fencing epoch of the writer.
  pub epoch: u64,
  /// Monotonic `next_sst_id` after applying this edit.
  pub next_sst_id: u64,
  /// Monotonic `wal_flushed_seq` after applying this edit.
  pub wal_flushed_seq: u64,
  /// Monotonic `low_watermark_seq` after applying this edit.
  pub low_watermark_seq: u64,
  /// Newly published SST entries added by this edit.
  pub add_sst_li: Vec<SstMeta>,
  /// Obsolete SST identifiers removed by this edit.
  pub del_sst_id_li: Vec<u64>,
}

fn validate_sst_meta(meta: &SstMeta, limits: ManifestLimits) -> FormatResult<usize> {
  if meta.min_key.len() > limits.max_key_bytes {
    return Err(FormatErr::PayloadTooLarge {
      len: meta.min_key.len(),
      limit: limits.max_key_bytes,
    });
  }
  if meta.max_key.len() > limits.max_key_bytes {
    return Err(FormatErr::PayloadTooLarge {
      len: meta.max_key.len(),
      limit: limits.max_key_bytes,
    });
  }
  if meta.min_key > meta.max_key {
    return Err(FormatErr::InvalidBlock(
      format!("sst {} min_key exceeds max_key", meta.sst_id).into(),
    ));
  }
  if meta.min_ts != 0 && meta.max_ts != 0 && meta.min_ts > meta.max_ts {
    return Err(FormatErr::InvalidBlock(
      format!("sst {} min_ts exceeds max_ts", meta.sst_id).into(),
    ));
  }
  if meta.smallest_seq != 0 && meta.largest_seq != 0 && meta.smallest_seq > meta.largest_seq {
    return Err(FormatErr::InvalidBlock(
      format!("sst {} smallest_seq exceeds largest_seq", meta.sst_id).into(),
    ));
  }
  meta
    .min_key
    .len()
    .checked_add(meta.max_key.len())
    .ok_or(FormatErr::PayloadTooLarge {
      len: usize::MAX,
      limit: limits.max_total_bytes,
    })
}

fn validate_sst_li(sst_li: &[SstMeta], limits: ManifestLimits) -> FormatResult<()> {
  if sst_li.len() > limits.max_sst_cnt {
    return Err(FormatErr::PayloadTooLarge {
      len: sst_li.len(),
      limit: limits.max_sst_cnt,
    });
  }
  let mut expanded = 0_usize;
  for meta in sst_li {
    let key_bytes = validate_sst_meta(meta, limits)?;
    expanded = expanded
      .checked_add(key_bytes)
      .ok_or(FormatErr::PayloadTooLarge {
        len: usize::MAX,
        limit: limits.max_total_bytes,
      })?;
    if expanded > limits.max_total_bytes {
      return Err(FormatErr::PayloadTooLarge {
        len: expanded,
        limit: limits.max_total_bytes,
      });
    }
  }
  Ok(())
}

fn frame_payload(magic: [u8; 4], payload: &[u8], limits: ManifestLimits) -> FormatResult<Vec<u8>> {
  if payload.len() > limits.max_total_bytes {
    return Err(FormatErr::PayloadTooLarge {
      len: payload.len(),
      limit: limits.max_total_bytes,
    });
  }
  let len = checked_u32(payload.len())?;
  let mut header_prefix = [0_u8; 10];
  header_prefix[0..4].copy_from_slice(&magic);
  header_prefix[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  header_prefix[6..10].copy_from_slice(&len.to_le_bytes());

  let mut hasher = Crc32cHasher::new();
  hasher.update(&header_prefix);
  hasher.update(payload);
  let sum = hasher.finalize();

  let mut out = Vec::with_capacity(MANIFEST_HEADER_LEN + payload.len());
  out.extend_from_slice(&header_prefix);
  out.extend_from_slice(&sum.to_le_bytes());
  out.extend_from_slice(payload);
  Ok(out)
}

fn unframe_payload(
  raw: &[u8],
  expected_magic: [u8; 4],
  limits: ManifestLimits,
) -> FormatResult<&[u8]> {
  if raw.len() < MANIFEST_HEADER_LEN {
    return Err(FormatErr::Truncated);
  }
  if raw[0..4] != expected_magic {
    return Err(FormatErr::BadMagic);
  }
  let ver = read_u16_le(raw, 4)?;
  if ver != FORMAT_VER {
    return Err(FormatErr::UnsupportedVer(ver));
  }
  let declared_len = read_u32_le(raw, 6)? as usize;
  let expected = read_u32_le(raw, 10)?;
  if declared_len > limits.max_total_bytes {
    return Err(FormatErr::PayloadTooLarge {
      len: declared_len,
      limit: limits.max_total_bytes,
    });
  }
  let payload = &raw[MANIFEST_HEADER_LEN..];
  if payload.len() < declared_len {
    return Err(FormatErr::Truncated);
  }
  if payload.len() > declared_len {
    return Err(FormatErr::InvalidBlock(Box::from(
      "trailing bytes after manifest payload",
    )));
  }

  let mut hasher = Crc32cHasher::new();
  hasher.update(&raw[0..10]);
  hasher.update(payload);
  let actual = hasher.finalize();
  if expected != actual {
    return Err(FormatErr::CorruptCrc { expected, actual });
  }
  Ok(payload)
}

/// Encodes a full [`Manifest`] checkpoint with checked `u32` bounds and default [`ManifestLimits`].
pub fn try_encode_manifest(manifest: &Manifest) -> FormatResult<Vec<u8>> {
  let limits = ManifestLimits::default();
  validate_sst_li(&manifest.sst_li, limits)?;
  let payload = icode::encode(manifest);
  frame_payload(MANIFEST_MAGIC, &payload, limits)
}

/// Encodes a [`Manifest`] checkpoint as `[magic: 4][ver: 2][len: 4][crc32c: 4][icode payload]`.
pub fn encode_manifest(manifest: &Manifest) -> FormatResult<Vec<u8>> {
  try_encode_manifest(manifest)
}

/// Verifies magic, version, length, and CRC32C and decodes a [`Manifest`] with default bounds.
pub fn decode_manifest(raw: &[u8]) -> FormatResult<Manifest> {
  decode_manifest_with_limits(raw, ManifestLimits::default())
}

/// Verifies magic, version, exact length, CRC32C, and expanded memory/column limits.
pub fn decode_manifest_with_limits(raw: &[u8], limits: ManifestLimits) -> FormatResult<Manifest> {
  let payload = unframe_payload(raw, MANIFEST_MAGIC, limits)?;
  let manifest: Manifest =
    icode::decode(payload).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))?;
  validate_sst_li(&manifest.sst_li, limits)?;
  let mut seen = HashSet::with_capacity(manifest.sst_li.len());
  for meta in &manifest.sst_li {
    if !seen.insert(meta.sst_id) {
      return Err(FormatErr::InvalidBlock(
        format!("duplicate sst_id {} in manifest", meta.sst_id).into(),
      ));
    }
  }
  Ok(manifest)
}

const EDIT_TAG_SHARD_ID: u8 = 128;
const EDIT_TAG_EDIT_SEQ: u8 = 129;
const EDIT_TAG_EPOCH: u8 = 130;
const EDIT_TAG_NEXT_SST_ID: u8 = 131;
const EDIT_TAG_WAL_FLUSHED_SEQ: u8 = 132;
const EDIT_TAG_LOW_WATERMARK_SEQ: u8 = 133;
const EDIT_TAG_ADD_SST: u8 = 134;
const EDIT_TAG_DEL_SST: u8 = 135;

fn push_tlv(out: &mut Vec<u8>, tag: u8, val: &[u8]) -> FormatResult<()> {
  let len = checked_u32(val.len())?;
  out.push(tag);
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(val);
  Ok(())
}

/// Encodes an incremental [`VersionEdit`] as tagged TLV records (`tag >= 128` incompatible) with CRC32C framing.
pub fn encode_version_edit(edit: &VersionEdit) -> FormatResult<Vec<u8>> {
  let limits = ManifestLimits::default();
  validate_sst_li(&edit.add_sst_li, limits)?;
  let mut payload = Vec::with_capacity(128 + edit.add_sst_li.len() * 64);
  push_tlv(
    &mut payload,
    EDIT_TAG_SHARD_ID,
    &edit.shard_id.to_le_bytes(),
  )?;
  push_tlv(
    &mut payload,
    EDIT_TAG_EDIT_SEQ,
    &edit.edit_seq.to_le_bytes(),
  )?;
  push_tlv(&mut payload, EDIT_TAG_EPOCH, &edit.epoch.to_le_bytes())?;
  push_tlv(
    &mut payload,
    EDIT_TAG_NEXT_SST_ID,
    &edit.next_sst_id.to_le_bytes(),
  )?;
  push_tlv(
    &mut payload,
    EDIT_TAG_WAL_FLUSHED_SEQ,
    &edit.wal_flushed_seq.to_le_bytes(),
  )?;
  push_tlv(
    &mut payload,
    EDIT_TAG_LOW_WATERMARK_SEQ,
    &edit.low_watermark_seq.to_le_bytes(),
  )?;
  for meta in &edit.add_sst_li {
    let encoded = icode::encode(meta);
    push_tlv(&mut payload, EDIT_TAG_ADD_SST, &encoded)?;
  }
  for del_id in &edit.del_sst_id_li {
    push_tlv(&mut payload, EDIT_TAG_DEL_SST, &del_id.to_le_bytes())?;
  }
  frame_payload(VERSION_EDIT_MAGIC, &payload, limits)
}

/// Verifies CRC32C and decodes an incremental [`VersionEdit`] with default bounds.
pub fn decode_version_edit(raw: &[u8]) -> FormatResult<VersionEdit> {
  decode_version_edit_with_limits(raw, ManifestLimits::default())
}

/// Verifies CRC32C and decodes a TLV [`VersionEdit`], rejecting unknown `tag >= 128` and skipping unknown `tag < 128`.
pub fn decode_version_edit_with_limits(
  raw: &[u8],
  limits: ManifestLimits,
) -> FormatResult<VersionEdit> {
  let payload = unframe_payload(raw, VERSION_EDIT_MAGIC, limits)?;
  let mut edit = VersionEdit {
    shard_id: 0,
    edit_seq: 0,
    epoch: 0,
    next_sst_id: 0,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    add_sst_li: Vec::new(),
    del_sst_id_li: Vec::new(),
  };
  let mut seen_singletons = 0_u8;
  let mut pos = 0_usize;

  let mut claim_singleton = |bit: u8, name: &str| -> FormatResult<()> {
    let mask = 1_u8 << bit;
    if seen_singletons & mask != 0 {
      return Err(FormatErr::InvalidBlock(
        format!("duplicate singleton {name} TLV in version edit").into(),
      ));
    }
    seen_singletons |= mask;
    Ok(())
  };

  while pos < payload.len() {
    let tag = *payload.get(pos).ok_or(FormatErr::Truncated)?;
    let len = read_u32_le(payload, pos + 1)? as usize;
    let val_start = pos + 5;
    let val_end = val_start.checked_add(len).ok_or(FormatErr::Truncated)?;
    let val = payload
      .get(val_start..val_end)
      .ok_or(FormatErr::Truncated)?;
    pos = val_end;

    match tag {
      EDIT_TAG_SHARD_ID => {
        claim_singleton(0, "shard_id")?;
        if val.len() != 8 {
          return Err(FormatErr::InvalidBlock(Box::from("invalid shard_id TLV")));
        }
        edit.shard_id = read_u64_le(val, 0)?;
      }
      EDIT_TAG_EDIT_SEQ => {
        claim_singleton(1, "edit_seq")?;
        if val.len() != 8 {
          return Err(FormatErr::InvalidBlock(Box::from("invalid edit_seq TLV")));
        }
        edit.edit_seq = read_u64_le(val, 0)?;
      }
      EDIT_TAG_EPOCH => {
        claim_singleton(2, "epoch")?;
        if val.len() != 8 {
          return Err(FormatErr::InvalidBlock(Box::from("invalid epoch TLV")));
        }
        edit.epoch = read_u64_le(val, 0)?;
      }
      EDIT_TAG_NEXT_SST_ID => {
        claim_singleton(3, "next_sst_id")?;
        if val.len() != 8 {
          return Err(FormatErr::InvalidBlock(Box::from(
            "invalid next_sst_id TLV",
          )));
        }
        edit.next_sst_id = read_u64_le(val, 0)?;
      }
      EDIT_TAG_WAL_FLUSHED_SEQ => {
        claim_singleton(4, "wal_flushed_seq")?;
        if val.len() != 8 {
          return Err(FormatErr::InvalidBlock(Box::from(
            "invalid wal_flushed_seq TLV",
          )));
        }
        edit.wal_flushed_seq = read_u64_le(val, 0)?;
      }
      EDIT_TAG_LOW_WATERMARK_SEQ => {
        claim_singleton(5, "low_watermark_seq")?;
        if val.len() != 8 {
          return Err(FormatErr::InvalidBlock(Box::from(
            "invalid low_watermark_seq TLV",
          )));
        }
        edit.low_watermark_seq = read_u64_le(val, 0)?;
      }
      EDIT_TAG_ADD_SST => {
        if edit.add_sst_li.len() >= limits.max_sst_cnt {
          return Err(FormatErr::PayloadTooLarge {
            len: edit.add_sst_li.len() + 1,
            limit: limits.max_sst_cnt,
          });
        }
        let meta: SstMeta =
          icode::decode(val).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))?;
        edit.add_sst_li.push(meta);
      }
      EDIT_TAG_DEL_SST => {
        if val.len() != 8 {
          return Err(FormatErr::InvalidBlock(Box::from("invalid del_sst TLV")));
        }
        if edit.del_sst_id_li.len() >= limits.max_sst_cnt {
          return Err(FormatErr::PayloadTooLarge {
            len: edit.del_sst_id_li.len() + 1,
            limit: limits.max_sst_cnt,
          });
        }
        edit.del_sst_id_li.push(read_u64_le(val, 0)?);
      }
      other if other >= 128 => {
        return Err(FormatErr::InvalidBlock(
          format!("unknown incompatible version edit TLV tag {other}").into(),
        ));
      }
      _ => {
        // Optional compatible extension (`tag < 128`): safely skipped by older readers.
      }
    }
  }

  if seen_singletons & 0b11 != 0b11 {
    return Err(FormatErr::InvalidBlock(Box::from(
      "version edit missing required shard_id or edit_seq TLV",
    )));
  }
  validate_sst_li(&edit.add_sst_li, limits)?;
  Ok(edit)
}

type EditIdSets = (HashSet<u64>, HashSet<u64>);

fn validate_edit_basics(
  manifest: &Manifest,
  edit: &VersionEdit,
  limits: ManifestLimits,
) -> FormatResult<EditIdSets> {
  if edit.shard_id != manifest.shard_id {
    return Err(FormatErr::InvalidBlock(
      format!(
        "version edit shard mismatch: expected {}, got {}",
        manifest.shard_id, edit.shard_id
      )
      .into(),
    ));
  }
  let expected_seq = manifest.edit_seq.saturating_add(1);
  if edit.edit_seq != expected_seq {
    return Err(FormatErr::InvalidBlock(
      format!(
        "non-monotonic version edit seq: expected {expected_seq}, got {}",
        edit.edit_seq
      )
      .into(),
    ));
  }
  if edit.epoch < manifest.epoch {
    return Err(FormatErr::InvalidBlock(
      format!(
        "version edit epoch regression: current {}, got {}",
        manifest.epoch, edit.epoch
      )
      .into(),
    ));
  }

  let mut del_set = HashSet::with_capacity(edit.del_sst_id_li.len());
  for &del_id in &edit.del_sst_id_li {
    if !del_set.insert(del_id) {
      return Err(FormatErr::InvalidBlock(
        format!("duplicate deleted sst_id {del_id} in version edit").into(),
      ));
    }
  }

  validate_sst_li(&edit.add_sst_li, limits)?;
  let mut add_set = HashSet::with_capacity(edit.add_sst_li.len());
  for meta in &edit.add_sst_li {
    if !add_set.insert(meta.sst_id) {
      return Err(FormatErr::InvalidBlock(
        format!("duplicate added sst_id {} in version edit", meta.sst_id).into(),
      ));
    }
  }

  let resulting_len = manifest
    .sst_li
    .len()
    .saturating_sub(del_set.len())
    .saturating_add(add_set.len());
  if resulting_len > limits.max_sst_cnt {
    return Err(FormatErr::PayloadTooLarge {
      len: resulting_len,
      limit: limits.max_sst_cnt,
    });
  }
  Ok((del_set, add_set))
}

fn commit_edit_tail(manifest: &mut Manifest, edit: &VersionEdit, max_added: u64) {
  manifest.edit_seq = edit.edit_seq;
  manifest.epoch = edit.epoch;
  manifest.next_sst_id = manifest
    .next_sst_id
    .max(edit.next_sst_id)
    .max(max_added.saturating_add(1));
  manifest.wal_flushed_seq = manifest.wal_flushed_seq.max(edit.wal_flushed_seq);
  manifest.low_watermark_seq = manifest.low_watermark_seq.max(edit.low_watermark_seq);
}

/// Applies one verified [`VersionEdit`] onto `manifest` using `O(|edit|)` allocations without
/// rebuilding a full-manifest `BTreeSet`.
///
/// Guarantees zero mutation to `manifest` on any validation error.
pub fn apply_version_edit(
  manifest: &mut Manifest,
  edit: &VersionEdit,
  limits: ManifestLimits,
) -> FormatResult<()> {
  let (del_set, add_set) = validate_edit_basics(manifest, edit, limits)?;
  let mut del_found = 0_usize;
  for existing in &manifest.sst_li {
    if del_set.contains(&existing.sst_id) {
      del_found = del_found.saturating_add(1);
    } else if add_set.contains(&existing.sst_id) {
      return Err(FormatErr::InvalidBlock(
        format!("duplicate added sst_id {}", existing.sst_id).into(),
      ));
    }
  }
  if del_found != del_set.len() {
    return Err(FormatErr::InvalidBlock(Box::from(
      "version edit references missing deleted SST",
    )));
  }
  if !del_set.is_empty() {
    manifest.sst_li.retain(|m| !del_set.contains(&m.sst_id));
  }
  let mut max_added = 0_u64;
  if !add_set.is_empty() {
    for meta in &edit.add_sst_li {
      max_added = max_added.max(meta.sst_id);
    }
    manifest.sst_li.extend(edit.add_sst_li.iter().cloned());
  }
  commit_edit_tail(manifest, edit, max_added);
  Ok(())
}

fn validate_edit_sets_indexed(
  manifest: &Manifest,
  edit: &VersionEdit,
  live_ids: &HashSet<u64>,
  limits: ManifestLimits,
) -> FormatResult<EditIdSets> {
  let (del_set, add_set) = validate_edit_basics(manifest, edit, limits)?;
  for &del_id in &edit.del_sst_id_li {
    if !live_ids.contains(&del_id) {
      return Err(FormatErr::InvalidBlock(Box::from(
        "version edit references missing deleted SST",
      )));
    }
  }
  for meta in &edit.add_sst_li {
    if !del_set.contains(&meta.sst_id) && live_ids.contains(&meta.sst_id) {
      return Err(FormatErr::InvalidBlock(
        format!("duplicate added sst_id {}", meta.sst_id).into(),
      ));
    }
  }
  Ok((del_set, add_set))
}

/// Validates a [`VersionEdit`] against `manifest` and `live_ids` before persistence without mutating state.
pub fn validate_edit_against_indexed(
  manifest: &Manifest,
  edit: &VersionEdit,
  live_ids: &HashSet<u64>,
  limits: ManifestLimits,
) -> FormatResult<()> {
  let _ = validate_edit_sets_indexed(manifest, edit, live_ids, limits)?;
  Ok(())
}

/// Applies one verified [`VersionEdit`] in `O(|edit|)` time using caller-maintained `live_ids`
/// (avoiding full `manifest.sst_li` scans on steady-state single-SST flushes).
pub fn apply_version_edit_indexed(
  manifest: &mut Manifest,
  edit: &VersionEdit,
  live_ids: &mut HashSet<u64>,
  limits: ManifestLimits,
) -> FormatResult<()> {
  let (del_set, add_set) = validate_edit_sets_indexed(manifest, edit, live_ids, limits)?;
  if !del_set.is_empty() {
    manifest.sst_li.retain(|m| !del_set.contains(&m.sst_id));
    for &del_id in &del_set {
      live_ids.remove(&del_id);
    }
  }
  let mut max_added = 0_u64;
  if !add_set.is_empty() {
    for meta in &edit.add_sst_li {
      live_ids.insert(meta.sst_id);
      max_added = max_added.max(meta.sst_id);
    }
    manifest.sst_li.extend(edit.add_sst_li.iter().cloned());
  }
  commit_edit_tail(manifest, edit, max_added);
  Ok(())
}

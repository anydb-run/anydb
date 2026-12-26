//! Versioned `icode` Manifest checkpoints and incremental `VersionEdit` log with CRC32C framing.

use core::{cmp::Ordering, mem::size_of};

use ihash::{HashSet, HashSetExt};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32},
};

use crate::{
  codec::{Crc32cHasher, checked_u32},
  error::{FormatErr, FormatResult},
  filter::FilterKeyDomain,
  paths::shard_sst_key,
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
/// Maximum bounded read-view checkpoints retained in one [`Manifest`].
pub const DEFAULT_MAX_MANIFEST_CHECKPOINTS: usize = 64;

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
  #[icode(default)]
  pub min_ts: u64,
  /// Maximum MVCC/commit timestamp observed in this SST (`0` if unset).
  #[icode(default)]
  pub max_ts: u64,
  /// Lowest sequence number contained in this SST (`0` if unset).
  #[icode(default)]
  pub smallest_seq: u64,
  /// Highest sequence number contained in this SST (`0` if unset).
  #[icode(default)]
  pub largest_seq: u64,
  /// Number of delete tombstones contained in this SST.
  #[icode(default)]
  pub tombstone_cnt: u64,
  /// Bitflags recording SST properties (`0` default).
  #[icode(default)]
  pub flags: u32,
  /// Optional virtual SST backing `(backing_shard_id, backing_sst_id)` for zero-copy split/clone.
  #[icode(default)]
  pub backing: Option<(u64, u64)>,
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
      flags: 0,
      backing: None,
    }
  }

  /// Derives the canonical immutable object-storage key for this SST inside `shard_id`.
  #[inline]
  pub fn sst_obj_key(&self, shard_id: u64) -> String {
    let (target_shard, target_id) = self.backing.unwrap_or((shard_id, self.sst_id));
    shard_sst_key(target_shard, target_id)
  }
}

/// Bounded read-view checkpoint pinning historical SST references inside a [`Manifest`].
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct ManifestCheckpoint {
  /// Monotonic checkpoint identifier within the shard.
  pub id: u64,
  /// Manifest `edit_seq` captured when this checkpoint was created.
  pub manifest_seq: u64,
  /// Wall-clock expiration timestamp in milliseconds (`now_wall_ms >= expire_wall_ms` expires).
  pub expire_wall_ms: u64,
  /// SST identifiers pinned by this checkpoint across compaction replacements.
  #[icode(default)]
  pub sst_id_li: Vec<u64>,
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
  #[icode(default)]
  pub sst_li: Vec<SstMeta>,
  /// Bounded read-view checkpoints protecting snapshot SSTs from premature GC.
  #[icode(default)]
  pub checkpoints: Vec<ManifestCheckpoint>,
}

impl Manifest {
  /// Yields every SST identifier pinned by unexpired checkpoints at `now_wall_ms`.
  #[inline]
  pub fn active_checkpoint_sst_ids(&self, now_wall_ms: u64) -> impl Iterator<Item = u64> + '_ {
    self
      .checkpoints
      .iter()
      .filter(move |cp| now_wall_ms < cp.expire_wall_ms)
      .flat_map(|cp| cp.sst_id_li.iter().copied())
  }

  /// Returns the minimum `manifest_seq` protected by unexpired checkpoints at `now_wall_ms`.
  #[inline]
  pub fn min_active_checkpoint_manifest_seq(&self, now_wall_ms: u64) -> Option<u64> {
    self
      .checkpoints
      .iter()
      .filter(|cp| now_wall_ms < cp.expire_wall_ms)
      .map(|cp| cp.manifest_seq)
      .min()
  }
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
  #[icode(default)]
  pub add_sst_li: Vec<SstMeta>,
  /// Obsolete SST identifiers removed by this edit.
  #[icode(default)]
  pub del_sst_id_li: Vec<u64>,
  /// Read-view checkpoints added or refreshed by this edit.
  #[icode(default)]
  pub add_checkpoints: Vec<ManifestCheckpoint>,
  /// Read-view checkpoint identifiers released or expired by this edit.
  #[icode(default)]
  pub del_checkpoint_id_li: Vec<u64>,
}

fn validate_sst_meta(
  meta: &SstMeta,
  limits: ManifestLimits,
  domain: FilterKeyDomain,
) -> FormatResult<usize> {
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
  if domain.cmp_keys(&meta.min_key, &meta.max_key) == Ordering::Greater {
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

fn validate_sst_li(
  sst_li: &[SstMeta],
  limits: ManifestLimits,
  domain: FilterKeyDomain,
) -> FormatResult<()> {
  if sst_li.len() > limits.max_sst_cnt {
    return Err(FormatErr::PayloadTooLarge {
      len: sst_li.len(),
      limit: limits.max_sst_cnt,
    });
  }
  let mut expanded = 0_usize;
  for meta in sst_li {
    let key_bytes = validate_sst_meta(meta, limits, domain)?;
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

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct ManifestFrameHeader {
  magic: [u8; 4],
  ver: U16,
  len: U32,
  crc32c: U32,
}

const _: () = assert!(size_of::<ManifestFrameHeader>() == MANIFEST_HEADER_LEN);
const MANIFEST_HEADER_CRC_COVER: usize = MANIFEST_HEADER_LEN - 4;

fn frame_payload(magic: [u8; 4], payload: &[u8], limits: ManifestLimits) -> FormatResult<Vec<u8>> {
  if payload.len() > limits.max_total_bytes {
    return Err(FormatErr::PayloadTooLarge {
      len: payload.len(),
      limit: limits.max_total_bytes,
    });
  }
  let len = checked_u32(payload.len())?;
  let mut hdr = ManifestFrameHeader {
    magic,
    ver: U16::new(FORMAT_VER),
    len: U32::new(len),
    crc32c: U32::ZERO,
  };

  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr.as_bytes()[..MANIFEST_HEADER_CRC_COVER]);
  hasher.update(payload);
  hdr.crc32c = U32::new(hasher.finalize());

  let mut out = Vec::with_capacity(MANIFEST_HEADER_LEN + payload.len());
  out.extend_from_slice(hdr.as_bytes());
  out.extend_from_slice(payload);
  Ok(out)
}

fn unframe_payload(
  raw: &[u8],
  expected_magic: [u8; 4],
  limits: ManifestLimits,
) -> FormatResult<&[u8]> {
  let Ok((hdr, payload)) = ManifestFrameHeader::ref_from_prefix(raw) else {
    return Err(FormatErr::Truncated);
  };
  if hdr.magic != expected_magic {
    return Err(FormatErr::BadMagic);
  }
  let ver = hdr.ver.get();
  if ver != FORMAT_VER {
    return Err(FormatErr::UnsupportedVer(ver));
  }
  let declared_len = hdr.len.get() as usize;
  let expected = hdr.crc32c.get();
  if declared_len > limits.max_total_bytes {
    return Err(FormatErr::PayloadTooLarge {
      len: declared_len,
      limit: limits.max_total_bytes,
    });
  }
  if payload.len() < declared_len {
    return Err(FormatErr::Truncated);
  }
  if payload.len() > declared_len {
    return Err(FormatErr::InvalidBlock(Box::from(
      "trailing bytes after manifest payload",
    )));
  }

  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr.as_bytes()[..MANIFEST_HEADER_CRC_COVER]);
  hasher.update(payload);
  let actual = hasher.finalize();
  if expected != actual {
    return Err(FormatErr::CorruptCrc { expected, actual });
  }
  Ok(payload)
}

fn decode_framed_icode<T: icode::DecodeOwned>(
  raw: &[u8],
  expected_magic: [u8; 4],
  limits: ManifestLimits,
) -> FormatResult<T> {
  let payload = unframe_payload(raw, expected_magic, limits)?;
  icode::decode_with_limit(payload, limits.max_total_bytes).map_err(|e| match e {
    icode::Error::Len => FormatErr::PayloadTooLarge {
      len: limits.max_total_bytes.saturating_add(1),
      limit: limits.max_total_bytes,
    },
    other => FormatErr::Codec(format!("{other:?}").into()),
  })
}

fn validate_checkpoints(
  checkpoints: &[ManifestCheckpoint],
  limits: ManifestLimits,
) -> FormatResult<()> {
  if checkpoints.len() > DEFAULT_MAX_MANIFEST_CHECKPOINTS {
    return Err(FormatErr::PayloadTooLarge {
      len: checkpoints.len(),
      limit: DEFAULT_MAX_MANIFEST_CHECKPOINTS,
    });
  }
  for cp in checkpoints {
    if cp.sst_id_li.len() > limits.max_sst_cnt {
      return Err(FormatErr::PayloadTooLarge {
        len: cp.sst_id_li.len(),
        limit: limits.max_sst_cnt,
      });
    }
  }
  Ok(())
}

/// Encodes a full [`Manifest`] checkpoint with checked `u32` bounds and default [`ManifestLimits`].
pub fn try_encode_manifest(manifest: &Manifest) -> FormatResult<Vec<u8>> {
  try_encode_manifest_with_domain(manifest, FilterKeyDomain::FullKey)
}

/// Encodes a full [`Manifest`] checkpoint validating SST key bounds under `domain`.
pub fn try_encode_manifest_with_domain(
  manifest: &Manifest,
  domain: FilterKeyDomain,
) -> FormatResult<Vec<u8>> {
  let limits = ManifestLimits::default();
  validate_sst_li(&manifest.sst_li, limits, domain)?;
  validate_checkpoints(&manifest.checkpoints, limits)?;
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
  decode_manifest_with_limits_with_domain(raw, limits, FilterKeyDomain::FullKey)
}

/// Decodes a [`Manifest`] while validating SST `min_key..=max_key` ordering under `domain`.
pub fn decode_manifest_with_limits_with_domain(
  raw: &[u8],
  limits: ManifestLimits,
  domain: FilterKeyDomain,
) -> FormatResult<Manifest> {
  let manifest: Manifest = decode_framed_icode(raw, MANIFEST_MAGIC, limits)?;
  validate_sst_li(&manifest.sst_li, limits, domain)?;
  validate_checkpoints(&manifest.checkpoints, limits)?;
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

/// Encodes an incremental [`VersionEdit`] as `[magic: 4][ver: 2][len: 4][crc32c: 4][icode payload]`.
pub fn encode_version_edit(edit: &VersionEdit) -> FormatResult<Vec<u8>> {
  encode_version_edit_with_domain(edit, FilterKeyDomain::FullKey)
}

/// Encodes an incremental [`VersionEdit`] validating SST key bounds under `domain`.
pub fn encode_version_edit_with_domain(
  edit: &VersionEdit,
  domain: FilterKeyDomain,
) -> FormatResult<Vec<u8>> {
  let limits = ManifestLimits::default();
  validate_sst_li(&edit.add_sst_li, limits, domain)?;
  validate_checkpoints(&edit.add_checkpoints, limits)?;
  if edit.del_sst_id_li.len() > limits.max_sst_cnt {
    return Err(FormatErr::PayloadTooLarge {
      len: edit.del_sst_id_li.len(),
      limit: limits.max_sst_cnt,
    });
  }
  let payload = icode::encode(edit);
  frame_payload(VERSION_EDIT_MAGIC, &payload, limits)
}

/// Verifies magic, version, length, and CRC32C and decodes a [`VersionEdit`] with default bounds.
pub fn decode_version_edit(raw: &[u8]) -> FormatResult<VersionEdit> {
  decode_version_edit_with_limits(raw, ManifestLimits::default())
}

/// Verifies magic, version, exact length, CRC32C, and memory/column limits for [`VersionEdit`].
pub fn decode_version_edit_with_limits(
  raw: &[u8],
  limits: ManifestLimits,
) -> FormatResult<VersionEdit> {
  decode_version_edit_with_limits_with_domain(raw, limits, FilterKeyDomain::FullKey)
}

/// Decodes a [`VersionEdit`] while validating SST `min_key..=max_key` ordering under `domain`.
pub fn decode_version_edit_with_limits_with_domain(
  raw: &[u8],
  limits: ManifestLimits,
  domain: FilterKeyDomain,
) -> FormatResult<VersionEdit> {
  let edit: VersionEdit = decode_framed_icode(raw, VERSION_EDIT_MAGIC, limits)?;
  validate_sst_li(&edit.add_sst_li, limits, domain)?;
  validate_checkpoints(&edit.add_checkpoints, limits)?;
  if edit.del_sst_id_li.len() > limits.max_sst_cnt {
    return Err(FormatErr::PayloadTooLarge {
      len: edit.del_sst_id_li.len(),
      limit: limits.max_sst_cnt,
    });
  }
  Ok(edit)
}

type EditIdSets = (HashSet<u64>, HashSet<u64>);

fn validate_edit_basics(
  manifest: &Manifest,
  edit: &VersionEdit,
  limits: ManifestLimits,
  domain: FilterKeyDomain,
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

  validate_sst_li(&edit.add_sst_li, limits, domain)?;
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
  validate_checkpoints(&edit.add_checkpoints, limits)?;
  if !edit.add_checkpoints.is_empty() || !edit.del_checkpoint_id_li.is_empty() {
    let mut after_cp = manifest.checkpoints.clone();
    apply_checkpoint_delta(&mut after_cp, edit);
    if after_cp.len() > DEFAULT_MAX_MANIFEST_CHECKPOINTS {
      return Err(FormatErr::PayloadTooLarge {
        len: after_cp.len(),
        limit: DEFAULT_MAX_MANIFEST_CHECKPOINTS,
      });
    }
  }
  Ok((del_set, add_set))
}

/// Applies checkpoint additions and removals from `edit` onto `checkpoints` in place.
pub fn apply_checkpoint_delta(checkpoints: &mut Vec<ManifestCheckpoint>, edit: &VersionEdit) {
  if !edit.del_checkpoint_id_li.is_empty() {
    checkpoints.retain(|cp| !edit.del_checkpoint_id_li.contains(&cp.id));
  }
  for cp in &edit.add_checkpoints {
    if let Some(existing) = checkpoints.iter_mut().find(|c| c.id == cp.id) {
      *existing = cp.clone();
    } else {
      checkpoints.push(cp.clone());
    }
  }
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
  apply_checkpoint_delta(&mut manifest.checkpoints, edit);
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
  apply_version_edit_with_domain(manifest, edit, limits, FilterKeyDomain::FullKey)
}

/// Applies one verified [`VersionEdit`] onto `manifest` validating SST key bounds under `domain`.
pub fn apply_version_edit_with_domain(
  manifest: &mut Manifest,
  edit: &VersionEdit,
  limits: ManifestLimits,
  domain: FilterKeyDomain,
) -> FormatResult<()> {
  let (del_set, add_set) = validate_edit_basics(manifest, edit, limits, domain)?;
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
  let (del_set, add_set) = validate_edit_basics(manifest, edit, limits, FilterKeyDomain::FullKey)?;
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

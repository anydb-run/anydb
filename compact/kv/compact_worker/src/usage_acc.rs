//! Zero-overhead single-pass space stock accounting during sorted bottommost compaction.
//!
//! Because SST keys are strictly ordered, keys sharing a monotonic space prefix `(space_kind,
//! org_id, space_id)` arrive contiguously in the merge stream. Accounting therefore uses constant
//! `O(1)` stack registers, zero hash maps, and zero extra disk I/O.

use anydb_kv_compact_spi::map_obj_err;
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::ObjKey;
use anydb_spi_type::JobId;
use crc32c_simd::{TAG_TRAILER_LEN, seal_tagged_frame, verify_tagged_frame};

const ORD_SPACE_HEADER_LEN: usize = 18;
/// Magic prefix of one `.ausg` bottommost usage report.
pub const USAGE_REPORT_MAGIC: [u8; 4] = *b"AUSG";
/// Wire version of the `.ausg` bottommost usage report layout.
pub const USAGE_REPORT_VER: u16 = 1;
/// Fixed header length: magic, version, flags, job id and entry count.
const USAGE_REPORT_HEADER_LEN: usize = 20;
/// Fixed encoded width of one report entry: kind tag plus five `u64` fields.
const USAGE_REPORT_ENTRY_LEN: usize = 41;
/// Trailing Castagnoli CRC32C width.
const USAGE_REPORT_CRC_LEN: usize = TAG_TRAILER_LEN;

/// Logical kind discriminator for a tenant space entry (`data` vs `meta`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SpaceEntryKind {
  /// Business row / object payload entry counted into `data_byte` and `obj_cnt`.
  Data = 1,
  /// Catalog / structural metadata entry counted into `meta_byte`.
  Meta = 2,
}

impl SpaceEntryKind {
  #[inline]
  const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      1 => Some(Self::Data),
      2 => Some(Self::Meta),
      _ => None,
    }
  }
}

/// Clustered space identifier extracted from sorted SST keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SpaceKey {
  /// Tenant space kind (`0` = sys, `1` = pg db, `2` = obj bucket, etc.).
  pub space_kind: u8,
  /// Organization identifier (`0` for single-tenant or raw keyspace scopes).
  pub org_id: u64,
  /// Database, bucket, or 24-bit keyspace identifier.
  pub space_id: u64,
}

/// Aggregated space stock summary emitted for one contiguous `(space_kind, org_id, space_id)` run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpaceUsageDelta {
  /// Clustered tenant space identity.
  pub space: SpaceKey,
  /// Sum of live logical business data bytes (`key.len() + val.len()`).
  pub data_byte: u64,
  /// Sum of live metadata entry bytes (`key.len() + val.len()`).
  pub meta_byte: u64,
  /// Live business data entries / object count in this bottommost output.
  pub obj_cnt: u64,
}

impl SpaceUsageDelta {
  #[inline]
  const fn new(space: SpaceKey) -> Self {
    Self {
      space,
      data_byte: 0,
      meta_byte: 0,
      obj_cnt: 0,
    }
  }
}

/// Zero-allocation classifier mapping a sorted user key to its clustered [`SpaceKey`].
pub trait SpaceKeyClassifier {
  /// Returns `(SpaceKey, SpaceEntryKind)` when `key` belongs to a metered space.
  fn classify(&self, key: &[u8], val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)>;
}

/// Classifier decoding canonical 18-byte big-endian clustered prefixes:
/// `space_kind(1) | org_id(8 BE) | space_id(8 BE) | kind_tag(1)`.
#[derive(Debug, Clone, Copy, Default)]
pub struct OrdSpaceClassifier;

impl SpaceKeyClassifier for OrdSpaceClassifier {
  #[inline]
  fn classify(&self, key: &[u8], _val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    decode_ord_space_key(key)
  }
}

/// Classifier decoding `anydb_spi_type` 4-byte `b'x' || u24_be` keyspace prefixes into [`SpaceKey`].
#[derive(Debug, Clone, Copy, Default)]
pub struct KeyspacePrefixClassifier;

impl SpaceKeyClassifier for KeyspacePrefixClassifier {
  #[inline]
  fn classify(&self, key: &[u8], _val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    if key.len() < 4 || key[0] != b'x' {
      return None;
    }
    let ks_id = u64::from(u32::from_be_bytes([0, key[1], key[2], key[3]]));
    Some((
      SpaceKey {
        space_kind: b'x',
        org_id: 0,
        space_id: ks_id,
      },
      SpaceEntryKind::Data,
    ))
  }
}

/// Encodes one canonical big-endian clustered key preserving `(space_kind, org_id, space_id)`
/// lexicographic ordering.
#[must_use]
pub fn encode_ord_space_key(
  space_kind: u8,
  org_id: u64,
  space_id: u64,
  entry_kind: SpaceEntryKind,
  suffix: &[u8],
) -> Vec<u8> {
  let mut out = Vec::with_capacity(ORD_SPACE_HEADER_LEN + suffix.len());
  out.push(space_kind);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&space_id.to_be_bytes());
  out.push(entry_kind as u8);
  out.extend_from_slice(suffix);
  out
}

/// Decodes a canonical 18-byte `(space_kind, org_id, space_id, kind_tag)` prefix from `key`.
#[inline]
#[must_use]
pub fn decode_ord_space_key(key: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
  if key.len() < ORD_SPACE_HEADER_LEN {
    return None;
  }
  let org_bytes: [u8; 8] = key[1..9].try_into().ok()?;
  let space_bytes: [u8; 8] = key[9..17].try_into().ok()?;
  let entry_kind = SpaceEntryKind::from_tag(key[17])?;
  Some((
    SpaceKey {
      space_kind: key[0],
      org_id: u64::from_be_bytes(org_bytes),
      space_id: u64::from_be_bytes(space_bytes),
    },
    entry_kind,
  ))
}

/// Constant-memory (`O(1)` stack register) accumulator fed live sorted KV pairs during
/// bottommost compaction.
pub struct BottommostSpaceAcc<'a, C, F> {
  classifier: &'a C,
  active: Option<SpaceUsageDelta>,
  sink: F,
}

impl<'a, C: SpaceKeyClassifier, F: FnMut(SpaceUsageDelta)> BottommostSpaceAcc<'a, C, F> {
  /// Creates an accumulator with zero heap map state forwarding completed groups to `sink`.
  #[inline]
  pub fn new(classifier: &'a C, sink: F) -> Self {
    Self {
      classifier,
      active: None,
      sink,
    }
  }

  /// Processes one live (`Put`) entry along the sorted merge output stream.
  #[inline]
  pub fn observe_live(&mut self, key: &[u8], val: &[u8]) {
    let Some((space, kind)) = self.classifier.classify(key, val) else {
      return;
    };
    let bytes = (key.len() as u64).saturating_add(val.len() as u64);
    match &mut self.active {
      Some(cur) if cur.space == space => add_entry(cur, kind, bytes),
      slot => {
        if let Some(prev) = slot.take() {
          (self.sink)(prev);
        }
        let mut next = SpaceUsageDelta::new(space);
        add_entry(&mut next, kind, bytes);
        *slot = Some(next);
      }
    }
  }

  /// Flushes the trailing space register when the compaction stream ends.
  #[inline]
  pub fn finish(mut self) {
    if let Some(prev) = self.active.take() {
      (self.sink)(prev);
    }
  }
}

#[inline]
const fn add_entry(acc: &mut SpaceUsageDelta, kind: SpaceEntryKind, bytes: u64) {
  match kind {
    SpaceEntryKind::Data => {
      acc.data_byte = acc.data_byte.saturating_add(bytes);
      acc.obj_cnt = acc.obj_cnt.saturating_add(1);
    }
    SpaceEntryKind::Meta => {
      acc.meta_byte = acc.meta_byte.saturating_add(bytes);
    }
  }
}

/// Composite production classifier routing canonical `space_kind` (`0..=2`) tenant keys
/// through [`OrdSpaceClassifier`] and `b'x'` keyspace keys through [`KeyspacePrefixClassifier`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ProdSpaceClassifier;

impl SpaceKeyClassifier for ProdSpaceClassifier {
  #[inline]
  fn classify(&self, key: &[u8], val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    let first = *key.first()?;
    if key.len() >= ORD_SPACE_HEADER_LEN && first <= 2 {
      OrdSpaceClassifier.classify(key, val)
    } else if first == b'x' {
      KeyspacePrefixClassifier.classify(key, val)
    } else {
      None
    }
  }
}

pub(crate) fn push_or_merge_space_delta(out: &mut Vec<SpaceUsageDelta>, delta: SpaceUsageDelta) {
  if let Some(last) = out.last_mut()
    && last.space == delta.space
  {
    last.data_byte = last.data_byte.saturating_add(delta.data_byte);
    last.meta_byte = last.meta_byte.saturating_add(delta.meta_byte);
    last.obj_cnt = last.obj_cnt.saturating_add(delta.obj_cnt);
    return;
  }
  out.push(delta);
}

pub fn bottommost_usage_key(scope: &str, job_id: JobId) -> CompactResult<ObjKey> {
  ObjKey::parse(&format!(
    "compactions/{scope}/usage/{:020}.ausg",
    job_id.get()
  ))
  .map_err(map_obj_err)
}

/// Encodes one `.ausg` bottommost usage report, rejecting overflow past `u32::MAX` entries.
pub fn encode_bottommost_usage_report(
  job_id: JobId,
  deltas: &[SpaceUsageDelta],
) -> CompactResult<Vec<u8>> {
  let cnt = u32::try_from(deltas.len())
    .map_err(|_| CompactErr::InvalidInput(Box::from("bottommost usage delta count overflow")))?;
  let mut out = Vec::with_capacity(
    USAGE_REPORT_HEADER_LEN + (cnt as usize) * USAGE_REPORT_ENTRY_LEN + USAGE_REPORT_CRC_LEN,
  );
  out.extend_from_slice(&USAGE_REPORT_MAGIC);
  out.extend_from_slice(&USAGE_REPORT_VER.to_le_bytes());
  out.extend_from_slice(&0_u16.to_le_bytes());
  out.extend_from_slice(&job_id.get().to_le_bytes());
  out.extend_from_slice(&cnt.to_le_bytes());
  for d in deltas {
    out.push(d.space.space_kind);
    out.extend_from_slice(&d.space.org_id.to_le_bytes());
    out.extend_from_slice(&d.space.space_id.to_le_bytes());
    out.extend_from_slice(&d.data_byte.to_le_bytes());
    out.extend_from_slice(&d.meta_byte.to_le_bytes());
    out.extend_from_slice(&d.obj_cnt.to_le_bytes());
  }
  out.resize(out.len() + USAGE_REPORT_CRC_LEN, 0);
  let sealed = seal_tagged_frame(&mut out);
  debug_assert!(sealed);
  Ok(out)
}

/// Reads one little-endian integer of width `N` at `off`.
pub(crate) fn read_le<const N: usize>(raw: &[u8], off: usize) -> CompactResult<[u8; N]> {
  let end = off.checked_add(N).ok_or(CompactErr::CorruptFormat)?;
  let slice = raw.get(off..end).ok_or(CompactErr::CorruptFormat)?;
  slice.try_into().map_err(|_| CompactErr::CorruptFormat)
}

fn read_u16_le(raw: &[u8], off: usize) -> CompactResult<u16> {
  Ok(u16::from_le_bytes(read_le(raw, off)?))
}

pub(crate) fn read_u32_le(raw: &[u8], off: usize) -> CompactResult<u32> {
  Ok(u32::from_le_bytes(read_le(raw, off)?))
}

fn read_u64_le(raw: &[u8], off: usize) -> CompactResult<u64> {
  Ok(u64::from_le_bytes(read_le(raw, off)?))
}

/// Decodes one `.ausg` bottommost usage report produced by
/// [`encode_bottommost_usage_report`].
///
/// # Errors
///
/// Returns [`CompactErr::CorruptFormat`] when the magic, version, flags, job identifier,
/// payload length or trailing CRC32C checksum does not validate.
pub fn decode_bottommost_usage_report(raw: &[u8]) -> CompactResult<(JobId, Vec<SpaceUsageDelta>)> {
  if raw.len() < USAGE_REPORT_HEADER_LEN + USAGE_REPORT_CRC_LEN
    || raw.get(..USAGE_REPORT_MAGIC.len()) != Some(&USAGE_REPORT_MAGIC[..])
  {
    return Err(CompactErr::CorruptFormat);
  }
  if read_u16_le(raw, 4)? != USAGE_REPORT_VER || read_u16_le(raw, 6)? != 0 {
    return Err(CompactErr::CorruptFormat);
  }
  let job_id = JobId::new(read_u64_le(raw, 8)?).ok_or(CompactErr::CorruptFormat)?;
  let cnt = read_u32_le(raw, 16)? as usize;
  let body_end = cnt
    .checked_mul(USAGE_REPORT_ENTRY_LEN)
    .and_then(|len| len.checked_add(USAGE_REPORT_HEADER_LEN))
    .ok_or(CompactErr::CorruptFormat)?;
  let total_len = body_end
    .checked_add(USAGE_REPORT_CRC_LEN)
    .ok_or(CompactErr::CorruptFormat)?;
  if raw.len() != total_len {
    return Err(CompactErr::CorruptFormat);
  }
  if verify_tagged_frame(raw).is_none() {
    return Err(CompactErr::CorruptFormat);
  }
  let mut out = Vec::with_capacity(cnt);
  for idx in 0..cnt {
    let off = USAGE_REPORT_HEADER_LEN + idx * USAGE_REPORT_ENTRY_LEN;
    let space_kind = *raw.get(off).ok_or(CompactErr::CorruptFormat)?;
    out.push(SpaceUsageDelta {
      space: SpaceKey {
        space_kind,
        org_id: read_u64_le(raw, off + 1)?,
        space_id: read_u64_le(raw, off + 9)?,
      },
      data_byte: read_u64_le(raw, off + 17)?,
      meta_byte: read_u64_le(raw, off + 25)?,
      obj_cnt: read_u64_le(raw, off + 33)?,
    });
  }
  Ok((job_id, out))
}

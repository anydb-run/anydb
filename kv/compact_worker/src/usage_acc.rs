//! Zero-overhead single-pass space stock accounting during sorted bottommost compaction.
//!
//! Because SST keys are strictly ordered, keys sharing a monotonic space prefix `(space_kind,
//! org_id, space_id)` arrive contiguously in the merge stream. Accounting therefore uses constant
//! `O(1)` stack registers, zero hash maps, and zero extra disk I/O.

use anydb_kv_compact_spi::map_obj_err;
use anydb_spi_compact::CompactResult;
use anydb_spi_obj::ObjKey;
use anydb_spi_type::JobId;
use crc32c_simd::crc32c;

/// Encoded header length for canonical `(space_kind, org_id, space_id, kind_tag)` keys.
pub const ORD_SPACE_HEADER_LEN: usize = 18;
const USAGE_REPORT_MAGIC: [u8; 4] = *b"AUSG";
const USAGE_REPORT_VER: u16 = 1;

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

/// Composite production classifier routing `b'x'` keyspace keys through [`KeyspacePrefixClassifier`]
/// and 18-byte clustered tenant keys through [`OrdSpaceClassifier`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct ProdSpaceClassifier;

impl SpaceKeyClassifier for ProdSpaceClassifier {
  #[inline]
  fn classify(&self, key: &[u8], val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    if key.first() == Some(&b'x') {
      KeyspacePrefixClassifier.classify(key, val)
    } else {
      OrdSpaceClassifier.classify(key, val)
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

pub(crate) fn bottommost_usage_key(scope: &str, job_id: JobId) -> CompactResult<ObjKey> {
  ObjKey::parse(&format!(
    "compactions/{scope}/usage/{:020}.ausg",
    job_id.get()
  ))
  .map_err(map_obj_err)
}

pub(crate) fn encode_bottommost_usage_report(job_id: JobId, deltas: &[SpaceUsageDelta]) -> Vec<u8> {
  let cnt = u32::try_from(deltas.len()).unwrap_or(u32::MAX);
  let mut out = Vec::with_capacity(20 + (cnt as usize) * 41 + 4);
  out.extend_from_slice(&USAGE_REPORT_MAGIC);
  out.extend_from_slice(&USAGE_REPORT_VER.to_le_bytes());
  out.extend_from_slice(&0_u16.to_le_bytes());
  out.extend_from_slice(&job_id.get().to_le_bytes());
  out.extend_from_slice(&cnt.to_le_bytes());
  for d in deltas.iter().take(cnt as usize) {
    out.push(d.space.space_kind);
    out.extend_from_slice(&d.space.org_id.to_le_bytes());
    out.extend_from_slice(&d.space.space_id.to_le_bytes());
    out.extend_from_slice(&d.data_byte.to_le_bytes());
    out.extend_from_slice(&d.meta_byte.to_le_bytes());
    out.extend_from_slice(&d.obj_cnt.to_le_bytes());
  }
  let sum = crc32c(&out);
  out.extend_from_slice(&sum.to_le_bytes());
  out
}

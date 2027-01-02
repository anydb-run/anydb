//! Zero-overhead single-pass space stock accounting during sorted bottommost compaction.
//!
//! Because SST keys are strictly ordered, keys sharing a monotonic space prefix `(space_kind,
//! org_id, space_id)` arrive contiguously in the merge stream. Accounting therefore uses constant
//! `O(1)` stack registers, zero hash maps, and zero extra disk I/O.

use anydb_kv_compact_spi::{
  INCOMPAT_CANONICAL_STRICT, decode_anyframe, encode_anyframe, map_frame_err_compact, map_obj_err,
};
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::ObjKey;
use anydb_spi_type::JobId;
use icode::{Decode, Encode};

const ORD_SPACE_HEADER_LEN: usize = 18;
/// Magic prefix of one `.ausg` bottommost usage report (`AnyFrame v1`).
pub const USAGE_REPORT_MAGIC: [u8; 4] = *b"AUSG";
/// `AnyFrame v1` wire version of the `.ausg` bottommost usage report layout.
pub const USAGE_REPORT_VER: u16 = 2;
const MAX_USAGE_REPORT_BYTES: usize = 64 * 1024 * 1024;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
struct SpaceUsageDeltaWire {
  space_kind: u8,
  org_id: u64,
  space_id: u64,
  data_byte: u64,
  meta_byte: u64,
  obj_cnt: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
struct UsageReportWire {
  job_id: u64,
  delta_li: Vec<SpaceUsageDeltaWire>,
}

/// Encodes one `.ausg` bottommost usage report inside an `AnyFrame v1` + `icode` envelope.
pub fn encode_bottommost_usage_report(
  job_id: JobId,
  deltas: &[SpaceUsageDelta],
) -> CompactResult<Vec<u8>> {
  let _cnt = u32::try_from(deltas.len())
    .map_err(|_| CompactErr::InvalidInput(Box::from("bottommost usage delta count overflow")))?;
  let delta_li = deltas
    .iter()
    .map(|d| SpaceUsageDeltaWire {
      space_kind: d.space.space_kind,
      org_id: d.space.org_id,
      space_id: d.space.space_id,
      data_byte: d.data_byte,
      meta_byte: d.meta_byte,
      obj_cnt: d.obj_cnt,
    })
    .collect();
  let body = icode::encode(&UsageReportWire {
    job_id: job_id.get(),
    delta_li,
  });
  encode_anyframe(USAGE_REPORT_MAGIC, USAGE_REPORT_VER, &body).map_err(map_frame_err_compact)
}

/// Decodes one `AnyFrame v1` `.ausg` bottommost usage report produced by
/// [`encode_bottommost_usage_report`].
///
/// # Errors
///
/// Returns [`CompactErr::CorruptFormat`] when the `AnyFrame v1` header, unknown `incompat_flags`,
/// version, job identifier, strict `icode::decode_exact` body, or checksum fails validation.
pub fn decode_bottommost_usage_report(raw: &[u8]) -> CompactResult<(JobId, Vec<SpaceUsageDelta>)> {
  let frame = decode_anyframe(
    raw,
    USAGE_REPORT_MAGIC,
    USAGE_REPORT_VER,
    INCOMPAT_CANONICAL_STRICT,
    MAX_USAGE_REPORT_BYTES,
  )
  .map_err(map_frame_err_compact)?;
  let wire =
    icode::decode_exact::<UsageReportWire>(frame.payload).map_err(|_| CompactErr::CorruptFormat)?;
  let job_id = JobId::new(wire.job_id).ok_or(CompactErr::CorruptFormat)?;
  let out = wire
    .delta_li
    .into_iter()
    .map(|d| SpaceUsageDelta {
      space: SpaceKey {
        space_kind: d.space_kind,
        org_id: d.org_id,
        space_id: d.space_id,
      },
      data_byte: d.data_byte,
      meta_byte: d.meta_byte,
      obj_cnt: d.obj_cnt,
    })
    .collect();
  Ok((job_id, out))
}

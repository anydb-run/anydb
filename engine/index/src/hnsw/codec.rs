//! Wire codecs and key layout for the KV-backed HNSW index.
//!
//! A node owns one colocated row per level: the row carries a compressed
//! vector and the sorted, delta-varint adjacency list, so a search hop costs a
//! single read instead of one row per role. Node identifiers are scattered
//! through [`anydb_base::biject64`] on the key, which is a full-domain
//! bijection: unlike a hash it can never collide, so a reverse lookup always
//! identifies exactly one node.

use anydb_base::{IndexId, KeyRange, biject64, unbiject64};
use anydb_tuple::{VectorFloat32, VectorFloat32Ref};

use crate::{
  error::{Error, Result},
  hnsw::{
    MAX_LEVEL_CAP,
    graph::level_of,
    metric::{VectorMetric, validate_vector},
    quant::{QuantKind, QuantVector},
  },
};

/// Adjacency row marker inside an index prefix.
pub const ADJACENCY_TAG: u8 = b'a';
/// Vector payload marker inside an index prefix.
pub const VECTOR_TAG: u8 = b'v';
/// Tombstone row marker inside an index prefix.
pub const TOMBSTONE_TAG: u8 = b'd';
/// Pending-merge queue row marker inside an index prefix.
pub const DELTA_TAG: u8 = b'q';
/// Immutable index configuration row marker inside an index prefix.
pub const META_TAG: u8 = b'm';
/// Graph state row marker inside an index prefix.
pub const STATE_TAG: u8 = b's';
/// Node-to-handle mapping row marker inside an index prefix.
pub const HANDLE_TAG: u8 = b'h';
/// Handle-to-node reverse mapping row marker inside an index prefix.
pub const REVERSE_TAG: u8 = b'r';
/// Mapping backfill progress marker inside an index prefix.
pub const BACKFILL_TAG: u8 = b'b';
/// Payload of one pending-merge row.
pub(crate) const MARKER_VALUE: [u8; 1] = [1];
/// Version of the immutable index configuration row.
const CONFIG_VERSION: u8 = 3;
/// Version of the mutable graph state row.
const STATE_VERSION: u8 = 2;
/// Version of one colocated node row.
const NODE_VERSION: u8 = 1;
/// Node row flag: the node is tombstoned.
const NODE_FLAG_DELETED: u8 = 1;
/// Node row flag: a compressed vector follows the flags.
const NODE_FLAG_QUANT: u8 = 2;
/// Largest adjacency count one node row may declare.
const MAX_ROW_DEGREE: usize = 1 << 16;

/// Encodes one vector in TiKV `VectorFloat32` wire form.
pub fn encode_vector(value: &[f32]) -> Result<Vec<u8>> {
  validate_vector(value)?;
  let vector = VectorFloat32::from_f32(value).map_err(|_| Error::InvalidVector)?;
  let mut out = Vec::with_capacity(vector.encoded_len());
  vector.encode(&mut out);
  Ok(out)
}

/// Decodes one TiKV `VectorFloat32` wire payload.
///
/// An empty payload and trailing bytes are both rejected, so a truncated or
/// concatenated row can never decode to a silently shortened vector.
pub fn decode_vector(raw: &[u8]) -> Result<Vec<f32>> {
  if raw.is_empty() {
    return Err(Error::CorruptEntry("empty vector payload"));
  }
  let mut data = raw;
  let vector = VectorFloat32Ref::decode(&mut data)?;
  if !data.is_empty() {
    return Err(Error::CorruptEntry("trailing vector bytes"));
  }
  if vector.is_empty() {
    return Err(Error::CorruptEntry("empty vector payload"));
  }
  Ok(
    vector
      .as_raw()
      .as_chunks::<4>()
      .0
      .iter()
      .map(|chunk| f32::from_le_bytes(*chunk))
      .collect(),
  )
}

/// Decoded parts of one colocated node row.
pub type NodeRowParts = (Vec<u64>, bool, Option<Vec<f32>>);

/// One decoded colocated node row.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct NodeRow {
  /// Sorted, deduplicated neighbors of this level.
  pub neighbor_li: Vec<u64>,
  /// Whether the node is marked deleted inside the row itself.
  pub deleted: bool,
  /// Compressed vector expanded back to `f32` elements.
  pub vector: Option<Vec<f32>>,
}

/// Encodes one adjacency row without a vector or deletion marker.
pub fn encode_adjacency(neighbor_li: &[u64]) -> Vec<u8> {
  encode_node_row(neighbor_li, false, None)
}

/// Decodes one adjacency row.
pub fn decode_adjacency(raw: &[u8]) -> Result<Vec<u64>> {
  Ok(decode_node_row(raw)?.neighbor_li)
}

/// Encodes one colocated node row.
///
/// Neighbors are sorted and deduplicated, then stored as one absolute varint
/// followed by non-negative deltas, so the default degree stays well inside
/// the TiKV short-value inline limit even with a compressed vector attached.
pub(crate) fn encode_node_row(
  neighbor_li: &[u64],
  deleted: bool,
  quant: Option<&QuantVector>,
) -> Vec<u8> {
  let mut sorted = neighbor_li.to_vec();
  sorted.sort_unstable();
  sorted.dedup();
  let mut out = Vec::with_capacity(2 + sorted.len() * 2 + quant.map_or(0, |item| item.data.len()));
  out.push(NODE_VERSION);
  let mut flags = 0_u8;
  if deleted {
    flags |= NODE_FLAG_DELETED;
  }
  if quant.is_some() {
    flags |= NODE_FLAG_QUANT;
  }
  out.push(flags);
  if let Some(quant) = quant {
    out.push(quant.kind.code());
    put_varint(quant.dim as u64, &mut out);
    out.extend_from_slice(&quant.data);
  }
  put_varint(sorted.len() as u64, &mut out);
  let mut prev = 0_u64;
  for (index, node) in sorted.iter().copied().enumerate() {
    let delta = if index == 0 { node } else { node - prev };
    put_varint(delta, &mut out);
    prev = node;
  }
  out
}

/// Decodes one colocated node row.
pub(crate) fn decode_node_row(raw: &[u8]) -> Result<NodeRow> {
  if raw.first() != Some(&NODE_VERSION) {
    return Err(Error::CorruptEntry("hnsw node row version"));
  }
  let flags = *raw
    .get(1)
    .ok_or(Error::CorruptEntry("hnsw node row flags"))?;
  if flags & !(NODE_FLAG_DELETED | NODE_FLAG_QUANT) != 0 {
    return Err(Error::CorruptEntry("hnsw node row flags"));
  }
  let mut rest = raw
    .get(2..)
    .ok_or(Error::CorruptEntry("hnsw node row flags"))?;
  let vector = if flags & NODE_FLAG_QUANT != 0 {
    let kind = QuantKind::from_code(
      *rest
        .first()
        .ok_or(Error::CorruptEntry("hnsw node row codec"))?,
    )
    .ok_or(Error::CorruptEntry("hnsw node row codec"))?;
    rest = &rest[1..];
    let (dim, used) = take_varint(rest)?;
    rest = &rest[used..];
    let dim = usize::try_from(dim).map_err(|_| Error::CorruptEntry("hnsw quant width"))?;
    let width = quant_width(kind, dim)?;
    let payload = rest
      .get(..width)
      .ok_or(Error::CorruptEntry("hnsw quant width"))?;
    rest = &rest[width..];
    Some(kind.dequantize(payload, dim)?)
  } else {
    None
  };
  let (count, used) = take_varint(rest)?;
  rest = &rest[used..];
  let count = usize::try_from(count).map_err(|_| Error::CorruptEntry("hnsw row degree"))?;
  if count > MAX_ROW_DEGREE || count > rest.len() {
    return Err(Error::CorruptEntry("hnsw row degree"));
  }
  let mut neighbor_li = Vec::with_capacity(count);
  let mut prev = 0_u64;
  for index in 0..count {
    let (delta, used) = take_varint(rest)?;
    rest = &rest[used..];
    let node = if index == 0 {
      delta
    } else {
      prev
        .checked_add(delta)
        .ok_or(Error::CorruptEntry("hnsw row delta"))?
    };
    neighbor_li.push(node);
    prev = node;
  }
  if !rest.is_empty() {
    return Err(Error::CorruptEntry("hnsw node row trailing bytes"));
  }
  Ok(NodeRow {
    neighbor_li,
    deleted: flags & NODE_FLAG_DELETED != 0,
    vector,
  })
}

/// Byte width of one quantized payload.
fn quant_width(kind: QuantKind, dim: usize) -> Result<usize> {
  let width = match kind {
    QuantKind::F32 => dim.checked_mul(4),
    QuantKind::F16 => dim.checked_mul(2),
    QuantKind::Sq8 => dim.checked_add(4),
    QuantKind::Bq => dim.div_ceil(8).checked_add(4),
  };
  width.ok_or(Error::CorruptEntry("hnsw quant width"))
}

/// Writes one unsigned LEB128 varint.
fn put_varint(mut value: u64, out: &mut Vec<u8>) {
  while value >= 0x80 {
    out.push(0x80 | (value & 0x7F) as u8);
    value >>= 7;
  }
  out.push(value as u8);
}

/// Reads one unsigned LEB128 varint, returning it and the bytes consumed.
fn take_varint(raw: &[u8]) -> Result<(u64, usize)> {
  let mut value = 0_u64;
  for (index, byte) in raw.iter().copied().enumerate().take(10) {
    let shift = index * 7;
    let bits = u64::from(byte & 0x7F);
    if index == 9 && (byte & 0xFE) != 0 {
      return Err(Error::CorruptEntry("hnsw varint overflow"));
    }
    value |= bits << shift;
    if byte < 0x80 {
      return Ok((value, index + 1));
    }
  }
  Err(Error::CorruptEntry("hnsw varint unterminated"))
}

/// Immutable configuration of one persisted vector index.
///
/// The configuration never changes after the first write, so every node may
/// read it without participating in the merge CAS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HnswConfig {
  pub(crate) metric: VectorMetric,
  pub(crate) quant_kind: QuantKind,
  pub(crate) m: usize,
  pub(crate) ef_construction: usize,
  pub(crate) max_level: usize,
  pub(crate) dim: usize,
}

impl HnswConfig {
  /// Builds a configuration with normalized build parameters.
  ///
  /// `SQ8` is the default row codec: it keeps the colocated payload small
  /// while preserving direction and magnitude within one code step.
  pub(crate) fn new(
    metric: VectorMetric,
    m: usize,
    ef_construction: usize,
    max_level: usize,
    dim: usize,
  ) -> Self {
    let m = m.max(2);
    Self {
      metric,
      quant_kind: QuantKind::Sq8,
      m,
      ef_construction: ef_construction.max(m),
      max_level: max_level.clamp(1, MAX_LEVEL_CAP),
      dim,
    }
  }

  /// Encodes the configuration row.
  pub(crate) fn encode(self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(19);
    out.push(CONFIG_VERSION);
    out.push(self.metric.code());
    out.push(self.quant_kind.code());
    for value in [self.m, self.ef_construction, self.max_level, self.dim] {
      out.extend_from_slice(
        &u32::try_from(value)
          .map_err(|_| Error::IdOverflow)?
          .to_le_bytes(),
      );
    }
    Ok(out)
  }

  /// Decodes the configuration row.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.first() != Some(&CONFIG_VERSION) {
      return Err(Error::CorruptEntry("hnsw config version"));
    }
    let metric = VectorMetric::from_code(
      *raw
        .get(1)
        .ok_or(Error::CorruptEntry("hnsw config metric"))?,
    )
    .ok_or(Error::CorruptEntry("hnsw config metric"))?;
    let quant_kind =
      QuantKind::from_code(*raw.get(2).ok_or(Error::CorruptEntry("hnsw config codec"))?)
        .ok_or(Error::CorruptEntry("hnsw config codec"))?;
    let field = |index: usize| -> Result<usize> {
      let start = 3 + index * 4;
      raw
        .get(start..start + 4)
        .and_then(|chunk| <[u8; 4]>::try_from(chunk).ok())
        .map(|chunk| u32::from_le_bytes(chunk) as usize)
        .ok_or(Error::CorruptEntry("hnsw config field"))
    };
    let m = field(0)?;
    let ef_construction = field(1)?;
    let max_level = field(2)?;
    let dim = field(3)?;
    if m < 2 || ef_construction < m || !(1..=MAX_LEVEL_CAP).contains(&max_level) {
      return Err(Error::CorruptEntry("hnsw config parameters"));
    }
    if raw.len() != 3 + 4 * 4 {
      return Err(Error::CorruptEntry("hnsw config trailing bytes"));
    }
    Ok(Self {
      metric,
      quant_kind,
      m,
      ef_construction,
      max_level,
      dim,
    })
  }
}

/// Mutable entry point, top level and deletion frontier of one graph.
///
/// Only the merge path updates this row, and it always commits it with an
/// optimistic conflict check over the snapshot it read, so concurrent merges
/// never lose an entry migration. `delete_epoch` advances monotonically and
/// names the newest tombstone the merge has published, letting a reader reason
/// about deletion freshness without a per-node round trip.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct HnswState {
  pub(crate) entry: Option<u64>,
  pub(crate) top_level: usize,
  pub(crate) delete_epoch: u64,
}

impl HnswState {
  /// Encodes the mutable state row.
  pub(crate) fn encode(self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(22);
    out.push(STATE_VERSION);
    out.extend_from_slice(
      &u32::try_from(self.top_level)
        .map_err(|_| Error::IdOverflow)?
        .to_le_bytes(),
    );
    out.extend_from_slice(&self.delete_epoch.to_be_bytes());
    match self.entry {
      Some(entry) => {
        out.push(1);
        out.extend_from_slice(&entry.to_be_bytes());
      }
      None => out.push(0),
    }
    Ok(out)
  }

  /// Decodes the mutable state row.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.first() != Some(&STATE_VERSION) {
      return Err(Error::CorruptEntry("hnsw state version"));
    }
    let top_level = raw
      .get(1..5)
      .and_then(|chunk| <[u8; 4]>::try_from(chunk).ok())
      .map(|chunk| u32::from_le_bytes(chunk) as usize)
      .ok_or(Error::CorruptEntry("hnsw state top level"))?;
    let delete_epoch = raw
      .get(5..13)
      .and_then(|chunk| <[u8; 8]>::try_from(chunk).ok())
      .map(u64::from_be_bytes)
      .ok_or(Error::CorruptEntry("hnsw state delete epoch"))?;
    let present = *raw.get(13).ok_or(Error::CorruptEntry("hnsw state entry"))?;
    let (entry, len) = match present {
      0 => (None, 14),
      1 => {
        let entry = raw
          .get(14..22)
          .and_then(|chunk| <[u8; 8]>::try_from(chunk).ok())
          .map(u64::from_be_bytes)
          .ok_or(Error::CorruptEntry("hnsw state entry"))?;
        (Some(entry), 22)
      }
      _ => return Err(Error::CorruptEntry("hnsw state entry flag")),
    };
    if raw.len() != len {
      return Err(Error::CorruptEntry("hnsw state trailing bytes"));
    }
    Ok(Self {
      entry,
      top_level,
      delete_epoch,
    })
  }
}

/// One partitioned vector index inside TiKV.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvHnsw {
  /// Physical table id.
  pub phys_table_id: i64,
  /// Index id.
  pub index_id: IndexId,
  /// Mode A isolation scope.
  pub scope_id: Option<anydb_base::ScopeId>,
}

impl KvHnsw {
  /// Validates the physical identity.
  pub fn validate(&self) -> Result<()> {
    if self.phys_table_id < anydb_catalog::FIRST_USER_PHYS_TABLE_ID {
      return Err(Error::InvalidSpec("physical table id must be >= 1024"));
    }
    if i64::try_from(self.index_id.get()).is_err() {
      return Err(Error::IdOverflow);
    }
    if self.scope_id == Some(anydb_base::ScopeId(0)) {
      return Err(Error::InvalidSpec("Mode A scope id must be non-zero"));
    }
    Ok(())
  }

  /// Scatters one node identifier onto its persisted key space.
  ///
  /// [`anydb_base::biject64`] is a permutation, so two distinct nodes can
  /// never share a key and [`Self::unscatter`] always recovers the original
  /// identifier.
  #[inline]
  pub const fn scatter(node: u64) -> u64 {
    biject64(node)
  }

  /// Inverse of [`Self::scatter`].
  #[inline]
  pub const fn unscatter(key: u64) -> u64 {
    unbiject64(key)
  }

  /// Frozen HNSW level of one node, shared by merge and search.
  #[inline]
  pub fn node_level(node: u64, m: usize, max_level: usize) -> usize {
    level_of(node, m, max_level)
  }

  /// Decodes one colocated node row into its neighbors, deletion bit and
  /// compressed vector.
  pub fn node_row(raw: &[u8]) -> Result<NodeRowParts> {
    let row = decode_node_row(raw)?;
    Ok((row.neighbor_li, row.deleted, row.vector))
  }

  /// Encodes one colocated node row carrying an `SQ8` vector.
  pub fn node_row_with_vector(
    neighbor_li: &[u64],
    deleted: bool,
    vector: &[f32],
  ) -> Result<Vec<u8>> {
    Self::node_row_with_quant(QuantKind::Sq8, neighbor_li, deleted, vector)
  }

  /// Encodes one colocated node row with `vector` compressed by `kind`.
  ///
  /// The codec is persisted inside the row, so a reader never has to guess how
  /// the payload was produced.
  pub fn node_row_with_quant(
    kind: QuantKind,
    neighbor_li: &[u64],
    deleted: bool,
    vector: &[f32],
  ) -> Result<Vec<u8>> {
    Ok(encode_node_row(
      neighbor_li,
      deleted,
      Some(&kind.quantize(vector)?),
    ))
  }

  /// Builds the shared `t{phys}_i{index}{scope?}` prefix.
  pub fn base_prefix(&self) -> Result<Vec<u8>> {
    self.validate()?;
    let mut col = Vec::new();
    if let Some(scope) = self.scope_id {
      col.extend_from_slice(&anydb_tuple::encode_scope_datum(scope.get()));
    }
    let index_id = i64::try_from(self.index_id.get()).map_err(|_| Error::IdOverflow)?;
    Ok(anydb_tuple::encode_index_key(self.phys_table_id, index_id, &col, None).into_vec())
  }

  /// Key of the graph metadata row.
  pub fn meta_key(&self) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(META_TAG);
    Ok(key)
  }

  /// Key of the mutable graph state row.
  pub fn state_key(&self) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(STATE_TAG);
    Ok(key)
  }

  /// Key of one adjacency row.
  pub fn adjacency_key(&self, level: u8, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(ADJACENCY_TAG);
    key.push(level);
    key.extend_from_slice(&Self::scatter(node).to_be_bytes());
    Ok(key)
  }

  /// Prefix covering every adjacency row of this index, all levels included.
  pub fn adjacency_prefix(&self) -> Result<Vec<u8>> {
    let mut prefix = self.base_prefix()?;
    prefix.push(ADJACENCY_TAG);
    Ok(prefix)
  }

  /// Range covering every adjacency row of one level.
  pub fn adjacency_range(&self, level: u8) -> Result<KeyRange> {
    let mut prefix = self.base_prefix()?;
    prefix.push(ADJACENCY_TAG);
    prefix.push(level);
    Ok(KeyRange::prefix_range(&prefix))
  }

  /// Key of one stored vector payload.
  pub fn vector_key(&self, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(VECTOR_TAG);
    key.extend_from_slice(&Self::scatter(node).to_be_bytes());
    Ok(key)
  }

  /// Prefix covering every stored vector.
  pub fn vector_prefix(&self) -> Result<Vec<u8>> {
    let mut prefix = self.base_prefix()?;
    prefix.push(VECTOR_TAG);
    Ok(prefix)
  }

  /// Key of one tombstone row.
  pub fn tombstone_key(&self, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(TOMBSTONE_TAG);
    key.extend_from_slice(&Self::scatter(node).to_be_bytes());
    Ok(key)
  }

  /// Prefix covering every tombstone row of this index.
  pub fn tombstone_prefix(&self) -> Result<Vec<u8>> {
    let mut prefix = self.base_prefix()?;
    prefix.push(TOMBSTONE_TAG);
    Ok(prefix)
  }

  /// Key of one pending-merge row.
  pub fn delta_key(&self, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(DELTA_TAG);
    key.extend_from_slice(&Self::scatter(node).to_be_bytes());
    Ok(key)
  }

  /// Prefix covering every pending-merge row.
  pub fn delta_prefix(&self) -> Result<Vec<u8>> {
    let mut prefix = self.base_prefix()?;
    prefix.push(DELTA_TAG);
    Ok(prefix)
  }

  /// Extracts the node identifier from a row key under `prefix`.
  pub(crate) fn node_of(prefix: &[u8], key: &[u8]) -> Result<u64> {
    let tail = key
      .strip_prefix(prefix)
      .ok_or(Error::CorruptEntry("hnsw row outside its prefix"))?;
    tail
      .get(..8)
      .and_then(|chunk| <[u8; 8]>::try_from(chunk).ok())
      .map(u64::from_be_bytes)
      .map(Self::unscatter)
      .ok_or(Error::CorruptEntry("hnsw row node width"))
  }
}

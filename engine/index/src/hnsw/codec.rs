//! Wire codecs and sequential key layout for the KV-backed HNSW index.
//!
//! Each node stores its raw little-endian vector in `prefix || 'v' || node_id`
//! without a redundant per-row dimension header, allowing 64-byte aligned
//! zero-copy borrowing into SIMD distance kernels. All adjacency layers and the
//! node tombstone bit live together in a single row `prefix || 'a' || node_id`,
//! ordered sequentially by `node_id` for SST prefix compression and locality.

use anydb_base::{IndexId, KeyRange};
use anydb_tuple::{decode_var_u64, encode_var_u64};

use crate::{
  error::{Error, Result},
  hnsw::{
    MAX_LEVEL_CAP,
    graph::level_of,
    metric::{VectorMetric, borrow_le_f32, validate_vector, validate_vector_bytes},
  },
};

/// Adjacency and tombstone row marker inside an index prefix.
pub const ADJACENCY_TAG: u8 = b'a';
/// Vector payload marker inside an index prefix.
pub const VECTOR_TAG: u8 = b'v';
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
/// Monotonic common-handle node sequence row marker inside an index prefix.
pub const SEQ_TAG: u8 = b'n';
/// Payload of one pending-merge row.
pub(crate) const MARKER_VALUE: [u8; 1] = [1];
/// Version of the immutable index configuration row.
const CONFIG_VERSION: u8 = 4;
/// Version of the mutable graph state row.
const STATE_VERSION: u8 = 4;
/// Fixed wire length of [`HnswState`].
const STATE_LEN: usize = 30;
/// Bit in [`HnswState`] flags indicating `entry` is `Some`.
const STATE_ENTRY_PRESENT: u8 = 0x01;
/// Bit in [`HnswState`] flags indicating `delta_empty` is `true`.
const STATE_DELTA_EMPTY: u8 = 0x02;
/// Tombstone bit in the merged adjacency row header byte.
const FLAG_TOMBSTONE: u8 = 0x01;
/// Largest adjacency count one layer may declare.
const MAX_ROW_DEGREE: usize = 1 << 16;

/// Encodes one vector as raw little-endian `f32[dim]` without a dimension prefix.
pub fn encode_vector(value: &[f32]) -> Result<Vec<u8>> {
  validate_vector(value)?;
  let mut out = Vec::with_capacity(value.len() * 4);
  for element in value {
    out.extend_from_slice(&element.to_le_bytes());
  }
  Ok(out)
}

/// Decodes one raw little-endian `f32[dim]` vector payload into an owned vector.
///
/// An empty payload, partial float bytes and non-finite elements are rejected.
pub fn decode_vector(raw: &[u8]) -> Result<Vec<f32>> {
  validate_vector_bytes(raw)?;
  Ok(
    raw
      .as_chunks::<4>()
      .0
      .iter()
      .map(|chunk| f32::from_le_bytes(*chunk))
      .collect(),
  )
}

/// Borrows a 64-byte aligned little-endian `f32` slice without heap allocation.
pub fn borrow_aligned_vector(raw: &[u8]) -> Result<&[f32]> {
  validate_vector_bytes(raw)?;
  if !(raw.as_ptr() as usize).is_multiple_of(64) {
    return Err(Error::CorruptEntry("vector buffer is not 64-byte aligned"));
  }
  borrow_le_f32(raw).ok_or(Error::CorruptEntry("vector buffer is not native f32"))
}

/// Decoded merged adjacency row containing tombstone state and every layer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NodeLayers {
  /// Whether this node carries a live tombstone marker.
  pub tombstone: bool,
  /// Sorted, deduplicated neighbor lists indexed by layer `0..level_cnt`.
  pub layer_li: Vec<Vec<u64>>,
}

/// Appends one sorted, deduplicated layer neighbor list in delta-varint form.
fn encode_layer_into(neighbor_li: &[u64], out: &mut Vec<u8>) -> Result<()> {
  if neighbor_li.is_empty() {
    return Ok(());
  }
  let mut sorted = neighbor_li.to_vec();
  sorted.sort_unstable();
  sorted.dedup();
  if sorted.len() > MAX_ROW_DEGREE {
    return Err(Error::IdOverflow);
  }
  encode_var_u64(sorted.len() as u64, out);
  let mut prev = 0_u64;
  for (index, node) in sorted.iter().copied().enumerate() {
    let delta = if index == 0 { node } else { node - prev };
    encode_var_u64(delta, out);
    prev = node;
  }
  Ok(())
}

/// Encodes tombstone state and all layers of one node into a single flat row.
///
/// Layout: `flags(1B)` + `level_cnt(1B)` + `layer_offsets(L * u16_le)` +
/// `delta_varint_neighbors`. Each `layer_offsets[i]` stores the cumulative end
/// byte offset of layer `i` relative to the start of the neighbor payload.
pub fn encode_node_layers(tombstone: bool, layer_li: &[&[u64]]) -> Result<Vec<u8>> {
  let level_cnt = layer_li.len();
  if level_cnt > MAX_LEVEL_CAP + 1 {
    return Err(Error::IdOverflow);
  }
  let mut offset_li = Vec::with_capacity(level_cnt);
  let mut payload = Vec::with_capacity(level_cnt * 16);
  for layer in layer_li {
    encode_layer_into(layer, &mut payload)?;
    let end = u16::try_from(payload.len()).map_err(|_| Error::IdOverflow)?;
    offset_li.push(end);
  }
  let mut out = Vec::with_capacity(2 + level_cnt * 2 + payload.len());
  out.push(u8::from(tombstone));
  out.push(level_cnt as u8);
  for end in offset_li {
    out.extend_from_slice(&end.to_le_bytes());
  }
  out.extend_from_slice(&payload);
  Ok(out)
}

/// Parses and validates the merged row header and layer offset table.
fn parse_header(raw: &[u8]) -> Result<(bool, usize, usize)> {
  let flags = *raw.first().ok_or(Error::CorruptEntry("hnsw node flags"))?;
  if flags & !FLAG_TOMBSTONE != 0 {
    return Err(Error::CorruptEntry("hnsw node flags"));
  }
  let tombstone = (flags & FLAG_TOMBSTONE) != 0;
  let level_cnt = usize::from(
    *raw
      .get(1)
      .ok_or(Error::CorruptEntry("hnsw node level count"))?,
  );
  if level_cnt > MAX_LEVEL_CAP + 1 {
    return Err(Error::CorruptEntry("hnsw node level count"));
  }
  let payload_start = 2 + level_cnt * 2;
  if raw.len() < payload_start {
    return Err(Error::CorruptEntry("hnsw node layer offsets"));
  }
  let mut prev_end = 0_usize;
  for idx in 0..level_cnt {
    let off = 2 + idx * 2;
    let end = usize::from(u16::from_le_bytes([raw[off], raw[off + 1]]));
    if end < prev_end {
      return Err(Error::CorruptEntry("hnsw node layer offset order"));
    }
    prev_end = end;
  }
  if payload_start + prev_end != raw.len() {
    return Err(Error::CorruptEntry("hnsw node trailing bytes"));
  }
  Ok((tombstone, level_cnt, payload_start))
}

/// Decodes one delta-varint neighbor slice inside a merged node row.
fn decode_layer_slice(slice: &[u8]) -> Result<Vec<u64>> {
  if slice.is_empty() {
    return Ok(Vec::new());
  }
  let (count, used) = decode_var_u64(slice)?;
  let mut rest = &slice[used..];
  let count = usize::try_from(count).map_err(|_| Error::CorruptEntry("hnsw row degree"))?;
  if count == 0 || count > MAX_ROW_DEGREE || count > rest.len() {
    return Err(Error::CorruptEntry("hnsw row degree"));
  }
  let mut neighbor_li = Vec::with_capacity(count);
  let mut prev = 0_u64;
  for index in 0..count {
    let (delta, used) = decode_var_u64(rest)?;
    rest = &rest[used..];
    let node = if index == 0 {
      delta
    } else {
      if delta == 0 {
        return Err(Error::CorruptEntry("hnsw duplicate neighbor"));
      }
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
  Ok(neighbor_li)
}

/// Decodes tombstone state and all layers from a merged node adjacency row.
pub fn decode_node_layers(raw: &[u8]) -> Result<NodeLayers> {
  let (tombstone, level_cnt, payload_start) = parse_header(raw)?;
  let mut layer_li = Vec::with_capacity(level_cnt);
  let mut prev_end = 0_usize;
  for idx in 0..level_cnt {
    let off = 2 + idx * 2;
    let end = usize::from(u16::from_le_bytes([raw[off], raw[off + 1]]));
    let slice = &raw[payload_start + prev_end..payload_start + end];
    layer_li.push(decode_layer_slice(slice)?);
    prev_end = end;
  }
  Ok(NodeLayers {
    tombstone,
    layer_li,
  })
}

/// Decodes only the tombstone bit after validating row framing, avoiding neighbor allocation.
pub(crate) fn decode_node_tombstone(raw: &[u8]) -> Result<bool> {
  let (tombstone, ..) = parse_header(raw)?;
  Ok(tombstone)
}

/// Validates an optional existing merged row and sets its tombstone bit while preserving layers.
pub(crate) fn mark_node_tombstone_bytes(existing: Option<&[u8]>) -> Result<Vec<u8>> {
  match existing {
    Some(raw) => {
      let _ = decode_node_layers(raw)?;
      let mut out = raw.to_vec();
      out[0] |= FLAG_TOMBSTONE;
      Ok(out)
    }
    None => Ok(vec![FLAG_TOMBSTONE, 0]),
  }
}

/// Encodes one single-layer live adjacency row.
///
/// Neighbors are sorted and deduplicated, then stored in the merged row format
/// with `flags = 0` and `level_cnt = 1`.
pub fn encode_adjacency(neighbor_li: &[u64]) -> Vec<u8> {
  match encode_node_layers(false, &[neighbor_li]) {
    Ok(bytes) => bytes,
    Err(_) => vec![0, 1, 0, 0],
  }
}

/// Decodes layer zero from a merged adjacency row.
pub fn decode_adjacency(raw: &[u8]) -> Result<Vec<u64>> {
  let layers = decode_node_layers(raw)?;
  Ok(layers.layer_li.into_iter().next().unwrap_or_default())
}

/// Immutable configuration of one persisted vector index.
///
/// The configuration never changes after the first write, so every node may
/// read it without participating in the merge CAS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HnswConfig {
  pub(crate) metric: VectorMetric,
  pub(crate) m: usize,
  pub(crate) ef_construction: usize,
  pub(crate) max_level: usize,
  pub(crate) dim: usize,
}

impl HnswConfig {
  /// Builds a configuration with normalized build parameters.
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
      m,
      ef_construction: ef_construction.max(m),
      max_level: max_level.clamp(1, MAX_LEVEL_CAP),
      dim,
    }
  }

  /// Encodes the configuration row.
  pub(crate) fn encode(self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(18);
    out.push(CONFIG_VERSION);
    out.push(self.metric.code());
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
    let field = |index: usize| -> Result<usize> {
      let start = 2 + index * 4;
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
    if raw.len() != 2 + 4 * 4 {
      return Err(Error::CorruptEntry("hnsw config trailing bytes"));
    }
    Ok(Self {
      metric,
      m,
      ef_construction,
      max_level,
      dim,
    })
  }
}

/// Mutable entry point, top level and deletion frontier of one graph.
///
/// Encoded in fixed 30-byte little-endian layout so every field uses a uniform
/// byte order without legacy compatibility branches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct HnswState {
  pub(crate) entry: Option<u64>,
  pub(crate) top_level: usize,
  pub(crate) delete_epoch: u64,
  /// Monotonic graph version used to invalidate cross-node caches.
  pub(crate) graph_epoch: u64,
  /// True when the persisted merge queue is known empty at `graph_epoch`.
  pub(crate) delta_empty: bool,
}

impl HnswState {
  /// Encodes the mutable state row in fixed 30-byte little-endian layout.
  pub(crate) fn encode(self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(STATE_LEN);
    out.push(STATE_VERSION);
    let mut flags = 0_u8;
    if self.entry.is_some() {
      flags |= STATE_ENTRY_PRESENT;
    }
    if self.delta_empty {
      flags |= STATE_DELTA_EMPTY;
    }
    out.push(flags);
    out.extend_from_slice(
      &u32::try_from(self.top_level)
        .map_err(|_| Error::IdOverflow)?
        .to_le_bytes(),
    );
    out.extend_from_slice(&self.entry.unwrap_or(0).to_le_bytes());
    out.extend_from_slice(&self.delete_epoch.to_le_bytes());
    out.extend_from_slice(&self.graph_epoch.to_le_bytes());
    Ok(out)
  }

  /// Decodes the mutable state row from fixed 30-byte little-endian layout.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.first() != Some(&STATE_VERSION) {
      return Err(Error::CorruptEntry("hnsw state version"));
    }
    if raw.len() != STATE_LEN {
      return Err(Error::CorruptEntry("hnsw state length"));
    }
    let flags = raw[1];
    if flags & !(STATE_ENTRY_PRESENT | STATE_DELTA_EMPTY) != 0 {
      return Err(Error::CorruptEntry("hnsw state flags"));
    }
    let top_level = u32::from_le_bytes([raw[2], raw[3], raw[4], raw[5]]) as usize;
    let entry_raw = u64::from_le_bytes([
      raw[6], raw[7], raw[8], raw[9], raw[10], raw[11], raw[12], raw[13],
    ]);
    let entry = if (flags & STATE_ENTRY_PRESENT) != 0 {
      Some(entry_raw)
    } else if entry_raw != 0 {
      return Err(Error::CorruptEntry("hnsw state absent entry nonzero"));
    } else {
      None
    };
    let delete_epoch = u64::from_le_bytes([
      raw[14], raw[15], raw[16], raw[17], raw[18], raw[19], raw[20], raw[21],
    ]);
    let graph_epoch = u64::from_le_bytes([
      raw[22], raw[23], raw[24], raw[25], raw[26], raw[27], raw[28], raw[29],
    ]);
    let delta_empty = (flags & STATE_DELTA_EMPTY) != 0;
    Ok(Self {
      entry,
      top_level,
      delete_epoch,
      graph_epoch,
      delta_empty,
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
}

impl KvHnsw {
  /// Validates the physical identity.
  pub fn validate(&self) -> Result<()> {
    if self.phys_table_id < anydb_catalog::FIRST_USER_PHYS_TABLE_ID {
      return Err(Error::InvalidSpec("physical table id must be >= 4096"));
    }
    if i64::try_from(self.index_id.get()).is_err() {
      return Err(Error::IdOverflow);
    }
    Ok(())
  }

  /// Frozen HNSW level of one node, shared by merge and search.
  #[inline]
  pub fn node_level(node: u64, m: usize, max_level: usize) -> usize {
    level_of(node, m, max_level)
  }

  /// Builds the shared `t{phys}_i{index}` prefix.
  pub fn base_prefix(&self) -> Result<Vec<u8>> {
    self.validate()?;
    let index_id = i64::try_from(self.index_id.get()).map_err(|_| Error::IdOverflow)?;
    Ok(anydb_tuple::encode_index_key(self.phys_table_id, index_id, &[], None).into_vec())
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

  /// Key of the monotonic common-handle node sequence row.
  pub fn seq_key(&self) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(SEQ_TAG);
    Ok(key)
  }

  /// Key of the merged multi-layer adjacency and tombstone row for `node`.
  pub fn adjacency_key(&self, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(ADJACENCY_TAG);
    key.extend_from_slice(&node.to_be_bytes());
    Ok(key)
  }

  /// Prefix covering every merged adjacency row of this index.
  pub fn adjacency_prefix(&self) -> Result<Vec<u8>> {
    let mut prefix = self.base_prefix()?;
    prefix.push(ADJACENCY_TAG);
    Ok(prefix)
  }

  /// Range covering every merged adjacency row of this index.
  pub fn adjacency_range(&self) -> Result<KeyRange> {
    Ok(KeyRange::prefix_range(&self.adjacency_prefix()?))
  }

  /// Key of one stored vector payload.
  pub fn vector_key(&self, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(VECTOR_TAG);
    key.extend_from_slice(&node.to_be_bytes());
    Ok(key)
  }

  /// Prefix covering every stored vector.
  pub fn vector_prefix(&self) -> Result<Vec<u8>> {
    let mut prefix = self.base_prefix()?;
    prefix.push(VECTOR_TAG);
    Ok(prefix)
  }

  /// Key of one pending-merge row.
  pub fn delta_key(&self, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(DELTA_TAG);
    key.extend_from_slice(&node.to_be_bytes());
    Ok(key)
  }

  /// Prefix covering every pending-merge row.
  pub fn delta_prefix(&self) -> Result<Vec<u8>> {
    let mut prefix = self.base_prefix()?;
    prefix.push(DELTA_TAG);
    Ok(prefix)
  }

  /// Extracts the sequential node identifier from a row key under `prefix`.
  pub(crate) fn node_of(prefix: &[u8], key: &[u8]) -> Result<u64> {
    let tail = key
      .strip_prefix(prefix)
      .ok_or(Error::CorruptEntry("hnsw row outside its prefix"))?;
    let bytes: [u8; 8] = tail
      .try_into()
      .map_err(|_| Error::CorruptEntry("hnsw row node width"))?;
    Ok(u64::from_be_bytes(bytes))
  }
}

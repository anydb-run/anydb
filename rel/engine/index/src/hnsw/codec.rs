//! Wire codecs and sequential key layout for the KV-backed HNSW index.
//!
//! Each node stores its raw little-endian vector in `prefix || 'v' || node_id`
//! without a redundant per-row dimension header, allowing 64-byte aligned
//! zero-copy borrowing into SIMD distance kernels. All adjacency layers and the
//! node tombstone bit live together in a single row `prefix || 'a' || node_id`,
//! ordered sequentially by `node_id` for SST prefix compression and locality.

use anydb_base::IndexId;
use icode::varint::{decode_var_u64, push_var_u64};
use smallvec::SmallVec;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U32, U64},
};

use crate::{
  error::{Error, Result},
  hnsw::{
    MAX_LEVEL_CAP,
    graph::level_of,
    kind::{HNSW_EF_CONSTRUCTION_MAX, HNSW_M_MAX, HNSW_M_MIN},
    metric::{VectorMetric, validate_vector, validate_vector_bytes},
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
/// Bounded tombstone-cleanup log row marker inside an index prefix.
pub(crate) const DELETE_LOG_TAG: u8 = b'd';
/// Maximum entries retained in the bounded delete-epoch log row.
pub(crate) const MAX_DELETE_LOG_ENTRIES: usize = 256;
/// Payload of one pending-merge row.
pub(crate) const MARKER_VALUE: [u8; 1] = [1];
/// Fixed wire length of [`HnswConfig`] (`metric(1B) + 4 * u32_le`).
const CONFIG_LEN: usize = 17;
/// Fixed wire length of [`HnswState`] (`flags(1B) + top_level(4B) + 3 * u64_le`).
const STATE_LEN: usize = 29;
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

/// Decoded merged adjacency row containing tombstone state and every layer.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NodeLayers {
  /// Whether this node carries a live tombstone marker.
  pub tombstone: bool,
  /// Sorted, deduplicated neighbor lists indexed by layer `0..level_cnt`.
  pub layer_li: Vec<Vec<u64>>,
}

/// Appends one sorted, deduplicated layer neighbor list in delta-varint form
/// using `scratch` to avoid per-layer heap copies.
fn encode_layer_into(
  neighbor_li: &[u64],
  scratch: &mut SmallVec<[u64; 32]>,
  out: &mut Vec<u8>,
) -> Result<()> {
  if neighbor_li.is_empty() {
    return Ok(());
  }
  scratch.clear();
  scratch.extend_from_slice(neighbor_li);
  scratch.sort_unstable();
  scratch.dedup();
  if scratch.len() > MAX_ROW_DEGREE {
    return Err(Error::IdOverflow);
  }
  push_var_u64(out, scratch.len() as u64);
  let mut prev = 0_u64;
  for (index, node) in scratch.iter().copied().enumerate() {
    let delta = if index == 0 { node } else { node - prev };
    push_var_u64(out, delta);
    prev = node;
  }
  Ok(())
}

/// Encodes tombstone state and all layers of one node into a single flat row.
///
/// Layout: `flags(1B)` + `level_cnt(1B)` + `layer_offsets(L * u32_le)` +
/// `delta_varint_neighbors`. Each `layer_offsets[i]` stores the cumulative end
/// byte offset of layer `i` relative to the start of the neighbor payload.
pub fn encode_node_layers(tombstone: bool, layer_li: &[&[u64]]) -> Result<Vec<u8>> {
  let level_cnt = layer_li.len();
  if level_cnt > MAX_LEVEL_CAP + 1 {
    return Err(Error::IdOverflow);
  }
  let payload_start = 2 + level_cnt * 4;
  let est_neighbors: usize = layer_li.iter().map(|layer| layer.len()).sum();
  let mut out = Vec::with_capacity(payload_start + est_neighbors * 2);
  out.resize(payload_start, 0);
  out[0] = u8::from(tombstone);
  out[1] = level_cnt as u8;
  let mut scratch = SmallVec::new();
  for (idx, layer) in layer_li.iter().enumerate() {
    encode_layer_into(layer, &mut scratch, &mut out)?;
    let end = u32::try_from(out.len() - payload_start).map_err(|_| Error::IdOverflow)?;
    let off = 2 + idx * 4;
    out[off..off + 4].copy_from_slice(&end.to_le_bytes());
  }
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
  let payload_start = 2 + level_cnt * 4;
  if raw.len() < payload_start {
    return Err(Error::CorruptEntry("hnsw node layer offsets"));
  }
  let mut prev_end = 0_usize;
  for idx in 0..level_cnt {
    let off = 2 + idx * 4;
    let end = usize::try_from(u32::from_le_bytes([
      raw[off],
      raw[off + 1],
      raw[off + 2],
      raw[off + 3],
    ]))
    .map_err(|_| Error::CorruptEntry("hnsw node layer offsets"))?;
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
  let (count, used) = decode_var_u64(slice).map_err(|_| Error::CorruptEntry("hnsw row varint"))?;
  let mut rest = &slice[used..];
  let count = usize::try_from(count).map_err(|_| Error::CorruptEntry("hnsw row degree"))?;
  if count == 0 || count > MAX_ROW_DEGREE || count > rest.len() {
    return Err(Error::CorruptEntry("hnsw row degree"));
  }
  let mut neighbor_li = Vec::with_capacity(count);
  let mut prev = 0_u64;
  for index in 0..count {
    let (delta, used) = decode_var_u64(rest).map_err(|_| Error::CorruptEntry("hnsw row varint"))?;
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
    let off = 2 + idx * 4;
    let end = usize::try_from(u32::from_le_bytes([
      raw[off],
      raw[off + 1],
      raw[off + 2],
      raw[off + 3],
    ]))
    .map_err(|_| Error::CorruptEntry("hnsw node layer offsets"))?;
    let slice = &raw[payload_start + prev_end..payload_start + end];
    layer_li.push(decode_layer_slice(slice)?);
    prev_end = end;
  }
  Ok(NodeLayers {
    tombstone,
    layer_li,
  })
}

/// Decodes tombstone state and only the requested `layer` slice using `layer_offsets`,
/// avoiding allocations and decoding of unrelated graph layers during search.
pub fn decode_node_layer(raw: &[u8], layer: usize) -> Result<(bool, Option<Vec<u64>>)> {
  let (tombstone, level_cnt, payload_start) = parse_header(raw)?;
  if layer >= level_cnt {
    return Ok((tombstone, None));
  }
  let read_end = |idx: usize| -> Result<usize> {
    let off = 2 + idx * 4;
    usize::try_from(u32::from_le_bytes([
      raw[off],
      raw[off + 1],
      raw[off + 2],
      raw[off + 3],
    ]))
    .map_err(|_| Error::CorruptEntry("hnsw node layer offsets"))
  };
  let prev_end = if layer == 0 { 0 } else { read_end(layer - 1)? };
  let end = read_end(layer)?;
  let slice = &raw[payload_start + prev_end..payload_start + end];
  Ok((tombstone, Some(decode_layer_slice(slice)?)))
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

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct WireHnswConfig {
  metric: u8,
  m: U32,
  ef_construction: U32,
  max_level: U32,
  dim: U32,
}

#[derive(Clone, Copy, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned)]
#[repr(C)]
struct WireHnswState {
  flags: u8,
  top_level: U32,
  entry: U64,
  delete_epoch: U64,
  graph_epoch: U64,
}

/// Immutable configuration of one persisted vector index.
///
/// The configuration never changes after the first write, so every node may
/// read it without participating in the merge CAS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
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

  /// Encodes the configuration row into a fixed 17-byte stack array.
  pub(crate) fn encode(self) -> Result<[u8; CONFIG_LEN]> {
    let wire = WireHnswConfig {
      metric: self.metric.code(),
      m: U32::new(u32::try_from(self.m).map_err(|_| Error::IdOverflow)?),
      ef_construction: U32::new(
        u32::try_from(self.ef_construction).map_err(|_| Error::IdOverflow)?,
      ),
      max_level: U32::new(u32::try_from(self.max_level).map_err(|_| Error::IdOverflow)?),
      dim: U32::new(u32::try_from(self.dim).map_err(|_| Error::IdOverflow)?),
    };
    let mut out = [0_u8; CONFIG_LEN];
    out.copy_from_slice(wire.as_bytes());
    Ok(out)
  }

  /// Decodes the configuration row from a fixed 17-byte slice.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let wire =
      WireHnswConfig::ref_from_bytes(raw).map_err(|_| Error::CorruptEntry("hnsw config length"))?;
    let metric =
      VectorMetric::from_code(wire.metric).ok_or(Error::CorruptEntry("hnsw config metric"))?;
    let m = wire.m.get() as usize;
    let ef_construction = wire.ef_construction.get() as usize;
    let max_level = wire.max_level.get() as usize;
    let dim = wire.dim.get() as usize;
    if dim == 0
      || !(HNSW_M_MIN..=HNSW_M_MAX).contains(&m)
      || !(m..=HNSW_EF_CONSTRUCTION_MAX).contains(&ef_construction)
      || !(1..=MAX_LEVEL_CAP).contains(&max_level)
    {
      return Err(Error::CorruptEntry("hnsw config parameters"));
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
/// Encoded in fixed 29-byte little-endian layout so every field uses a uniform
/// byte order without legacy version tags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(C)]
pub(crate) struct HnswState {
  pub(crate) entry: Option<u64>,
  pub(crate) top_level: usize,
  /// Frontier of the bounded change log readers use for targeted eviction.
  pub(crate) delete_epoch: u64,
  /// Monotonic graph version tagging cached vectors; rotated only when the
  /// change log overflows so normal merges never invalidate the whole cache.
  pub(crate) graph_epoch: u64,
  /// True when the persisted merge queue is known empty at `graph_epoch`.
  pub(crate) delta_empty: bool,
}

impl HnswState {
  /// Encodes the mutable state row in a fixed 29-byte little-endian stack array.
  pub(crate) fn encode(self) -> Result<[u8; STATE_LEN]> {
    let mut flags = 0_u8;
    if self.entry.is_some() {
      flags |= STATE_ENTRY_PRESENT;
    }
    if self.delta_empty {
      flags |= STATE_DELTA_EMPTY;
    }
    let wire = WireHnswState {
      flags,
      top_level: U32::new(u32::try_from(self.top_level).map_err(|_| Error::IdOverflow)?),
      entry: U64::new(self.entry.unwrap_or_default()),
      delete_epoch: U64::new(self.delete_epoch),
      graph_epoch: U64::new(self.graph_epoch),
    };
    let mut out = [0_u8; STATE_LEN];
    out.copy_from_slice(wire.as_bytes());
    Ok(out)
  }

  /// Decodes the mutable state row from fixed 29-byte little-endian layout.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let wire =
      WireHnswState::ref_from_bytes(raw).map_err(|_| Error::CorruptEntry("hnsw state length"))?;
    if wire.flags & !(STATE_ENTRY_PRESENT | STATE_DELTA_EMPTY) != 0 {
      return Err(Error::CorruptEntry("hnsw state flags"));
    }
    let top_level = wire.top_level.get() as usize;
    let entry_raw = wire.entry.get();
    let entry = if (wire.flags & STATE_ENTRY_PRESENT) != 0 {
      Some(entry_raw)
    } else if entry_raw != 0 {
      return Err(Error::CorruptEntry("hnsw state absent entry nonzero"));
    } else {
      None
    };
    if top_level > MAX_LEVEL_CAP || (entry.is_none() && top_level != 0) {
      return Err(Error::CorruptEntry("hnsw state parameters"));
    }
    let delete_epoch = wire.delete_epoch.get();
    let graph_epoch = wire.graph_epoch.get();
    let delta_empty = (wire.flags & STATE_DELTA_EMPTY) != 0;
    Ok(Self {
      entry,
      top_level,
      delete_epoch,
      graph_epoch,
      delta_empty,
    })
  }
}

/// Encodes `(delete_epoch, node_id)` entries for the bounded cleanup log row.
pub(crate) fn encode_delete_log(entry_li: &[(u64, u64)]) -> Result<Vec<u8>> {
  if entry_li.len() > MAX_DELETE_LOG_ENTRIES {
    return Err(Error::InvalidSpec("hnsw delete log capacity"));
  }
  let count = u64::try_from(entry_li.len()).map_err(|_| Error::IdOverflow)?;
  let mut out = Vec::with_capacity(4 + entry_li.len() * 6);
  push_var_u64(&mut out, count);
  for &(del_epoch, node) in entry_li {
    push_var_u64(&mut out, del_epoch);
    push_var_u64(&mut out, node);
  }
  Ok(out)
}

/// Decodes `(delete_epoch, node_id)` entries from the bounded cleanup log row.
pub(crate) fn decode_delete_log(raw: &[u8]) -> Result<Vec<(u64, u64)>> {
  if raw.is_empty() {
    return Err(Error::CorruptEntry("hnsw delete log header"));
  }
  let (count_u64, used) =
    decode_var_u64(raw).map_err(|_| Error::CorruptEntry("hnsw delete log varint"))?;
  let mut rest = &raw[used..];
  let count =
    usize::try_from(count_u64).map_err(|_| Error::CorruptEntry("hnsw delete log count"))?;
  if count > MAX_DELETE_LOG_ENTRIES || rest.len() < count.saturating_mul(2) {
    return Err(Error::CorruptEntry("hnsw delete log count"));
  }
  let mut out = Vec::with_capacity(count);
  for _ in 0..count {
    let (del_epoch, epoch_used) =
      decode_var_u64(rest).map_err(|_| Error::CorruptEntry("hnsw delete log varint"))?;
    rest = &rest[epoch_used..];
    let (node, node_used) =
      decode_var_u64(rest).map_err(|_| Error::CorruptEntry("hnsw delete log varint"))?;
    rest = &rest[node_used..];
    out.push((del_epoch, node));
  }
  if !rest.is_empty() {
    return Err(Error::CorruptEntry("hnsw delete log trailing bytes"));
  }
  Ok(out)
}

/// One partitioned vector index inside the KV store.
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

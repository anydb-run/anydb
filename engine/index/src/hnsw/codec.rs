//! Wire codecs and key layout for the KV-backed HNSW index.

use anydb_base::{IndexId, KeyRange};
use anydb_tuple::{VectorFloat32, VectorFloat32Ref};

use crate::{
  error::{Error, Result},
  hnsw::{
    MAX_LEVEL_CAP,
    metric::{VectorMetric, validate_vector},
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
/// Payload of one tombstone or delta row.
pub(crate) const MARKER_VALUE: [u8; 1] = [1];
/// Version of the immutable index configuration row.
const CONFIG_VERSION: u8 = 2;
/// Version of the mutable graph state row.
const STATE_VERSION: u8 = 1;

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

/// Encodes an adjacency row as a sequence of big-endian node identifiers.
pub fn encode_adjacency(neighbor_li: &[u64]) -> Vec<u8> {
  let mut out = Vec::with_capacity(neighbor_li.len() * 8);
  for neighbor in neighbor_li {
    out.extend_from_slice(&neighbor.to_be_bytes());
  }
  out
}

/// Decodes an adjacency row.
pub fn decode_adjacency(raw: &[u8]) -> Result<Vec<u64>> {
  if !raw.len().is_multiple_of(8) {
    return Err(Error::CorruptEntry("adjacency row width"));
  }
  Ok(
    raw
      .as_chunks::<8>()
      .0
      .iter()
      .map(|chunk| u64::from_be_bytes(*chunk))
      .collect(),
  )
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

/// Mutable entry point and top level of one persisted graph.
///
/// Only the merge path updates this row, and it always commits it with an
/// optimistic conflict check over the snapshot it read, so concurrent merges
/// never lose an entry migration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct HnswState {
  pub(crate) entry: Option<u64>,
  pub(crate) top_level: usize,
}

impl HnswState {
  /// Encodes the mutable state row.
  pub(crate) fn encode(self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(14);
    out.push(STATE_VERSION);
    out.extend_from_slice(
      &u32::try_from(self.top_level)
        .map_err(|_| Error::IdOverflow)?
        .to_le_bytes(),
    );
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
    let present = *raw.get(5).ok_or(Error::CorruptEntry("hnsw state entry"))?;
    let (entry, len) = match present {
      0 => (None, 6),
      1 => {
        let entry = raw
          .get(6..14)
          .and_then(|chunk| <[u8; 8]>::try_from(chunk).ok())
          .map(u64::from_be_bytes)
          .ok_or(Error::CorruptEntry("hnsw state entry"))?;
        (Some(entry), 14)
      }
      _ => return Err(Error::CorruptEntry("hnsw state entry flag")),
    };
    if raw.len() != len {
      return Err(Error::CorruptEntry("hnsw state trailing bytes"));
    }
    Ok(Self { entry, top_level })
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
    key.extend_from_slice(&node.to_be_bytes());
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
    key.extend_from_slice(&node.to_be_bytes());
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
    key.extend_from_slice(&node.to_be_bytes());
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
    key.extend_from_slice(&node.to_be_bytes());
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
      .ok_or(Error::CorruptEntry("hnsw row node width"))
  }
}

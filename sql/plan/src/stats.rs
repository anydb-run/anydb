//! Single binary representation shared by the sampler and catalog.
//!
//! The payload is encoded as explicit `icode` wire structs, so every length
//! and count is carried as a validated varint instead of a hand-written
//! fixed-width header. Small samples keep `sampled_ndv::Sketch` exact set
//! merging, while high-cardinality columns promote to `UltraLogLog` registers
//! for bounded-memory NDV estimation across partitions.

use anydb_base::{ColId, Datum};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use anydb_spi_type::{KeyspaceId, RowKeyAad, SqlType, row_frame_crc32};
use anyframe::{ANYFRAME_HDR_LEN, Error as FrameError, FrameSpec, decode_frame, encode_frame};
use equi_depth::Histogram;
use freq_sketch::Sketch as Frequency;
use icode::Error as IcodeError;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use sampled_ndv::Sketch;
use ultra_loglog::UltraLogLog;

use crate::{Error, Result, payload::PayloadError};

pub(crate) const FREQ_WIDTH: usize = 2048;
pub(crate) const FREQ_DEPTH: usize = 4;

type KeyCount = (Vec<u8>, u64);

/// 4-byte magic identifier of `PST2` statistics payloads.
pub const MAGIC: &[u8; 4] = b"PST2";
/// Monotonic format version of `PST2` statistics payloads.
pub const FORMAT_VERSION: u16 = 8;
/// Shared `AnyFrame v1` header width in bytes.
pub const HEADER_LEN: usize = ANYFRAME_HDR_LEN;
const AAD_TAG_LEN: usize = 4;
const MAX_STATS_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

/// Maximum exact distinct hashes retained before promoting to UltraLogLog.
pub const NDV_EXACT_LIMIT: usize = 512;

/// UltraLogLog precision used for high-cardinality NDV estimation.
pub const NDV_PRECISION: u8 = 10;

const _: () = assert!(
  NDV_PRECISION >= ultra_loglog::MIN_PRECISION && NDV_PRECISION <= ultra_loglog::MAX_PRECISION
);

#[derive(icode::Encode, icode::Decode)]
struct StatsWire {
  table_id: i64,
  row_cnt: u64,
  column_li: Vec<ColumnWire>,
}

#[derive(icode::Encode, icode::Decode)]
struct ColumnWire {
  column_id: i64,
  row_cnt: u64,
  null_cnt: u64,
  ndv: u64,
  histogram: Option<HistogramWire>,
  sketch: Option<SketchWire>,
  mcv_li: Vec<KeyCountWire>,
  distribution: DistributionWire,
}

#[derive(icode::Encode, icode::Decode)]
struct HistogramWire {
  lower: f64,
  bucket_li: Vec<(f64, u64)>,
}

#[derive(icode::Encode, icode::Decode)]
enum SketchWire {
  Sample { mask: u64, sample: Vec<u64> },
  Ultra(Vec<u8>),
}

#[derive(icode::Encode, icode::Decode)]
struct KeyCountWire {
  key: Vec<u8>,
  count: u64,
}

#[derive(icode::Encode, icode::Decode)]
enum DistributionWire {
  None,
  Numeric(Vec<u8>),
  Ordered {
    error: u64,
    counts: Vec<KeyCountWire>,
  },
}

/// Produce the same binary equality key for sampling and optimizer probes.
pub fn frequency_key(value: Datum<'_>, kind: SqlType) -> anydb_index::Result<IndexKeyBuf> {
  let value = match (value, kind) {
    (Datum::Text(text), SqlType::Bpchar) => Datum::Text(text.trim_end_matches(' ')),
    _ => value,
  };
  let mut buf = IndexKeyBuf::new();
  encode_key_col_into(value, &mut buf)?;
  Ok(buf)
}

/// Extra distribution only for columns not fully described by their heavy hitters.
#[derive(Debug, Default, Clone, PartialEq)]
pub enum Distribution {
  /// No additional sample.
  #[default]
  None,
  /// Frequency estimates for the complete finite numeric projection.
  Numeric(Frequency<FREQ_WIDTH, FREQ_DEPTH>),
  /// Sorted weighted range representatives and cumulative rank error bound.
  Ordered { counts: Vec<KeyCount>, error: u64 },
}

/// Mergeable distinct-count sketch for one analyzed column.
///
/// Small samples keep the exact `sampled_ndv` hash set so partition merges
/// stay exact. Once the retained set grows past [`NDV_EXACT_LIMIT`], it
/// promotes to an [`UltraLogLog`] register array with fixed memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NdvSketch {
  /// Exact set of sampled hashes below the promotion threshold.
  Sample(Sketch),
  /// Fixed-memory UltraLogLog registers for high-cardinality columns.
  Ultra(UltraLogLog),
}

impl Default for NdvSketch {
  fn default() -> Self {
    Self::Sample(Sketch::default())
  }
}

impl NdvSketch {
  fn from_hashes(hashes: &[u64]) -> Result<Self> {
    let mut sketch = UltraLogLog::new(NDV_PRECISION)
      .map_err(|_| Error::InvalidPlan("invalid ultra loglog precision"))?;
    sketch.add_hash_batch(hashes);
    Ok(Self::Ultra(sketch))
  }

  /// Add one stable 64-bit hash, promoting to UltraLogLog past the threshold
  /// and propagating UltraLogLog initialization failures.
  pub fn try_insert(&mut self, hash: u64) -> Result<()> {
    let mut promoted = None;
    match self {
      Self::Sample(sketch) => {
        sketch.insert(hash);
        if sketch.mask() == 0 && sketch.sample().len() > NDV_EXACT_LIMIT {
          let hashes: Vec<u64> = sketch.sample().collect();
          promoted = Some(Self::from_hashes(&hashes)?);
        }
      }
      Self::Ultra(sketch) => sketch.add_hash(hash),
    }
    if let Some(promoted) = promoted {
      *self = promoted;
    }
    Ok(())
  }

  /// Add one stable 64-bit hash, promoting to UltraLogLog past the threshold.
  pub fn insert(&mut self, hash: u64) {
    let _ = self.try_insert(hash);
  }

  /// Union another partition sketch for the same column.
  ///
  /// Two untinned samples fold the incoming hashes one at a time, so promotion
  /// to `UltraLogLog` depends on the deduplicated union instead of the sum of
  /// both sample lengths. Thinned samples keep `sampled_ndv` union semantics.
  pub fn merge(&mut self, other: &Self) -> Result<()> {
    let fold_union: Option<Vec<u64>> = match (&*self, other) {
      (Self::Sample(left), Self::Sample(right)) if left.mask() == 0 && right.mask() == 0 => {
        Some(right.sample().collect())
      }
      _ => None,
    };
    if let Some(hashes) = fold_union {
      // `try_insert` may replace `self` with an `UltraLogLog` sketch mid-loop.
      for hash in hashes {
        self.try_insert(hash)?;
      }
      return Ok(());
    }
    let replacement = match (&mut *self, other) {
      (Self::Sample(left), Self::Sample(right)) => {
        left.merge(right);
        None
      }
      (Self::Sample(left), Self::Ultra(right)) => {
        if left.mask() != 0 {
          return Err(Error::InvalidPlan(
            "thinned distinct sample cannot merge into ultra loglog",
          ));
        }
        let hashes: Vec<u64> = left.sample().collect();
        let mut merged = (*right).clone();
        merged.add_hash_batch(&hashes);
        Some(Self::Ultra(merged))
      }
      (Self::Ultra(left), Self::Sample(right)) => {
        if right.mask() != 0 {
          return Err(Error::InvalidPlan(
            "thinned distinct sample cannot merge into ultra loglog",
          ));
        }
        let hashes: Vec<u64> = right.sample().collect();
        left.add_hash_batch(&hashes);
        None
      }
      (Self::Ultra(left), Self::Ultra(right)) => {
        left
          .merge(right)
          .map_err(|_| Error::InvalidPlan("inconsistent ultra loglog precision"))?;
        None
      }
    };
    if let Some(replacement) = replacement {
      *self = replacement;
    }
    Ok(())
  }

  /// Estimated distinct count of the sampled rows.
  pub fn ndv(&self) -> u64 {
    match self {
      Self::Sample(sketch) => sketch.ndv(),
      Self::Ultra(sketch) => {
        let estimate = sketch.estimate();
        if estimate.is_finite() && estimate > 0.0 {
          estimate.round() as u64
        } else {
          0
        }
      }
    }
  }
}

/// Statistics of one analyzed column.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzeColumnResp {
  /// Analyzed column identifier.
  pub column_id: i64,
  /// Rows that carried the column.
  pub row_cnt: u64,
  /// Rows whose value was `NULL`.
  pub null_cnt: u64,
  /// Estimated distinct non-null value count of the sample.
  pub ndv: u64,
  /// Equi-height histogram over the numeric projection of the sample.
  pub histogram: Option<Histogram>,
  /// Mergeable distinct-count sketch.
  pub sketch: Option<NdvSketch>,
  /// Optional information about the distribution beyond the top keys.
  pub distribution: Distribution,
  /// Most common values with their sampled frequencies.
  pub mcv_li: Vec<KeyCount>,
}

/// Statistics of one analyzed table.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzeResp {
  /// Physical table identifier.
  pub table_id: i64,
  /// Sampled row count.
  pub row_cnt: u64,
  /// Per-column statistics.
  pub column_li: Vec<AnalyzeColumnResp>,
}

fn stats_aad_crc(
  payload: &[u8],
  tag_pos: usize,
  keyspace_id: KeyspaceId,
  table_id: i64,
) -> Result<u32> {
  let table_bytes = table_id.to_le_bytes();
  let aad = RowKeyAad::new(keyspace_id, &table_bytes);
  row_frame_crc32(payload, tag_pos, aad)
    .map_err(|_| Error::InvalidPlan("SYS_STATS length overflow"))
}

/// Serialize one table or a borrowed subset of its columns in `PST2` format
/// framed with `AnyFrame v1` and bound to `(keyspace_id, table_id)` AAD.
pub fn try_encode_sample_in(
  keyspace_id: KeyspaceId,
  table_id: i64,
  row_cnt: u64,
  column_li: &[AnalyzeColumnResp],
) -> Result<Vec<u8>> {
  let wire = StatsWire {
    table_id,
    row_cnt,
    column_li: column_li.iter().map(to_column_wire).collect(),
  };
  let mut payload = icode::encode(&wire);
  let tag_pos = payload.len();
  payload.resize(tag_pos.saturating_add(AAD_TAG_LEN), 0);
  let aad_crc = stats_aad_crc(&payload, tag_pos, keyspace_id, table_id)?;
  payload[tag_pos..].copy_from_slice(&aad_crc.to_le_bytes());
  encode_frame(FrameSpec::raw(*MAGIC, FORMAT_VERSION), &payload)
    .map_err(|_| Error::InvalidPlan("SYS_STATS length overflow"))
}

/// Serialize one table or a borrowed subset of its columns in `PST2` format
/// under `KeyspaceId::DEFAULT` and `table_id` AAD.
pub fn try_encode_sample(
  table_id: i64,
  row_cnt: u64,
  column_li: &[AnalyzeColumnResp],
) -> Result<Vec<u8>> {
  try_encode_sample_in(KeyspaceId::DEFAULT, table_id, row_cnt, column_li)
}

fn to_key_counts_wire(counts: &[KeyCount]) -> Vec<KeyCountWire> {
  counts
    .iter()
    .map(|(key, count)| KeyCountWire {
      key: key.clone(),
      count: *count,
    })
    .collect()
}

fn to_column_wire(col: &AnalyzeColumnResp) -> ColumnWire {
  let histogram = col.histogram.as_ref().and_then(|hist| {
    hist.lower().map(|lower| HistogramWire {
      lower,
      bucket_li: hist.bucket_li().to_vec(),
    })
  });
  let sketch = col.sketch.as_ref().map(|sketch| match sketch {
    NdvSketch::Sample(sketch) => {
      let mut sample: Vec<u64> = sketch.sample().collect();
      sample.sort_unstable();
      SketchWire::Sample {
        mask: sketch.mask(),
        sample,
      }
    }
    NdvSketch::Ultra(sketch) => SketchWire::Ultra(sketch.to_bytes()),
  });
  let distribution = match &col.distribution {
    Distribution::None => DistributionWire::None,
    Distribution::Numeric(sketch) => {
      let mut raw = Vec::new();
      sketch.write(&mut raw);
      DistributionWire::Numeric(raw)
    }
    Distribution::Ordered { counts, error } => DistributionWire::Ordered {
      error: *error,
      counts: to_key_counts_wire(counts),
    },
  };
  ColumnWire {
    column_id: col.column_id,
    row_cnt: col.row_cnt,
    null_cnt: col.null_cnt,
    ndv: col.ndv,
    histogram,
    sketch,
    mcv_li: to_key_counts_wire(&col.mcv_li),
    distribution,
  }
}

fn validate_counts(
  counts: Vec<KeyCountWire>,
  mut remaining: u64,
  ordered: bool,
) -> Result<Vec<KeyCount>> {
  let mut items: Vec<KeyCount> = Vec::with_capacity(counts.len());
  for item in counts {
    let n = item.count;
    if n == 0
      || n > remaining
      || (ordered
        && items
          .last()
          .is_some_and(|(last, _)| last.as_slice() >= item.key.as_slice()))
    {
      return Err(Error::InvalidPlan("invalid SYS_STATS frequencies"));
    }
    remaining -= n;
    items.push((item.key, n));
  }
  if ordered {
    if remaining != 0 || items.is_empty() {
      return Err(Error::InvalidPlan("incomplete ordered sample"));
    }
  } else if items.len() > 1 {
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(items.len());
    for (key, _) in &items {
      if !seen.insert(key.as_slice()) {
        return Err(Error::InvalidPlan("duplicate SYS_STATS MCV key"));
      }
    }
  }
  Ok(items)
}

/// Restore a sample for partition merging.
pub fn decode_analyze_resp(data: &[u8]) -> Result<AnalyzeResp> {
  decode::<true>(data, None)
}

/// Restore a sample for partition merging, enforcing `(keyspace_id, expected_table_id)` AAD.
pub fn decode_analyze_resp_for(
  keyspace_id: KeyspaceId,
  expected_table_id: i64,
  data: &[u8],
) -> Result<AnalyzeResp> {
  decode::<true>(data, Some((keyspace_id, expected_table_id)))
}

/// Decoded table generation with optional per-column updates.
/// The optimizer needs the NDV estimate but not the underlying hash table.
pub struct TableSample {
  pub(crate) table_id: i64,
  pub(crate) row_cnt: u64,
  pub(crate) columns: HashMap<ColId, AnalyzeColumnResp>,
  pub(crate) order: Vec<ColId>,
}

impl TableSample {
  /// Decode the table row once and preserve its sample size across updates.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    Self::from_resp(decode::<false>(raw, None)?)
  }

  /// Decode the table row while enforcing `(keyspace_id, expected_table_id)` AAD binding.
  pub fn decode_for(keyspace_id: KeyspaceId, expected_table_id: i64, raw: &[u8]) -> Result<Self> {
    Self::from_resp(decode::<false>(
      raw,
      Some((keyspace_id, expected_table_id)),
    )?)
  }

  fn from_resp(table: AnalyzeResp) -> Result<Self> {
    let mut sample = Self {
      table_id: table.table_id,
      row_cnt: table.row_cnt,
      columns: HashMap::with_capacity(table.column_li.len()),
      order: Vec::with_capacity(table.column_li.len()),
    };
    sample.extend(table.column_li)?;
    Ok(sample)
  }

  /// Test by catalog ID, including when only a subset of columns was analyzed.
  pub fn contains(&self, id: ColId) -> bool {
    self.columns.contains_key(&id)
  }

  /// Number of analyzed columns currently retained in this sample.
  pub fn column_cnt(&self) -> usize {
    self.columns.len()
  }

  /// Merge a column payload belonging to the same physical table.
  pub fn merge_column(&mut self, id: ColId, raw: &[u8]) -> Result<()> {
    self.merge_column_for(KeyspaceId::DEFAULT, id, raw)
  }

  /// Merge a column payload belonging to `(keyspace_id, self.table_id)`.
  pub fn merge_column_for(&mut self, keyspace_id: KeyspaceId, id: ColId, raw: &[u8]) -> Result<()> {
    let extra = decode::<false>(raw, Some((keyspace_id, self.table_id)))?;
    if extra.table_id != self.table_id {
      return Err(Error::InvalidPlan("SYS_STATS physical table mismatch"));
    }
    if !matches!(extra.column_li.as_slice(), [col] if col.column_id == i64::from(id.get())) {
      return Err(Error::InvalidPlan("SYS_STATS column mismatch"));
    }
    self.extend(extra.column_li)
  }

  fn extend(&mut self, columns: Vec<AnalyzeColumnResp>) -> Result<()> {
    for col in columns {
      let id = ColId::new(
        u32::try_from(col.column_id)
          .map_err(|_| Error::InvalidPlan("invalid SYS_STATS column id"))?,
      );
      if self.columns.contains_key(&id) {
        return Err(Error::InvalidPlan("duplicate SYS_STATS column"));
      }
      self.columns.insert(id, col);
      self.order.push(id);
    }
    Ok(())
  }
}

fn map_frame_err(err: FrameError) -> Error {
  match err {
    FrameError::HeaderChecksumMismatch => Error::InvalidPlan("corrupt SYS_STATS header checksum"),
    FrameError::PayloadChecksumMismatch => Error::InvalidPlan("corrupt SYS_STATS payload checksum"),
    FrameError::UnknownIncompatFlags(_) => {
      Error::InvalidPlan("unsupported SYS_STATS incompat flags")
    }
    FrameError::Truncated => Error::InvalidPlan("truncated SYS_STATS payload"),
    FrameError::TrailingBytes => Error::InvalidPlan("trailing SYS_STATS bytes"),
    FrameError::MagicMismatch => Error::InvalidPlan("unsupported SYS_STATS format"),
    FrameError::PayloadTooLarge { .. } | FrameError::LengthOverflow => {
      Error::InvalidPlan("SYS_STATS length overflow")
    }
    _ => Error::InvalidPlan("invalid SYS_STATS format"),
  }
}

fn decode<const RESTORE: bool>(
  data: &[u8],
  expected_aad: Option<(KeyspaceId, i64)>,
) -> Result<AnalyzeResp> {
  let frame =
    decode_frame(data, Some(*MAGIC), 0, MAX_STATS_PAYLOAD_BYTES).map_err(map_frame_err)?;
  if frame.hdr.format_ver != FORMAT_VERSION {
    return Err(Error::InvalidPlan("unsupported SYS_STATS format"));
  }
  let Some(tag_pos) = frame.payload.len().checked_sub(AAD_TAG_LEN) else {
    return Err(Error::InvalidPlan("truncated SYS_STATS payload"));
  };
  let Some((icode_body, tag_bytes)) = frame.payload.split_at_checked(tag_pos) else {
    return Err(Error::InvalidPlan("truncated SYS_STATS payload"));
  };
  let stored_aad_crc = u32::from_le_bytes(
    tag_bytes
      .try_into()
      .map_err(|_| Error::InvalidPlan("truncated SYS_STATS payload"))?,
  );
  let StatsWire {
    table_id,
    row_cnt,
    column_li: columns,
  } = icode::decode_exact(icode_body).map_err(decode_icode_err)?;
  let (aad_ks, aad_table_id) = if let Some((keyspace_id, expected_table_id)) = expected_aad {
    if table_id != expected_table_id {
      return Err(Error::InvalidPlan("SYS_STATS physical table mismatch"));
    }
    (keyspace_id, expected_table_id)
  } else {
    (KeyspaceId::DEFAULT, table_id)
  };
  let actual_aad_crc = stats_aad_crc(frame.payload, tag_pos, aad_ks, aad_table_id)?;
  if actual_aad_crc != stored_aad_crc {
    return Err(Error::InvalidPlan("corrupt SYS_STATS table binding"));
  }
  let mut column_li = Vec::with_capacity(columns.len());
  let mut seen_cols: HashSet<u32> = HashSet::with_capacity(columns.len());
  for col in columns {
    let ColumnWire {
      column_id,
      row_cnt: rows,
      null_cnt,
      ndv,
      histogram,
      sketch,
      mcv_li,
      distribution,
    } = col;
    let col_u32 =
      u32::try_from(column_id).map_err(|_| Error::InvalidPlan("invalid SYS_STATS column id"))?;
    if !seen_cols.insert(col_u32) {
      return Err(Error::InvalidPlan("duplicate SYS_STATS column"));
    }
    if rows > row_cnt || null_cnt > rows {
      return Err(Error::InvalidPlan("invalid SYS_STATS row counts"));
    }
    let non_null = rows
      .checked_sub(null_cnt)
      .ok_or(Error::InvalidPlan("invalid SYS_STATS row counts"))?;
    let histogram = match histogram {
      Some(HistogramWire { lower, bucket_li }) => Some(
        Histogram::restore(lower, bucket_li)
          .map_err(|_| Error::InvalidPlan("invalid histogram"))?,
      ),
      None => None,
    };
    let sketch = match sketch {
      Some(SketchWire::Sample { mask, sample }) => {
        let restored = Sketch::restore(mask, sample)
          .map_err(|_| Error::InvalidPlan("invalid distinct sample"))?;
        RESTORE.then_some(NdvSketch::Sample(restored))
      }
      Some(SketchWire::Ultra(raw)) => {
        let sketch = UltraLogLog::from_bytes(&raw)
          .map_err(|_| Error::InvalidPlan("invalid ultra loglog sketch"))?;
        if sketch.precision() != NDV_PRECISION {
          return Err(Error::InvalidPlan("invalid ultra loglog sketch"));
        }
        RESTORE.then_some(NdvSketch::Ultra(sketch))
      }
      None => None,
    };
    let mcv_li = validate_counts(mcv_li, non_null, false)?;
    let distribution = match distribution {
      DistributionWire::None => Distribution::None,
      DistributionWire::Numeric(raw) => {
        let sketch = Frequency::read(&raw)
          .filter(|s| s.total() == non_null && non_null != 0)
          .ok_or(Error::InvalidPlan("invalid numeric frequency snapshot"))?;
        Distribution::Numeric(sketch)
      }
      DistributionWire::Ordered { error, counts } => {
        if error > non_null {
          return Err(Error::InvalidPlan("invalid rank error"));
        }
        Distribution::Ordered {
          counts: validate_counts(counts, non_null, true)?,
          error,
        }
      }
    };
    column_li.push(AnalyzeColumnResp {
      column_id,
      row_cnt: rows,
      null_cnt,
      ndv,
      histogram,
      sketch,
      distribution,
      mcv_li,
    });
  }
  Ok(AnalyzeResp {
    table_id,
    row_cnt,
    column_li,
  })
}

fn decode_icode_err(err: icode::Error) -> Error {
  match err {
    IcodeError::Trailing => Error::InvalidPlan("trailing SYS_STATS bytes"),
    IcodeError::Len => Error::InvalidPlan("SYS_STATS length overflow"),
    IcodeError::Eof => Error::InvalidPlan("truncated SYS_STATS payload"),
    _ => Error::InvalidPlan("invalid SYS_STATS format"),
  }
}

impl From<PayloadError> for Error {
  fn from(error: PayloadError) -> Self {
    match error {
      PayloadError::Overflow => Self::InvalidPlan("SYS_STATS length overflow"),
      PayloadError::Truncated => Self::InvalidPlan("truncated SYS_STATS payload"),
    }
  }
}

//! Single binary representation shared by the sampler and catalog.

use anydb_base::{ColId, Datum, SqlType};
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use equi_depth::Histogram;
use ihash::{HashMap, HashMapExt};
use sampled_ndv::Sketch;

use crate::{
  Error, Result,
  payload::{PayloadError, PayloadReader},
};

const MAGIC: &[u8; 5] = b"PST0\x04";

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
  /// Mergeable sample of stable hashes.
  pub sketch: Option<Sketch>,
  /// Most common values with their sampled frequencies.
  pub mcv_li: Vec<(Vec<u8>, u64)>,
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

/// Serialize one table or a borrowed subset of its columns.
pub fn encode_sample(table_id: i64, row_cnt: u64, column_li: &[AnalyzeColumnResp]) -> Vec<u8> {
  let mut out = Vec::with_capacity(25 + column_li.len() * 48);
  out.extend_from_slice(MAGIC);
  out.extend_from_slice(&table_id.to_le_bytes());
  out.extend_from_slice(&row_cnt.to_le_bytes());
  out.extend_from_slice(&(column_li.len() as u32).to_le_bytes());
  for col in column_li {
    out.extend_from_slice(&col.column_id.to_le_bytes());
    out.extend_from_slice(&col.row_cnt.to_le_bytes());
    out.extend_from_slice(&col.null_cnt.to_le_bytes());
    out.extend_from_slice(&col.ndv.to_le_bytes());
    if let Some(hist) = &col.histogram
      && let Some(lower) = hist.lower()
    {
      out.extend_from_slice(&(hist.bucket_li().len() as u32).to_le_bytes());
      out.extend_from_slice(&lower.to_le_bytes());
      for (bound, count) in hist.bucket_li() {
        out.extend_from_slice(&bound.to_le_bytes());
        out.extend_from_slice(&count.to_le_bytes());
      }
    } else {
      out.extend_from_slice(&0_u32.to_le_bytes());
    }
    if let Some(sketch) = &col.sketch {
      out.push(1);
      out.extend_from_slice(&sketch.mask().to_le_bytes());
      out.extend_from_slice(&(sketch.sample().len() as u32).to_le_bytes());
      for hash in sketch.sample() {
        out.extend_from_slice(&hash.to_le_bytes());
      }
    } else {
      out.push(0);
    }
    out.extend_from_slice(&(col.mcv_li.len() as u32).to_le_bytes());
    for (key, count) in &col.mcv_li {
      out.extend_from_slice(&(key.len() as u32).to_le_bytes());
      out.extend_from_slice(key);
      out.extend_from_slice(&count.to_le_bytes());
    }
  }
  out
}

/// Restore a sample for partition merging.
pub fn decode_analyze_resp(data: &[u8]) -> Result<AnalyzeResp> {
  decode::<true>(data)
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
    let table = decode::<false>(raw)?;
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

  /// Merge a column payload belonging to the same physical table.
  pub fn merge_column(&mut self, id: ColId, raw: &[u8]) -> Result<()> {
    let extra = decode::<false>(raw)?;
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

fn decode<const RESTORE: bool>(data: &[u8]) -> Result<AnalyzeResp> {
  let mut reader = PayloadReader::new(data);
  if reader.take(MAGIC.len())? != MAGIC {
    return Err(Error::InvalidPlan("unsupported SYS_STATS format"));
  }
  let table_id = reader.i64()?;
  let row_cnt = reader.u64()?;
  let n = reader.u32()? as usize;
  if n > reader.remaining() / 41 {
    return Err(Error::InvalidPlan("SYS_STATS column count exceeds payload"));
  }
  let mut column_li = Vec::with_capacity(n);
  for _ in 0..n {
    let column_id = reader.i64()?;
    let rows = reader.u64()?;
    let null_cnt = reader.u64()?;
    let ndv = reader.u64()?;
    if rows > row_cnt || null_cnt > rows {
      return Err(Error::InvalidPlan("invalid SYS_STATS row counts"));
    }
    let len = reader.u32()? as usize;
    let histogram = if len == 0 {
      None
    } else {
      let lower = reader.f64()?;
      if len > reader.remaining() / 16 {
        return Err(Error::InvalidPlan("truncated histogram"));
      }
      let mut bucket_li = Vec::with_capacity(len);
      for _ in 0..len {
        bucket_li.push((reader.f64()?, reader.u64()?));
      }
      Some(
        Histogram::restore(lower, bucket_li)
          .map_err(|_| Error::InvalidPlan("invalid histogram"))?,
      )
    };
    let sketch = match reader.u8()? {
      0 => None,
      1 => {
        let mask = reader.u64()?;
        let len = reader.u32()? as usize;
        if len > reader.remaining() / 8 {
          return Err(Error::InvalidPlan("truncated sketch"));
        }
        let raw = reader.take(len * 8)?;
        if RESTORE {
          let sample = raw
            .as_chunks::<8>()
            .0
            .iter()
            .copied()
            .map(u64::from_le_bytes);
          Some(
            Sketch::restore(mask, sample)
              .map_err(|_| Error::InvalidPlan("invalid distinct sample"))?,
          )
        } else {
          None
        }
      }
      _ => return Err(Error::InvalidPlan("invalid sketch tag")),
    };
    let count = reader.u32()? as usize;
    if count > reader.remaining() / 12 {
      return Err(Error::InvalidPlan("truncated frequency table"));
    }
    let mut mcv_li = Vec::with_capacity(count);
    let mut remaining = rows - null_cnt;
    for _ in 0..count {
      let len = reader.u32()? as usize;
      let key = reader.take(len)?;
      let n = reader.u64()?;
      remaining = remaining
        .checked_sub(n)
        .ok_or(Error::InvalidPlan("invalid SYS_STATS frequencies"))?;
      mcv_li.push((key.to_vec(), n));
    }
    column_li.push(AnalyzeColumnResp {
      column_id,
      row_cnt: rows,
      null_cnt,
      ndv,
      histogram,
      sketch,
      mcv_li,
    });
  }
  if reader.remaining() != 0 {
    return Err(Error::InvalidPlan("trailing SYS_STATS bytes"));
  }
  Ok(AnalyzeResp {
    table_id,
    row_cnt,
    column_li,
  })
}

impl From<PayloadError> for Error {
  fn from(error: PayloadError) -> Self {
    match error {
      PayloadError::Overflow => Self::InvalidPlan("SYS_STATS length overflow"),
      PayloadError::Truncated => Self::InvalidPlan("truncated SYS_STATS payload"),
    }
  }
}

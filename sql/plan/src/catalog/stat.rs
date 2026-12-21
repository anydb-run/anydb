//! Statistics catalog contract and its in-memory carrier.
//!
//! `ANALYZE` publishes one row per table and column into `SYS_STATS`. The
//! optimizer never reads the storage table directly; an engine adapter decodes
//! those rows into a [`StatsCatalog`] and hands it to the
//! [`crate::opt::OptimizerPipeline`] through [`StatsCatalogSpi`].

use anydb_base::{ColId, SqlType, TableId};
use anydb_catalog::{ColumnMeta, ConstraintKind, IndexKind, TableMeta};
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result,
  opt::{
    pipeline::{DEFAULT_POINT_SELECTIVITY, DEFAULT_ROW_CNT},
    stat::{ColumnStat, Histogram, TOP_N_K, TableStat, TopN},
  },
};

const SYS_STATS_MAGIC: [u8; 4] = *b"PST0";
const SYS_STATS_VERSION: u8 = 3;

/// Read-only statistics source used by the cost-based optimizer.
pub trait StatsCatalogSpi {
  /// Statistics of one table, or `None` when no `ANALYZE` row exists.
  fn table_stat(&self, table_id: TableId) -> Option<&TableStat>;

  /// Column statistics by catalog column identifier.
  ///
  /// Implementations without an explicit column-id map fall back to the
  /// 1-based catalog position.
  fn col_stat(&self, table_id: TableId, col_id: ColId) -> Option<&ColumnStat> {
    let idx = usize::try_from(col_id.get().checked_sub(1)?).ok()?;
    self.table_stat(table_id)?.column(idx)
  }

  /// Estimated row count of `table_id`, falling back to [`DEFAULT_ROW_CNT`].
  fn table_row_cnt(&self, table_id: TableId) -> f64 {
    self
      .table_stat(table_id)
      .map_or(DEFAULT_ROW_CNT, |stat| (stat.row_cnt as f64).max(1.0))
  }

  /// Primary-key and unique-index column sets of one table.
  ///
  /// Missing metadata yields an empty slice so callers fall back to
  /// single-column estimates.
  fn unique_key_li(&self, _table_id: TableId) -> &[Vec<ColId>] {
    &[]
  }

  /// Point equality selectivity of one column.
  ///
  /// A missing table or column keeps [`DEFAULT_POINT_SELECTIVITY`].
  fn point_selectivity(&self, table_id: TableId, col: usize, value: f64) -> f64 {
    self
      .table_stat(table_id)
      .and_then(|stat| stat.column(col))
      .map_or(DEFAULT_POINT_SELECTIVITY, |column| {
        column.selectivity_eq(value)
      })
  }

  /// Estimated rows after one point equality predicate.
  ///
  /// A table without an `ANALYZE` row keeps [`DEFAULT_ROW_CNT`].
  fn point_row_cnt(&self, table_id: TableId, col: usize, value: f64) -> f64 {
    self
      .table_stat(table_id)
      .map_or(DEFAULT_ROW_CNT, |stat| stat.row_cnt as f64)
      * self.point_selectivity(table_id, col, value)
  }
}

/// Empty statistics source for a catalog without `SYS_STATS` rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoStatsCatalog;

impl StatsCatalogSpi for NoStatsCatalog {
  #[inline]
  fn table_stat(&self, _table_id: TableId) -> Option<&TableStat> {
    None
  }
}

/// In-memory statistics catalog keyed by logical table id.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StatsCatalog {
  stat_li: HashMap<TableId, TableStat>,
  col_index_li: HashMap<TableId, HashMap<ColId, usize>>,
  unique_key_map: HashMap<TableId, Vec<Vec<ColId>>>,
}

impl StatsCatalog {
  /// Builds an empty catalog.
  pub fn new() -> Self {
    Self::default()
  }

  /// Stores the statistics of one table, returning the previous row.
  pub fn insert(&mut self, table_id: TableId, stat: TableStat) -> Option<TableStat> {
    self.col_index_li.remove(&table_id);
    self.unique_key_map.remove(&table_id);
    self.stat_li.insert(table_id, stat)
  }

  /// Stores table statistics along with an explicit `ColId` position map.
  pub fn insert_with_col_li(
    &mut self,
    table_id: TableId,
    col_id_li: &[ColId],
    stat: TableStat,
  ) -> Option<TableStat> {
    let mut index_map = HashMap::with_capacity(col_id_li.len());
    for (pos, &col_id) in col_id_li.iter().enumerate() {
      index_map.insert(col_id, pos);
    }
    self.col_index_li.insert(table_id, index_map);
    self.unique_key_map.remove(&table_id);
    self.stat_li.insert(table_id, stat)
  }

  /// Decodes one or more `SYS_STATS` payloads for `table_id` and stores the
  /// merged table and column statistics under the logical table id.
  ///
  /// Returns `Ok(false)` when `raw_li` is empty. Later payloads override or fill
  /// in columns missing from earlier payloads (for example when `ANALYZE t(c)`
  /// updated a subset of columns).
  pub fn decode_sys_stats(
    &mut self,
    table_id: TableId,
    meta: Option<&TableMeta>,
    raw_li: &[&[u8]],
  ) -> Result<bool> {
    if raw_li.is_empty() {
      return Ok(false);
    }
    let mut table_row_cnt: Option<u64> = None;
    let mut col_map: HashMap<u32, DecodedSysCol> = HashMap::new();
    let mut col_order_li: Vec<u32> = Vec::new();

    for raw in raw_li {
      let decoded = decode_sys_stats_payload(raw)?;
      if table_row_cnt.is_none() {
        table_row_cnt = Some(decoded.row_cnt);
      }
      for col in decoded.col_li {
        let Ok(raw_id) = u32::try_from(col.column_id) else {
          continue;
        };
        if !col_map.contains_key(&raw_id) {
          col_order_li.push(raw_id);
        }
        col_map.insert(raw_id, col);
      }
    }

    let Some(row_cnt) = table_row_cnt else {
      return Ok(false);
    };

    let lead_pk = meta
      .and_then(|m| m.pk_col_li().ok().flatten())
      .and_then(|pk| pk.first().copied());

    // Order columns according to catalog active columns when `meta` is known,
    // appending any extra analyzed column ids in decode order.
    let mut ordered_id_li: Vec<ColId> = Vec::with_capacity(col_map.len());
    let mut stat_col_li: Vec<ColumnStat> = Vec::with_capacity(col_map.len());
    if let Some(m) = meta {
      for col_meta in m.column_li.iter().filter(|c| !c.dropped) {
        if let Some(decoded_col) = col_map.remove(&col_meta.col_id.get()) {
          ordered_id_li.push(col_meta.col_id);
          stat_col_li.push(build_column_stat(
            decoded_col,
            row_cnt,
            Some(col_meta),
            lead_pk == Some(col_meta.col_id),
          ));
        }
      }
    }
    for raw_id in col_order_li {
      if let Some(decoded_col) = col_map.remove(&raw_id) {
        let col_id = ColId::new(raw_id);
        let col_meta = meta.and_then(|m| m.column(col_id));
        ordered_id_li.push(col_id);
        stat_col_li.push(build_column_stat(
          decoded_col,
          row_cnt,
          col_meta,
          lead_pk == Some(col_id),
        ));
      }
    }

    let table_stat = TableStat::new(row_cnt, stat_col_li);
    self.insert_with_col_li(table_id, &ordered_id_li, table_stat);
    if let Some(meta) = meta {
      let unique_key_li = unique_key_li_from_meta(meta);
      if !unique_key_li.is_empty() {
        self.unique_key_map.insert(table_id, unique_key_li);
      }
    }
    Ok(true)
  }

  /// Removes one table's statistics.
  pub fn remove(&mut self, table_id: TableId) -> Option<TableStat> {
    self.col_index_li.remove(&table_id);
    self.unique_key_map.remove(&table_id);
    self.stat_li.remove(&table_id)
  }

  /// Whether no table has statistics.
  pub fn is_empty(&self) -> bool {
    self.stat_li.is_empty()
  }

  /// Number of tables with statistics.
  pub fn len(&self) -> usize {
    self.stat_li.len()
  }
}

impl StatsCatalogSpi for StatsCatalog {
  #[inline]
  fn table_stat(&self, table_id: TableId) -> Option<&TableStat> {
    self.stat_li.get(&table_id)
  }

  #[inline]
  fn col_stat(&self, table_id: TableId, col_id: ColId) -> Option<&ColumnStat> {
    let idx = self
      .col_index_li
      .get(&table_id)
      .and_then(|map| map.get(&col_id).copied())
      .or_else(|| usize::try_from(col_id.get().checked_sub(1)?).ok())?;
    self.stat_li.get(&table_id)?.column(idx)
  }

  #[inline]
  fn unique_key_li(&self, table_id: TableId) -> &[Vec<ColId>] {
    self
      .unique_key_map
      .get(&table_id)
      .map_or(&[], Vec::as_slice)
  }
}

fn unique_key_li_from_meta(meta: &TableMeta) -> Vec<Vec<ColId>> {
  let is_active = |col_id: ColId| {
    meta
      .column(col_id)
      .is_some_and(|column| !column.dropped)
  };
  let mut out = Vec::new();
  let mut push = |key: &[ColId]| {
    if !key.is_empty() && key.iter().all(|&col_id| is_active(col_id)) {
      out.push(key.to_vec());
    }
  };
  for constraint in &meta.constraint_li {
    if matches!(
      constraint.kind,
      ConstraintKind::PrimaryKey | ConstraintKind::Unique
    ) {
      push(&constraint.col_li);
    }
  }
  for index in &meta.index_li {
    if index.unique
      && index.state.is_public()
      && matches!(index.kind, IndexKind::BTree)
      && index.expr_raw.is_none()
      && index.pred_raw.is_none()
    {
      push(&index.key_col_li);
    }
  }
  out
}

struct DecodedSysTable {
  row_cnt: u64,
  col_li: Vec<DecodedSysCol>,
}

struct DecodedSysCol {
  column_id: i64,
  row_cnt: u64,
  null_cnt: u64,
  ndv: u64,
  histogram: Option<Histogram>,
  mcv_li: Vec<(String, u64)>,
}

fn build_column_stat(
  col: DecodedSysCol,
  table_row_cnt: u64,
  col_meta: Option<&ColumnMeta>,
  is_lead_pk: bool,
) -> ColumnStat {
  let kind = col_meta.map_or(SqlType::Unknown, |meta| meta.pg_type);
  let (numeric_prec, numeric_scale) = if kind == SqlType::Numeric {
    col_meta
      .and_then(|meta| super::numeric_bounds(meta.typmod))
      .unzip()
  } else {
    (None, None)
  };
  let denom = col.row_cnt.max(table_row_cnt);
  let null_frac = if denom > 0 {
    (col.null_cnt as f64 / denom as f64).clamp(0.0, 1.0)
  } else {
    0.0
  };
  let top_n = if col.mcv_li.is_empty() {
    None
  } else {
    let pair_li: Vec<(Vec<u8>, u64)> = col
      .mcv_li
      .into_iter()
      .map(|(text, cnt)| (text.into_bytes(), cnt))
      .collect();
    Some(TopN::from_count_li(pair_li, TOP_N_K, denom))
  };
  ColumnStat {
    kind,
    numeric_prec,
    numeric_scale,
    ndv: col.ndv,
    null_frac,
    histogram: col.histogram,
    byte_histogram: None,
    top_n,
    correlation: if is_lead_pk { 1.0 } else { 0.0 },
    sketch: None,
  }
}

fn decode_sys_stats_payload(data: &[u8]) -> Result<DecodedSysTable> {
  let mut reader = PayloadReader { data, pos: 0 };
  if reader.take(4)? != SYS_STATS_MAGIC {
    return Err(Error::InvalidPlan("bad SYS_STATS magic"));
  }
  let version = reader.u8()?;
  if version != SYS_STATS_VERSION {
    return Err(Error::InvalidPlan("unsupported SYS_STATS version"));
  }
  let _table_id = reader.i64()?;
  let row_cnt = reader.u64()?;
  let col_cnt = reader.u32()? as usize;
  if col_cnt > reader.remaining() / 38 {
    return Err(Error::InvalidPlan("SYS_STATS column count exceeds payload"));
  }
  let mut col_li = Vec::with_capacity(col_cnt);
  for _ in 0..col_cnt {
    let column_id = reader.i64()?;
    let col_row_cnt = reader.u64()?;
    let null_cnt = reader.u64()?;
    let ndv = reader.u64()?;
    let histogram = if reader.u8()? == 1 {
      let total = reader.u64()?;
      let bound_cnt = reader.u32()? as usize;
      if bound_cnt > reader.remaining() / 16 {
        return Err(Error::InvalidPlan("SYS_STATS histogram exceeds payload"));
      }
      let mut bound_li = Vec::with_capacity(bound_cnt);
      let mut count_li = Vec::with_capacity(bound_cnt);
      for _ in 0..bound_cnt {
        bound_li.push(reader.f64()?);
        count_li.push(reader.u64()?);
      }
      Some(Histogram {
        bound_li,
        count_li,
        lower: None,
        total,
      })
    } else {
      None
    };
    if reader.u8()? == 1 {
      let _mask = reader.u64()?;
      let hash_cnt = reader.u32()? as usize;
      if hash_cnt > reader.remaining() / 8 {
        return Err(Error::InvalidPlan("SYS_STATS sketch exceeds payload"));
      }
      let _ = reader.take(hash_cnt * 8)?;
    }
    let mcv_cnt = reader.u32()? as usize;
    if mcv_cnt > reader.remaining() / 12 {
      return Err(Error::InvalidPlan("SYS_STATS MCV count exceeds payload"));
    }
    let mut mcv_li = Vec::with_capacity(mcv_cnt);
    for _ in 0..mcv_cnt {
      let len = reader.u32()? as usize;
      let raw = reader.take(len)?;
      let count = reader.u64()?;
      mcv_li.push((String::from_utf8_lossy(raw).into_owned(), count));
    }
    col_li.push(DecodedSysCol {
      column_id,
      row_cnt: col_row_cnt,
      null_cnt,
      ndv,
      histogram,
      mcv_li,
    });
  }
  Ok(DecodedSysTable { row_cnt, col_li })
}

struct PayloadReader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> PayloadReader<'a> {
  fn remaining(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::InvalidPlan("SYS_STATS length overflow"))?;
    let slice = self
      .data
      .get(self.pos..end)
      .ok_or(Error::InvalidPlan("truncated SYS_STATS payload"))?;
    self.pos = end;
    Ok(slice)
  }

  fn u8(&mut self) -> Result<u8> {
    Ok(self.take(1)?[0])
  }

  fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(u32::from_le_bytes(buf))
  }

  fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(u64::from_le_bytes(buf))
  }

  fn i64(&mut self) -> Result<i64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(i64::from_le_bytes(buf))
  }

  fn f64(&mut self) -> Result<f64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(f64::from_le_bytes(buf))
  }
}

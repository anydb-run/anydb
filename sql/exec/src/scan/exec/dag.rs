// TiKV coprocessor DAG scan.

use core::mem::replace;

use anydb_base::next_key;
use anydb_copr::{column_ref, int_literal};
use anydb_kv_proto::tipb::{Expr, ExprType, ScalarFuncSig};
use anydb_store::row_prefix;
use anydb_tuple::{decode_i64, encode_i64};
use prost::Message as _;

/// One half-open logical key range.
type KeyPair = (Vec<u8>, Vec<u8>);

/// SSI predicate epoch source of one DAG scan.
type EpochSource<B> = (Rc<Mutex<SqlTxn<B>>>, i64);

/// Wire comparison domain shared by probe-side runtime filters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeFilterFamily {
  /// Signed 8/16/32/64-bit integer.
  SignedInt,
  /// Unsigned 8/16/32/64-bit integer or `oid`.
  UnsignedInt,
  /// Calendar date encoded via `encode_date_wire`.
  Date,
  /// Microseconds since midnight.
  Time,
  /// Microseconds since Unix epoch.
  Timestamp,
}

/// Maps a SQL type onto its binary-order-preserving runtime filter domain.
pub(crate) const fn probe_filter_family(ty: SqlType) -> Option<ProbeFilterFamily> {
  match ty {
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => {
      Some(ProbeFilterFamily::SignedInt)
    }
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Oid => {
      Some(ProbeFilterFamily::UnsignedInt)
    }
    SqlType::Date => Some(ProbeFilterFamily::Date),
    SqlType::Time => Some(ProbeFilterFamily::Time),
    SqlType::Timestamp | SqlType::TimestampTz => Some(ProbeFilterFamily::Timestamp),
    _ => None,
  }
}

/// One typed constant encoded into a probe-side TiKV `Selection` predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProbeFilterValue {
  /// Signed 64-bit wire value (integers, `date`, `time`, `timestamp`).
  Int(i64),
  /// Unsigned 64-bit wire value (`uint*`, `oid`).
  Uint(u64),
}

/// One conjunctive runtime filter predicate pushed to a probe-side DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProbeFilterPred {
  /// Constant false (`0 = 1`) when the build side has zero non-null keys.
  AlwaysFalse,
  /// Single exact equality (`col = value`).
  Eq {
    probe_col: usize,
    sql_ty: SqlType,
    value: ProbeFilterValue,
  },
  /// Inclusive bounds (`col >= min AND col <= max`).
  Range {
    probe_col: usize,
    sql_ty: SqlType,
    min: ProbeFilterValue,
    max: ProbeFilterValue,
  },
  /// Small exact membership set (`col = v1 OR col = v2 OR ...`).
  InSet {
    probe_col: usize,
    sql_ty: SqlType,
    value_li: Vec<ProbeFilterValue>,
  },
}

/// Maximum total encoded bytes allowed for all pushed probe filter expressions.
pub(crate) const RUNTIME_FILTER_MAX_BYTE: usize = 16 * 1024;
/// Maximum fraction of a value domain a pushed range filter may cover.
const RANGE_COVERAGE_DENOMINATOR: u64 = 2;

/// Whether a range filter covers a small enough part of its SQL type domain.
///
/// The executor has no per-table histogram at this layer, so the declared
/// type width is a deterministic cardinality proxy: ranges spanning most of
/// their domain prune almost nothing and stay out of the DAG.
pub(crate) fn runtime_filter_range_admitted(sql_ty: SqlType, span: u64) -> bool {
  if sql_ty == SqlType::Date {
    return false;
  }
  let Some(domain_span) = runtime_filter_domain_span(sql_ty) else {
    return true;
  };
  span <= domain_span / RANGE_COVERAGE_DENOMINATOR
}

fn runtime_filter_domain_span(sql_ty: SqlType) -> Option<u64> {
  match sql_ty {
    SqlType::Int1 | SqlType::Uint1 => Some(u64::from(u8::MAX)),
    SqlType::Int2 | SqlType::Uint2 => Some(u64::from(u16::MAX)),
    SqlType::Int4 | SqlType::Uint4 | SqlType::Oid => Some(u64::from(u32::MAX)),
    SqlType::Int8 | SqlType::Uint8 | SqlType::Timestamp | SqlType::TimestampTz => Some(u64::MAX),
    SqlType::Time => Some(24 * 60 * 60 * 1_000_000),
    _ => None,
  }
}

/// TiKV coprocessor DAG pull.
///
/// One [`CoprStream::next_page`] call fetches at most one page, so the source
/// never materialises the whole table and a `LIMIT` above it stops pulling
/// early. Rows beyond [`DEFAULT_CHUNK_ROW_CNT`] are buffered and emitted batch
/// by batch; once a stream is exhausted the next configured range is opened.
pub struct TiKvDagExec<B: KvClient = TiKvClient> {
  client: Rc<CoprClient<B>>,
  read_mode: ReadMode,
  busy_threshold_ms: u32,
  plan: DagPlan,
  range_li: Vec<KeyPair>,
  range_index: usize,
  cursor: Vec<u8>,
  start_ts: u64,
  out_ty: Vec<SqlType>,
  field_li: Vec<FieldType>,
  /// Declared scale of each `numeric` output column.
  numeric_scale_li: Vec<Option<u16>>,
  epoch: Option<EpochSource<B>>,
  paging_size: u32,
  is_cop_cache: bool,
  active_batch: Option<CoprBatch>,
  batch_cursor: usize,
  stream: Option<CoprStream<B>>,
  /// Original DAG root saved before injecting a join runtime filter.
  rf_saved_root: Option<Box<ExecNode>>,
}

impl<B: KvClient> TiKvDagExec<B> {
  /// Creates a DAG executor over one keyspace range.
  pub fn new(
    backend: B,
    plan: DagPlan,
    begin: Vec<u8>,
    end: Vec<u8>,
    start_ts: u64,
    out_ty: Vec<SqlType>,
  ) -> Self {
    // TiKV only encodes the columns projected by the pushed DAG; trailing
    // implicit system columns in `out_ty` stay unread and are backfilled as
    // `NULL` by `copr_chunk_slice`.
    let wire_col_cnt = plan.out_col_cnt().min(out_ty.len());
    let field_li = out_ty[..wire_col_cnt]
      .iter()
      .map(|ty| storage_field_type(*ty))
      .collect();
    Self {
      client: Rc::new(CoprClient::new(backend)),
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      plan,
      range_li: vec![(begin.clone(), end)],
      range_index: 0,
      cursor: begin,
      start_ts,
      numeric_scale_li: vec![None; out_ty.len()],
      out_ty,
      field_li,
      epoch: None,
      paging_size: 0,
      is_cop_cache: false,
      active_batch: None,
      batch_cursor: 0,
      stream: None,
      rf_saved_root: None,
    }
  }

  /// Borrows the current DAG plan, including any injected runtime filter.
  #[inline]
  pub fn plan(&self) -> &DagPlan {
    &self.plan
  }

  /// Wire output field descriptors passed to the coprocessor chunk decoder.
  #[inline]
  pub fn out_field_li(&self) -> &[FieldType] {
    &self.field_li
  }

  /// Supplies the declared scale of every output column.
  pub fn with_numeric_scale_li(mut self, scale_li: Vec<Option<u16>>) -> Self {
    self.numeric_scale_li = scale_li;
    self
  }

  /// Shares a pre-built coprocessor client across queries on this core.
  pub fn with_client(mut self, client: Rc<CoprClient<B>>) -> Self {
    self.client = client;
    self
  }

  /// Sets the TiKV read routing mode forwarded in [`CoprOpt`].
  pub const fn with_read_mode(mut self, mode: ReadMode) -> Self {
    self.read_mode = mode;
    self
  }

  /// Sets the follower-read hedge busy threshold forwarded in [`CoprOpt`].
  pub const fn with_busy_threshold_ms(mut self, ms: u32) -> Self {
    self.busy_threshold_ms = ms;
    self
  }

  /// Sets the page size selected by the splitter; zero disables paging.
  pub const fn with_paging_size(mut self, paging_size: u32) -> Self {
    self.paging_size = paging_size;
    self
  }

  /// Enables the client-side coprocessor cache for this DAG scan.
  pub const fn with_cop_cache(mut self, enabled: bool) -> Self {
    self.is_cop_cache = enabled;
    self
  }

  /// Page size actually sent to TiKV.
  ///
  /// A `TopN`, a `Limit` or a partial aggregate must see the complete input
  /// stream before truncating, so the executor disables paging above them even
  /// when the splitter selected a page size.
  pub fn paging_size(&self) -> u32 {
    if self.plan.disables_paging() || self.plan.contains_partial_agg() {
      0
    } else {
      self.paging_size
    }
  }

  /// Streams several adjacent ranges in order.
  pub fn with_range_li(mut self, range_li: Vec<KeyPair>) -> Self {
    if !range_li.is_empty() {
      self.cursor = range_li
        .first()
        .map_or_else(Vec::new, |pair| pair.0.clone());
      self.range_li = range_li;
      self.range_index = 0;
    }
    self
  }

  /// Registers the SSI epoch source used to track each scanned range.
  pub fn with_epoch(mut self, txn: Rc<Mutex<SqlTxn<B>>>, phys_table_id: i64) -> Self {
    self.epoch = Some((txn, phys_table_id));
    self
  }

  fn range_start(&self) -> Vec<u8> {
    self
      .range_li
      .get(self.range_index)
      .map_or_else(Vec::new, |pair| pair.0.clone())
  }

  fn range_end(&self) -> Vec<u8> {
    self
      .range_li
      .get(self.range_index)
      .map_or_else(Vec::new, |pair| pair.1.clone())
  }

  fn advance_range(&mut self) {
    self.range_index = self.range_index.saturating_add(1);
    self.cursor = self.range_start();
  }

  async fn track_range<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    begin: &[u8],
    end: &[u8],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some((txn, phys_table_id)) = &self.epoch else {
      return Ok(());
    };
    let mut txn = ctx.race(txn.lock()).await?;
    ctx
      .race(txn.track_range_epoch(*phys_table_id, begin, end))
      .await?
      .map_err(Error::from)?;
    Ok(())
  }

  /// Restarts the DAG stream from the first range and drops any injected
  /// join runtime filter so a re-execution builds fresh predicates.
  pub fn reset(&mut self) {
    if let Some(saved) = self.rf_saved_root.take() {
      self.plan.root = *saved;
    }
    self.range_index = 0;
    self.cursor = self.range_start();
    self.active_batch = None;
    self.batch_cursor = 0;
    self.stream = None;
  }

  /// Injects bounded join runtime filter predicates into the probe DAG's
  /// `Selection` above its scan leaf.
  ///
  /// Returns `false` when the stream has already started or when the DAG shape
  /// contains a blocking operator (`TopN`, `Limit`) where a scan-level filter
  /// would alter query semantics. A root `Aggregation` is accepted when every
  /// pushed predicate maps to a direct `GROUP BY` input column, because
  /// removing complete non-matching groups preserves every retained group's
  /// aggregate inputs.
  pub(crate) fn inject_runtime_filter(&mut self, pred_li: &[ProbeFilterPred]) -> bool {
    if pred_li.is_empty()
      || self.stream.is_some()
      || self.active_batch.is_some()
      || self.range_index > 0
    {
      return false;
    }
    let Some(scan_col_cnt) = scan_col_cnt_of(&self.plan.root) else {
      return false;
    };
    let mut cond_li: Vec<Expr> = Vec::new();
    let mut used_byte = 0usize;
    let mut pk_bound: Option<(i64, i64, i64)> = None;
    for pred in pred_li {
      let Some(built_li) =
        build_probe_filter_expr_li(pred, &self.out_ty, &self.plan.root, scan_col_cnt)
      else {
        continue;
      };
      let pred_byte: usize = built_li
        .iter()
        .map(Expr::encoded_len)
        .fold(0usize, usize::saturating_add);
      if used_byte.saturating_add(pred_byte) > RUNTIME_FILTER_MAX_BYTE {
        // Degrade an oversized non-Date InSet to a bounded Range instead of
        // silently dropping the runtime filter.
        let Some(fallback) = inset_range_fallback(pred) else {
          continue;
        };
        let Some(fallback_li) =
          build_probe_filter_expr_li(&fallback, &self.out_ty, &self.plan.root, scan_col_cnt)
        else {
          continue;
        };
        let fallback_byte: usize = fallback_li
          .iter()
          .map(Expr::encoded_len)
          .fold(0usize, usize::saturating_add);
        if used_byte.saturating_add(fallback_byte) > RUNTIME_FILTER_MAX_BYTE {
          continue;
        }
        used_byte = used_byte.saturating_add(fallback_byte);
        if let Some((table_id, min, max)) =
          pk_range_for_pred(&self.plan.root, &fallback, &self.out_ty, scan_col_cnt)
        {
          accumulate_pk_bound(&mut pk_bound, table_id, min, max);
        }
        cond_li.extend(fallback_li);
        continue;
      }
      used_byte = used_byte.saturating_add(pred_byte);
      if let Some((table_id, min, max)) =
        pk_range_for_pred(&self.plan.root, pred, &self.out_ty, scan_col_cnt)
      {
        accumulate_pk_bound(&mut pk_bound, table_id, min, max);
      }
      cond_li.extend(built_li);
    }
    if cond_li.is_empty() {
      return false;
    }
    if self.rf_saved_root.is_none() {
      self.rf_saved_root = Some(Box::new(self.plan.root.clone()));
    }
    let dummy = ExecNode::TableScan {
      table_id: 0,
      column_li: Vec::new(),
      desc: false,
      primary_col_id_li: Vec::new(),
      range_li: Vec::new(),
    };
    let root = replace(&mut self.plan.root, dummy);
    self.plan.root = attach_selection_above_scan(root, cond_li);
    if let Some((table_id, min, max)) = pk_bound {
      self.narrow_primary_range(table_id, min, max);
    }
    true
  }

  /// Intersects the physical row spans with the primary-key bounds of a
  /// pushed runtime filter so unrelated Regions are never contacted.
  fn narrow_primary_range(&mut self, table_id: i64, min: i64, max: i64) {
    let prefix = row_prefix(table_id);
    if !self
      .range_li
      .iter()
      .any(|(start, end)| start.starts_with(&prefix) || end.starts_with(&prefix))
    {
      return;
    }
    if min > max {
      self.range_li.clear();
      self.range_index = 0;
      self.cursor.clear();
      return;
    }
    let mut low_key = prefix.clone();
    low_key.extend_from_slice(&encode_i64(min));
    let mut high_key = prefix;
    high_key.extend_from_slice(&encode_i64(max));
    let high_excl = next_key(&high_key);
    let mut narrowed = Vec::with_capacity(self.range_li.len());
    for (start, end) in &self.range_li {
      let new_start = if start.as_slice() < low_key.as_slice() {
        low_key.clone()
      } else {
        start.clone()
      };
      let new_end =
        if end.is_empty() || end.as_slice() > high_excl.as_slice() {
          high_excl.clone()
        } else {
          end.clone()
        };
      if new_start < new_end {
        narrowed.push((new_start, new_end));
      }
    }
    self.range_li = narrowed;
    self.range_index = 0;
    self.cursor = self.range_start();
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if let Some(batch) = self.active_batch.as_ref() {
        let total = batch.row_cnt();
        let remaining = total.saturating_sub(self.batch_cursor);
        let take = DEFAULT_CHUNK_ROW_CNT.min(remaining);
        let chunk = copr_chunk_slice(
          batch,
          self.batch_cursor,
          take,
          &self.out_ty,
          &[],
          &self.numeric_scale_li,
        )?;
        self.batch_cursor = self.batch_cursor.saturating_add(take);
        if self.batch_cursor >= total {
          self.active_batch = None;
          self.batch_cursor = 0;
        }
        return Ok(Some(chunk));
      }
      if self.range_index >= self.range_li.len() {
        return Ok(None);
      }
      ctx.checkpoint().await?;
      let budget: TimeoutBudget = ctx.budget;
      if self.stream.is_none() {
        let opt = CoprOpt {
          is_cache_enabled: self.is_cop_cache,
          cache_if_match_version: 0,
          paging_size: u64::from(self.paging_size()),
          read_mode: self.read_mode,
          busy_threshold_ms: self.busy_threshold_ms,
          ..CoprOpt::new().with_work_mem(ctx.work_mem)
        };
        let remaining_li = &self.range_li[self.range_index..];
        let use_multi = remaining_li.len() > 1 && is_sorted_disjoint(remaining_li);
        if use_multi {
          for (begin, end) in remaining_li {
            self.track_range(begin, end, ctx).await?;
          }
          let begin = remaining_li[0].0.clone();
          let end = remaining_li[remaining_li.len() - 1].1.clone();
          let run = CoprRun {
            plan: &self.plan,
            begin: &begin,
            end: &end,
            start_ts: self.start_ts,
            opt,
            out_field_li: self.field_li.clone(),
            budget,
            now: Instant::now(),
          };
          self.stream = Some(self.client.open_stream_ranges(run, remaining_li));
          self.range_index = self.range_li.len().saturating_sub(1);
        } else {
          let begin = self.cursor.clone();
          let end = self.range_end();
          self.track_range(&begin, &end, ctx).await?;
          let run = CoprRun {
            plan: &self.plan,
            begin: &begin,
            end: &end,
            start_ts: self.start_ts,
            opt,
            out_field_li: self.field_li.clone(),
            budget,
            now: Instant::now(),
          };
          self.stream = Some(self.client.open_stream(run));
        }
      }
      let Some(stream) = self.stream.as_mut() else {
        return Ok(None);
      };
      let page = ctx
        .race(stream.next_page(budget, Instant::now()))
        .await?
        .map_err(Error::from)?;
      let Some(batch) = page else {
        self.stream = None;
        self.advance_range();
        continue;
      };
      record_dag_stat(ctx, &batch, self.read_mode, self.paging_size() != 0);
      if batch.row_cnt() == 0 {
        continue;
      }
      self.active_batch = Some(batch);
      self.batch_cursor = 0;
      // A stream only advances its own cursor; do not advance the logical range
      // here or the remaining pages of this range would be skipped.
    }
  }
}

fn is_sorted_disjoint(range_li: &[KeyPair]) -> bool {
  range_li.windows(2).all(|pair| {
    let left_end = &pair[0].1;
    let right_start = &pair[1].0;
    !left_end.is_empty() && left_end.as_slice() <= right_start.as_slice()
  })
}

fn scan_col_cnt_of(root: &ExecNode) -> Option<usize> {
  match root {
    ExecNode::TableScan { column_li, .. } | ExecNode::IndexScan { column_li, .. } => {
      Some(column_li.len())
    }
    ExecNode::Selection { child, .. } => match child.as_ref() {
      ExecNode::TableScan { column_li, .. } | ExecNode::IndexScan { column_li, .. } => {
        Some(column_li.len())
      }
      _ => None,
    },
    ExecNode::Projection { child, .. } => match child.as_ref() {
      ExecNode::TableScan { column_li, .. } | ExecNode::IndexScan { column_li, .. } => {
        Some(column_li.len())
      }
      ExecNode::Selection { child, .. } => match child.as_ref() {
        ExecNode::TableScan { column_li, .. } | ExecNode::IndexScan { column_li, .. } => {
          Some(column_li.len())
        }
        _ => None,
      },
      _ => None,
    },
    ExecNode::Aggregation { child, .. } => scan_col_cnt_of(child),
    ExecNode::TopN { .. } | ExecNode::Limit { .. } => None,
  }
}

fn attach_selection_above_scan(node: ExecNode, cond_li: Vec<Expr>) -> ExecNode {
  match node {
    ExecNode::Selection {
      mut condition_li,
      child,
    } => {
      condition_li.extend(cond_li);
      ExecNode::Selection {
        condition_li,
        child,
      }
    }
    ExecNode::Projection { expr_li, child } => ExecNode::Projection {
      expr_li,
      child: Box::new(attach_selection_above_scan(*child, cond_li)),
    },
    ExecNode::Aggregation {
      group_by_li,
      agg_func_li,
      streamed,
      child,
    } => ExecNode::Aggregation {
      group_by_li,
      agg_func_li,
      streamed,
      child: Box::new(attach_selection_above_scan(*child, cond_li)),
    },
    scan => ExecNode::Selection {
      condition_li: cond_li,
      child: Box::new(scan),
    },
  }
}

fn resolve_scan_col(
  root: &ExecNode,
  probe_col: usize,
  sql_ty: SqlType,
  out_ty: &[SqlType],
  scan_col_cnt: usize,
) -> Option<(u32, SqlType)> {
  let target_ty = out_ty.get(probe_col).copied()?;
  if probe_filter_family(target_ty) != probe_filter_family(sql_ty)
    || probe_filter_family(target_ty).is_none()
  {
    return None;
  }
  let scan_col = resolve_dag_column(root, probe_col)?;
  if scan_col >= scan_col_cnt {
    return None;
  }
  let slot = u32::try_from(scan_col).ok()?;
  Some((slot, target_ty))
}

fn resolve_dag_column(node: &ExecNode, slot: usize) -> Option<usize> {
  match node {
    ExecNode::TableScan { column_li, .. } | ExecNode::IndexScan { column_li, .. } => {
      (slot < column_li.len()).then_some(slot)
    }
    ExecNode::Selection { child, .. } => resolve_dag_column(child, slot),
    ExecNode::Projection { expr_li, child } => {
      let expr = expr_li.get(slot)?;
      if expr.tp != ExprType::ColumnRef as i32 {
        return None;
      }
      let inner = usize::try_from(decode_i64(&expr.val).ok()?).ok()?;
      resolve_dag_column(child, inner)
    }
    ExecNode::Aggregation {
      group_by_li,
      agg_func_li,
      child,
      ..
    } => {
      let agg_cnt = aggregation_agg_out_cnt(agg_func_li);
      let group_idx = slot.checked_sub(agg_cnt)?;
      let expr = group_by_li.get(group_idx)?;
      if expr.tp != ExprType::ColumnRef as i32 {
        return None;
      }
      let inner = usize::try_from(decode_i64(&expr.val).ok()?).ok()?;
      resolve_dag_column(child, inner)
    }
    ExecNode::TopN { .. } | ExecNode::Limit { .. } => None,
  }
}

fn aggregation_agg_out_cnt(agg_func_li: &[Expr]) -> usize {
  agg_func_li
    .iter()
    .map(|expr| usize::from(expr.tp != ExprType::Avg as i32) + 1)
    .sum()
}

fn dag_table_scan(node: &ExecNode) -> Option<&ExecNode> {
  match node {
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => Some(node),
    ExecNode::Selection { child, .. }
    | ExecNode::Projection { child, .. }
    | ExecNode::Aggregation { child, .. } => dag_table_scan(child),
    ExecNode::TopN { .. } | ExecNode::Limit { .. } => None,
  }
}

fn primary_handle_table_id(root: &ExecNode, slot: u32) -> Option<i64> {
  let Some(ExecNode::TableScan {
    table_id,
    column_li,
    ..
  }) = dag_table_scan(root)
  else {
    return None;
  };
  let column = column_li.get(usize::try_from(slot).ok()?)?;
  column.pk_handle.then_some(*table_id)
}

fn signed_pred_bound(pred: &ProbeFilterPred) -> Option<(i64, i64)> {
  match pred {
    ProbeFilterPred::Eq {
      value: ProbeFilterValue::Int(value),
      ..
    } => Some((*value, *value)),
    ProbeFilterPred::Range {
      min: ProbeFilterValue::Int(min),
      max: ProbeFilterValue::Int(max),
      ..
    } => Some((*min, *max)),
    ProbeFilterPred::InSet { value_li, .. } => {
      let mut iter = value_li.iter();
      let ProbeFilterValue::Int(mut min) = *iter.next()? else {
        return None;
      };
      let mut max = min;
      for value in iter {
        let ProbeFilterValue::Int(v) = *value else {
          return None;
        };
        min = min.min(v);
        max = max.max(v);
      }
      Some((min, max))
    }
    ProbeFilterPred::AlwaysFalse
    | ProbeFilterPred::Eq {
      value: ProbeFilterValue::Uint(_),
      ..
    }
    | ProbeFilterPred::Range {
      min: ProbeFilterValue::Uint(_),
      ..
    }
    | ProbeFilterPred::Range {
      max: ProbeFilterValue::Uint(_),
      ..
    } => None,
  }
}

fn pk_range_for_pred(
  root: &ExecNode,
  pred: &ProbeFilterPred,
  out_ty: &[SqlType],
  scan_col_cnt: usize,
) -> Option<(i64, i64, i64)> {
  let (probe_col, sql_ty) = match pred {
    ProbeFilterPred::AlwaysFalse => return None,
    ProbeFilterPred::Eq {
      probe_col, sql_ty, ..
    }
    | ProbeFilterPred::Range {
      probe_col, sql_ty, ..
    }
    | ProbeFilterPred::InSet {
      probe_col, sql_ty, ..
    } => (*probe_col, *sql_ty),
  };
  let (slot, _) = resolve_scan_col(root, probe_col, sql_ty, out_ty, scan_col_cnt)?;
  let table_id = primary_handle_table_id(root, slot)?;
  let (min, max) = signed_pred_bound(pred)?;
  Some((table_id, min, max))
}

fn accumulate_pk_bound(
  bound: &mut Option<(i64, i64, i64)>,
  table_id: i64,
  min: i64,
  max: i64,
) {
  *bound = Some(match *bound {
    Some((cur_table, cur_min, cur_max)) => (cur_table, cur_min.max(min), cur_max.min(max)),
    None => (table_id, min, max),
  });
}

fn rf_literal_expr(value: ProbeFilterValue, sql_ty: SqlType) -> Expr {
  match value {
    ProbeFilterValue::Int(val) => Expr {
      tp: ExprType::Int64 as i32,
      val: encode_i64(val).to_vec(),
      child_li: Vec::new(),
      sig: 0,
      field_type: Some(rf_field_type(sql_ty)),
      rpn_arg_len: 0,
      has_distinct: false,
      order_by_li: Vec::new(),
      agg_func_mode: 0,
    },
    ProbeFilterValue::Uint(val) => Expr {
      tp: ExprType::Uint64 as i32,
      val: val.to_be_bytes().to_vec(),
      child_li: Vec::new(),
      sig: 0,
      field_type: Some(rf_field_type(SqlType::Uint8)),
      rpn_arg_len: 0,
      has_distinct: false,
      order_by_li: Vec::new(),
      agg_func_mode: 0,
    },
  }
}

/// Minimal wire `FieldType` for runtime-filter expressions.
///
/// Only the type code and unsigned flag affect integer comparisons; omitting
/// the unspecified length/scale and collation metadata keeps large membership
/// sets within [`RUNTIME_FILTER_MAX_BYTE`].
fn rf_field_type(sql_ty: SqlType) -> FieldType {
  let full = storage_field_type(sql_ty);
  FieldType {
    tp: full.tp,
    flag: full.flag,
    ..FieldType::default()
  }
}

/// Builds a compact runtime-filter column reference.
fn rf_column_ref(slot: u32, sql_ty: SqlType) -> Expr {
  let mut col = column_ref(slot, sql_ty);
  col.field_type = Some(rf_field_type(sql_ty));
  col
}

fn rf_scalar_expr(sig: ScalarFuncSig, child_li: Vec<Expr>) -> Expr {
  Expr {
    tp: ExprType::ScalarFunc as i32,
    val: Vec::new(),
    child_li,
    sig: sig as i32,
    field_type: Some(rf_field_type(SqlType::Bool)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

fn build_balanced_or(col: &Expr, sql_ty: SqlType, value_li: &[ProbeFilterValue]) -> Option<Expr> {
  match value_li {
    [] => None,
    [single] => Some(rf_scalar_expr(
      ScalarFuncSig::Eqint,
      vec![col.clone(), rf_literal_expr(*single, sql_ty)],
    )),
    slice => {
      let mid = slice.len() / 2;
      let left = build_balanced_or(col, sql_ty, &slice[..mid])?;
      let right = build_balanced_or(col, sql_ty, &slice[mid..])?;
      Some(rf_scalar_expr(ScalarFuncSig::LogicalOr, vec![left, right]))
    }
  }
}

fn inset_range_fallback(pred: &ProbeFilterPred) -> Option<ProbeFilterPred> {
  let ProbeFilterPred::InSet {
    probe_col,
    sql_ty,
    value_li,
  } = pred
  else {
    return None;
  };
  if *sql_ty == SqlType::Date {
    return None;
  }
  let first = value_li.first().copied()?;
  match first {
    ProbeFilterValue::Int(mut min) => {
      let mut max = min;
      for val in &value_li[1..] {
        let ProbeFilterValue::Int(v) = *val else {
          return None;
        };
        min = min.min(v);
        max = max.max(v);
      }
      if !runtime_filter_range_admitted(*sql_ty, max.abs_diff(min)) {
        return None;
      }
      Some(ProbeFilterPred::Range {
        probe_col: *probe_col,
        sql_ty: *sql_ty,
        min: ProbeFilterValue::Int(min),
        max: ProbeFilterValue::Int(max),
      })
    }
    ProbeFilterValue::Uint(mut min) => {
      let mut max = min;
      for val in &value_li[1..] {
        let ProbeFilterValue::Uint(v) = *val else {
          return None;
        };
        min = min.min(v);
        max = max.max(v);
      }
      if !runtime_filter_range_admitted(*sql_ty, max.abs_diff(min)) {
        return None;
      }
      Some(ProbeFilterPred::Range {
        probe_col: *probe_col,
        sql_ty: *sql_ty,
        min: ProbeFilterValue::Uint(min),
        max: ProbeFilterValue::Uint(max),
      })
    }
  }
}

fn build_probe_filter_expr_li(
  pred: &ProbeFilterPred,
  out_ty: &[SqlType],
  root: &ExecNode,
  scan_col_cnt: usize,
) -> Option<Vec<Expr>> {
  match pred {
    ProbeFilterPred::AlwaysFalse => Some(vec![rf_scalar_expr(
      ScalarFuncSig::Eqint,
      vec![int_literal(0), int_literal(1)],
    )]),
    ProbeFilterPred::Eq {
      probe_col,
      sql_ty,
      value,
    } => {
      let (slot, target_ty) =
        resolve_scan_col(root, *probe_col, *sql_ty, out_ty, scan_col_cnt)?;
      Some(vec![rf_scalar_expr(
        ScalarFuncSig::Eqint,
        vec![
          rf_column_ref(slot, target_ty),
          rf_literal_expr(*value, target_ty),
        ],
      )])
    }
    ProbeFilterPred::Range {
      probe_col,
      sql_ty,
      min,
      max,
    } => {
      let (slot, target_ty) =
        resolve_scan_col(root, *probe_col, *sql_ty, out_ty, scan_col_cnt)?;
      let col = rf_column_ref(slot, target_ty);
      Some(vec![
        rf_scalar_expr(
          ScalarFuncSig::Geint,
          vec![col.clone(), rf_literal_expr(*min, target_ty)],
        ),
        rf_scalar_expr(
          ScalarFuncSig::Leint,
          vec![col, rf_literal_expr(*max, target_ty)],
        ),
      ])
    }
    ProbeFilterPred::InSet {
      probe_col,
      sql_ty,
      value_li,
    } => {
      let (slot, target_ty) =
        resolve_scan_col(root, *probe_col, *sql_ty, out_ty, scan_col_cnt)?;
      let col = rf_column_ref(slot, target_ty);
      Some(vec![build_balanced_or(&col, target_ty, value_li)?])
    }
  }
}

/// Folds one coprocessor page into the shared DAG runtime counters.
fn record_dag_stat<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  ctx: &ExecContext<D, P, B>,
  batch: &CoprBatch,
  read_mode: ReadMode,
  paging_enabled: bool,
) {
  let Some(sink) = &ctx.dag_stat else {
    return;
  };
  let mut stat = sink.borrow_mut();
  stat.region_cnt = stat
    .region_cnt
    .saturating_add(u32::try_from(batch.region_cnt).unwrap_or(u32::MAX));
  stat.request_cnt = stat.request_cnt.saturating_add(1);
  stat.total_ms = stat.total_ms.saturating_add(batch.rtt_us / 1_000);
  if batch.cache_stat.is_zero() {
    // Backends without a client cache (for example the in-process mock) only
    // report the boolean hit flag, so keep the legacy accounting for them.
    if batch.is_cache_hit {
      stat.cache_hit = stat.cache_hit.saturating_add(1);
    } else {
      stat.cache_miss = stat.cache_miss.saturating_add(1);
    }
  } else {
    let cache = batch.cache_stat;
    stat.cache_hit = stat.cache_hit.saturating_add(cache.hit);
    stat.cache_miss = stat.cache_miss.saturating_add(cache.miss);
    stat.cache_evict = stat.cache_evict.saturating_add(cache.evict);
    stat.cache_read_byte = stat.cache_read_byte.saturating_add(cache.read_byte);
    stat.cache_write_byte = stat.cache_write_byte.saturating_add(cache.write_byte);
  }
  stat.processed_version_cnt = stat
    .processed_version_cnt
    .saturating_add(batch.usage.processed_key_cnt);
  stat.key_scanned = stat
    .key_scanned
    .saturating_add(batch.usage.processed_key_cnt);
  stat.byte_read = stat
    .byte_read
    .saturating_add(batch.usage.processed_byte_cnt);
  if read_mode.is_follower() {
    stat.follower_read = stat.follower_read.saturating_add(1);
  } else {
    stat.leader_read = stat.leader_read.saturating_add(1);
  }
  if paging_enabled && batch.paging_size > 0 {
    stat.paging_round = stat.paging_round.saturating_add(1);
    if stat.paging_first_batch_row == 0 {
      stat.paging_first_batch_row = batch.paging_size;
    }
    stat.paging_max_batch_row = stat.paging_max_batch_row.max(batch.paging_size);
  }
}

//! In-memory coprocessor plan execution.

use std::{cmp::Ordering, collections::BinaryHeap, hash::Hasher as _};

use anydb_base::SqlDecimal;
use anydb_kv::{
  CoprBatch, CoprReq, CoprValue, DagPlan, ExecNode, KvError, KvResult, REQ_TYPE_ANALYZE,
};
use anydb_kv_proto::tipb;
use anydb_tuple::{TABLE_PREFIX, decode_i64};
use ihash::{HashMap, HashMapExt, HashSet, IHasher};
use prost::Message;
use smallvec::SmallVec;

use super::{
  CoprRow, MockCluster,
  eval::{cmp_value, eval_expression},
};

/// Width of the TiKV API v2 keyspace prefix `[b'x', id[2], id[1], id[0]]`.
const KEYSPACE_PREFIX_LEN: usize = 4;
/// Separator of the composite key text of a multi-column index.
const INDEX_KEY_SEP: char = '\u{1f}';

/// A grouping or partition key with no per-value formatting allocation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum GroupAtom {
  /// SQL `NULL`.
  Null,
  /// Signed integer.
  Int(i64),
  /// Unsigned integer.
  Uint(u64),
  /// Raw `f64` bits; bit equality keeps the key hashable.
  Float(u64),
  /// UTF-8 text.
  Text(String),
  /// Binary bytes.
  Bytea(Vec<u8>),
  /// Raw `f32` bits of a vector.
  Vector(Vec<u32>),
  /// Canonical decimal text, folding equal scales.
  Decimal(String),
}

/// Canonical group key of one decimal, folding equal scales.
fn decimal_key(value: &SqlDecimal) -> String {
  value.to_big_decimal().map_or_else(
    || value.to_string(),
    |decimal| decimal.normalized().to_string(),
  )
}

impl GroupAtom {
  /// Projects one value onto its hashable key form.
  fn of(value: &CoprValue) -> Self {
    match value {
      CoprValue::Null => Self::Null,
      CoprValue::Int(value) => Self::Int(*value),
      CoprValue::Uint(value) => Self::Uint(*value),
      CoprValue::Float(value) => Self::Float(value.to_bits()),
      CoprValue::Text(value) => Self::Text(value.to_string()),
      CoprValue::Bytea(value) => Self::Bytea(value.to_vec()),
      CoprValue::Vector(value) => Self::Vector(value.iter().map(|elem| elem.to_bits()).collect()),
      CoprValue::Decimal(value) => Self::Decimal(decimal_key(value)),
    }
  }
}

/// Typed key of one group or partition.
type GroupKey = SmallVec<[GroupAtom; 4]>;

/// Group-by output values and streaming accumulators of one group.
type GroupState = (Vec<CoprValue>, Vec<AggSlot>);

/// One evaluated row set: a borrowed input slice or rows built by an executor.
enum RowView<'a> {
  /// Borrowed from the seeded table or a child result.
  Slice(&'a [CoprRow]),
  /// Materialized by a transforming executor.
  Owned(Vec<CoprRow>),
}

impl RowView<'_> {
  /// Borrowed rows of this view.
  #[inline]
  fn as_slice(&self) -> &[CoprRow] {
    match self {
      Self::Slice(slice) => slice,
      Self::Owned(vec) => vec,
    }
  }

  /// Materializes the view, cloning a borrowed slice only once.
  fn into_vec(self) -> Vec<CoprRow> {
    match self {
      Self::Slice(slice) => slice.to_vec(),
      Self::Owned(vec) => vec,
    }
  }
}

/// Evaluates one executor node over a borrowed or owned input.
fn eval_node<'a>(node: &ExecNode, input: RowView<'a>) -> RowView<'a> {
  match node {
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => input,
    ExecNode::Selection {
      condition_li,
      child,
    } => {
      let row_view = eval_node(child, input);
      let slice = row_view.as_slice();
      let mut keep_li = Vec::with_capacity(slice.len());
      for (index, row) in slice.iter().enumerate() {
        if condition_li
          .iter()
          .all(|expr| eval_expression(expr, row).is_true())
        {
          keep_li.push(index);
        }
      }
      if keep_li.len() == slice.len() {
        return row_view;
      }
      RowView::Owned(
        keep_li
          .into_iter()
          .map(|index| slice[index].clone())
          .collect(),
      )
    }
    ExecNode::Projection { expr_li, child } => {
      let row_view = eval_node(child, input);
      RowView::Owned(
        row_view
          .as_slice()
          .iter()
          .map(|row| CoprRow {
            handle: row.handle.clone(),
            col_li: expr_li
              .iter()
              .map(|expr| eval_expression(expr, row))
              .collect(),
          })
          .collect(),
      )
    }
    ExecNode::Aggregation {
      group_by_li,
      agg_func_li,
      child,
      ..
    } => RowView::Owned(aggregate(
      group_by_li,
      agg_func_li,
      eval_node(child, input).as_slice(),
    )),
    ExecNode::TopN {
      order_by_li,
      limit,
      partition_by_li,
      child,
    } => RowView::Owned(top_n(
      eval_node(child, input).as_slice(),
      order_by_li,
      *limit,
      partition_by_li,
    )),
    ExecNode::Limit {
      limit,
      partition_by_li,
      child,
    } => limit_row_li(eval_node(child, input), *limit, partition_by_li),
  }
}

/// One streaming aggregate accumulator.
enum AggSlot {
  /// Row count of `COUNT(*)`.
  Count(u64),
  /// Running sum and value count.
  Sum { sum: f64, cnt: u64 },
  /// Running sum, squared sum and value count.
  Variance { sum: f64, sum_sq: f64, cnt: u64 },
  /// Running minimum.
  Min(Option<f64>),
  /// Running maximum.
  Max(Option<f64>),
  /// Aggregate without a local implementation.
  Unsupported,
}

impl AggSlot {
  /// Builds the accumulator of one aggregate expression.
  fn of(expr: &tipb::Expr) -> Self {
    let tp = expr.tp;
    if tp == tipb::ExprType::Count as i32 {
      Self::Count(0)
    } else if tp == tipb::ExprType::Sum as i32 || tp == tipb::ExprType::Avg as i32 {
      Self::Sum { sum: 0.0, cnt: 0 }
    } else if tp == tipb::ExprType::Std as i32
      || tp == tipb::ExprType::Stddev as i32
      || tp == tipb::ExprType::Variance as i32
    {
      Self::Variance {
        sum: 0.0,
        sum_sq: 0.0,
        cnt: 0,
      }
    } else if tp == tipb::ExprType::Min as i32 {
      Self::Min(None)
    } else if tp == tipb::ExprType::Max as i32 {
      Self::Max(None)
    } else {
      Self::Unsupported
    }
  }

  /// Folds one input row into the accumulator.
  fn add(&mut self, expr: &tipb::Expr, row: &CoprRow) {
    if let Self::Count(cnt) = self {
      *cnt = cnt.saturating_add(1);
      return;
    }
    let Some(value) = expr
      .child_li
      .first()
      .and_then(|child| eval_expression(child, row).as_f64())
    else {
      return;
    };
    match self {
      Self::Sum { sum, cnt } => {
        *sum += value;
        *cnt = cnt.saturating_add(1);
      }
      Self::Variance { sum, sum_sq, cnt } => {
        *sum += value;
        *sum_sq += value * value;
        *cnt = cnt.saturating_add(1);
      }
      Self::Min(best) => {
        *best = Some(best.map_or(value, |best| best.min(value)));
      }
      Self::Max(best) => {
        *best = Some(best.map_or(value, |best| best.max(value)));
      }
      Self::Count(_) | Self::Unsupported => {}
    }
  }

  /// Produces the output columns of one aggregate expression.
  fn finish(&self, expr: &tipb::Expr) -> Vec<CoprValue> {
    let tp = expr.tp;
    match self {
      Self::Count(cnt) => vec![CoprValue::Int(i64::try_from(*cnt).unwrap_or(i64::MAX))],
      Self::Sum { sum, cnt } if tp == tipb::ExprType::Avg as i32 => {
        vec![
          CoprValue::Int(i64::try_from(*cnt).unwrap_or(i64::MAX)),
          CoprValue::Float(*sum),
        ]
      }
      Self::Sum { sum, .. } => vec![CoprValue::Float(*sum)],
      Self::Variance { sum, sum_sq, cnt } => {
        let var = if *cnt == 0 {
          0.0
        } else {
          let count = *cnt as f64;
          (sum_sq / count - (sum / count) * (sum / count)).max(0.0)
        };
        vec![
          CoprValue::Int(i64::try_from(*cnt).unwrap_or(i64::MAX)),
          CoprValue::Float(*sum),
          CoprValue::Float(var),
        ]
      }
      Self::Min(best) => vec![CoprValue::Float(best.unwrap_or(f64::INFINITY))],
      Self::Max(best) => vec![CoprValue::Float(best.unwrap_or(f64::NEG_INFINITY))],
      Self::Unsupported => vec![CoprValue::Null],
    }
  }
}

/// Builds one grouping key from the grouping expressions.
fn group_key(group_by_li: &[tipb::Expr], row: &CoprRow) -> GroupKey {
  group_by_li
    .iter()
    .map(|expr| GroupAtom::of(&eval_expression(expr, row)))
    .collect()
}

/// Builds one partition key from the partitioning items.
fn partition_key(partition_by_li: &[tipb::ByItem], row: &CoprRow) -> GroupKey {
  partition_by_li
    .iter()
    .filter_map(|item| item.expr.as_ref())
    .map(|expr| GroupAtom::of(&eval_expression(expr, row)))
    .collect()
}

/// Applies one aggregation with streaming accumulators.
fn aggregate(
  group_by_li: &[tipb::Expr],
  agg_func_li: &[tipb::Expr],
  input_li: &[CoprRow],
) -> Vec<CoprRow> {
  let mut group_map: HashMap<GroupKey, GroupState> = HashMap::new();
  let mut order: Vec<GroupKey> = Vec::new();
  for row in input_li {
    let key = group_key(group_by_li, row);
    if !group_map.contains_key(&key) {
      let value_li = group_by_li
        .iter()
        .map(|expr| eval_expression(expr, row))
        .collect();
      let slot_li = agg_func_li.iter().map(AggSlot::of).collect();
      order.push(key.clone());
      group_map.insert(key.clone(), (value_li, slot_li));
    }
    let Some((_, slot_li)) = group_map.get_mut(&key) else {
      continue;
    };
    for (slot, expr) in slot_li.iter_mut().zip(agg_func_li) {
      slot.add(expr, row);
    }
  }
  if group_map.is_empty() && group_by_li.is_empty() {
    let slot_li = agg_func_li.iter().map(AggSlot::of).collect();
    group_map.insert(SmallVec::new(), (Vec::new(), slot_li));
    order.push(SmallVec::new());
  }
  let mut out = Vec::with_capacity(order.len());
  for key in order {
    let Some((mut col_li, slot_li)) = group_map.remove(&key) else {
      continue;
    };
    for (slot, expr) in slot_li.iter().zip(agg_func_li) {
      col_li.extend(slot.finish(expr));
    }
    out.push(CoprRow::new(Vec::new(), col_li));
  }
  out
}

/// Evaluates every ordering key of one row exactly once.
fn order_key(order_by_li: &[tipb::ByItem], row: &CoprRow) -> Vec<CoprValue> {
  order_by_li
    .iter()
    .map(|item| {
      item
        .expr
        .as_ref()
        .map_or(CoprValue::Null, |expr| eval_expression(expr, row))
    })
    .collect()
}

/// Compares two pre-evaluated ordering keys.
fn cmp_key(order_by_li: &[tipb::ByItem], left: &[CoprValue], right: &[CoprValue]) -> Ordering {
  for (position, item) in order_by_li.iter().enumerate() {
    let ord = cmp_value(
      left.get(position).unwrap_or(&CoprValue::Null),
      right.get(position).unwrap_or(&CoprValue::Null),
    );
    if ord != Ordering::Equal {
      return if item.desc { ord.reverse() } else { ord };
    }
  }
  Ordering::Equal
}

/// One key reference inside a bounded top-k heap.
struct HeapRow<'a> {
  /// Pre-evaluated ordering key.
  key: &'a [CoprValue],
  /// Descending flag of every ordering item.
  desc_li: &'a [bool],
  /// Index into the input row slice.
  index: usize,
}

impl HeapRow<'_> {
  /// Compares two heap entries by their ordering keys, breaking ties by input index.
  fn cmp_entry(&self, other: &Self) -> Ordering {
    for (position, desc) in self.desc_li.iter().copied().enumerate() {
      let ord = cmp_value(
        self.key.get(position).unwrap_or(&CoprValue::Null),
        other.key.get(position).unwrap_or(&CoprValue::Null),
      );
      if ord != Ordering::Equal {
        return if desc { ord.reverse() } else { ord };
      }
    }
    self.index.cmp(&other.index)
  }
}

impl PartialEq for HeapRow<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.cmp_entry(other) == Ordering::Equal
  }
}

impl Eq for HeapRow<'_> {}

impl PartialOrd for HeapRow<'_> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for HeapRow<'_> {
  fn cmp(&self, other: &Self) -> Ordering {
    self.cmp_entry(other)
  }
}

/// Selects the smallest `limit` indices of one partition.
fn select_top(
  mut index_li: Vec<usize>,
  key_li: &[Vec<CoprValue>],
  order_by_li: &[tipb::ByItem],
  limit: usize,
) -> Vec<usize> {
  if index_li.len() > limit {
    let desc_li: Vec<bool> = order_by_li.iter().map(|item| item.desc).collect();
    let mut heap: BinaryHeap<HeapRow<'_>> = BinaryHeap::with_capacity(limit);
    for &index in &index_li {
      let entry = HeapRow {
        key: &key_li[index],
        desc_li: &desc_li,
        index,
      };
      if heap.len() < limit {
        heap.push(entry);
      } else if let Some(worst) = heap.peek()
        && entry.cmp_entry(worst) == Ordering::Less
      {
        heap.pop();
        heap.push(entry);
      }
    }
    index_li = heap.into_iter().map(|entry| entry.index).collect();
  }
  index_li.sort_by(|&left, &right| {
    cmp_key(order_by_li, &key_li[left], &key_li[right]).then_with(|| left.cmp(&right))
  });
  index_li
}

/// Applies a top-N with optional partitioning.
fn top_n(
  row_li: &[CoprRow],
  order_by_li: &[tipb::ByItem],
  limit: u64,
  partition_by_li: &[tipb::ByItem],
) -> Vec<CoprRow> {
  let limit = usize::try_from(limit).unwrap_or(usize::MAX);
  if limit == 0 || row_li.is_empty() {
    return Vec::new();
  }
  let key_li: Vec<Vec<CoprValue>> = row_li
    .iter()
    .map(|row| order_key(order_by_li, row))
    .collect();
  if partition_by_li.is_empty() {
    let index_li = select_top((0..row_li.len()).collect(), &key_li, order_by_li, limit);
    return index_li
      .into_iter()
      .map(|index| row_li[index].clone())
      .collect();
  }
  let (mut group_map, order) = partition_index_map(row_li, partition_by_li);
  let mut out = Vec::new();
  for key in order {
    let Some(index_li) = group_map.remove(&key) else {
      continue;
    };
    let selected = select_top(index_li, &key_li, order_by_li, limit);
    out.extend(selected.into_iter().map(|index| row_li[index].clone()));
  }
  out
}

/// Grouped input indices plus their first-seen partition key order.
type PartitionIndex = (HashMap<GroupKey, Vec<usize>>, Vec<GroupKey>);

/// Groups row indices by partition key while preserving first-seen partition order.
fn partition_index_map(row_li: &[CoprRow], partition_by_li: &[tipb::ByItem]) -> PartitionIndex {
  let mut group_map: HashMap<GroupKey, Vec<usize>> = HashMap::new();
  let mut order: Vec<GroupKey> = Vec::new();
  for (index, row) in row_li.iter().enumerate() {
    let key = partition_key(partition_by_li, row);
    match group_map.get_mut(&key) {
      Some(index_li) => index_li.push(index),
      None => {
        order.push(key.clone());
        group_map.insert(key, vec![index]);
      }
    }
  }
  (group_map, order)
}

/// Applies a limit with optional partitioning.
fn limit_row_li<'a>(
  input: RowView<'a>,
  limit: u64,
  partition_by_li: &[tipb::ByItem],
) -> RowView<'a> {
  let limit = usize::try_from(limit).unwrap_or(usize::MAX);
  if partition_by_li.is_empty() {
    let row_cnt = input.as_slice().len();
    if limit >= row_cnt {
      return input;
    }
    return RowView::Owned(input.as_slice().iter().take(limit).cloned().collect());
  }
  let slice = input.as_slice();
  let (mut group_map, order) = partition_index_map(slice, partition_by_li);
  let mut out = Vec::new();
  for key in order {
    let Some(index_li) = group_map.remove(&key) else {
      continue;
    };
    out.extend(
      index_li
        .into_iter()
        .take(limit)
        .map(|index| slice[index].clone()),
    );
  }
  RowView::Owned(out)
}

/// Extracts the scanned table identifier from a plan.
fn plan_table_id(plan: &DagPlan) -> Option<i64> {
  fn walk(node: &ExecNode) -> Option<i64> {
    match node {
      ExecNode::TableScan { table_id, .. } | ExecNode::IndexScan { table_id, .. } => {
        Some(*table_id)
      }
      ExecNode::Selection { child, .. }
      | ExecNode::Projection { child, .. }
      | ExecNode::Aggregation { child, .. }
      | ExecNode::TopN { child, .. }
      | ExecNode::Limit { child, .. } => walk(child),
    }
  }
  walk(&plan.root)
}

/// Encodes one protobuf `tipb.Datum` byte cell.
fn datum_bytes(value: &[u8]) -> Vec<u8> {
  let mut out = vec![(4 << 3) | 2];
  let mut len = value.len() as u64;
  loop {
    let byte = (len & 0x7f) as u8;
    len >>= 7;
    if len == 0 {
      out.push(byte);
      break;
    }
    out.push(byte | 0x80);
  }
  out.extend_from_slice(value);
  out
}

/// Textual form of one seeded value used by heavy hitters.
fn value_text(value: &CoprValue) -> String {
  match value {
    CoprValue::Null => String::new(),
    CoprValue::Int(value) => value.to_string(),
    CoprValue::Uint(value) => value.to_string(),
    CoprValue::Float(value) => value.to_string(),
    CoprValue::Bytea(value) => String::from_utf8_lossy(value).into_owned(),
    CoprValue::Text(value) => value.to_string(),
    CoprValue::Vector(_) | CoprValue::Decimal(_) => String::new(),
  }
}

/// Table identifier encoded at the start of the first analyze task.
///
/// Every task begins with the fixed four-byte API v2 keyspace prefix followed
/// by `b't' || encode_i64(table_id)`, so the identifier is decoded without
/// guessing a seeded table.
fn analyze_table_id(req: &CoprReq) -> Option<i64> {
  let start = req.task_li.first()?.range.start.as_slice();
  let logical = start.get(KEYSPACE_PREFIX_LEN..)?;
  decode_i64(logical.strip_prefix(&[TABLE_PREFIX])?).ok()
}

/// Textual form of the selected columns of one row.
fn row_text(row: &CoprRow, col_li: &[usize]) -> String {
  let mut out = String::new();
  for (position, &col) in col_li.iter().enumerate() {
    if position > 0 {
      out.push(INDEX_KEY_SEP);
    }
    if let Some(value) = row.col_li.get(col) {
      out.push_str(&value_text(value));
    }
  }
  out
}

/// Builds one native sample collector over `col_li` of the seeded rows.
fn analyze_collector(row_li: &[CoprRow], col_li: &[usize]) -> tipb::SampleCollector {
  let mut freq: HashMap<String, u64> = HashMap::new();
  let mut null_count = 0_i64;
  for row in row_li {
    let null = col_li
      .iter()
      .any(|&col| matches!(row.col_li.get(col), Some(CoprValue::Null) | None));
    if null {
      null_count = null_count.saturating_add(1);
      continue;
    }
    *freq.entry(row_text(row, col_li)).or_default() += 1;
  }
  const MOCK_FM_MAX_SIZE: usize = 1_000;
  let mut mask = 0_u64;
  let mut hash_set: HashSet<u64> = HashSet::default();
  for key in freq.keys() {
    let mut hasher = IHasher::new();
    hasher.write(key.as_bytes());
    let hash = hasher.finish();
    if (hash & mask) == 0 && hash_set.insert(hash) && hash_set.len() > MOCK_FM_MAX_SIZE {
      mask = mask.saturating_mul(2).saturating_add(1);
      hash_set.retain(|&v| (v & mask) == 0);
    }
  }
  let hashset_li: Vec<u64> = hash_set.into_iter().collect();
  let mut mcv_li: Vec<(String, u64)> = freq.into_iter().collect();
  mcv_li.sort_unstable_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
  mcv_li.truncate(8);
  let top_n_li = mcv_li
    .into_iter()
    .map(|(text, count)| tipb::CmSketchTopN {
      data: datum_bytes(text.as_bytes()),
      count,
    })
    .collect();
  tipb::SampleCollector {
    sample_li: Vec::new(),
    null_count,
    count: i64::try_from(row_li.len()).unwrap_or(i64::MAX),
    fm_sketch: Some(Box::new(tipb::FmSketch { mask, hashset_li })),
    cm_sketch: Some(Box::new(tipb::CmSketch {
      row_li: Vec::new(),
      top_n_li,
      default_value: 0,
    })),
    total_size: None,
  }
}

/// Builds the native response payload for one analyze request.
fn analyze_response(req: &tipb::AnalyzeReq, row_li: &[CoprRow]) -> KvResult<Vec<u8>> {
  if let Some(col_req) = &req.col_req {
    let mut collector_li = Vec::with_capacity(col_req.column_info_li.len());
    for column in &col_req.column_info_li {
      let col_idx = usize::try_from(column.column_id.saturating_sub(1)).unwrap_or(usize::MAX);
      collector_li.push(analyze_collector(row_li, &[col_idx]));
    }
    Ok(
      tipb::AnalyzeColumnsResp {
        collector_li,
        pk_hist: None,
        row_collector: None,
      }
      .encode_to_vec(),
    )
  } else {
    let col_cnt = req
      .idx_req
      .as_deref()
      .and_then(|idx_req| usize::try_from(idx_req.num_column).ok())
      .filter(|col_cnt| *col_cnt > 0)
      .ok_or(KvError::Coprocessor("analyze request has no index columns"))?;
    // Seeded index rows carry the index columns first and the handle last,
    // matching the row layout an `IndexScan` emits, so the index payload's
    // column count selects exactly the analyzed index columns.
    let col_li: Vec<usize> = (0..col_cnt).collect();
    Ok(
      tipb::AnalyzeIndexResp {
        hist: None,
        cms: None,
        collector: Some(Box::new(analyze_collector(row_li, &col_li))),
      }
      .encode_to_vec(),
    )
  }
}

impl MockCluster {
  /// Runs one coprocessor request against the seeded tables.
  ///
  /// DAG wire bytes are decoded back into a plan so the simulator executes the
  /// exact structure a real TiKV would receive; it never relies on a parallel
  /// Rust-level copy carried beside the request. Analyze requests carry a
  /// different payload and are answered with the native statistics of the
  /// table their first task addresses.
  pub(super) fn run_plan(&self, req: &CoprReq) -> KvResult<CoprBatch> {
    let state = self.state.borrow();
    // An analyze request carries an `AnalyzeReq` payload, not a DAG. The
    // simulator answers it with a native statistics payload of the addressed
    // table, matching the encoding TiKV returns.
    if req.req_type == REQ_TYPE_ANALYZE {
      let analyze = tipb::AnalyzeReq::decode(req.dag_body())
        .map_err(|_| KvError::Coprocessor("malformed analyze request"))?;
      let empty: &[CoprRow] = &[];
      let row_li = analyze_table_id(req)
        .and_then(|table_id| state.table_li.get(&table_id))
        .map_or(empty, Vec::as_slice);
      let mut batch = CoprBatch {
        region_cnt: req.task_li.len(),
        is_cache_hit: false,
        cache_last_version: 0,
        paging_size: req.paging_size,
        slow_score: state.slow_score.max(1),
        ..CoprBatch::default()
      };
      batch.raw_li.push(analyze_response(&analyze, row_li)?);
      return Ok(batch);
    }
    let plan = DagPlan::from_dag_bytes(req.dag_body())?;
    let table_id = plan_table_id(&plan);
    let empty: &[CoprRow] = &[];
    let input_li = table_id
      .and_then(|id| state.table_li.get(&id))
      .map_or(empty, Vec::as_slice);
    let row_li = eval_node(&plan.root, RowView::Slice(input_li)).into_vec();
    // A table or index scan yields the whole seeded row, which can be wider
    // than a pruned `column_li`. The flat batch must describe the width it
    // actually stores, so a scan-only plan follows the evaluated row width and
    // every transforming executor already produces exactly `out_col_cnt` values.
    let col_cnt = row_li
      .first()
      .map_or_else(|| plan.out_col_cnt(), |row| row.col_li.len());
    let mut batch = CoprBatch::with_col_cnt(col_cnt);
    batch.reserve_row_li(row_li.len(), row_li.len().saturating_mul(8));
    for row in row_li {
      batch.push_row_owned(row.handle, row.col_li)?;
    }
    batch.region_cnt = req.task_li.len();
    batch.is_cache_hit = req.is_cache_enabled;
    batch.cache_last_version = if req.is_cache_enabled { 1 } else { 0 };
    batch.paging_size = req.paging_size;
    batch.slow_score = state.slow_score.max(1);
    Ok(batch)
  }
}

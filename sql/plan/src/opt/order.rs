//! Scan output-ordering contract, physical property propagation, and redundant
//! `Sort` elimination.

use anydb_base::{ColId, SqlType};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_index::index_key_order_preserving;
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};

use crate::{
  ir::{PlanId, PlanIr, PlanNode, PlanRef, ScanOrder, ScanOrderKey, Slot, SortKey},
  opt::{
    index::primary_key_col_li, join::JoinKindPlan, keyrange::strip_lossless_cast,
    reorder::ReorderReport,
  },
};

/// Available physical orderings of one base-table scan.
pub fn table_order_li(meta: &TableMeta) -> Vec<ScanOrder> {
  let Some(forward) = pk_scan_order(meta, false) else {
    return Vec::new();
  };
  let reverse = reverse_order(&forward);
  vec![forward, reverse]
}

/// Physical order of a base-table scan in the requested direction.
pub fn pk_scan_order(meta: &TableMeta, reverse: bool) -> Option<ScanOrder> {
  build_order(meta, primary_key_col_li(meta)?).map(|order| orient_order(order, reverse))
}

/// Physical order of one secondary index path in the requested direction.
pub fn index_scan_order(meta: &TableMeta, index: &IndexMeta, reverse: bool) -> Option<ScanOrder> {
  let col_li = index_order_col_li(meta, index)?;
  build_order(meta, &col_li).map(|order| orient_order(order, reverse))
}

/// Key columns that define the physical order of one secondary index scan.
pub fn index_order_col_li(meta: &TableMeta, index: &IndexMeta) -> Option<Vec<ColId>> {
  if index.expr_raw.is_some() || index.key_col_li.is_empty() {
    return None;
  }
  let ok = |li: &[ColId]| {
    li.iter().all(|id| {
      meta
        .column(*id)
        .is_some_and(|c| index_key_order_preserving(c.pg_type))
    })
  };
  if !ok(&index.key_col_li) {
    return None;
  }
  let mut col_li = index.key_col_li.clone();
  if let Some(pk_li) = primary_key_col_li(meta)
    && ok(pk_li)
  {
    col_li.extend_from_slice(pk_li);
  }
  Some(col_li)
}

/// Available physical orderings of one secondary index scan.
pub fn index_order_li(meta: &TableMeta, index: &IndexMeta) -> Vec<ScanOrder> {
  let Some(forward) = index_scan_order(meta, index, false) else {
    return Vec::new();
  };
  let reverse = reverse_order(&forward);
  vec![forward, reverse]
}

fn build_order(meta: &TableMeta, key_col_li: &[ColId]) -> Option<ScanOrder> {
  let mut key_li = Vec::with_capacity(key_col_li.len());
  for &col_id in key_col_li {
    let col = meta.column(col_id)?;
    if !index_key_order_preserving(col.pg_type) {
      return None;
    }
    key_li.push(ScanOrderKey {
      col_id,
      dir: SortDir::Asc,
      null_order: NullOrder::First,
      nullable: !col.not_null,
    });
  }
  Some(ScanOrder { key_li })
}

fn reverse_order(forward: &ScanOrder) -> ScanOrder {
  let key_li = forward
    .key_li
    .iter()
    .map(|k| ScanOrderKey {
      dir: SortDir::Desc,
      null_order: NullOrder::Last,
      ..*k
    })
    .collect();
  ScanOrder { key_li }
}

fn orient_order(forward: ScanOrder, reverse: bool) -> ScanOrder {
  if reverse {
    reverse_order(&forward)
  } else {
    forward
  }
}

/// One resolved sort key after default null placement is applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKeyQuery {
  /// Base-table column sorted by this key.
  pub col_id: ColId,
  /// Requested sort direction.
  pub dir: SortDir,
  /// Requested null placement.
  pub null_order: NullOrder,
  /// Whether the column may contain `NULL`.
  pub nullable: bool,
}

/// Alias for one ordered key item in a [`PhysicalProperty`].
pub type SortItem = SortKeyQuery;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyId {
  Col(ColId),
  Slot(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KeyItem {
  id: KeyId,
  dir: SortDir,
  null_order: NullOrder,
  nullable: bool,
}

fn keys_satisfy_sort(provided: &[KeyItem], required: &[KeyItem], fixed_li: &[KeyId]) -> bool {
  let mut pos = 0usize;
  for query in required {
    if fixed_li.contains(&query.id) {
      continue;
    }
    while pos < provided.len() && fixed_li.contains(&provided[pos].id) {
      pos += 1;
    }
    let Some(key) = provided.get(pos) else {
      return false;
    };
    if key.id != query.id || key.dir != query.dir {
      return false;
    }
    if (query.nullable || key.nullable) && key.null_order != query.null_order {
      return false;
    }
    pos += 1;
  }
  true
}

/// Checks whether a prefix of `provided` covers all non-fixed entries of
/// `required`, regardless of per-column sort directions or permutations.
fn prefix_covers_group<K: PartialEq>(provided: &[K], required: &[K], fixed_li: &[K]) -> bool {
  if required.is_empty() {
    return true;
  }
  if provided.is_empty() {
    return false;
  }
  let mut matched: Vec<bool> = required.iter().map(|id| fixed_li.contains(id)).collect();
  for id in provided {
    if fixed_li.contains(id) {
      continue;
    }
    let mut hit = false;
    for (idx, target) in required.iter().enumerate() {
      if target == id {
        matched[idx] = true;
        hit = true;
      }
    }
    if !hit {
      break;
    }
  }
  matched.iter().all(|&done| done)
}

/// Explicit physical ordering property propagating across plan nodes.
///
/// Carries ordered `sort_item_li` (exact direction and null placement), a
/// direction-agnostic `group_prefix_li` requirement for streaming aggregation,
/// and equality-fixed columns.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PhysicalProperty {
  /// Ordered sort items provided or required.
  pub sort_item_li: Vec<SortItem>,
  /// Direction-agnostic grouping prefix columns that must arrive contiguously.
  pub group_prefix_li: Vec<ColId>,
  /// Columns constrained to a constant by equality predicates.
  pub fixed_li: Vec<ColId>,
}

impl PhysicalProperty {
  /// Builds an unconstrained physical property.
  pub const fn empty() -> Self {
    Self {
      sort_item_li: Vec::new(),
      group_prefix_li: Vec::new(),
      fixed_li: Vec::new(),
    }
  }
  /// Builds a physical property from a scan's declared ordering.
  pub fn from_scan_order(order: &ScanOrder) -> Self {
    let sort_item_li = order
      .key_li
      .iter()
      .map(|k| SortItem {
        col_id: k.col_id,
        dir: k.dir,
        null_order: k.null_order,
        nullable: k.nullable,
      })
      .collect();
    Self {
      sort_item_li,
      group_prefix_li: Vec::new(),
      fixed_li: Vec::new(),
    }
  }
  /// Builds a direction-agnostic group prefix requirement.
  pub const fn with_group_prefix(group_prefix_li: Vec<ColId>, fixed_li: Vec<ColId>) -> Self {
    Self {
      sort_item_li: Vec::new(),
      group_prefix_li,
      fixed_li,
    }
  }
  /// Whether this property has no ordering or grouping requirement.
  pub const fn is_empty(&self) -> bool {
    self.sort_item_li.is_empty() && self.group_prefix_li.is_empty()
  }
  /// Whether `self` satisfies every ordering and grouping requirement of `req`.
  pub fn satisfies(&self, req: &Self) -> bool {
    let mut fixed = self.fixed_li.clone();
    for &col in &req.fixed_li {
      if !fixed.contains(&col) {
        fixed.push(col);
      }
    }
    if !req.sort_item_li.is_empty() {
      let fixed_k: Vec<KeyId> = fixed.iter().copied().map(KeyId::Col).collect();
      let to_item = |s: &SortItem| KeyItem {
        id: KeyId::Col(s.col_id),
        dir: s.dir,
        null_order: s.null_order,
        nullable: s.nullable,
      };
      let prov: Vec<KeyItem> = self.sort_item_li.iter().map(to_item).collect();
      let need: Vec<KeyItem> = req.sort_item_li.iter().map(to_item).collect();
      if !keys_satisfy_sort(&prov, &need, &fixed_k) {
        return false;
      }
    }
    if req.group_prefix_li.is_empty() {
      return true;
    }
    let prov_cols: Vec<ColId> = if !self.sort_item_li.is_empty() {
      self.sort_item_li.iter().map(|s| s.col_id).collect()
    } else {
      self.group_prefix_li.clone()
    };
    prefix_covers_group(&prov_cols, &req.group_prefix_li, &fixed)
  }
}

/// Resolved sort requirement over one physical scan leaf or guaranteed `Sort`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortContract {
  leaf: Option<PlanId>,
  fixed_li: Vec<ColId>,
  query_li: Vec<SortKeyQuery>,
  required_group_li: Vec<Vec<ColId>>,
  guaranteed: bool,
}

impl SortContract {
  /// Plan leaf that must produce the ordered rows.
  pub const fn leaf(&self) -> PlanId {
    match self.leaf {
      Some(id) => id,
      None => PlanId(u32::MAX),
    }
  }
  /// Optional scan leaf that must produce the ordered rows.
  pub const fn leaf_opt(&self) -> Option<PlanId> {
    self.leaf
  }
  /// Whether an intermediate node (such as a `Sort`) already guarantees the order.
  pub const fn is_guaranteed(&self) -> bool {
    self.guaranteed
  }
  /// Whether `order` implies every sort key and crossed stream-agg group.
  pub fn accepts(&self, order: &ScanOrder) -> bool {
    self.guaranteed
      || (order_satisfies(order, &self.query_li, &self.fixed_li)
        && self
          .required_group_li
          .iter()
          .all(|g| order_satisfies_group(order, g, &self.fixed_li)))
  }
  /// Whether any physical order in `orders` implies this contract.
  pub fn accepts_any(&self, orders: &[ScanOrder]) -> bool {
    self.guaranteed || orders.iter().any(|order| self.accepts(order))
  }
}

/// Resolved grouping requirement over one scan leaf or guaranteed `Sort`.
///
/// Any combination of ascending/descending directions and any permutation of
/// the covered key prefix satisfies this contract once equality-fixed columns
/// are skipped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupOrderContract {
  leaf: Option<PlanId>,
  fixed_li: Vec<ColId>,
  group_col_li: Vec<ColId>,
  required_group_li: Vec<Vec<ColId>>,
  guaranteed: bool,
}

impl GroupOrderContract {
  /// Plan leaf that must emit grouped rows contiguously.
  pub const fn leaf(&self) -> PlanId {
    match self.leaf {
      Some(id) => id,
      None => PlanId(u32::MAX),
    }
  }
  /// Optional scan leaf that must emit grouped rows contiguously.
  pub const fn leaf_opt(&self) -> Option<PlanId> {
    self.leaf
  }
  /// Whether an intermediate node (such as a `Sort`) already guarantees contiguity.
  pub const fn is_guaranteed(&self) -> bool {
    self.guaranteed
  }
  /// Whether `order` guarantees every identical group arrives contiguously.
  pub fn accepts(&self, order: &ScanOrder) -> bool {
    self.guaranteed
      || (order_satisfies_group(order, &self.group_col_li, &self.fixed_li)
        && self
          .required_group_li
          .iter()
          .all(|g| order_satisfies_group(order, g, &self.fixed_li)))
  }
}

/// Whether `order` places every row with equal `group_col_li` values adjacent
/// once `fixed_li` equality-constrained columns are skipped.
///
/// Mixed per-column directions (for example `(a ASC, b DESC)`) still group
/// every prefix contiguously.
pub fn order_satisfies_group(
  order: &ScanOrder,
  group_col_li: &[ColId],
  fixed_li: &[ColId],
) -> bool {
  let provided: Vec<ColId> = order.key_li.iter().map(|k| k.col_id).collect();
  prefix_covers_group(&provided, group_col_li, fixed_li)
}

/// Matches a physical `ScanOrder` against resolved sort keys and equality-fixed columns.
pub(crate) fn order_satisfies(
  order: &ScanOrder,
  query_li: &[SortKeyQuery],
  fixed_li: &[ColId],
) -> bool {
  let provided: Vec<KeyItem> = order
    .key_li
    .iter()
    .map(|k| KeyItem {
      id: KeyId::Col(k.col_id),
      dir: k.dir,
      null_order: k.null_order,
      nullable: k.nullable,
    })
    .collect();
  let required: Vec<KeyItem> = query_li
    .iter()
    .map(|q| KeyItem {
      id: KeyId::Col(q.col_id),
      dir: q.dir,
      null_order: q.null_order,
      nullable: q.nullable,
    })
    .collect();
  let fixed_k: Vec<KeyId> = fixed_li.iter().copied().map(KeyId::Col).collect();
  keys_satisfy_sort(&provided, &required, &fixed_k)
}

const fn norm_dir(dir: SortDir) -> SortDir {
  if matches!(dir, SortDir::Desc) {
    SortDir::Desc
  } else {
    SortDir::Asc
  }
}

const fn default_scan_null(dir: SortDir) -> NullOrder {
  if matches!(dir, SortDir::Desc) {
    NullOrder::Last
  } else {
    NullOrder::First
  }
}

const fn stream_agg_col_ty_safe(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::Oid
      | SqlType::Uuid
      | SqlType::Bytea
      | SqlType::Numeric
  )
}

fn join_order_preserving(report: Option<&ReorderReport>, join_id: PlanId, kind: JoinKind) -> bool {
  !matches!(kind, JoinKind::Right | JoinKind::Full)
    && report.is_some_and(|r| {
      r.index_join_li.contains(&join_id)
        || matches!(r.join_kind_li.get(&join_id), Some(JoinKindPlan::MergeJoin))
    })
}

fn node_output_width(plan: &PlanRef<'_>, id: PlanId) -> Option<usize> {
  match plan.node(id)? {
    PlanNode::Scan(s) => Some(s.col_li.end.saturating_sub(s.col_li.start) as usize),
    PlanNode::IndexScan(s) => Some(s.col_li.end.saturating_sub(s.col_li.start) as usize),
    PlanNode::Project { item_li, .. } => Some(item_li.end.saturating_sub(item_li.start) as usize),
    PlanNode::Aggregate(a) => Some(
      a.group_li.end.saturating_sub(a.group_li.start) as usize
        + a.agg_li.end.saturating_sub(a.agg_li.start) as usize,
    ),
    PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => node_output_width(plan, *input),
    PlanNode::Join(j) => {
      let left = node_output_width(plan, j.left)?;
      if j.kind.emits_left_only() {
        Some(left)
      } else if j.kind.is_outer_semi() {
        Some(left.saturating_add(1))
      } else {
        Some(left.saturating_add(node_output_width(plan, j.right)?))
      }
    }
    PlanNode::Values(v) => Some(v.col_len as usize),
    PlanNode::ViewScan(v) => Some(v.col_len as usize),
    PlanNode::SysViewScan(v) => Some(v.col_len as usize),
    PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
    PlanNode::SingleRow => Some(0),
    PlanNode::Window(w) => {
      Some((w.input_col_len as usize) + w.window_li.end.saturating_sub(w.window_li.start) as usize)
    }
    _ => None,
  }
}

struct OrderChain {
  leaf: PlanId,
  /// `None` at the bottom means identity slot map (`KeyId::Slot(s)`).
  map: Option<Vec<Option<KeyId>>>,
  fixed_li: Vec<KeyId>,
  /// Guaranteed items when the chain ends at `PlanNode::Sort`.
  sorted_li: Option<Vec<KeyItem>>,
  required_group_li: Vec<Vec<ColId>>,
}

impl OrderChain {
  fn lookup(&self, slot: usize) -> Option<KeyId> {
    match &self.map {
      None => Some(KeyId::Slot(slot)),
      Some(li) => li.get(slot).copied().flatten(),
    }
  }
  fn fixed_cols(&self) -> Vec<ColId> {
    self
      .fixed_li
      .iter()
      .filter_map(|k| match k {
        KeyId::Col(c) => Some(*c),
        KeyId::Slot(_) => None,
      })
      .collect()
  }
}

fn lookup_map(map: &Option<Vec<Option<KeyId>>>, slot: usize) -> Option<KeyId> {
  match map {
    None => Some(KeyId::Slot(slot)),
    Some(li) => li.get(slot).copied().flatten(),
  }
}

fn resolve_order_chain(
  plan: &PlanRef<'_>,
  input: PlanId,
  report: Option<&ReorderReport>,
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> Option<OrderChain> {
  let mut chain = Vec::new();
  let mut cur = input;
  loop {
    chain.push(cur);
    match plan.node(cur)? {
      PlanNode::Project { input, .. }
      | PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. } => cur = *input,
      PlanNode::Aggregate(agg) if agg.grouping_set_li.is_empty() => cur = agg.input,
      PlanNode::Join(join) if join_order_preserving(report, cur, join.kind) => cur = join.left,
      PlanNode::Sort { .. } | PlanNode::Scan(_) | PlanNode::IndexScan(_) => break,
      _ => return None,
    }
    if chain.len() > 256 {
      return None;
    }
  }
  let leaf = *chain.last()?;
  let (mut map, mut cur_width, mut fixed_li, sorted_li) = match plan.node(leaf)? {
    PlanNode::Sort {
      input: sort_in,
      key_li,
    } => {
      let slice = plan
        .sort_key_li
        .get(key_li.start as usize..key_li.end as usize)?;
      let mut items = Vec::with_capacity(slice.len());
      for key in slice {
        let Some(slot) = unwrap_slot(plan, key.expr) else {
          break;
        };
        let dir = norm_dir(key.dir);
        let null_order = if key.null_order == NullOrder::Default {
          resolve_null(dir)
        } else {
          key.null_order
        };
        items.push(KeyItem {
          id: KeyId::Slot(slot),
          dir,
          null_order,
          nullable: plan.expr_ty(key.expr).nullable,
        });
      }
      if items.is_empty() {
        return None;
      }
      (
        None,
        node_output_width(plan, *sort_in),
        Vec::new(),
        Some(items),
      )
    }
    PlanNode::Scan(s) => {
      let init: Vec<Option<KeyId>> = plan
        .col_ref_li
        .get(s.col_li.start as usize..s.col_li.end as usize)?
        .iter()
        .copied()
        .map(|c| Some(KeyId::Col(c)))
        .collect();
      let (w, map, mut fixed) = (Some(init.len()), Some(init), Vec::new());
      if let Some(pred) = s.filter {
        collect_eq_fixed_key(plan, pred, &|sl| lookup_map(&map, sl), &mut fixed);
      }
      (map, w, fixed, None)
    }
    PlanNode::IndexScan(s) => {
      let init: Vec<Option<KeyId>> = plan
        .col_ref_li
        .get(s.col_li.start as usize..s.col_li.end as usize)?
        .iter()
        .copied()
        .map(|c| Some(KeyId::Col(c)))
        .collect();
      let (w, map, mut fixed) = (Some(init.len()), Some(init), Vec::new());
      if let Some(pred) = s.filter {
        collect_eq_fixed_key(plan, pred, &|sl| lookup_map(&map, sl), &mut fixed);
      }
      (map, w, fixed, None)
    }
    _ => return None,
  };
  let mut required_group_li = Vec::new();
  for node_id in chain.iter().rev().skip(1) {
    match plan.node(*node_id)? {
      PlanNode::Filter { pred, .. } => {
        collect_eq_fixed_key(plan, *pred, &|s| lookup_map(&map, s), &mut fixed_li)
      }
      PlanNode::Limit { .. } => {}
      PlanNode::Project { item_li, .. } => {
        let slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)?;
        let next: Vec<Option<KeyId>> = slice
          .iter()
          .map(|it| unwrap_slot(plan, it.expr).and_then(|s| lookup_map(&map, s)))
          .collect();
        cur_width = Some(next.len());
        map = Some(next);
      }
      PlanNode::Aggregate(agg) => {
        let slice = plan
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)?;
        if slice.is_empty() {
          return None;
        }
        let agg_cnt = agg.agg_li.end.saturating_sub(agg.agg_li.start) as usize;
        let (mut group_keys, mut next) = (
          Vec::with_capacity(slice.len()),
          Vec::with_capacity(slice.len() + agg_cnt),
        );
        for &expr in slice {
          if !stream_agg_col_ty_safe(plan.expr_ty(expr).sql_type) {
            return None;
          }
          let key = lookup_map(&map, unwrap_slot(plan, expr)?)?;
          if !group_keys.contains(&key) {
            group_keys.push(key);
          }
          next.push(Some(key));
        }
        if let Some(items) = &sorted_li {
          let prov: Vec<KeyId> = items.iter().map(|i| i.id).collect();
          if !prefix_covers_group(&prov, &group_keys, &fixed_li) {
            return None;
          }
        } else {
          required_group_li.push(
            group_keys
              .iter()
              .filter_map(|k| match k {
                KeyId::Col(c) => Some(*c),
                KeyId::Slot(_) => None,
              })
              .collect(),
          );
        }
        next.resize(next.len() + agg_cnt, None);
        cur_width = Some(next.len());
        map = Some(next);
      }
      PlanNode::Join(join) => {
        let extra = if join.kind.emits_left_only() {
          0
        } else if join.kind.is_outer_semi() {
          1
        } else {
          node_output_width(plan, join.right)?
        };
        if extra > 0 {
          let left_w = cur_width.or_else(|| node_output_width(plan, join.left))?;
          let mut next = map.unwrap_or_else(|| (0..left_w).map(|i| Some(KeyId::Slot(i))).collect());
          next.resize(left_w.saturating_add(extra), None);
          cur_width = Some(next.len());
          map = Some(next);
        }
      }
      _ => return None,
    }
  }
  Some(OrderChain {
    leaf,
    map,
    fixed_li,
    sorted_li,
    required_group_li,
  })
}

/// Derives the upward-propagated [`PhysicalProperty`] of `input` when known
/// from declared scan orders or an intermediate `Sort`.
pub fn derive_physical_property(
  plan: &PlanRef<'_>,
  input: PlanId,
  report: Option<&ReorderReport>,
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> Option<PhysicalProperty> {
  let chain = resolve_order_chain(plan, input, report, resolve_null)?;
  if let Some(items) = chain.sorted_li {
    let sort_item_li = items
      .into_iter()
      .filter_map(|k| match k.id {
        KeyId::Slot(s) => Some(SortItem {
          col_id: ColId::new(u32::try_from(s).ok()?),
          dir: k.dir,
          null_order: k.null_order,
          nullable: k.nullable,
        }),
        KeyId::Col(col_id) => Some(SortItem {
          col_id,
          dir: k.dir,
          null_order: k.null_order,
          nullable: k.nullable,
        }),
      })
      .collect();
    let fixed_li = chain
      .fixed_li
      .into_iter()
      .filter_map(|k| match k {
        KeyId::Slot(s) => u32::try_from(s).ok().map(ColId::new),
        KeyId::Col(c) => Some(c),
      })
      .collect();
    return Some(PhysicalProperty {
      sort_item_li,
      group_prefix_li: Vec::new(),
      fixed_li,
    });
  }
  let order = leaf_order_li(plan, chain.leaf)?.into_iter().next()?;
  let fixed_li = chain.fixed_cols();
  if !chain
    .required_group_li
    .iter()
    .all(|g| order_satisfies_group(&order, g, &fixed_li))
  {
    return None;
  }
  let mut prop = PhysicalProperty::from_scan_order(&order);
  prop.fixed_li = fixed_li;
  Some(prop)
}

/// Resolves the grouping order requirement of `input` down to a scan leaf or `Sort`.
pub fn resolve_group_order(
  plan: &PlanRef<'_>,
  input: PlanId,
  group_expr_li: &[ExprId],
) -> Option<GroupOrderContract> {
  resolve_group_order_with_report(plan, input, group_expr_li, None)
}

/// Resolves the grouping order requirement using optional join-algorithm facts.
pub fn resolve_group_order_with_report(
  plan: &PlanRef<'_>,
  input: PlanId,
  group_expr_li: &[ExprId],
  report: Option<&ReorderReport>,
) -> Option<GroupOrderContract> {
  if group_expr_li.is_empty() {
    return None;
  }
  let chain = resolve_order_chain(plan, input, report, &default_scan_null)?;
  let mut group_keys = Vec::with_capacity(group_expr_li.len());
  for &expr in group_expr_li {
    let key = chain.lookup(unwrap_slot(plan, expr)?)?;
    if !group_keys.contains(&key) {
      group_keys.push(key);
    }
  }
  if let Some(items) = &chain.sorted_li {
    let prov: Vec<KeyId> = items.iter().map(|i| i.id).collect();
    return prefix_covers_group(&prov, &group_keys, &chain.fixed_li).then_some(
      GroupOrderContract {
        leaf: None,
        fixed_li: Vec::new(),
        group_col_li: Vec::new(),
        required_group_li: Vec::new(),
        guaranteed: true,
      },
    );
  }
  let group_col_li = group_keys
    .into_iter()
    .map(|k| match k {
      KeyId::Col(c) => Some(c),
      KeyId::Slot(_) => None,
    })
    .collect::<Option<Vec<_>>>()?;
  Some(GroupOrderContract {
    leaf: Some(chain.leaf),
    fixed_li: chain.fixed_cols(),
    group_col_li,
    required_group_li: chain.required_group_li,
    guaranteed: false,
  })
}

/// Resolves the sort requirement of `input` down to a scan leaf or `Sort`.
pub fn resolve_sort(
  plan: &PlanRef<'_>,
  input: PlanId,
  sort_key_li: &[SortKey],
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> Option<SortContract> {
  resolve_sort_with_report(plan, input, sort_key_li, None, resolve_null)
}

/// Resolves the sort requirement using optional join-algorithm facts.
pub fn resolve_sort_with_report(
  plan: &PlanRef<'_>,
  input: PlanId,
  sort_key_li: &[SortKey],
  report: Option<&ReorderReport>,
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> Option<SortContract> {
  if sort_key_li.is_empty() {
    return None;
  }
  let chain = resolve_order_chain(plan, input, report, resolve_null)?;
  let mut req_items = Vec::with_capacity(sort_key_li.len());
  for key in sort_key_li {
    let id = chain.lookup(unwrap_slot(plan, key.expr)?)?;
    let dir = norm_dir(key.dir);
    let null_order = if key.null_order == NullOrder::Default {
      resolve_null(dir)
    } else {
      key.null_order
    };
    req_items.push(KeyItem {
      id,
      dir,
      null_order,
      nullable: plan.expr_ty(key.expr).nullable,
    });
  }
  if let Some(provided) = &chain.sorted_li {
    return keys_satisfy_sort(provided, &req_items, &chain.fixed_li).then_some(SortContract {
      leaf: None,
      fixed_li: Vec::new(),
      query_li: Vec::new(),
      required_group_li: Vec::new(),
      guaranteed: true,
    });
  }
  let query_li = req_items
    .into_iter()
    .map(|item| match item.id {
      KeyId::Col(col_id) => Some(SortKeyQuery {
        col_id,
        dir: item.dir,
        null_order: item.null_order,
        nullable: item.nullable,
      }),
      KeyId::Slot(_) => None,
    })
    .collect::<Option<Vec<_>>>()?;
  Some(SortContract {
    leaf: Some(chain.leaf),
    fixed_li: chain.fixed_cols(),
    query_li,
    required_group_li: chain.required_group_li,
    guaranteed: false,
  })
}

fn leaf_order_li(plan: &PlanRef<'_>, leaf: PlanId) -> Option<Vec<ScanOrder>> {
  match plan.node(leaf)? {
    PlanNode::Scan(s) => Some(s.order_li.clone()),
    PlanNode::IndexScan(s) => Some(s.order_li.clone()),
    _ => None,
  }
}

/// Whether `input` produces rows already ordered by `sort_key_li`.
pub fn input_sorted(
  plan: &PlanRef<'_>,
  input: PlanId,
  sort_key_li: &[SortKey],
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> bool {
  let Some(contract) = resolve_sort(plan, input, sort_key_li, resolve_null) else {
    return false;
  };
  contract.is_guaranteed()
    || contract
      .leaf_opt()
      .and_then(|leaf| leaf_order_li(plan, leaf))
      .is_some_and(|orders| contract.accepts_any(&orders))
}

fn collect_eq_fixed_key<K: Copy + Eq>(
  plan: &PlanRef<'_>,
  pred: ExprId,
  resolve: &impl Fn(usize) -> Option<K>,
  out: &mut Vec<K>,
) {
  let mut stack = vec![pred];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) => {
        let key = if expr_is_const(plan, *right) {
          unwrap_slot(plan, *left).and_then(resolve)
        } else if expr_is_const(plan, *left) {
          unwrap_slot(plan, *right).and_then(resolve)
        } else {
          None
        };
        if let Some(k) = key
          && !out.contains(&k)
        {
          out.push(k);
        }
      }
      _ => {}
    }
  }
}

/// Collects base columns equality-constrained to a constant by `pred`.
pub fn collect_eq_fixed(
  plan: &PlanRef<'_>,
  pred: ExprId,
  map: &[Option<ColId>],
  out: &mut Vec<ColId>,
) {
  collect_eq_fixed_key(plan, pred, &|slot| map.get(slot).copied().flatten(), out);
}

fn expr_is_const(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  let mut steps = 0usize;
  while let Some(id) = stack.pop() {
    steps += 1;
    if steps > 256 || plan.is_set_returning(id) {
      return false;
    }
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Column(_) | ExprNode::SqlUdf(_) => return false,
      ExprNode::Param(slot) => {
        if matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Subquery(_) | Slot::OuterRef(_))
        ) {
          return false;
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg)
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::NullIf(left, right)
      | ExprNode::IsDistinct { left, right, .. } => {
        stack.push(*right);
        stack.push(*left);
      }
      ExprNode::Case {
        when_li, default, ..
      } => {
        if let Some(arg_li) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend(arg_li.iter().copied());
        }
        stack.push(*default);
      }
      ExprNode::FuncCall { id, arg_li } => {
        if id.is_volatile() || *id == FuncId::ExtFunc || matches!(id, FuncId::SqlUdf(_)) {
          return false;
        }
        if let Some(args) = plan.expr.arg_slice(arg_li.clone()) {
          stack.extend(args.iter().copied());
        }
      }
      ExprNode::Coalesce(range) => {
        if let Some(arg_li) = plan.expr.arg_slice(range.clone()) {
          stack.extend(arg_li.iter().copied());
        }
      }
      _ => {}
    }
  }
  true
}

pub(crate) fn unwrap_slot(plan: &PlanRef<'_>, expr: ExprId) -> Option<usize> {
  let inner = strip_lossless_cast(plan, expr)?;
  match plan.expr.node(inner)? {
    ExprNode::Column(slot) => Some(*slot as usize),
    _ => None,
  }
}

/// Rewrites `plan` so every `Sort` whose input already satisfies its key order
/// is bypassed by its consumers and the plan root.
pub fn elide_redundant_sort(plan: &mut PlanIr, resolve_null: impl Fn(SortDir) -> NullOrder) {
  let node_cnt = plan.node_li.len();
  let (mut elided, mut bypass) = (vec![false; node_cnt], vec![None; node_cnt]);
  loop {
    let mut changed = false;
    {
      let view = plan.as_ref();
      for idx in 0..node_cnt {
        if elided[idx] {
          continue;
        }
        let Some(PlanNode::Sort { input, key_li }) = view.node(PlanId(idx as u32)) else {
          continue;
        };
        let Some(key_slice) = view
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
        else {
          continue;
        };
        if input_sorted(&view, *input, key_slice, &resolve_null) {
          elided[idx] = true;
          bypass[idx] = Some(*input);
          changed = true;
        }
      }
    }
    if !changed {
      break;
    }
    apply_sort_bypass(plan, node_cnt, &elided, &bypass);
  }
}

fn canonical_sort_id(mut id: PlanId, elided: &[bool], bypass: &[Option<PlanId>]) -> PlanId {
  for _ in 0..elided.len().max(1) {
    let idx = id.index();
    if !elided.get(idx).copied().unwrap_or(false) {
      break;
    }
    let Some(next) = bypass.get(idx).copied().flatten() else {
      break;
    };
    id = next;
  }
  id
}

fn apply_sort_bypass(
  plan: &mut PlanIr,
  node_cnt: usize,
  elided: &[bool],
  bypass: &[Option<PlanId>],
) {
  let c = |id: PlanId| canonical_sort_id(id, elided, bypass);
  for node in plan.node_li.iter_mut().take(node_cnt) {
    match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. } => *input = c(*input),
      PlanNode::CteRef(input) => *input = c(*input),
      PlanNode::Aggregate(agg) => agg.input = c(agg.input),
      PlanNode::Window(win) => win.input = c(win.input),
      PlanNode::Join(join) => {
        join.left = c(join.left);
        join.right = c(join.right);
      }
      PlanNode::SetOp { left, right, .. } => {
        *left = c(*left);
        *right = c(*right);
      }
      PlanNode::Explain(exp) => exp.input = c(exp.input),
      _ => {}
    }
  }
  plan.node_li.truncate(node_cnt);
  plan.root = c(plan.root);
}

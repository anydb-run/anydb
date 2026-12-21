//! Scan output-ordering contracts and physical property resolution.

use anydb_base::ColId;
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_expr::ExprId;
use anydb_index::index_key_order_preserving;
use anydb_sql_ir::{NullOrder, SortDir};

use crate::{
  ir::{PlanId, PlanRef, ScanOrder, ScanOrderKey, SortKey},
  opt::{index::primary_key_col_li, reorder::ReorderReport},
};

mod chain;

pub(crate) use chain::unwrap_slot;
use chain::{
  KeyId, KeyItem, collect_eq_fixed_key, default_scan_null, keys_satisfy_sort, norm_dir,
  prefix_covers_group, resolve_order_chain,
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

/// Collects base columns equality-constrained to a constant by `pred`.
pub fn collect_eq_fixed(
  plan: &PlanRef<'_>,
  pred: ExprId,
  map: &[Option<ColId>],
  out: &mut Vec<ColId>,
) {
  collect_eq_fixed_key(plan, pred, &|slot| map.get(slot).copied().flatten(), out);
}

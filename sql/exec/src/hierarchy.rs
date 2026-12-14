//! `START WITH ... CONNECT BY` traversal over one materialized row source.
//!
//! The operator evaluates the parent-to-child predicate against a synthetic row
//! `[child, parent, level, isleaf, iscycle, path...]`, so the binder can resolve
//! `PRIOR` columns at a fixed offset. Output rows keep the same layout: the
//! child columns, one NULL-or-parent column block, then `LEVEL`,
//! `CONNECT_BY_ISLEAF`, `CONNECT_BY_ISCYCLE` and every requested path, matching
//! the projection scope the binder exposed.
//!
//! Conjuncts of `CONNECT BY` that compare a `PRIOR` column with a child column
//! become an equi-join index: one scan builds the child rows by parent key, and
//! every expansion probes that index instead of scanning the whole input. The
//! depth-first walk keeps an active-path set for cycle detection, streams one
//! bounded batch at a time, and builds `SYS_CONNECT_BY_PATH` incrementally with
//! a rollback checkpoint per frame.

use core::{
  cmp::Ordering,
  iter::repeat_n,
  mem::{size_of, take},
};

use anydb_base::{OwnedDatum, SqlType};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_kv::{KvClient, TiKvClient};
use anydb_plan::{HierarchyPath, PlanIr};
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{NullOrder, SortDir};
use ihash::HashMap;
use smallvec::SmallVec;

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, ensure_work_mem, row_work_mem_byte},
  context::ExecContext,
  error::{Error, Result},
  eval::{SysViewHostSpi, eval_row_async},
  expr::{Predicate, ScalarExpr, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, collect_work_mem_async},
  runtime_filter::exact_encode_datum_into,
};

/// One `ORDER SIBLINGS BY` key.
pub struct SiblingKey {
  /// Key expression evaluated on the base row.
  pub expr: ScalarExpr,
  /// Sort direction.
  pub dir: SortDir,
  /// Null placement.
  pub null_order: NullOrder,
}

/// Pseudo column values of one predicate row.
struct Pseudo {
  level: u32,
  isleaf: bool,
  iscycle: bool,
}

/// Child rows keyed by their encoded parent columns.
type AdjacencyIndex = HashMap<Vec<u8>, Vec<usize>>;

/// One `PRIOR parent = child` equality extracted from `CONNECT BY`.
struct EquiPair {
  /// Child column slot in the base row.
  child: usize,
  /// Parent column slot in the base row.
  parent: usize,
}

/// One depth-first frame.
enum Walk {
  /// Expand one input row.
  Enter {
    node: usize,
    parent: Option<usize>,
    level: u32,
  },
  /// Roll back the path buffers of one expanded row.
  Exit {
    node: usize,
    marks: Vec<(usize, bool)>,
  },
}

/// Static configuration of one hierarchical traversal.
pub struct HierarchyCfg {
  /// Output schema.
  pub out_ty: Vec<SqlType>,
  /// Number of base columns before the pseudo columns.
  pub base_width: usize,
  /// Optional root predicate.
  pub start_with: Option<Predicate>,
  /// Parent-to-child predicate.
  pub connect_by: Predicate,
  /// Whether `NOCYCLE` suppresses cycle diagnostics.
  pub nocycle: bool,
  /// `SYS_CONNECT_BY_PATH` projections.
  pub path_li: Vec<HierarchyPath>,
  /// `ORDER SIBLINGS BY` keys.
  pub sibling_key_li: Vec<SiblingKey>,
  /// Maximum traversal depth.
  pub max_depth: u32,
  /// Whether the parent-to-child predicate mentions `PRIOR`.
  ///
  /// Without `PRIOR` revisiting an input row is a fan-out such as
  /// `CONNECT BY LEVEL <= 5`, not a cycle.
  pub uses_prior: bool,
}

/// Hierarchical traversal operator.
pub struct HierarchyExec<B: KvClient = TiKvClient> {
  input: Box<PhysExec<B>>,
  cfg: Box<HierarchyCfg>,
  row_li: Vec<DataRow>,
  /// Equality pairs usable as an adjacency index.
  pair_li: Vec<EquiPair>,
  /// Child rows keyed by their encoded parent columns.
  index: Option<AdjacencyIndex>,
  /// Bitmap of input rows currently on the depth-first path.
  active_bits: Box<[u64]>,
  /// Incremental `SYS_CONNECT_BY_PATH` text per requested path.
  path_buf_li: Vec<String>,
  /// Whether each incremental path is still valid (no NULL element yet).
  path_valid_li: Vec<bool>,
  /// Whether the predicate reads a path pseudo column.
  uses_path_pred: bool,
  stack: Vec<Walk>,
  pending: Vec<DataRow>,
  started: bool,
  finished: bool,
}

impl<B: KvClient> HierarchyExec<B> {
  /// Creates the traversal operator.
  pub fn new(input: Box<PhysExec<B>>, cfg: HierarchyCfg) -> Self {
    let path_cnt = cfg.path_li.len();
    Self {
      input,
      cfg: Box::new(cfg),
      row_li: Vec::new(),
      pair_li: Vec::new(),
      index: None,
      active_bits: Box::default(),
      path_buf_li: vec![String::new(); path_cnt],
      path_valid_li: vec![true; path_cnt],
      uses_path_pred: false,
      stack: Vec::new(),
      pending: Vec::new(),
      started: false,
      finished: false,
    }
  }

  /// Sets or clears the active-path bit of one input row.
  #[inline]
  fn set_active(&mut self, node: usize, active: bool) {
    let word = node / 64;
    let bit = 1_u64 << (node % 64);
    if let Some(slot) = self.active_bits.get_mut(word) {
      if active {
        *slot |= bit;
      } else {
        *slot &= !bit;
      }
    }
  }

  /// Whether `node` is on the active depth-first path.
  #[inline]
  fn is_active(&self, node: usize) -> bool {
    self
      .active_bits
      .get(node / 64)
      .is_some_and(|word| word & (1_u64 << (node % 64)) != 0)
  }

  /// Restarts the input scan and the depth-first walk.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.row_li.clear();
    self.pair_li.clear();
    self.index = None;
    self.active_bits.fill(0);
    for path in &mut self.path_buf_li {
      path.clear();
    }
    self.path_valid_li.fill(true);
    self.stack.clear();
    self.pending.clear();
    self.started = false;
    self.finished = false;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.started {
      self.start(ctx).await?;
    }
    while !self.finished && self.pending.len() < DEFAULT_CHUNK_ROW_CNT {
      let Some(walk) = self.stack.pop() else {
        self.finished = true;
        break;
      };
      match walk {
        Walk::Enter {
          node,
          parent,
          level,
        } => self.enter(node, parent, level, ctx).await?,
        Walk::Exit { node, marks } => self.exit(node, &marks),
      }
    }
    if self.pending.is_empty() {
      return Ok(None);
    }
    let row_li = take(&mut self.pending);
    Ok(Some(DataChunk::from_row_iter(
      self.cfg.out_ty.clone(),
      row_li,
    )?))
  }

  async fn start<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.started = true;
    self.row_li = collect_work_mem_async(&mut self.input, ctx, ctx.work_mem).await?;
    self.active_bits = vec![0_u64; self.row_li.len().div_ceil(64)].into_boxed_slice();
    for row in &self.row_li {
      if row.len() < self.cfg.base_width {
        return Err(Error::RowWidth);
      }
    }
    let row_byte = self.row_li.iter().fold(0usize, |used, row| {
      used.saturating_add(row_work_mem_byte(row))
    });
    self.pair_li = extract_equi(&self.cfg.connect_by, self.cfg.base_width);
    if !self.pair_li.is_empty() {
      let index_byte = self.build_index();
      ensure_work_mem(row_byte.saturating_add(index_byte), ctx.work_mem)?;
    }
    self.uses_path_pred =
      predicate_max_col(&self.cfg.connect_by) >= Some(self.cfg.base_width * 2 + 3);
    let mut root_li = Vec::new();
    if let Some(start_with) = &self.cfg.start_with {
      for (index, row) in self.row_li.iter().enumerate() {
        let pred_row = self.layout_row(
          row,
          None,
          Pseudo {
            level: 1,
            isleaf: false,
            iscycle: false,
          },
          &[],
        );
        if eval_row_async(ctx, |ctx| start_with.matches_in(&pred_row, ctx)).await? {
          root_li.push(index);
        }
      }
    } else {
      root_li.extend(0..self.row_li.len());
    }
    if !self.cfg.sibling_key_li.is_empty() {
      self.sort_sibling_li(&mut root_li, ctx).await?;
    }
    for index in root_li.into_iter().rev() {
      self.stack.push(Walk::Enter {
        node: index,
        parent: None,
        level: 1,
      });
    }
    Ok(())
  }

  /// Builds the parent-key adjacency index in one input scan.
  fn build_index(&mut self) -> usize {
    let mut index: AdjacencyIndex = HashMap::default();
    let mut buf = SmallVec::<[u8; 64]>::new();
    for (row_index, row) in self.row_li.iter().enumerate() {
      buf.clear();
      let mut valid = true;
      for pair in &self.pair_li {
        let Some(value) = row.get(pair.child) else {
          valid = false;
          break;
        };
        // Dedup compares keys byte-wise, so integers and decimals keep full
        // precision instead of collapsing on the shared `f64` domain.
        if value.is_null() || exact_encode_datum_into(value.as_datum(), &mut buf).is_none() {
          valid = false;
          break;
        }
      }
      if valid {
        index.entry(buf.to_vec()).or_default().push(row_index);
      }
    }
    let used_byte = index.iter().fold(32usize, |used, (key, row_li)| {
      used
        .saturating_add(key.len())
        .saturating_add(row_li.len().saturating_mul(size_of::<usize>()))
        .saturating_add(24)
    });
    self.index = Some(index);
    used_byte
  }

  async fn enter<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    node: usize,
    parent: Option<usize>,
    level: u32,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    ctx.checkpoint().await?;
    self.set_active(node, true);
    let marks = self.push_path(node)?;
    let (mut child_li, iscycle) = self.child_li(node, level, ctx).await?;
    // A leaf at the depth limit is legal; only expanding past it is not.
    if level >= self.cfg.max_depth && !child_li.is_empty() {
      return Err(Error::HierarchyDepth);
    }
    if !self.cfg.sibling_key_li.is_empty() {
      self.sort_sibling_li(&mut child_li, ctx).await?;
    }
    let parent_row = parent.and_then(|index| self.row_li.get(index));
    let out = self.output_row(node, parent_row, level, child_li.is_empty(), iscycle);
    self.pending.push(out);
    self.stack.push(Walk::Exit { node, marks });
    let next_level = level.saturating_add(1);
    for index in child_li.into_iter().rev() {
      self.stack.push(Walk::Enter {
        node: index,
        parent: Some(node),
        level: next_level,
      });
    }
    Ok(())
  }

  fn exit(&mut self, node: usize, marks: &[(usize, bool)]) {
    self.set_active(node, false);
    for (path_index, (len, valid)) in marks.iter().copied().enumerate() {
      if let Some(buf) = self.path_buf_li.get_mut(path_index) {
        buf.truncate(len);
      }
      if let Some(slot) = self.path_valid_li.get_mut(path_index) {
        *slot = valid;
      }
    }
  }

  /// Appends one row to every path buffer, returning the rollback checkpoints.
  fn push_path(&mut self, node: usize) -> Result<Vec<(usize, bool)>> {
    let mut marks = Vec::with_capacity(self.cfg.path_li.len());
    for index in 0..self.cfg.path_li.len() {
      let len = self.path_buf_li.get(index).map_or(0, String::len);
      let valid = self.path_valid_li.get(index).copied().unwrap_or(false);
      marks.push((len, valid));
      let col_slot = self.cfg.path_li[index].col_slot;
      let value = self
        .row_li
        .get(node)
        .and_then(|row| row.get(col_slot as usize));
      let Some(text) = value
        .filter(|value| valid && !value.is_null())
        .map(datum_text)
      else {
        if let Some(slot) = self.path_valid_li.get_mut(index) {
          *slot = false;
        }
        continue;
      };
      let sep = &self.cfg.path_li[index].sep;
      if let Some(buf) = self.path_buf_li.get_mut(index) {
        buf.push_str(sep);
        buf.push_str(&text);
      }
    }
    Ok(marks)
  }

  /// Returns the input rows that satisfy `connect_by` below `node`.
  async fn child_li<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    node: usize,
    level: u32,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<(Vec<usize>, bool)> {
    let row = self
      .row_li
      .get(node)
      .ok_or(Error::Invalid("hierarchy row index is out of range"))?;
    let mut candidates = self.candidates(row)?;
    let mut out = Vec::new();
    let mut iscycle = false;
    for index in candidates.drain(..) {
      let Some(candidate) = self.row_li.get(index) else {
        return Err(Error::Invalid("hierarchy child index is out of range"));
      };
      let on_path = self.cfg.uses_prior && self.is_active(index);
      let path_li = if self.uses_path_pred {
        self.path_with(index)
      } else {
        Vec::new()
      };
      let pred_row = self.layout_row(
        candidate,
        Some(row),
        Pseudo {
          level: level.saturating_add(1),
          isleaf: false,
          iscycle: on_path,
        },
        &path_li,
      );
      if !eval_row_async(ctx, |ctx| self.cfg.connect_by.matches_in(&pred_row, ctx)).await? {
        continue;
      }
      if on_path {
        if !self.cfg.nocycle {
          return Err(Error::HierarchyCycle);
        }
        iscycle = true;
        continue;
      }
      out.push(index);
    }
    Ok((out, iscycle))
  }

  /// Candidate child rows of one input row.
  fn candidates(&self, row: &DataRow) -> Result<Vec<usize>> {
    let Some(index) = &self.index else {
      return Ok((0..self.row_li.len()).collect());
    };
    let mut buf = SmallVec::<[u8; 64]>::new();
    for pair in &self.pair_li {
      let Some(value) = row.get(pair.parent) else {
        return Ok(Vec::new());
      };
      // The probe key must use the index's exact encoding.
      if value.is_null() || exact_encode_datum_into(value.as_datum(), &mut buf).is_none() {
        return Ok(Vec::new());
      }
    }
    Ok(index.get(buf.as_slice()).cloned().unwrap_or_default())
  }

  /// Renders each requested path for `child` below the active path.
  fn path_with(&self, child: usize) -> Vec<Option<String>> {
    self
      .cfg
      .path_li
      .iter()
      .enumerate()
      .map(|(index, path)| {
        if !self.path_valid_li.get(index).copied().unwrap_or(false) {
          return None;
        }
        let value = self.row_li.get(child)?.get(path.col_slot as usize)?;
        if value.is_null() {
          return None;
        }
        let parent = self.path_buf_li.get(index).map_or("", String::as_str);
        let mut out = String::with_capacity(parent.len().saturating_add(path.sep.len()));
        out.push_str(parent);
        out.push_str(&path.sep);
        out.push_str(&datum_text(value));
        Some(out)
      })
      .collect()
  }

  /// Renders one output row, copying path buffers only when they are valid.
  fn output_row(
    &self,
    node: usize,
    parent: Option<&DataRow>,
    level: u32,
    isleaf: bool,
    iscycle: bool,
  ) -> DataRow {
    let width = self.cfg.base_width;
    let mut row = Vec::with_capacity(
      width
        .saturating_mul(2)
        .saturating_add(3 + self.cfg.path_li.len()),
    );
    if let Some(source) = self.row_li.get(node) {
      row.extend(source.iter().take(width).cloned());
    }
    match parent {
      Some(parent) => row.extend(parent.iter().take(width).cloned()),
      None => row.extend(repeat_n(OwnedDatum::Null, width)),
    }
    row.push(OwnedDatum::Int8(i64::from(level)));
    row.push(OwnedDatum::Bool(isleaf));
    row.push(OwnedDatum::Bool(iscycle));
    for (index, _) in self.cfg.path_li.iter().enumerate() {
      let valid = self.path_valid_li.get(index).copied().unwrap_or(false);
      let text = self
        .path_buf_li
        .get(index)
        .map(String::as_str)
        .unwrap_or("");
      row.push(if valid {
        OwnedDatum::Text(text.into())
      } else {
        OwnedDatum::Null
      });
    }
    row
  }

  /// Renders the predicate and output row layout of one traversal step.
  fn layout_row(
    &self,
    child: &[OwnedDatum],
    parent: Option<&DataRow>,
    pseudo: Pseudo,
    path_li: &[Option<String>],
  ) -> DataRow {
    let mut row = Vec::with_capacity(
      self
        .cfg
        .base_width
        .saturating_mul(2)
        .saturating_add(3 + path_li.len()),
    );
    self.layout_row_into(&mut row, child, parent, pseudo, path_li);
    row
  }

  /// Refills `row` with one predicate or output layout.
  fn layout_row_into(
    &self,
    row: &mut DataRow,
    child: &[OwnedDatum],
    parent: Option<&DataRow>,
    pseudo: Pseudo,
    path_li: &[Option<String>],
  ) {
    row.clear();
    let width = self.cfg.base_width;
    row.extend(child.iter().take(width).cloned());
    match parent {
      Some(parent) => row.extend(parent.iter().take(width).cloned()),
      None => row.extend(repeat_n(OwnedDatum::Null, width)),
    }
    row.push(OwnedDatum::Int8(i64::from(pseudo.level)));
    row.push(OwnedDatum::Bool(pseudo.isleaf));
    row.push(OwnedDatum::Bool(pseudo.iscycle));
    for path in path_li {
      row.push(path.as_ref().map_or(OwnedDatum::Null, |text| {
        OwnedDatum::Text(text.as_str().into())
      }));
    }
  }

  async fn sort_sibling_li<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    index_li: &mut [usize],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut keyed = Vec::with_capacity(index_li.len());
    for index in index_li.iter().copied() {
      let row = self
        .row_li
        .get(index)
        .ok_or(Error::Invalid("hierarchy sibling index is out of range"))?
        .clone();
      let mut key_li = Vec::with_capacity(self.cfg.sibling_key_li.len());
      for key in &self.cfg.sibling_key_li {
        key_li.push(eval_row_async(ctx, |ctx| key.expr.eval_in(&row, ctx)).await?);
      }
      keyed.push((index, key_li));
    }
    keyed.sort_by(|(_, left), (_, right)| self.compare_key_li(left, right));
    for (slot, (index, _)) in index_li.iter_mut().zip(keyed) {
      *slot = index;
    }
    Ok(())
  }

  fn compare_key_li(&self, left: &[OwnedDatum], right: &[OwnedDatum]) -> Ordering {
    for (key, (left, right)) in self
      .cfg
      .sibling_key_li
      .iter()
      .zip(left.iter().zip(right.iter()))
    {
      let order = match (left.is_null(), right.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => match key.null_order {
          NullOrder::First => Ordering::Less,
          NullOrder::Last => Ordering::Greater,
          NullOrder::Default => match key.dir {
            SortDir::Desc => Ordering::Less,
            SortDir::Asc | SortDir::Default => Ordering::Greater,
          },
        },
        (false, true) => match key.null_order {
          NullOrder::First => Ordering::Greater,
          NullOrder::Last => Ordering::Less,
          NullOrder::Default => match key.dir {
            SortDir::Desc => Ordering::Greater,
            SortDir::Asc | SortDir::Default => Ordering::Less,
          },
        },
        (false, false) => {
          let order = cmp_datum(left, right);
          match key.dir {
            SortDir::Desc => order.reverse(),
            SortDir::Asc | SortDir::Default => order,
          }
        }
      };
      if order != Ordering::Equal {
        return order;
      }
    }
    Ordering::Equal
  }
}

/// Extracts `PRIOR parent = child` equality pairs from a predicate.
fn extract_equi(pred: &Predicate, base: usize) -> Vec<EquiPair> {
  let mut out = Vec::new();
  collect_equi(pred, base, &mut out);
  out
}

fn collect_equi(pred: &Predicate, base: usize, out: &mut Vec<EquiPair>) {
  match pred {
    Predicate::And(pred_li) => {
      for item in pred_li {
        collect_equi(item, base, out);
      }
    }
    Predicate::Eq(left, right) => {
      let left = scalar_col(left);
      let right = scalar_col(right);
      if let (Some(left), Some(right)) = (left, right) {
        push_pair(left, right, base, out);
      }
    }
    Predicate::Bound(ScalarExpr::Bound(bound)) => {
      collect_bound_equi(&PlanIr::as_ref(&bound.plan), bound.expr, base, out);
    }
    _ => {}
  }
}

fn collect_bound_equi(
  plan: &anydb_plan::PlanRef<'_>,
  root: ExprId,
  base: usize,
  out: &mut Vec<EquiPair>,
) {
  let mut stack = vec![root];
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
        let left = ir_col(plan, *left);
        let right = ir_col(plan, *right);
        if let (Some(left), Some(right)) = (left, right) {
          push_pair(left, right, base, out);
        }
      }
      _ => {}
    }
  }
}

fn push_pair(left: usize, right: usize, base: usize, out: &mut Vec<EquiPair>) {
  let (child, parent) = if left < base && (base..base.saturating_mul(2)).contains(&right) {
    (left, right.saturating_sub(base))
  } else if right < base && (base..base.saturating_mul(2)).contains(&left) {
    (right, left.saturating_sub(base))
  } else {
    return;
  };
  out.push(EquiPair { child, parent });
}

fn scalar_col(expr: &ScalarExpr) -> Option<usize> {
  match expr {
    ScalarExpr::Col(col) => Some(*col),
    ScalarExpr::Bound(bound) => ir_col(&PlanIr::as_ref(&bound.plan), bound.expr),
    _ => None,
  }
}

fn ir_col(plan: &anydb_plan::PlanRef<'_>, id: ExprId) -> Option<usize> {
  match plan.expr.node(id)? {
    ExprNode::Column(slot) => usize::try_from(*slot).ok(),
    ExprNode::Cast { arg, .. } => ir_col(plan, *arg),
    _ => None,
  }
}

/// Largest column slot any predicate branch reads.
fn predicate_max_col(pred: &Predicate) -> Option<usize> {
  match pred {
    Predicate::Always(_) => None,
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) | Predicate::Bound(expr) => {
      scalar_max_col(expr)
    }
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => scalar_max_col(left).max(scalar_max_col(right)),
    Predicate::In { expr, value_li, .. } => {
      value_li.iter().fold(scalar_max_col(expr), |best, item| {
        best.max(scalar_max_col(item))
      })
    }
    Predicate::And(pred_li) | Predicate::Or(pred_li) => pred_li
      .iter()
      .fold(None, |best, item| best.max(predicate_max_col(item))),
    Predicate::Not(inner) => predicate_max_col(inner),
  }
}

fn scalar_max_col(expr: &ScalarExpr) -> Option<usize> {
  match expr {
    ScalarExpr::Const(_) => None,
    ScalarExpr::Col(col) => Some(*col),
    ScalarExpr::Bound(bound) => ir_max_col(&PlanIr::as_ref(&bound.plan), bound.expr, 0),
    ScalarExpr::ColOffset { inner, offset } => {
      scalar_max_col(inner).map(|col| col.saturating_add(*offset))
    }
    ScalarExpr::LaneBound(lane) => scalar_max_col(&lane.inner),
    ScalarExpr::Unnest(inner) => scalar_max_col(inner),
  }
}

fn ir_max_col(plan: &anydb_plan::PlanRef<'_>, id: ExprId, depth: usize) -> Option<usize> {
  if depth > 256 {
    return None;
  }
  let node = plan.expr.node(id)?;
  let next = depth.saturating_add(1);
  match node {
    ExprNode::Column(slot) => usize::try_from(*slot).ok(),
    ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
      ir_max_col(plan, *arg, next)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      ir_max_col(plan, *left, next).max(ir_max_col(plan, *right, next))
    }
    ExprNode::Case { when_li, default } => {
      let arg = plan.expr.arg_slice(when_li.clone()).and_then(|slice| {
        slice
          .iter()
          .fold(None, |best, item| best.max(ir_max_col(plan, *item, next)))
      });
      arg.max(ir_max_col(plan, *default, next))
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      plan.expr.arg_slice(range.clone()).and_then(|slice| {
        slice
          .iter()
          .fold(None, |best, item| best.max(ir_max_col(plan, *item, next)))
      })
    }
    _ => None,
  }
}

impl<B: KvClient> ExecutorMeta for HierarchyExec<B> {
  fn name(&self) -> &'static str {
    "Hierarchy"
  }

  fn out_ty(&self) -> &[SqlType] {
    &self.cfg.out_ty
  }
}

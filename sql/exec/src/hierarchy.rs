//! `START WITH ... CONNECT BY` traversal over one materialized row source.
//!
//! The operator evaluates the parent-to-child predicate against a synthetic row
//! `[child, parent, level, isleaf, iscycle, path...]`, so the binder can resolve
//! `PRIOR` columns at a fixed offset. Output rows keep the same layout: the
//! child columns, one NULL-or-parent column block, then `LEVEL`,
//! `CONNECT_BY_ISLEAF`, `CONNECT_BY_ISCYCLE` and every requested path, matching
//! the projection scope the binder exposed.
//!
//! The traversal streams bounded batches and keeps the work stack in this
//! operator. Ancestors form an `Rc` chain, so extending a path costs one node
//! instead of cloning the whole ancestor list per child, and the child list of
//! every expanded input row is cached in an adjacency index.

use core::{cmp::Ordering, iter::repeat_n, mem::take};
use std::rc::Rc;

use anydb_base::{OwnedDatum, SqlType};
use anydb_plan::HierarchyPath;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{NullOrder, SortDir};
use ihash::HashMap;

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, collect_all_async},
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

/// Immutable ancestor chain of one traversal frame.
struct Ancestor {
  /// Input row index.
  node: usize,
  /// Enclosing frame, absent for a root.
  parent: Option<Rc<Self>>,
}

impl Ancestor {
  /// Whether `node` already appears in this chain.
  fn contains(&self, node: usize) -> bool {
    let mut cursor = Some(self);
    while let Some(entry) = cursor {
      if entry.node == node {
        return true;
      }
      cursor = entry.parent.as_deref();
    }
    false
  }

  /// Appends the row indexes from the root to this node.
  fn collect_node(&self, out: &mut Vec<usize>) {
    if let Some(parent) = &self.parent {
      parent.collect_node(out);
    }
    out.push(self.node);
  }
}

/// One traversal frame of the depth-first walk.
struct Frame {
  /// Input row index.
  node: usize,
  /// Parent row index, absent for a root.
  parent: Option<usize>,
  /// Depth below the virtual root; roots start at one.
  level: u32,
  /// Ancestors including this node.
  ancestor: Rc<Ancestor>,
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

/// Child list of one `(input row, level)` pair.
type Adjacency = HashMap<(usize, u32), Rc<[usize]>>;

/// Hierarchical traversal operator.
pub struct HierarchyExec {
  input: Box<PhysExec>,
  cfg: Box<HierarchyCfg>,
  row_li: Vec<DataRow>,
  /// Cached child list of every expanded input row.
  ///
  /// A path projection is only cached when the parent-to-child predicate
  /// cannot observe the path, because a path value depends on the ancestor
  /// chain that reached the row.
  adjacency: Adjacency,
  stack: Vec<Frame>,
  pending: Vec<DataRow>,
  started: bool,
  finished: bool,
}

impl HierarchyExec {
  /// Creates the traversal operator.
  pub fn new(input: Box<PhysExec>, cfg: HierarchyCfg) -> Self {
    Self {
      input,
      cfg: Box::new(cfg),
      row_li: Vec::new(),
      adjacency: HashMap::default(),
      stack: Vec::new(),
      pending: Vec::new(),
      started: false,
      finished: false,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.started {
      self.start(ctx).await?;
    }
    while !self.finished && self.pending.len() < DEFAULT_CHUNK_ROW_CNT {
      let Some(frame) = self.stack.pop() else {
        self.finished = true;
        break;
      };
      self.expand(frame, ctx).await?;
    }
    if self.pending.is_empty() {
      return Ok(None);
    }
    let row_li = take(&mut self.pending);
    Ok(Some(DataChunk::from_row_li(
      self.cfg.out_ty.clone(),
      row_li,
    )?))
  }

  async fn start<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    self.started = true;
    self.row_li = collect_all_async(&mut self.input, ctx).await?;
    for row in &self.row_li {
      if row.len() < self.cfg.base_width {
        return Err(Error::RowWidth);
      }
    }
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
        if start_with.matches_in(&pred_row, ctx)? {
          root_li.push(index);
        }
      }
    } else {
      root_li.extend(0..self.row_li.len());
    }
    if !self.cfg.sibling_key_li.is_empty() {
      self.sort_sibling_li(&mut root_li, ctx)?;
    }
    for index in root_li.into_iter().rev() {
      self.stack.push(Frame {
        node: index,
        parent: None,
        level: 1,
        ancestor: Rc::new(Ancestor {
          node: index,
          parent: None,
        }),
      });
    }
    Ok(())
  }

  async fn expand<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    frame: Frame,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    ctx.checkpoint().await?;
    let Frame {
      node,
      parent,
      level,
      ancestor,
    } = frame;
    let candidate_li = self.child_li(node, level, &ancestor, ctx).await?;
    let row = self
      .row_li
      .get(node)
      .ok_or(Error::Invalid("hierarchy row index is out of range"))?;
    let mut child_li = Vec::new();
    let mut iscycle = false;
    for index in candidate_li.iter().copied() {
      let candidate = self
        .row_li
        .get(index)
        .ok_or(Error::Invalid("hierarchy child index is out of range"))?;
      if self.cfg.uses_prior && ancestor.contains(index) {
        // The cached list matched the predicate with `IS_CYCLE = false`, so an
        // ancestor is only a real cycle when the predicate also matches with
        // `IS_CYCLE = true`.
        let path_li = self.child_path_li(&ancestor, candidate);
        let pred_row = self.layout_row(
          candidate,
          Some(row),
          Pseudo {
            level: level.saturating_add(1),
            isleaf: false,
            iscycle: true,
          },
          &path_li,
        );
        if !self.cfg.connect_by.matches_in(&pred_row, ctx)? {
          continue;
        }
        if !self.cfg.nocycle {
          return Err(Error::HierarchyCycle);
        }
        // `CONNECT_BY_ISCYCLE` marks the row whose child would close the
        // cycle. That child is not emitted, and the parent still counts as a
        // leaf when it produced no non-cycle child.
        iscycle = true;
        continue;
      }
      child_li.push(index);
    }
    // A leaf at the depth limit is legal; only expanding past it is not.
    if level >= self.cfg.max_depth && !child_li.is_empty() {
      return Err(Error::HierarchyDepth);
    }
    if !self.cfg.sibling_key_li.is_empty() {
      self.sort_sibling_li(&mut child_li, ctx)?;
    }
    let parent_row = parent.and_then(|index| self.row_li.get(index));
    let path_li = self.path_of(&ancestor);
    self.pending.push(self.layout_row(
      row,
      parent_row,
      Pseudo {
        level,
        isleaf: child_li.is_empty(),
        iscycle,
      },
      &path_li,
    ));
    let next_level = level.saturating_add(1);
    for index in child_li.into_iter().rev() {
      self.stack.push(Frame {
        node: index,
        parent: Some(node),
        level: next_level,
        ancestor: Rc::new(Ancestor {
          node: index,
          parent: Some(Rc::clone(&ancestor)),
        }),
      });
    }
    Ok(())
  }

  /// Returns the input rows that satisfy `connect_by` below `node`.
  async fn child_li<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    node: usize,
    level: u32,
    ancestor: &Ancestor,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Rc<[usize]>> {
    let cacheable = self.cfg.path_li.is_empty();
    if cacheable && let Some(cached) = self.adjacency.get(&(node, level)) {
      return Ok(Rc::clone(cached));
    }
    // A constant parent-to-child predicate never needs a candidate scan.
    if let Predicate::Always(value) = self.cfg.connect_by {
      let out: Rc<[usize]> = if value {
        (0..self.row_li.len()).collect::<Vec<usize>>().into()
      } else {
        Rc::from([])
      };
      if cacheable {
        self.adjacency.insert((node, level), Rc::clone(&out));
      }
      return Ok(out);
    }
    let row = self
      .row_li
      .get(node)
      .ok_or(Error::Invalid("hierarchy row index is out of range"))?;
    let mut out = Vec::new();
    let mut pred_row = Vec::new();
    for (index, candidate) in self.row_li.iter().enumerate() {
      let path_li = self.child_path_li(ancestor, candidate);
      self.layout_row_into(
        &mut pred_row,
        candidate,
        Some(row),
        Pseudo {
          level: level.saturating_add(1),
          isleaf: false,
          iscycle: false,
        },
        &path_li,
      );
      if self.cfg.connect_by.matches_in(&pred_row, ctx)? {
        out.push(index);
      }
    }
    let out: Rc<[usize]> = out.into();
    if cacheable {
      self.adjacency.insert((node, level), Rc::clone(&out));
    }
    Ok(out)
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

  /// Renders each requested path for the row ending at `ancestor`.
  fn path_of(&self, ancestor: &Ancestor) -> Vec<Option<String>> {
    if self.cfg.path_li.is_empty() {
      return Vec::new();
    }
    let mut node_li = Vec::new();
    ancestor.collect_node(&mut node_li);
    self.render_path_li(&node_li)
  }

  /// Renders each requested path for `child` below `ancestor`.
  fn child_path_li(&self, ancestor: &Ancestor, child: &[OwnedDatum]) -> Vec<Option<String>> {
    if self.cfg.path_li.is_empty() {
      return Vec::new();
    }
    let mut node_li = Vec::new();
    ancestor.collect_node(&mut node_li);
    let mut text_li: Vec<Option<String>> = self.render_path_li(&node_li);
    for (index, path) in self.cfg.path_li.iter().enumerate() {
      let Some(text) = text_li.get_mut(index) else {
        continue;
      };
      let Some(parent) = text.as_deref() else {
        continue;
      };
      let value = child.get(path.col_slot as usize);
      *text = value.filter(|value| !value.is_null()).map(|value| {
        let mut out = String::with_capacity(parent.len().saturating_add(path.sep.len()));
        out.push_str(parent);
        out.push_str(&path.sep);
        out.push_str(&datum_text(value));
        out
      });
    }
    text_li
  }

  fn render_path_li(&self, node_li: &[usize]) -> Vec<Option<String>> {
    self
      .cfg
      .path_li
      .iter()
      .map(|path| {
        let mut out = String::new();
        for index in node_li.iter().copied() {
          let value = self.row_li.get(index)?.get(path.col_slot as usize)?;
          if value.is_null() {
            return None;
          }
          out.push_str(&path.sep);
          out.push_str(&datum_text(value));
        }
        Some(out)
      })
      .collect()
  }

  fn sort_sibling_li<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    index_li: &mut [usize],
    ctx: &ExecContext<D, P>,
  ) -> Result<()> {
    let mut keyed = Vec::with_capacity(index_li.len());
    for index in index_li.iter().copied() {
      let row = self
        .row_li
        .get(index)
        .ok_or(Error::Invalid("hierarchy sibling index is out of range"))?;
      let mut key_li = Vec::with_capacity(self.cfg.sibling_key_li.len());
      for key in &self.cfg.sibling_key_li {
        key_li.push(key.expr.eval_in(row, ctx)?);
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

impl ExecutorMeta for HierarchyExec {
  fn name(&self) -> &'static str {
    "Hierarchy"
  }

  fn out_ty(&self) -> &[SqlType] {
    &self.cfg.out_ty
  }
}

impl ExecutorMeta for Box<HierarchyExec> {
  fn name(&self) -> &'static str {
    (**self).name()
  }

  fn out_ty(&self) -> &[SqlType] {
    (**self).out_ty()
  }
}

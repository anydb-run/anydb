//! `START WITH ... CONNECT BY` traversal over one materialized row source.
//!
//! The operator evaluates the parent-to-child predicate against a synthetic row
//! `[child, parent, level, isleaf, iscycle, path...]`, so the binder can resolve
//! `PRIOR` columns at a fixed offset. Output rows keep the same layout: the
//! child columns, one NULL-or-parent column block, then `LEVEL`,
//! `CONNECT_BY_ISLEAF`, `CONNECT_BY_ISCYCLE` and every requested path, matching
//! the projection scope the binder exposed.

use core::{cmp::Ordering, iter::repeat_n};

use anydb_base::{OwnedDatum, SqlType};
use anydb_plan::HierarchyPath;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{NullOrder, SortDir};

use crate::{
  chunk::{DataChunk, DataRow},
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

/// One traversal frame of the depth-first walk.
struct Frame {
  /// Input row index.
  node: usize,
  /// Parent row index, absent for a root.
  parent: Option<usize>,
  /// Depth below the virtual root; roots start at one.
  level: u32,
  /// Rendered path per `SYS_CONNECT_BY_PATH` projection.
  path_li: Vec<Option<String>>,
  /// Ancestor row indexes, including this node.
  ancestor_li: Vec<usize>,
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
pub struct HierarchyExec {
  input: Box<PhysExec>,
  cfg: Box<HierarchyCfg>,
  done: bool,
}

impl HierarchyExec {
  /// Creates the traversal operator.
  pub fn new(input: Box<PhysExec>, cfg: HierarchyCfg) -> Self {
    Self {
      input,
      cfg: Box::new(cfg),
      done: false,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    let row_li = collect_all_async(&mut self.input, ctx).await?;
    for row in &row_li {
      if row.len() < self.cfg.base_width {
        return Err(Error::RowWidth);
      }
    }
    let mut root_li = Vec::new();
    if let Some(start_with) = &self.cfg.start_with {
      for (index, row) in row_li.iter().enumerate() {
        let pred_row = self.pred_row(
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
      root_li.extend(0..row_li.len());
    }
    if !self.cfg.sibling_key_li.is_empty() {
      self.sort_sibling_li(&mut root_li, &row_li, ctx)?;
    }
    let mut out = Vec::new();
    let mut stack = Vec::new();
    for index in root_li.into_iter().rev() {
      let path_li = self.root_path_li(&row_li[index]);
      stack.push(Frame {
        node: index,
        parent: None,
        level: 1,
        path_li,
        ancestor_li: vec![index],
      });
    }
    while let Some(frame) = stack.pop() {
      ctx.checkpoint().await?;
      let row = row_li
        .get(frame.node)
        .ok_or(Error::Invalid("hierarchy row index is out of range"))?;
      let mut child_li = Vec::new();
      let mut iscycle = false;
      for (index, candidate) in row_li.iter().enumerate() {
        // `ROWNUM`-less fan-out queries such as `CONNECT BY LEVEL <= 5`
        // deliberately revisit the same input row; only a predicate that
        // follows `PRIOR` can close a cycle.
        let cycle = self.cfg.uses_prior && frame.ancestor_li.contains(&index);
        let path_li = self.child_path_li(&frame.path_li, candidate);
        let pred_row = self.pred_row(
          candidate,
          Some(row),
          Pseudo {
            level: frame.level.saturating_add(1),
            isleaf: false,
            iscycle: cycle,
          },
          &path_li,
        );
        if !self.cfg.connect_by.matches_in(&pred_row, ctx)? {
          continue;
        }
        if cycle {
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
      if frame.level >= self.cfg.max_depth && !child_li.is_empty() {
        return Err(Error::HierarchyDepth);
      }
      if !self.cfg.sibling_key_li.is_empty() {
        self.sort_sibling_li(&mut child_li, &row_li, ctx)?;
      }
      let parent_row = frame.parent.and_then(|index| row_li.get(index));
      out.push(self.output_row(
        row,
        parent_row,
        Pseudo {
          level: frame.level,
          isleaf: child_li.is_empty(),
          iscycle,
        },
        &frame.path_li,
      ));
      let mut next_ancestor = frame.ancestor_li;
      next_ancestor.push(usize::MAX);
      let level = frame.level.saturating_add(1);
      for index in child_li.into_iter().rev() {
        let mut ancestor_li = next_ancestor.clone();
        if let Some(last) = ancestor_li.last_mut() {
          *last = index;
        }
        let path_li = self.child_path_li(
          &frame.path_li,
          row_li
            .get(index)
            .ok_or(Error::Invalid("hierarchy child index is out of range"))?,
        );
        stack.push(Frame {
          node: index,
          parent: Some(frame.node),
          level,
          path_li,
          ancestor_li,
        });
      }
    }
    if out.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.cfg.out_ty.clone(), out)?))
  }

  fn pred_row(
    &self,
    child: &[OwnedDatum],
    parent: Option<&DataRow>,
    pseudo: Pseudo,
    path_li: &[Option<String>],
  ) -> DataRow {
    let width = self.cfg.base_width;
    let mut row = Vec::with_capacity(width.saturating_mul(2).saturating_add(3 + path_li.len()));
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
    row
  }

  fn output_row(
    &self,
    child: &[OwnedDatum],
    parent: Option<&DataRow>,
    pseudo: Pseudo,
    path_li: &[Option<String>],
  ) -> DataRow {
    let width = self.cfg.base_width;
    let mut row = Vec::with_capacity(width.saturating_mul(2).saturating_add(3 + path_li.len()));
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
    row
  }

  fn root_path_li(&self, row: &[OwnedDatum]) -> Vec<Option<String>> {
    self
      .cfg
      .path_li
      .iter()
      .map(|path| {
        row.get(path.col_slot as usize).and_then(|value| {
          (!value.is_null()).then(|| format!("{}{}", path.sep, datum_text(value)))
        })
      })
      .collect()
  }

  fn child_path_li(
    &self,
    parent_li: &[Option<String>],
    child: &[OwnedDatum],
  ) -> Vec<Option<String>> {
    self
      .cfg
      .path_li
      .iter()
      .enumerate()
      .map(|(index, path)| {
        let parent = parent_li.get(index).and_then(|value| value.as_deref())?;
        let value = child.get(path.col_slot as usize)?;
        if value.is_null() {
          return None;
        }
        Some(format!("{parent}{}{}", path.sep, datum_text(value)))
      })
      .collect()
  }

  fn sort_sibling_li<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    index_li: &mut [usize],
    row_li: &[DataRow],
    ctx: &ExecContext<D, P>,
  ) -> Result<()> {
    let mut keyed = Vec::with_capacity(index_li.len());
    for index in index_li.iter().copied() {
      let row = row_li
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

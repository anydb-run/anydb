//! Dialect-generic lowering from the shared IR to the flat plan IR.
//!
//! The PostgreSQL AST binder lives in `anydb_pg_binder`; this binder consumes
//! [`anydb_sql_ir::IrStmt`], so MariaDB and Oracle front ends reuse the same
//! name resolution and plan construction. Dialect differences are compile-time
//! constants: identifier folding, the namespace model and the default null
//! placement of `ORDER BY`.

use core::{marker::PhantomData, ops::Range};

use anydb_base::{ColId, DatabaseId, EngineKind, SchemaId, SqlType, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, ConstraintKind, ReplicaIdentity};
use anydb_expr::{BinaryOp as PlanBinaryOp, ExprId, ExprNode, FuncId, UnaryOp as PlanUnaryOp};
use anydb_sql_dialect::{NamespaceModel, PgDialect, SqlDialect};
use anydb_sql_ir::{
  BinaryOp, DeleteStmt, FromItem, InsertSource, InsertStmt, IrExpr, IrStmt, JoinCondition,
  JoinKind, ObjectName, ParamRef, QueryStmt, SelectItem, SetExpr, UnaryOp, UpdateStmt,
};

use crate::{
  BindContext, CatalogView, Error, Result, RoleContext,
  catalog::{
    INFORMATION_SCHEMA, INFORMATION_SCHEMA_ID, NoSysCatalog, PG_CATALOG_SCHEMA,
    PG_CATALOG_SCHEMA_ID, SysCatalogProvider, TableSnapshot,
  },
  context::resolve_null_order,
  ir::{
    Assignment, BoundValue, DeleteNode, ExprTy, FkScan, InsertNode, JoinNode, OutputCol, ParamInfo,
    PlanId, PlanIr, PlanNode, ProjectItem, ScanNode, Slot, SortKey, SourceRef, StmtKind,
    SysViewScanNode, SystemColumn, UpdateNode, ViewScanNode,
  },
};

/// Maximum nesting depth of queries and expressions handled by the binder.
const MAX_DEPTH: u16 = 1_000;
/// Maximum positional parameter number accepted from a client.
const MAX_PARAM_POSITION: u32 = 65_535;

/// Column visible to name resolution while binding one query.
struct ScopeCol {
  name: String,
  alias: String,
  slot: u32,
  sql_type: SqlType,
  nullable: bool,
  /// Hidden from unqualified lookup (for example a `USING` duplicate).
  hidden: bool,
  /// Hidden from `*` and `alias.*` expansion, but still addressable by name.
  star_hidden: bool,
}

/// One query scope.
#[derive(Default)]
struct Scope {
  col_li: Vec<ScopeCol>,
}

impl Scope {
  /// Width of one row in slots.
  fn width(&self) -> u32 {
    self
      .col_li
      .iter()
      .map(|col| col.slot.saturating_add(1))
      .max()
      .unwrap_or(0)
  }

  /// Appends `right` after shifting every slot by `offset`.
  fn append(&mut self, right: &Scope, offset: u32) {
    for col in &right.col_li {
      self.col_li.push(ScopeCol {
        name: col.name.clone(),
        alias: col.alias.clone(),
        slot: col.slot.saturating_add(offset),
        sql_type: col.sql_type,
        nullable: col.nullable,
        hidden: col.hidden,
        star_hidden: col.star_hidden,
      });
    }
  }

  /// Resolves one column reference.
  fn resolve(&self, qualifier_li: &[String], name: &str) -> Result<&ScopeCol> {
    let mut found = None;
    for col in &self.col_li {
      if col.name != name {
        continue;
      }
      if qualifier_li.is_empty() {
        if col.hidden {
          continue;
        }
      } else if !qualifier_li
        .last()
        .is_some_and(|qualifier| qualifier == &col.alias)
      {
        continue;
      }
      if found.is_some() {
        return Err(Error::AmbiguousColumn {
          name: String::from(name),
        });
      }
      found = Some(col);
    }
    found.ok_or_else(|| Error::UndefinedColumn {
      name: String::from(name),
    })
  }
}

/// Row source of one resolved relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelationKind {
  /// Ordinary base table.
  Table,
  /// View, scanned through [`PlanNode::ViewScan`].
  View {
    /// Stable view identifier.
    view_id: u32,
  },
  /// Synthesized system catalog, scanned through [`PlanNode::SysViewScan`].
  SysView,
}

/// One relation resolved from the catalog or the dialect system-catalog SPI.
struct BoundRelation {
  table: TableSnapshot,
  kind: RelationKind,
}

/// One target-list projection request.
struct OutSpec {
  expr: ExprId,
  sql_type: SqlType,
  nullable: bool,
  name: String,
}

/// Projection items and output metadata of one target list.
type TargetOut = (Vec<ProjectItem>, Vec<OutputCol>);

/// `RETURNING` item range and its output metadata.
type ReturningOut = (Range<u32>, Vec<OutputCol>);

/// Bound query body.
struct SelectOut {
  plan: PlanId,
  col_li: Vec<OutputCol>,
}

/// Shared IR binder parameterized over the dialect policy and system catalog.
pub struct IrBinder<
  'c,
  C: CatalogView,
  D: SqlDialect = PgDialect,
  S: SysCatalogProvider = NoSysCatalog,
> {
  catalog: &'c C,
  ctx: BindContext<D>,
  role: RoleContext,
  plan: PlanIr,
  query_depth: u16,
  sys: PhantomData<S>,
}

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  /// Creates a binder pinned to one catalog, session and role.
  pub fn new(catalog: &'c C, ctx: BindContext<D>, role: RoleContext) -> Self {
    Self {
      catalog,
      ctx,
      role,
      plan: PlanIr::new(),
      query_depth: 0,
      sys: PhantomData,
    }
  }

  /// Lowers one shared IR statement into a flat plan.
  pub fn bind(mut self, stmt: &IrStmt) -> Result<PlanIr> {
    let (root, col_li, kind) = match stmt {
      IrStmt::Select(select) => {
        let out = self.bind_select(select)?;
        (out.plan, out.col_li, StmtKind::Select)
      }
      IrStmt::Insert(insert) => {
        let out = self.bind_insert(insert)?;
        (out.plan, out.col_li, StmtKind::Insert)
      }
      IrStmt::Update(update) => {
        let out = self.bind_update(update)?;
        (out.plan, out.col_li, StmtKind::Update)
      }
      IrStmt::Delete(delete) => {
        let out = self.bind_delete(delete)?;
        (out.plan, out.col_li, StmtKind::Delete)
      }
      IrStmt::Merge(_) | IrStmt::Ddl(_) | IrStmt::Show(_) | IrStmt::Transaction(_) => {
        return Err(Error::Unsupported(
          "shared IR statement family over the generic binder",
        ));
      }
    };
    self.plan.root = root;
    self.plan.stmt_kind = kind;
    for mut col in col_li {
      if col.sql_type == SqlType::Unknown {
        col.sql_type = SqlType::Text;
      }
      self.plan.push_output(col);
    }
    for info in &mut self.plan.param_li {
      if info.sql_type == SqlType::Unknown {
        info.sql_type = SqlType::Text;
      }
    }
    Ok(self.plan)
  }

  // --- statements ---------------------------------------------------------

  fn bind_select(&mut self, select: &QueryStmt) -> Result<SelectOut> {
    if self.query_depth >= MAX_DEPTH {
      return Err(Error::StackDepthExceeded);
    }
    self.query_depth += 1;
    let out = self.bind_select_inner(select);
    self.query_depth -= 1;
    out
  }

  fn bind_select_inner(&mut self, select: &QueryStmt) -> Result<SelectOut> {
    if select.with.is_some() {
      return Err(Error::Unsupported("WITH clause over the generic binder"));
    }
    if !select.locking_li.is_empty() {
      return Err(Error::Unsupported("row locking over the generic binder"));
    }
    let SetExpr::Select(core) = &select.body else {
      return Err(Error::Unsupported(
        "set operation or VALUES over the generic binder",
      ));
    };
    if !core.group_by_li.is_empty() || core.having.is_some() {
      return Err(Error::Unsupported("GROUP BY over the generic binder"));
    }
    let (mut plan, scope) = self.bind_from_li(&core.from_li)?;
    if let Some(predicate) = &core.where_clause {
      let (pred, _) = self.lower_expr(predicate, &scope)?;
      plan = self
        .plan
        .push_node(PlanNode::Filter { input: plan, pred })?;
    }
    let (item_li, col_li) = self.bind_target_li(&core.item_li, &scope)?;
    let visible_cnt = item_li.len();
    let item_start = self.plan.mark_project_item();
    for item in item_li {
      self.plan.push_project_item(item)?;
    }
    let out_scope = self.output_scope(&col_li);
    let mut sort_expr_li = Vec::with_capacity(select.order_by_li.len());
    let mut hidden_cnt = 0usize;
    for item in &select.order_by_li {
      let expr = match self.lower_expr(&item.expr, &out_scope) {
        Ok((expr, _)) => expr,
        Err(Error::UndefinedColumn { .. } | Error::MissingFromEntry { .. }) => {
          // Sort on a column that is not part of the output: append a hidden
          // projection item and trim it above the Sort.
          if core.distinct {
            return Err(Error::DistinctOrder);
          }
          let (input_expr, ty) = self.lower_expr(&item.expr, &scope)?;
          let name = output_name::<D>(&item.expr);
          let name_id = self.plan.push_name(&name)?;
          self.plan.push_project_item(ProjectItem {
            expr: input_expr,
            name_id,
          })?;
          let slot = u32::try_from(visible_cnt.saturating_add(hidden_cnt))
            .map_err(|_| Error::Internal("projection width exceeds u32"))?;
          hidden_cnt += 1;
          self.plan.push_expr(ExprNode::Column(slot), ty)?
        }
        Err(err) => return Err(err),
      };
      sort_expr_li.push((expr, item.direction, item.null_order));
    }
    let item_range = self.plan.project_range_tail(item_start)?;
    plan = self.plan.push_node(PlanNode::Project {
      input: plan,
      item_li: item_range,
    })?;
    if core.distinct {
      plan = self.plan.push_node(PlanNode::Distinct {
        input: plan,
        on_li: 0..0,
      })?;
    }
    if !sort_expr_li.is_empty() {
      let key_start = self.plan.mark_sort_key();
      for (expr, direction, null_order) in sort_expr_li {
        self.plan.push_sort_key(SortKey {
          expr,
          dir: direction,
          null_order: resolve_null_order::<D>(direction, null_order),
        })?;
      }
      let key_li = self.plan.sort_range_tail(key_start)?;
      plan = self.plan.push_node(PlanNode::Sort {
        input: plan,
        key_li,
      })?;
    }
    if hidden_cnt > 0 {
      let trim_start = self.plan.mark_project_item();
      for (slot, col) in col_li.iter().enumerate().take(visible_cnt) {
        let ty = ExprTy {
          sql_type: col.sql_type,
          nullable: col.nullable,
        };
        let Ok(slot) = u32::try_from(slot) else {
          return Err(Error::Internal("projection width exceeds u32"));
        };
        let expr = self.plan.push_expr(ExprNode::Column(slot), ty)?;
        self.plan.push_project_item(ProjectItem {
          expr,
          name_id: col.name_id,
        })?;
      }
      let trim_li = self.plan.project_range_tail(trim_start)?;
      plan = self.plan.push_node(PlanNode::Project {
        input: plan,
        item_li: trim_li,
      })?;
    }
    if select.limit.is_some() || select.offset.is_some() {
      let limit = match &select.limit {
        Some(expr) => Some(self.lower_expr(expr, &scope)?.0),
        None => None,
      };
      let offset = match &select.offset {
        Some(expr) => Some(self.lower_expr(expr, &scope)?.0),
        None => None,
      };
      plan = self.plan.push_node(PlanNode::Limit {
        input: plan,
        limit,
        offset,
      })?;
    }
    Ok(SelectOut { plan, col_li })
  }

  /// Builds the output-scope mapping used to bind `ORDER BY` after `Project`.
  fn output_scope(&self, col_li: &[OutputCol]) -> Scope {
    let mut scope = Scope::default();
    for (slot, col) in col_li.iter().enumerate() {
      if col.hidden {
        continue;
      }
      let name = self
        .plan
        .name_li
        .get(col.name_id as usize)
        .map_or_else(String::new, |name| name.as_str().to_owned());
      scope.col_li.push(ScopeCol {
        name,
        alias: String::new(),
        slot: u32::try_from(slot).unwrap_or(u32::MAX),
        sql_type: col.sql_type,
        nullable: col.nullable,
        hidden: false,
        star_hidden: false,
      });
    }
    scope
  }

  fn bind_insert(&mut self, insert: &InsertStmt) -> Result<SelectOut> {
    if insert.with.is_some() {
      return Err(Error::Unsupported("WITH clause over the generic binder"));
    }
    if insert.on_conflict.is_some() {
      return Err(Error::Unsupported("ON CONFLICT over the generic binder"));
    }
    let table = self.resolve_base_table(&insert.table)?;
    let target_col_li = if insert.column_li.is_empty() {
      table.active_col_li().map(|col| col.col_id).collect()
    } else {
      self.target_column_li(&table, &insert.column_li)?
    };
    let target_cnt = target_col_li.len();
    let col_start = self.plan.mark_col_ref();
    for col in target_col_li {
      self.plan.push_col_ref(col)?;
    }
    let col_li = self.plan.col_range_tail(col_start)?;
    let (source_plan, source_li, row_len) = match &insert.source {
      InsertSource::Query(query) => {
        let out = self.bind_select(query)?;
        if out.col_li.len() != target_cnt {
          return Err(Error::ColumnCount {
            expected: target_cnt,
            found: out.col_li.len(),
          });
        }
        (Some(out.plan), 0..0, 0)
      }
      InsertSource::RowList(row_li) => {
        let start = self.plan.mark_expr_ref();
        for row in row_li {
          if row.len() != target_cnt {
            return Err(Error::ColumnCount {
              expected: target_cnt,
              found: row.len(),
            });
          }
          for expr in row {
            let id = self.lower_expr(expr, &Scope::default())?.0;
            self.plan.push_expr_ref(id)?;
          }
        }
        (
          None,
          self.plan.range_tail(start)?,
          u32::try_from(target_cnt).map_err(|_| Error::Internal("insert width exceeds u32"))?,
        )
      }
      InsertSource::DefaultRow => (Some(self.plan.push_node(PlanNode::SingleRow)?), 0..0, 0),
    };
    let alias = alias_of::<D>(insert.alias.as_ref(), &table);
    let (returning_li, out_li) = self.bind_returning(&table, alias, &insert.returning_li)?;
    self.plan.push_source(SourceRef {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
    });
    let fk_li = self.bind_fk_li(&table)?;
    let node = self.plan.push_node(PlanNode::Insert(Box::new(InsertNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
      col_li,
      source_plan,
      source_li,
      row_len,
      check: None,
      returning_li,
      returning_old_new: None,
      deferred_auto_id_li: Vec::new(),
      on_conflict: None,
      fk_li,
    })))?;
    Ok(SelectOut {
      plan: node,
      col_li: out_li,
    })
  }

  fn bind_update(&mut self, update: &UpdateStmt) -> Result<SelectOut> {
    if update.with.is_some() {
      return Err(Error::Unsupported("WITH clause over the generic binder"));
    }
    if !update.from_li.is_empty() {
      return Err(Error::Unsupported(
        "UPDATE ... FROM over the generic binder",
      ));
    }
    let table = self.resolve_base_table(&update.table)?;
    let alias = alias_of::<D>(update.alias.as_ref(), &table);
    let (returning_li, out_li) =
      self.bind_returning(&table, alias.clone(), &update.returning_li)?;
    let scope = self.scope_of_table(&table, alias);
    let assign_start = self.plan.mark_assignment();
    for assignment in &update.set_li {
      let name = fold::<D>(&assignment.target);
      let col = table
        .col_by_name(&name)
        .ok_or_else(|| Error::UndefinedColumn { name })?;
      let (value, _) = self.lower_expr(&assignment.value, &scope)?;
      self.plan.push_assignment(Assignment {
        col_id: col.col_id,
        value,
      })?;
    }
    let assignment_li = self.plan.assignment_range_tail(assign_start)?;
    let filter = match &update.where_clause {
      Some(expr) => Some(self.lower_expr(expr, &scope)?.0),
      None => None,
    };
    self.plan.push_source(SourceRef {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
    });
    let fk_li = self.bind_fk_li(&table)?;
    let node = self.plan.push_node(PlanNode::Update(Box::new(UpdateNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
      assignment_li,
      from_plan_li: 0..0,
      filter,
      check: None,
      returning_li,
      returning_old_new: None,
      fk_li,
    })))?;
    Ok(SelectOut {
      plan: node,
      col_li: out_li,
    })
  }

  fn bind_delete(&mut self, delete: &DeleteStmt) -> Result<SelectOut> {
    if delete.with.is_some() {
      return Err(Error::Unsupported("WITH clause over the generic binder"));
    }
    if !delete.using_li.is_empty() {
      return Err(Error::Unsupported("DELETE USING over the generic binder"));
    }
    let table = self.resolve_base_table(&delete.table)?;
    let alias = alias_of::<D>(delete.alias.as_ref(), &table);
    let (returning_li, out_li) =
      self.bind_returning(&table, alias.clone(), &delete.returning_li)?;
    let scope = self.scope_of_table(&table, alias);
    let filter = match &delete.where_clause {
      Some(expr) => Some(self.lower_expr(expr, &scope)?.0),
      None => None,
    };
    self.plan.push_source(SourceRef {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
    });
    let fk_li = self.bind_fk_li(&table)?;
    let node = self.plan.push_node(PlanNode::Delete(Box::new(DeleteNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
      using_plan_li: 0..0,
      filter,
      returning_li,
      returning_old_new: None,
      fk_li,
    })))?;
    Ok(SelectOut {
      plan: node,
      col_li: out_li,
    })
  }

  fn bind_returning(
    &mut self,
    table: &TableSnapshot,
    alias: String,
    returning_li: &[SelectItem],
  ) -> Result<ReturningOut> {
    if returning_li.is_empty() {
      return Ok((0..0, Vec::new()));
    }
    let scope = self.scope_of_table(table, alias);
    let (project_li, out_li) = self.bind_target_li(returning_li, &scope)?;
    let start = self.plan.mark_project_item();
    for item in project_li {
      self.plan.push_project_item(item)?;
    }
    Ok((self.plan.project_range_tail(start)?, out_li))
  }

  fn target_column_li(
    &mut self,
    table: &TableSnapshot,
    column_li: &[anydb_sql_ir::Ident],
  ) -> Result<Vec<anydb_base::ColId>> {
    let mut out = Vec::with_capacity(column_li.len());
    for ident in column_li {
      let name = fold::<D>(ident);
      let col = table
        .col_by_name(&name)
        .ok_or_else(|| Error::UndefinedColumn { name })?;
      out.push(col.col_id);
    }
    Ok(out)
  }

  // --- FROM and scopes ----------------------------------------------------

  fn bind_from_li(&mut self, from_li: &[FromItem]) -> Result<(PlanId, Scope)> {
    let Some(first) = from_li.first() else {
      return Ok((self.plan.push_node(PlanNode::SingleRow)?, Scope::default()));
    };
    let (mut plan, mut scope) = self.bind_from_item(first)?;
    for item in &from_li[1..] {
      let (right, right_scope) = self.bind_from_item(item)?;
      let offset = scope.width();
      scope.append(&right_scope, offset);
      plan = self.plan.push_node(PlanNode::Join(JoinNode {
        kind: JoinKind::Cross,
        left: plan,
        right,
        on: None,
      }))?;
    }
    Ok((plan, scope))
  }

  fn bind_from_item(&mut self, item: &FromItem) -> Result<(PlanId, Scope)> {
    if self.query_depth >= MAX_DEPTH {
      return Err(Error::StackDepthExceeded);
    }
    self.query_depth += 1;
    let out = self.bind_from_item_inner(item);
    self.query_depth -= 1;
    out
  }

  fn bind_from_item_inner(&mut self, item: &FromItem) -> Result<(PlanId, Scope)> {
    match item {
      FromItem::Table { name, alias } => {
        let relation = self.resolve_relation_source(name)?;
        let alias = alias_of::<D>(alias.as_ref(), &relation.table);
        let scope = self.scope_of_table(&relation.table, alias);
        let plan = self.scan_relation(&relation)?;
        Ok((plan, scope))
      }
      FromItem::Subquery { query, alias } => {
        let out = self.bind_select(query)?;
        let alias = alias
          .as_ref()
          .map_or_else(|| String::from("?subquery"), |alias| fold::<D>(alias));
        let mut scope = Scope::default();
        for (slot, col) in out.col_li.iter().enumerate() {
          if col.hidden {
            continue;
          }
          let name = self
            .plan
            .name_li
            .get(col.name_id as usize)
            .map_or_else(String::new, |name| name.as_str().to_owned());
          scope.col_li.push(ScopeCol {
            name,
            alias: alias.clone(),
            slot: u32::try_from(slot).unwrap_or(u32::MAX),
            sql_type: col.sql_type,
            nullable: col.nullable,
            hidden: false,
            star_hidden: false,
          });
        }
        Ok((out.plan, scope))
      }
      FromItem::Join {
        kind,
        left,
        right,
        condition,
      } => {
        let (using_li, on) = match condition {
          JoinCondition::None => (&[][..], None),
          JoinCondition::On(predicate) => (&[][..], Some(predicate.as_ref())),
          JoinCondition::Using(column_li) => (column_li.as_slice(), None),
          JoinCondition::Natural => {
            return Err(Error::Unsupported("NATURAL JOIN over the generic binder"));
          }
        };
        let (left_plan, mut scope) = self.bind_from_item(left)?;
        let (right_plan, mut right_scope) = self.bind_from_item(right)?;
        let offset = scope.width();
        let mut predicate_li = Vec::with_capacity(using_li.len().saturating_add(1));
        // `USING` columns exist on both sides, so resolve each side before the
        // combined scope makes the unqualified name ambiguous.
        for ident in using_li {
          let name = fold::<D>(ident);
          let (left_slot, left_ty, left_nullable) = {
            let col = scope.resolve(&[], &name)?;
            (col.slot, col.sql_type, col.nullable)
          };
          let (right_slot, right_ty, right_nullable) = {
            let col = right_scope.resolve(&[], &name)?;
            (col.slot, col.sql_type, col.nullable)
          };
          let left_expr = self.plan.push_expr(
            ExprNode::Column(left_slot),
            ExprTy {
              sql_type: left_ty,
              nullable: left_nullable,
            },
          )?;
          let right_expr = self.plan.push_expr(
            ExprNode::Column(right_slot.saturating_add(offset)),
            ExprTy {
              sql_type: right_ty,
              nullable: right_nullable,
            },
          )?;
          predicate_li.push(self.plan.push_expr(
            ExprNode::Binary {
              op: PlanBinaryOp::Eq,
              left: left_expr,
              right: right_expr,
            },
            ExprTy {
              sql_type: SqlType::Bool,
              nullable: true,
            },
          )?);
        }
        // `USING` merges equal key columns: the right copies stay reachable by
        // qualification but disappear from unqualified lookup and `*`.
        for col in &mut right_scope.col_li {
          if using_li.iter().any(|ident| fold::<D>(ident) == col.name) {
            col.hidden = true;
            col.star_hidden = true;
          }
        }
        scope.append(&right_scope, offset);
        if let Some(on) = on {
          predicate_li.push(self.lower_expr(on, &scope)?.0);
        }
        let on = self.conjunction(&predicate_li)?;
        let plan = self.plan.push_node(PlanNode::Join(JoinNode {
          kind: *kind,
          left: left_plan,
          right: right_plan,
          on,
        }))?;
        Ok((plan, scope))
      }
      FromItem::FuncCall { .. } => {
        Err(Error::Unsupported("table function over the generic binder"))
      }
    }
  }

  fn conjunction(&mut self, expr_li: &[ExprId]) -> Result<Option<ExprId>> {
    let mut iter = expr_li.iter().copied();
    let Some(first) = iter.next() else {
      return Ok(None);
    };
    let mut acc = first;
    for expr in iter {
      acc = self.plan.push_expr(
        ExprNode::And(acc, expr),
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: true,
        },
      )?;
    }
    Ok(Some(acc))
  }

  fn scope_of_table(&self, table: &TableSnapshot, alias: String) -> Scope {
    let mut scope = Scope::default();
    let mut slot = 0u32;
    for col in table.active_col_li() {
      scope.col_li.push(ScopeCol {
        name: fold_name::<D>(col.name.as_str()),
        alias: alias.clone(),
        slot,
        sql_type: col.pg_type,
        nullable: !col.not_null,
        hidden: false,
        star_hidden: false,
      });
      slot = slot.saturating_add(1);
    }
    // PostgreSQL implicit system columns are addressable but never part of
    // `*`; other dialects do not expose them. A virtual catalog that already
    // declares the same name keeps its own column.
    for sys in system_col_li::<D>(table) {
      scope.col_li.push(ScopeCol {
        name: fold_name::<D>(sys.name()),
        alias: alias.clone(),
        slot,
        sql_type: sys.sql_type(),
        nullable: false,
        hidden: false,
        star_hidden: true,
      });
      slot = slot.saturating_add(1);
    }
    scope
  }

  fn scan_table(&mut self, table: &TableSnapshot) -> Result<PlanId> {
    let col_start = self.plan.mark_col_ref();
    for col in table.active_col_li() {
      self.plan.push_col_ref(col.col_id)?;
    }
    let col_li = self.plan.col_range_tail(col_start)?;
    self.plan.push_source(SourceRef {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
    });
    self.plan.push_node(PlanNode::Scan(ScanNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
      col_li,
      key_slot: primary_key_slot(table),
      sys_col_li: system_col_li::<D>(table),
      filter: None,
      tier_policy: table.meta.tier_policy,
    }))
  }

  // --- target list --------------------------------------------------------

  fn bind_target_li(&mut self, item_li: &[SelectItem], scope: &Scope) -> Result<TargetOut> {
    let mut project_li = Vec::with_capacity(item_li.len());
    let mut out_li = Vec::with_capacity(item_li.len());
    for item in item_li {
      match &item.expr {
        IrExpr::Star => {
          for col in scope
            .col_li
            .iter()
            .filter(|col| !col.hidden && !col.star_hidden)
          {
            let expr = self.plan.push_expr(
              ExprNode::Column(col.slot),
              ExprTy {
                sql_type: col.sql_type,
                nullable: col.nullable,
              },
            )?;
            self.push_projection_expr(
              OutSpec {
                expr,
                sql_type: col.sql_type,
                nullable: col.nullable,
                name: col.name.clone(),
              },
              &mut project_li,
              &mut out_li,
            )?;
          }
        }
        IrExpr::QualifiedStar { qualifier_li } => {
          let qualifier = qualifier_li
            .last()
            .map(|ident| fold::<D>(ident))
            .unwrap_or_default();
          for col in scope
            .col_li
            .iter()
            .filter(|col| !col.hidden && !col.star_hidden && col.alias == qualifier)
          {
            let expr = self.plan.push_expr(
              ExprNode::Column(col.slot),
              ExprTy {
                sql_type: col.sql_type,
                nullable: col.nullable,
              },
            )?;
            self.push_projection_expr(
              OutSpec {
                expr,
                sql_type: col.sql_type,
                nullable: col.nullable,
                name: col.name.clone(),
              },
              &mut project_li,
              &mut out_li,
            )?;
          }
        }
        expr => {
          let (id, ty) = self.lower_expr(expr, scope)?;
          let name = match &item.alias {
            Some(alias) => fold::<D>(alias),
            None => output_name::<D>(expr),
          };
          self.push_projection_expr(
            OutSpec {
              expr: id,
              sql_type: ty.sql_type,
              nullable: ty.nullable,
              name,
            },
            &mut project_li,
            &mut out_li,
          )?;
        }
      }
    }
    Ok((project_li, out_li))
  }

  fn push_projection_expr(
    &mut self,
    spec: OutSpec,
    project_li: &mut Vec<ProjectItem>,
    out_li: &mut Vec<OutputCol>,
  ) -> Result<()> {
    let name_id = self.plan.push_name(&spec.name)?;
    project_li.push(ProjectItem {
      expr: spec.expr,
      name_id,
    });
    out_li.push(OutputCol {
      name_id,
      sql_type: spec.sql_type,
      nullable: spec.nullable,
      hidden: false,
    });
    Ok(())
  }

  // --- catalog ------------------------------------------------------------

  fn resolve_relation_source(&self, name: &ObjectName) -> Result<BoundRelation> {
    let part_li: Vec<String> = name.part_li.iter().map(fold::<D>).collect();
    let (db_id, schema_id, relation_name) = self.resolve_relation(&part_li)?;
    if schema_id == PG_CATALOG_SCHEMA_ID || schema_id == INFORMATION_SCHEMA_ID {
      let schema_name = if schema_id == PG_CATALOG_SCHEMA_ID {
        PG_CATALOG_SCHEMA
      } else {
        INFORMATION_SCHEMA
      };
      let table =
        S::relation(schema_name, &relation_name).ok_or_else(|| Error::UndefinedTable {
          name: relation_name.clone(),
        })?;
      return Ok(BoundRelation {
        table,
        kind: RelationKind::SysView,
      });
    }
    if let Some(table) = self.catalog.table_by_name(schema_id, &relation_name) {
      Self::reject_rls_bypass(table, self.role)?;
      return Ok(BoundRelation {
        table: table.clone(),
        kind: RelationKind::Table,
      });
    }
    if let Some(view) = self.catalog.view_by_name(schema_id, &relation_name) {
      let table = TableSnapshot {
        meta: anydb_catalog::TableMeta {
          tenant_id: self.ctx.tenant_id,
          db_id,
          schema_id,
          table_id: TableId::new(u64::from(view.view_id)),
          name: view.name.clone(),
          pg_oid: 0,
          phys_table_id: i64::from(view.view_id),
          scope_id: None,
          temporary: false,
          unlogged: false,
          replica_identity: ReplicaIdentity::Default,
          relallfrozen: 0,
          table_version: 1,
          column_li: view
            .col_li
            .iter()
            .enumerate()
            .map(|(index, col)| {
              ColumnMeta::new(
                ColId::new(u32::try_from(index + 1).unwrap_or(u32::MAX)),
                col.name.as_str(),
                col.sql_type,
              )
            })
            .collect(),
          constraint_li: Vec::new(),
          index_li: Vec::new(),
          tier_policy: TierPolicy::HOT_ONLY,
          rls: false,
          force_rls: false,
          owner: self.role.role_id,
        },
        policy_li: Vec::new(),
        fk_li: Vec::new(),
        auto_id_col_li: Vec::new(),
      };
      return Ok(BoundRelation {
        table,
        kind: RelationKind::View {
          view_id: view.view_id,
        },
      });
    }
    Err(Error::UndefinedTable {
      name: relation_name,
    })
  }

  /// Resolves a name that must name an ordinary base table.
  fn resolve_base_table(&self, name: &ObjectName) -> Result<TableSnapshot> {
    let relation = self.resolve_relation_source(name)?;
    if relation.kind == RelationKind::Table {
      return Ok(relation.table);
    }
    Err(Error::InsufficientPrivilege {
      relation: relation.table.meta.name.clone(),
      reason: "cannot modify a view or system catalog",
    })
  }

  /// Rejects a query that would silently bypass row-level security.
  ///
  /// The shared binder has no expression parser for the stored policy text, so
  /// it refuses to bind rather than leaking rows the policy would hide.
  fn reject_rls_bypass(table: &TableSnapshot, role: RoleContext) -> Result<()> {
    if table.meta.rls && role.enforces_rls() && table.enabled_policy_li().next().is_some() {
      return Err(Error::Unsupported(
        "row-level security over the generic binder",
      ));
    }
    Ok(())
  }

  fn scan_relation(&mut self, relation: &BoundRelation) -> Result<PlanId> {
    match relation.kind {
      RelationKind::Table => self.scan_table(&relation.table),
      RelationKind::View { view_id } => self.plan.push_node(PlanNode::ViewScan(ViewScanNode {
        view_id,
        filter: None,
      })),
      RelationKind::SysView => self.plan.push_node(PlanNode::SysViewScan(SysViewScanNode {
        view_oid: relation.table.meta.pg_oid,
        scope: self.role.scope,
        db_filter: Some(self.ctx.db_id),
        bucket_time_range: None,
        filter: None,
      })),
    }
  }

  /// Binds the foreign-key validation scans of one data-modifying statement.
  fn bind_fk_li(&mut self, table: &TableSnapshot) -> Result<Range<u32>> {
    let start = self.plan.mark_fk_scan();
    for fk in &table.fk_li {
      let schema_id = match fk.ref_schema.as_ref() {
        Some(schema) => self
          .catalog
          .schema_by_name(table.meta.db_id, schema.as_str())
          .map(|schema| schema.schema_id),
        None => Some(table.meta.schema_id),
      };
      let Some(schema_id) = schema_id else {
        continue;
      };
      let Some(referenced) = self.catalog.table_by_name(schema_id, fk.ref_table.as_str()) else {
        continue;
      };
      let table_id = referenced.meta.table_id;
      let scope_id = referenced.meta.scope_id;
      let col_start = self.plan.mark_col_ref();
      for col_id in &fk.col_li {
        self.plan.push_col_ref(*col_id)?;
      }
      let col_li = self.plan.col_range_tail(col_start)?;
      self.plan.push_fk_scan(FkScan {
        table_id,
        scope_id,
        col_li,
      })?;
    }
    self.plan.fk_range_tail(start)
  }

  fn resolve_relation(&self, part_li: &[String]) -> Result<(DatabaseId, SchemaId, String)> {
    let db_id = self.ctx.db_id;
    let one = |name: &str| -> Result<(SchemaId, String)> {
      if D::NAMESPACE_MODEL == NamespaceModel::ThreeLevel
        && S::relation(PG_CATALOG_SCHEMA, name).is_some()
      {
        return Ok((PG_CATALOG_SCHEMA_ID, String::from(name)));
      }
      let candidate_li: Vec<String> = match D::NAMESPACE_MODEL {
        NamespaceModel::ThreeLevel => self
          .ctx
          .search_path
          .iter()
          .map(|entry| {
            if entry.as_str() == "$user" || entry.as_str() == "\"$user\"" {
              fold_name::<D>(self.ctx.user_name.as_str())
            } else {
              fold_name::<D>(entry.as_str())
            }
          })
          .collect(),
        NamespaceModel::TwoLevel => vec![
          fold_name::<D>(self.ctx.current_db_name.as_str()),
          String::from("public"),
        ],
        NamespaceModel::UserAsSchema => vec![
          fold_name::<D>(self.ctx.user_name.as_str()),
          String::from("public"),
        ],
      };
      for schema_name in candidate_li {
        if S::is_system_schema(&schema_name) {
          if S::relation(&schema_name, name).is_some() {
            let schema_id = if schema_name.eq_ignore_ascii_case(PG_CATALOG_SCHEMA) {
              PG_CATALOG_SCHEMA_ID
            } else {
              INFORMATION_SCHEMA_ID
            };
            return Ok((schema_id, String::from(name)));
          }
          continue;
        }
        if let Some(schema) = self.catalog.schema_by_name(db_id, &schema_name) {
          let schema_id = schema.schema_id;
          if self.catalog.table_by_name(schema_id, name).is_some()
            || self.catalog.view_by_name(schema_id, name).is_some()
          {
            return Ok((schema_id, String::from(name)));
          }
        }
      }
      Err(Error::UndefinedTable {
        name: String::from(name),
      })
    };
    match (D::NAMESPACE_MODEL, part_li) {
      (_, [name]) => {
        let (schema_id, name) = one(name)?;
        Ok((db_id, schema_id, name))
      }
      (NamespaceModel::TwoLevel, [schema, name]) => {
        if let Some(schema_id) = self.system_schema_id(schema, name)? {
          return Ok((db_id, schema_id, name.clone()));
        }
        // In a two-level namespace the database is the schema, so a qualified
        // name selects a database instead of a schema inside the current one.
        let current = fold_name::<D>(self.ctx.current_db_name.as_str());
        let db_id = if schema == &current {
          self.ctx.db_id
        } else {
          if !self.ctx.allow_cross_db {
            return Err(Error::CrossDatabase {
              name: part_li.join("."),
            });
          }
          self
            .catalog
            .database_by_name(schema)
            .ok_or_else(|| Error::UndefinedDatabase {
              name: String::from(schema.as_str()),
            })?
            .db_id
        };
        let schema_id = self.schema_id(db_id, schema)?;
        Ok((db_id, schema_id, name.clone()))
      }
      (NamespaceModel::TwoLevel, _) => Err(Error::Unsupported(
        "qualified name with more than two parts",
      )),
      (_, [schema, name]) => {
        if let Some(schema_id) = self.system_schema_id(schema, name)? {
          return Ok((db_id, schema_id, name.clone()));
        }
        let schema_id = self.schema_id(db_id, schema)?;
        Ok((db_id, schema_id, name.clone()))
      }
      (_, [db_name, schema, name]) => {
        if db_name != &fold_name::<D>(self.ctx.current_db_name.as_str()) && !self.ctx.allow_cross_db
        {
          return Err(Error::CrossDatabase {
            name: part_li.join("."),
          });
        }
        let db_id = if db_name == &fold_name::<D>(self.ctx.current_db_name.as_str()) {
          self.ctx.db_id
        } else {
          self
            .catalog
            .database_by_name(db_name)
            .ok_or_else(|| Error::UndefinedDatabase {
              name: String::from(db_name.as_str()),
            })?
            .db_id
        };
        let schema_id = self.schema_id(db_id, schema)?;
        Ok((db_id, schema_id, name.clone()))
      }
      _ => Err(Error::Unsupported(
        "qualified name with more than three parts",
      )),
    }
  }

  /// Resolves a qualified system relation to its synthesized schema id.
  fn system_schema_id(&self, schema: &str, name: &str) -> Result<Option<SchemaId>> {
    if !S::is_system_schema(schema) {
      return Ok(None);
    }
    if S::relation(schema, name).is_none() {
      return Err(Error::UndefinedTable {
        name: String::from(name),
      });
    }
    Ok(Some(if schema.eq_ignore_ascii_case(PG_CATALOG_SCHEMA) {
      PG_CATALOG_SCHEMA_ID
    } else {
      INFORMATION_SCHEMA_ID
    }))
  }

  fn schema_id(&self, db_id: DatabaseId, name: &str) -> Result<SchemaId> {
    self
      .catalog
      .schema_by_name(db_id, name)
      .map(|schema| schema.schema_id)
      .ok_or_else(|| Error::UndefinedSchema {
        schema: String::from(name),
      })
  }
}

/// Result type of an arithmetic operator over two operand types.
fn common_binary_type(left: SqlType, right: SqlType) -> SqlType {
  if left == right {
    return left;
  }
  if left == SqlType::Unknown {
    return right;
  }
  if right == SqlType::Unknown {
    return left;
  }
  if matches!(left, SqlType::Float4 | SqlType::Float8 | SqlType::Numeric)
    || matches!(right, SqlType::Float4 | SqlType::Float8 | SqlType::Numeric)
  {
    return SqlType::Float8;
  }
  if numeric_rank(left) >= numeric_rank(right) {
    left
  } else {
    right
  }
}

/// Width ordering of the integer families, used to widen mixed arithmetic.
const fn numeric_rank(ty: SqlType) -> u8 {
  match ty {
    SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Uint2 => 2,
    SqlType::Int4 | SqlType::Uint4 => 3,
    SqlType::Int8 | SqlType::Uint8 => 4,
    SqlType::Int128 | SqlType::Uint128 => 5,
    _ => 0,
  }
}

/// Implicit system columns exposed by a base-table scan in `D`.
fn system_col_li<D: SqlDialect>(table: &TableSnapshot) -> Vec<SystemColumn> {
  if D::KIND != EngineKind::Pg {
    return Vec::new();
  }
  [SystemColumn::TableOid, SystemColumn::Xmin]
    .into_iter()
    .filter(|sys| {
      let name = fold_name::<D>(sys.name());
      !table
        .active_col_li()
        .any(|col| fold_name::<D>(col.name.as_str()) == name)
    })
    .collect()
}

/// Row slot of the leading primary-key column, or zero without a primary key.
fn primary_key_slot(table: &TableSnapshot) -> u32 {
  for constraint in &table.meta.constraint_li {
    if constraint.kind != ConstraintKind::PrimaryKey {
      continue;
    }
    let Some(first) = constraint.col_li.first() else {
      continue;
    };
    if let Some(slot) = table.active_col_li().position(|col| col.col_id == *first) {
      return u32::try_from(slot).unwrap_or(u32::MAX);
    }
  }
  0
}

/// Folds one identifier with the dialect rules.
fn fold<D: SqlDialect>(ident: &anydb_sql_ir::Ident) -> String {
  let mut out = String::new();
  D::fold_ident(ident.as_str(), ident.quoted, &mut out);
  out
}

/// Folds a catalog or path spelling that was never quoted.
fn fold_name<D: SqlDialect>(name: &str) -> String {
  let mut out = String::new();
  D::fold_ident(name, false, &mut out);
  out
}

/// Alias used by a table source, defaulting to the relation name.
fn alias_of<D: SqlDialect>(alias: Option<&anydb_sql_ir::Ident>, table: &TableSnapshot) -> String {
  alias.map_or_else(|| fold_name::<D>(table.meta.name.as_str()), fold::<D>)
}

/// Output name derived from an expression when no alias is present.
fn output_name<D: SqlDialect>(expr: &IrExpr) -> String {
  match expr {
    IrExpr::Column { name, .. } => fold::<D>(name),
    IrExpr::FuncCall(call) => call
      .name
      .last()
      .map_or_else(|| String::from("?column?"), fold::<D>),
    _ => String::from("?column?"),
  }
}

/// Whether the shared infix operator yields a boolean predicate.
const fn is_predicate(op: BinaryOp) -> bool {
  matches!(
    op,
    BinaryOp::Eq
      | BinaryOp::NotEq
      | BinaryOp::Lt
      | BinaryOp::LtEq
      | BinaryOp::Gt
      | BinaryOp::GtEq
      | BinaryOp::IsDistinctFrom
      | BinaryOp::IsNotDistinctFrom
  )
}

/// Maps a shared infix operator to the executor operator.
const fn lower_binary_op(op: BinaryOp) -> PlanBinaryOp {
  match op {
    BinaryOp::Add => PlanBinaryOp::Add,
    BinaryOp::Sub => PlanBinaryOp::Sub,
    BinaryOp::Mul => PlanBinaryOp::Mul,
    BinaryOp::Div => PlanBinaryOp::Div,
    BinaryOp::Rem => PlanBinaryOp::Mod,
    BinaryOp::Concat => PlanBinaryOp::Concat,
    BinaryOp::Eq => PlanBinaryOp::Eq,
    BinaryOp::NotEq => PlanBinaryOp::Ne,
    BinaryOp::Lt => PlanBinaryOp::Lt,
    BinaryOp::LtEq => PlanBinaryOp::Le,
    BinaryOp::Gt => PlanBinaryOp::Gt,
    BinaryOp::GtEq => PlanBinaryOp::Ge,
    BinaryOp::BitAnd => PlanBinaryOp::BitAnd,
    BinaryOp::BitOr => PlanBinaryOp::BitOr,
    BinaryOp::BitXor => PlanBinaryOp::BitXor,
    BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => PlanBinaryOp::Eq,
    BinaryOp::And | BinaryOp::Or => PlanBinaryOp::Eq,
  }
}

mod expr;

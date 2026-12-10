//! `FROM` items, base scans, views, lock targets and value sources.

use anydb_base::{RoleScope, SqlType};
use anydb_catalog::ConstraintKind;
use anydb_expr::{CastContext, ExprId};
use anydb_parser::{
  AstArena, Expr, ExprAstId, FromItem, FromKind, Node, NodeId, NodeList, SetExpr, Stmt,
};
use anydb_plan::{
  Error, Result,
  catalog::{CatalogView, TableSnapshot, ViewMeta},
  ir::{PlanNode, ScanNode, SourceRef, SysViewScanNode, SystemColumn, ValuesNode, ViewScanNode},
};
use anydb_sql_ir::{JoinKind, PolicyCommand};
use anydb_sysview::is_tenant_scope_view;
use hipstr::LocalHipStr;

use super::{
  Binder, BodyOut, BoundColumn, FromOut, OutCol, RelationBinding, ResolvedRelation, Scope,
  common_type, name_text,
};

impl<C: CatalogView> Binder<'_, C> {
  // --- FROM ---------------------------------------------------------------

  pub(crate) fn bind_from_li(
    &mut self,
    arena: &AstArena<'_>,
    from_li: NodeList,
  ) -> Result<FromOut> {
    let slice = arena.list_slice(from_li);
    let Some(&first) = slice.first() else {
      let plan = self.make_node(PlanNode::SingleRow)?;
      return Ok(FromOut {
        plan,
        col_li: Vec::new(),
        relation_li: Vec::new(),
        lateral: false,
        uses_outer: false,
      });
    };
    let mut out = self.bind_from_node(arena, first)?;
    for &node_id in &slice[1..] {
      let lateral = from_is_lateral(arena, node_id);
      if lateral {
        self.push_scope(Scope {
          col_li: out.col_li.clone(),
          relation_li: out.relation_li.clone(),
          query_level: lateral_scope_level(arena, node_id, self.query_level),
        });
      }
      let right = self.bind_from_node(arena, node_id)?;
      if lateral {
        self.pop_scope()?;
      }
      out = self.join_from(arena, out, right, JoinKind::Cross, None)?;
    }
    Ok(out)
  }

  pub(crate) fn bind_from_node(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
  ) -> Result<FromOut> {
    self.check_stack()?;
    match arena.node(node_id) {
      Node::From(item) => self.bind_from_item(arena, item),
      Node::Join(join) => self.bind_join(arena, join),
      _ => Err(Error::Internal("FROM item node expected")),
    }
  }

  pub(super) fn bind_from_item(
    &mut self,
    arena: &AstArena<'_>,
    item: &FromItem<'_>,
  ) -> Result<FromOut> {
    let mut out = match &item.kind {
      FromKind::Relation(name_li) => self.bind_relation(arena, *name_li)?,
      FromKind::Subquery(stmt_id) => {
        let out = self.bind_query_stmt(arena, *stmt_id)?;
        let col_li = self.out_to_bound(&out.col_li);
        let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
        FromOut {
          plan: out.plan,
          col_li,
          relation_li: vec![RelationBinding {
            alias: String::from("subquery"),
            table_name: None,
            col_start: 0,
            col_len,
            table_id: None,
          }],
          lateral: false,
          uses_outer: out.uses_outer,
        }
      }
      FromKind::Join(join_id) => {
        let Node::Join(join) = arena.node(*join_id) else {
          return Err(Error::Internal("join node expected"));
        };
        self.bind_join(arena, join)?
      }
      FromKind::Values(node_id) => self.bind_value_row_from(arena, *node_id)?,
      FromKind::Paren(inner) => self.bind_from_node(arena, *inner)?,
      FromKind::Function(expr) if item.with_ordinality => {
        self.bind_table_func_from(arena, *expr, true)?
      }
      FromKind::Function(expr) => self.bind_table_func_from(arena, *expr, false)?,
      FromKind::RowsFrom(list) => self.bind_rows_from(arena, *list, item.with_ordinality)?,
    };
    // A single-column table function aliased without a column list names its
    // output column after the table alias, matching PostgreSQL.
    let single_col_tf =
      matches!(item.kind, FromKind::Function(_)) && !item.with_ordinality && out.col_li.len() == 1;
    self.apply_alias_with(&mut out, item.alias.as_ref(), arena);
    if single_col_tf
      && let Some(alias) = item.alias.as_ref()
      && alias.column_li.is_empty()
      && let Some(col) = out.col_li.first_mut()
    {
      col.name = LocalHipStr::from(alias.name.as_str());
    }
    let lateral = item.lateral || out.uses_outer;
    if lateral {
      let depth = 1;
      out.plan = self.make_node(PlanNode::Lateral {
        input: out.plan,
        depth,
      })?;
      out.lateral = true;
    }
    Ok(out)
  }

  pub(crate) fn bind_relation(
    &mut self,
    arena: &AstArena<'_>,
    name_li: NodeList,
  ) -> Result<FromOut> {
    let part_li = name_text(arena, name_li);
    if part_li.is_empty() {
      return Err(Error::UndefinedTable {
        name: String::new(),
      });
    }
    if part_li.len() == 1 {
      let name = part_li.first().copied().unwrap_or_default();
      if let Some((plan, col_li)) = self.lookup_cte(name) {
        let col_li = self.out_to_bound(&col_li);
        let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
        return Ok(FromOut {
          plan,
          col_li,
          relation_li: vec![RelationBinding {
            alias: String::from(name),
            table_name: None,
            col_start: 0,
            col_len,
            table_id: None,
          }],
          lateral: false,
          uses_outer: false,
        });
      }
    }
    let relation = self.resolve_relation(&part_li)?;
    match self.relation_of(&relation)? {
      ResolvedRelation::Table(table) => self.scan_table(table),
      ResolvedRelation::Virtual(table) => self.scan_sys_view(&table),
      ResolvedRelation::View(view) => self.scan_view(view),
    }
  }

  /// Name of a system or billing view a row-locking clause would lock.
  pub(super) fn virtual_lock_target(
    &self,
    arena: &AstArena<'_>,
    body: NodeId,
  ) -> Result<Option<LocalHipStr<'static>>> {
    match arena.node(body) {
      Node::SetExpr(SetExpr::Select(core)) => {
        for &item_id in arena.list_slice(core.from_li) {
          if let Some(name) = self.virtual_lock_from(arena, item_id)? {
            return Ok(Some(name));
          }
        }
        Ok(None)
      }
      Node::SetExpr(SetExpr::SetOp { left, right, .. }) => {
        if let Some(name) = self.virtual_lock_target(arena, *left)? {
          return Ok(Some(name));
        }
        self.virtual_lock_target(arena, *right)
      }
      Node::SetExpr(SetExpr::Paren { query, .. }) => match arena.stmt(*query) {
        Stmt::Select(select) => self.virtual_lock_target(arena, select.body),
        _ => Ok(None),
      },
      _ => Ok(None),
    }
  }

  /// Recurses into one `FROM` item looking for a virtual relation.
  pub(super) fn virtual_lock_from(
    &self,
    arena: &AstArena<'_>,
    node_id: NodeId,
  ) -> Result<Option<LocalHipStr<'static>>> {
    match arena.node(node_id) {
      Node::From(item) => match &item.kind {
        FromKind::Relation(name_li) => {
          let part_li = name_text(arena, *name_li);
          if part_li.is_empty() {
            return Ok(None);
          }
          // A CTE or another non-catalog source is not a virtual relation. The
          // locking check must not fail it before the main binder resolves it.
          let Ok(relation) = self.resolve_relation(&part_li) else {
            return Ok(None);
          };
          let Ok(resolved) = self.relation_of(&relation) else {
            return Ok(None);
          };
          match resolved {
            ResolvedRelation::Virtual(table) => Ok(Some(table.meta.name.clone())),
            ResolvedRelation::Table(_) | ResolvedRelation::View(_) => Ok(None),
          }
        }
        FromKind::Join(join_id) => {
          let Node::Join(join) = arena.node(*join_id) else {
            return Ok(None);
          };
          if let Some(name) = self.virtual_lock_from(arena, join.left)? {
            return Ok(Some(name));
          }
          self.virtual_lock_from(arena, join.right)
        }
        FromKind::Paren(inner) => self.virtual_lock_from(arena, *inner),
        FromKind::Subquery(stmt_id) => match arena.stmt(*stmt_id) {
          Stmt::Select(select) => self.virtual_lock_target(arena, select.body),
          _ => Ok(None),
        },
        FromKind::Function(_) | FromKind::Values(_) | FromKind::RowsFrom(_) => Ok(None),
      },
      Node::Join(join) => {
        if let Some(name) = self.virtual_lock_from(arena, join.left)? {
          return Ok(Some(name));
        }
        self.virtual_lock_from(arena, join.right)
      }
      _ => Ok(None),
    }
  }

  /// Rejects a tenant-wide metering view for a database-scoped role.
  pub(super) fn check_view_scope(&self, table: &TableSnapshot) -> Result<()> {
    if is_tenant_scope_view(table.meta.pg_oid)
      && matches!(self.role.scope, RoleScope::DatabaseScoped)
    {
      return Err(Error::InsufficientPrivilege {
        relation: table.meta.name.clone(),
        reason: "tenant-wide metering requires tenant administrator scope",
      });
    }
    Ok(())
  }

  pub(super) fn scan_table(&mut self, table: &TableSnapshot) -> Result<FromOut> {
    self.scan_relation(table, None)
  }

  pub(super) fn scan_sys_view(&mut self, table: &TableSnapshot) -> Result<FromOut> {
    self.check_view_scope(table)?;
    self.scan_relation(table, Some(table.meta.pg_oid))
  }

  pub(super) fn scan_relation(
    &mut self,
    table: &TableSnapshot,
    view_id: Option<u32>,
  ) -> Result<FromOut> {
    let mut col_li = Vec::with_capacity(table.meta.column_li.len() + 6);
    let mut slot = 0u32;
    for col in table.active_col_li() {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from(col.name.as_str())),
        sql_type: col.pg_type,
        typmod: col.typmod,
        nullable: !col.not_null,
        slot,
        hidden: false,
        system: false,
      });
      slot = slot.saturating_add(1);
    }
    let sys_col_li = if view_id.is_none() {
      vec![
        SystemColumn::TableOid,
        SystemColumn::Xmin,
        SystemColumn::Xmax,
        SystemColumn::Cmin,
        SystemColumn::Cmax,
        SystemColumn::Ctid,
      ]
    } else {
      Vec::new()
    };
    for sys in &sys_col_li {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from(sys.name())),
        sql_type: sys.sql_type(),
        typmod: -1,
        nullable: false,
        slot,
        hidden: false,
        system: true,
      });
      slot = slot.saturating_add(1);
    }
    let col_start = self.plan.mark_col_ref();
    for col in table.active_col_li() {
      self.plan.push_col_ref(col.col_id)?;
    }
    let col_range = self.plan.col_range_tail(col_start)?;
    let key_slot = table_key_slot(table);
    let filter = self.rls_using_pred(table, &col_li, PolicyCommand::Select)?;
    let has_rls = filter.is_some();
    self.plan.push_source(SourceRef {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
    });
    let plan = match view_id {
      Some(view_id) => self.make_node(PlanNode::SysViewScan(SysViewScanNode {
        view_id,
        scope: self.role.scope,
        db_filter: matches!(self.role.scope, RoleScope::DatabaseScoped).then_some(self.ctx.db_id),
        bucket_time_range: None,
        filter,
      }))?,
      None => self.make_node(PlanNode::Scan(Box::new(ScanNode {
        table_id: table.meta.table_id,
        schema_sig: table.meta.table_version,
        scope_id: table.meta.scope_id,
        col_li: col_range,
        key_slot,
        sys_col_li,
        filter,
        tier_policy: table.meta.tier_policy,
      })))?,
    };
    if has_rls {
      self.plan.mark_rls_scan(plan);
    }
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from(table.meta.name.as_str()),
        table_name: Some(String::from(table.meta.name.as_str())),
        col_start: 0,
        col_len,
        table_id: Some(table.meta.table_id),
      }],
      lateral: false,
      uses_outer: false,
    })
  }

  pub(super) fn scan_view(&mut self, view: &ViewMeta) -> Result<FromOut> {
    let mut col_li = Vec::with_capacity(view.col_li.len());
    let mut slot = 0u32;
    for col in &view.col_li {
      col_li.push(BoundColumn {
        name: LocalHipStr::from(String::from(col.name.as_str())),
        sql_type: col.sql_type,
        typmod: -1,
        nullable: col.nullable,
        slot,
        hidden: false,
        system: false,
      });
      slot = slot.saturating_add(1);
    }
    let plan = self.make_node(PlanNode::ViewScan(ViewScanNode {
      view_id: view.view_id,
      filter: None,
    }))?;
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from(view.name.as_str()),
        table_name: Some(String::from(view.name.as_str())),
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: false,
    })
  }

  pub(super) fn bind_value_row_from(
    &mut self,
    arena: &AstArena<'_>,
    node_id: NodeId,
  ) -> Result<FromOut> {
    let Node::SetExpr(SetExpr::Values { row_li, .. }) = arena.node(node_id) else {
      return Err(Error::Unsupported("VALUES row source"));
    };
    let body = self.bind_value_row(arena, *row_li)?;
    let col_li = self.out_to_bound(&body.col_li);
    let col_len = u32::try_from(col_li.len()).unwrap_or(u32::MAX);
    Ok(FromOut {
      plan: body.plan,
      col_li,
      relation_li: vec![RelationBinding {
        alias: String::from("value_source"),
        table_name: None,
        col_start: 0,
        col_len,
        table_id: None,
      }],
      lateral: false,
      uses_outer: body.uses_outer,
    })
  }

  pub(super) fn bind_value_row(
    &mut self,
    arena: &AstArena<'_>,
    row_li: NodeList,
  ) -> Result<BodyOut> {
    let mut row_expr_li: Vec<Vec<ExprId>> = Vec::new();
    for &row_id in arena.list_slice(row_li) {
      let mut value_li = Vec::new();
      match arena.node(row_id) {
        Node::Expr(Expr::Row { element_li, .. }) => {
          for &element in arena.list_slice(*element_li) {
            if matches!(arena.node(element), Node::Expr(_)) {
              value_li.push(self.bind_expr(arena, ExprAstId(element.0))?);
            }
          }
        }
        Node::Expr(_) => value_li.push(self.bind_expr(arena, ExprAstId(row_id.0))?),
        _ => {}
      }
      row_expr_li.push(value_li);
    }
    let col_len = row_expr_li.first().map_or(0, Vec::len);
    for row in &row_expr_li {
      if row.len() != col_len {
        return Err(Error::ColumnCount {
          expected: col_len,
          found: row.len(),
        });
      }
    }
    let mut common_li = Vec::with_capacity(col_len);
    for index in 0..col_len {
      let mut sql_type = SqlType::Unknown;
      for row in &row_expr_li {
        if let Some(&expr) = row.get(index) {
          sql_type = common_type(sql_type, self.ty_of(expr).sql_type)?;
        }
      }
      common_li.push(sql_type);
    }
    for row in &mut row_expr_li {
      for (index, expr) in row.iter_mut().enumerate() {
        if let Some(&sql_type) = common_li.get(index) {
          *expr = self.cast_expr(*expr, sql_type, CastContext::Implicit)?;
        }
      }
    }
    let start = self.plan.mark_expr_ref();
    for row in &row_expr_li {
      for expr in row {
        self.plan.push_expr_ref(*expr)?;
      }
    }
    let item_li = self.plan.range_tail(start)?;
    let plan = self.make_node(PlanNode::Values(ValuesNode {
      item_li,
      col_len: u32::try_from(col_len).unwrap_or(u32::MAX),
    }))?;
    let mut col_li = Vec::with_capacity(col_len);
    for index in 0..col_len {
      let name_id = self.make_name(&format!("column{}", index + 1))?;
      col_li.push(OutCol {
        name_id,
        sql_type: common_li.get(index).copied().unwrap_or(SqlType::Text),
        typmod: -1,
        nullable: true,
      });
    }
    Ok(BodyOut {
      plan,
      col_li,
      uses_outer: false,
    })
  }

  pub(crate) fn out_to_bound(&self, col_li: &[OutCol]) -> Vec<BoundColumn> {
    col_li
      .iter()
      .enumerate()
      .map(|(index, col)| BoundColumn {
        name: LocalHipStr::from(String::from(self.name_of(col.name_id))),
        sql_type: col.sql_type,
        typmod: col.typmod,
        nullable: col.nullable,
        slot: u32::try_from(index).unwrap_or(u32::MAX),
        hidden: false,
        system: false,
      })
      .collect()
  }
}

/// Row slot of the leading primary-key column, or `None` without a primary key.
pub(super) fn table_key_slot(table: &TableSnapshot) -> Option<u32> {
  let pk_id = table
    .meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .and_then(|constraint| constraint.col_li.first().copied());
  table
    .active_col_li()
    .enumerate()
    .find(|(_, col)| Some(col.col_id) == pk_id)
    .and_then(|(index, _)| u32::try_from(index).ok())
}

/// Query level recorded for the outer scope of one lateral FROM item.
///
/// A subquery enters a new query level while binding, so its enclosing scope
/// already sits one level below. A table function stays in the same level, so
/// its left-hand columns must be pushed one level down to become outer refs.
pub(super) fn lateral_scope_level(arena: &AstArena<'_>, node_id: NodeId, level: u32) -> u32 {
  if lateral_is_function(arena, node_id) {
    level.saturating_sub(1)
  } else {
    level
  }
}

/// Whether the top-level relational shape of a `FROM` item is a table function.
///
/// Parentheses and joins keep the same query level, so a function nested in
/// either still needs the left-hand scope pushed one level down.
fn lateral_is_function(arena: &AstArena<'_>, node_id: NodeId) -> bool {
  match arena.node(node_id) {
    Node::From(item) => match &item.kind {
      FromKind::Function(_) | FromKind::RowsFrom(_) => true,
      FromKind::Paren(inner) => lateral_is_function(arena, *inner),
      FromKind::Join(join_id) => matches!(
        arena.node(*join_id),
        Node::Join(join)
          if lateral_is_function(arena, join.left) || lateral_is_function(arena, join.right)
      ),
      _ => false,
    },
    Node::Join(join) => {
      lateral_is_function(arena, join.left) || lateral_is_function(arena, join.right)
    }
    _ => false,
  }
}

pub(super) fn from_is_lateral(arena: &AstArena<'_>, node_id: NodeId) -> bool {
  let mut pending_li = vec![node_id];
  while let Some(id) = pending_li.pop() {
    match arena.node(id) {
      Node::From(item) => {
        // A table function in `FROM` is implicitly `LATERAL`: it may reference
        // columns of preceding items without the keyword.
        if item.lateral || matches!(item.kind, FromKind::Function(_) | FromKind::RowsFrom(_)) {
          return true;
        }
        if let FromKind::Paren(inner) = &item.kind {
          pending_li.push(*inner);
        }
      }
      Node::Join(join) => {
        pending_li.push(join.left);
        pending_li.push(join.right);
      }
      _ => {}
    }
  }
  false
}

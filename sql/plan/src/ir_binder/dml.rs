//! INSERT, UPDATE, DELETE and RETURNING lowering.

use super::*;

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  pub(super) fn bind_insert(&mut self, insert: &InsertStmt) -> Result<SelectOut> {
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

  pub(super) fn bind_update(&mut self, update: &UpdateStmt) -> Result<SelectOut> {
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
      let col = col_by_name::<D>(&table, &name).ok_or_else(|| Error::UndefinedColumn { name })?;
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

  pub(super) fn bind_delete(&mut self, delete: &DeleteStmt) -> Result<SelectOut> {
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

  pub(super) fn bind_merge(&mut self, merge: &MergeStmt) -> Result<SelectOut> {
    if merge.with.is_some() {
      return Err(Error::Unsupported("WITH clause over the generic binder"));
    }
    let table = self.resolve_base_table(&merge.target.name)?;
    let alias = alias_of::<D>(merge.target.alias.as_ref(), &table);
    let target_scope = self.scope_of_table(&table, alias.clone());
    let source_item = match &merge.source {
      MergeSource::Table(TableRef { name, alias }) => FromItem::Table {
        name: name.clone(),
        alias: alias.clone(),
      },
      MergeSource::Subquery { query, alias } => FromItem::Subquery {
        query: query.clone(),
        alias: Some(alias.clone()),
      },
    };
    let (source, source_scope) = self.bind_from_li(&[source_item])?;
    let mut combined = target_scope;
    let offset = combined.width();
    combined.append(&source_scope, offset);
    let (on, _) = self.lower_expr(&merge.on, &combined)?;
    let when_start = self.plan.mark_merge_when();
    for when in &merge.when_li {
      self.bind_merge_when(&table, when, &combined, &source_scope)?;
    }
    let when_li = self.plan.merge_range_tail(when_start)?;
    let (returning_li, out_li) = self.bind_returning(&table, alias, &merge.returning_li)?;
    self.plan.push_source(SourceRef {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
    });
    let fk_li = self.bind_fk_li(&table)?;
    let node = self.plan.push_node(PlanNode::Merge(Box::new(MergeNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      scope_id: table.meta.scope_id,
      source,
      on,
      using_filter: None,
      when_li,
      returning_li,
      returning_old_new: None,
      fk_li,
    })))?;
    Ok(SelectOut {
      plan: node,
      col_li: out_li,
    })
  }

  fn bind_merge_when(
    &mut self,
    table: &TableSnapshot,
    when: &MergeWhen,
    scope: &Scope,
    source_scope: &Scope,
  ) -> Result<()> {
    let condition = match &when.condition {
      Some(expr) => Some(self.lower_expr(expr, scope)?.0),
      None => None,
    };
    let action = match &when.action {
      MergeAction::DoNothing => MergeActionPlan::Nothing,
      MergeAction::Delete => MergeActionPlan::Delete,
      MergeAction::Update { set_li } => {
        let start = self.plan.mark_assignment();
        for assignment in set_li {
          let name = fold::<D>(&assignment.target);
          let col =
            col_by_name::<D>(table, &name).ok_or_else(|| Error::UndefinedColumn { name })?;
          let (value, _) = self.lower_expr(&assignment.value, scope)?;
          self.plan.push_assignment(Assignment {
            col_id: col.col_id,
            value,
          })?;
        }
        MergeActionPlan::Update {
          assignment_li: self.plan.assignment_range_tail(start)?,
        }
      }
      MergeAction::Insert {
        column_li,
        value_li,
      } => {
        let col_start = self.plan.mark_col_ref();
        if column_li.is_empty() {
          for col in table.active_col_li() {
            self.plan.push_col_ref(col.col_id)?;
          }
        } else {
          for ident in column_li {
            let name = fold::<D>(ident);
            let col =
              col_by_name::<D>(table, &name).ok_or_else(|| Error::UndefinedColumn { name })?;
            self.plan.push_col_ref(col.col_id)?;
          }
        }
        let col_range = self.plan.col_range_tail(col_start)?;
        let value_start = self.plan.mark_expr_ref();
        // `INSERT` values read the source row; the executor evaluates them
        // against the source side even when the target row is absent.
        for expr in value_li {
          let (id, _) = self.lower_expr(expr, source_scope)?;
          self.plan.push_expr_ref(id)?;
        }
        MergeActionPlan::Insert {
          col_li: col_range,
          value_li: self.plan.range_tail(value_start)?,
        }
      }
    };
    self.plan.push_merge_when(MergeWhenPlan {
      matched: when.match_kind,
      condition,
      using_filter: None,
      check: None,
      action,
    })?;
    Ok(())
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
      let col = col_by_name::<D>(table, &name).ok_or_else(|| Error::UndefinedColumn { name })?;
      out.push(col.col_id);
    }
    Ok(out)
  }

  // --- FROM and scopes ----------------------------------------------------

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
      let Some(referenced) = catalog_table::<C, D>(self.catalog, schema_id, fk.ref_table.as_str())
      else {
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
}

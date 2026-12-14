//! INSERT, UPDATE, DELETE and RETURNING lowering.

use super::{
  conflict::rewrite_values,
  oracle::{
    collect_sequence_call_li_of_exprs, collect_sequence_call_of_expr, is_oracle, split_rownum_where,
  },
  *,
};

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  pub(super) fn bind_insert(&mut self, insert: &InsertStmt) -> Result<SelectOut> {
    if insert.with.is_some() {
      return Err(Error::Unsupported("WITH clause over the generic binder"));
    }
    let table = self.resolve_base_table(&insert.table)?;
    let target_col_li = if insert.column_li.is_empty() {
      table.active_col_li().map(|col| col.col_id).collect()
    } else {
      self.target_column_li(&table, &insert.column_li)?
    };
    let target_cnt = target_col_li.len();
    let alias = alias_of::<D>(insert.alias.as_ref(), &table);
    let col_start = self.plan.mark_col_ref();
    for col in &target_col_li {
      self.plan.push_col_ref(*col)?;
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
        for row in row_li {
          if row.len() != target_cnt {
            return Err(Error::ColumnCount {
              expected: target_cnt,
              found: row.len(),
            });
          }
        }
        if is_oracle::<D>() && self.row_list_has_sequence(row_li) {
          // A sequence call must produce a fresh value for every source row.
          // The expression-list form cannot carry that, so the rows become a
          // union of single-row plans, each with its own sequence projection.
          (Some(self.bind_row_list_plan(row_li)?), 0..0, 0)
        } else {
          let start = self.plan.mark_expr_ref();
          for row in row_li {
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
      }
      InsertSource::DefaultRow => (Some(self.plan.push_node(PlanNode::SingleRow)?), 0..0, 0),
    };
    let (returning_li, out_li) =
      self.bind_returning(&table, alias.clone(), &insert.returning_li)?;
    self.check_returning_into(insert.returning_li.len(), &insert.returning_into_li)?;
    let on_conflict = match &insert.on_conflict {
      Some(clause) => Some(self.bind_conflict(&table, &alias, &target_col_li, clause)?),
      None => None,
    };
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
      returning_into_li: insert.returning_into_li.clone(),
      returning_old_new: None,
      deferred_auto_id_li: Vec::new(),
      on_conflict,
      sys_col_li: Vec::new(),
      fk_li,
    })))?;
    Ok(SelectOut {
      plan: node,
      col_li: out_li,
    })
  }

  /// Lowers one `ON CONFLICT` / `ON DUPLICATE KEY UPDATE` clause.
  ///
  /// The executor evaluates conflict actions against `existing || proposed`,
  /// where both rows follow the table's physical `full_projection` layout.
  /// Existing columns are therefore bound at their declaration slot and
  /// `VALUES(col)` is rewritten to the proposed slot at
  /// `full_row_width + column_position`, which an online `ADD COLUMN` in
  /// flight cannot shift. The proposed name set stays narrowed to the public
  /// active columns plus the hidden primary key, so `VALUES(col)` over a
  /// column that is not public yet reports [`Error::UndefinedColumn`] while
  /// its slot still holds the executor's layout position.
  fn bind_conflict(
    &mut self,
    table: &TableSnapshot,
    alias: &str,
    _target_col_li: &[ColId],
    clause: &IrConflictClause,
  ) -> Result<OnConflictPlan> {
    let (existing, proposed) = self.conflict_scope_li(table, alias.to_owned())?;
    let mut combined = existing;
    combined.append(&proposed, 0);
    let set_start = self.plan.mark_assignment();
    let action = match &clause.action {
      IrConflictAction::DoNothing => PlanConflictAction::Nothing,
      IrConflictAction::DoUpdate {
        set_li,
        where_clause,
      } => {
        for assignment in set_li {
          let name = fold::<D>(&assignment.target);
          let col = col_by_name::<D>(table, &name).ok_or_else(|| Error::UndefinedColumn {
            name: name.into_boxed_str(),
          })?;
          let rewritten = rewrite_values::<D>(&assignment.value, &proposed);
          let (value, _) = self.lower_expr(&rewritten, &combined)?;
          self.plan.push_assignment(Assignment {
            col_id: col.col_id,
            value,
          })?;
        }
        let where_clause = where_clause
          .as_deref()
          .map(|expr| {
            let rewritten = rewrite_values::<D>(expr, &proposed);
            self.lower_expr(&rewritten, &combined).map(|(id, _)| id)
          })
          .transpose()?;
        PlanConflictAction::Update {
          set_li: self.plan.assignment_range_tail(set_start)?,
          where_clause,
        }
      }
    };
    let target_start = self.plan.mark_col_ref();
    let target_where = match &clause.target {
      IrConflictTarget::ColumnList {
        column_li,
        where_clause,
      } => {
        for ident in column_li {
          let name = fold::<D>(ident);
          let col = col_by_name::<D>(table, &name).ok_or_else(|| Error::UndefinedColumn {
            name: name.into_boxed_str(),
          })?;
          self.plan.push_col_ref(col.col_id)?;
        }
        where_clause
          .as_deref()
          .map(|expr| self.lower_expr(expr, &combined).map(|(id, _)| id))
          .transpose()?
      }
      IrConflictTarget::Constraint(constraint) => {
        for col_id in self.arbiter_col_li(table, constraint)? {
          self.plan.push_col_ref(col_id)?;
        }
        None
      }
      IrConflictTarget::Any => None,
    };
    Ok(OnConflictPlan {
      target_li: self.plan.col_range_tail(target_start)?,
      arbiter_index_li: Vec::new(),
      where_clause: target_where,
      using_filter: None,
      check: None,
      action,
      required_priv: PrivFlag::NONE,
    })
  }

  /// Resolves one `ON CONFLICT ON CONSTRAINT` name to its arbiter columns.
  fn arbiter_col_li(&self, table: &TableSnapshot, constraint: &Ident) -> Result<Vec<ColId>> {
    let name = fold::<D>(constraint);
    let meta = table
      .meta
      .constraint_li
      .iter()
      .find(|meta| meta.name.as_str() == name)
      .ok_or_else(|| {
        Error::ConstraintNotFound(Box::new(ConstraintNotFoundError {
          name: name.clone().into_boxed_str(),
          table: table.meta.name.as_str().into(),
        }))
      })?;
    if !matches!(
      meta.kind,
      ConstraintKind::PrimaryKey | ConstraintKind::Unique
    ) {
      return Err(Error::Unsupported(
        "conflict arbiter over a non-unique constraint",
      ));
    }
    Ok(meta.col_li.clone())
  }

  /// Whether any `VALUES` row calls a sequence pseudocolumn.
  fn row_list_has_sequence(&self, row_li: &[Vec<IrExpr>]) -> bool {
    row_li
      .iter()
      .any(|row| !collect_sequence_call_li_of_exprs(row.iter()).is_empty())
  }

  /// Lowers a `VALUES` row list containing sequence calls into one plan.
  ///
  /// Each row is projected from its own sequence carrier so a multi-row insert
  /// advances the sequence once per row instead of once per statement.
  fn bind_row_list_plan(&mut self, row_li: &[Vec<IrExpr>]) -> Result<PlanId> {
    let mut combined = None;
    for row in row_li {
      let base = self.plan.push_node(PlanNode::SingleRow)?;
      let call_li = collect_sequence_call_li_of_exprs(row.iter());
      let previous = self.seq_slot.take();
      let input = if call_li.is_empty() {
        base
      } else {
        let carrier = self.plan.push_node(PlanNode::Lateral {
          input: base,
          depth: 0,
        })?;
        let meta_li = self.sequence_meta_li(&call_li);
        self.plan.push_sequence(
          carrier,
          SequencePlan {
            input: base,
            call_li: call_li.clone(),
            meta_li,
          },
        );
        self.seq_slot = Some(SequenceSlot {
          base: 0,
          call_li,
          cursor: 0,
        });
        carrier
      };
      let item_start = self.plan.mark_project_item();
      for expr in row {
        let (id, _) = self.lower_expr(expr, &Scope::default())?;
        let name_id = self.plan.push_name("?column?")?;
        self
          .plan
          .push_project_item(ProjectItem { expr: id, name_id })?;
      }
      self.seq_slot = previous;
      let item_li = self.plan.project_range_tail(item_start)?;
      let projected = self.plan.push_node(PlanNode::Project { input, item_li })?;
      combined = Some(match combined {
        Some(left) => self.plan.push_node(PlanNode::SetOp {
          op: SetOpKind::Union,
          all: true,
          left,
          right: projected,
        })?,
        None => projected,
      });
    }
    combined.ok_or(Error::Internal("empty insert row list"))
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
    self.check_returning_into(update.returning_li.len(), &update.returning_into_li)?;
    let scope = self.scope_of_table(&table, alias);
    let oracle = is_oracle::<D>();
    let base = scope.width();
    let (where_clause, rownum_limit) = if oracle {
      let (residual, _, bound) = split_rownum_where(update.where_clause.as_deref().cloned())?;
      let limit = if bound.impossible {
        Some(0)
      } else {
        bound.limit
      };
      (residual, limit)
    } else {
      (update.where_clause.as_deref().cloned(), None)
    };
    let call_li = if oracle {
      let mut out = Vec::new();
      for assignment in &update.set_li {
        collect_sequence_call_of_expr(&assignment.value, &mut out);
      }
      if let Some(expr) = &where_clause {
        collect_sequence_call_of_expr(expr, &mut out);
      }
      out
    } else {
      Vec::new()
    };
    let previous = self.seq_slot.take();
    if !call_li.is_empty() {
      self.seq_slot = Some(SequenceSlot {
        base,
        call_li: call_li.clone(),
        cursor: 0,
      });
    }
    let assign_start = self.plan.mark_assignment();
    for assignment in &update.set_li {
      let name = fold::<D>(&assignment.target);
      let col = col_by_name::<D>(&table, &name).ok_or_else(|| Error::UndefinedColumn {
        name: name.into_boxed_str(),
      })?;
      let (value, _) = self.lower_expr(&assignment.value, &scope)?;
      self.plan.push_assignment(Assignment {
        col_id: col.col_id,
        value,
      })?;
    }
    let assignment_li = self.plan.assignment_range_tail(assign_start)?;
    let filter = match &where_clause {
      Some(expr) => Some(self.lower_expr(expr, &scope)?.0),
      None => None,
    };
    self.seq_slot = previous;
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
      returning_into_li: update.returning_into_li.clone(),
      returning_old_new: None,
      sys_col_li: Vec::new(),
      fk_li,
    })))?;
    if !call_li.is_empty() {
      self
        .plan
        .push_dml_sequence(node, DmlSequencePlan { base, call_li });
    }
    if let Some(limit) = rownum_limit {
      self.plan.push_dml_rownum_limit(node, limit);
    }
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
    self.check_returning_into(delete.returning_li.len(), &delete.returning_into_li)?;
    let scope = self.scope_of_table(&table, alias);
    let oracle = is_oracle::<D>();
    let base = scope.width();
    let (where_clause, rownum_limit) = if oracle {
      let (residual, _, bound) = split_rownum_where(delete.where_clause.as_deref().cloned())?;
      let limit = if bound.impossible {
        Some(0)
      } else {
        bound.limit
      };
      (residual, limit)
    } else {
      (delete.where_clause.as_deref().cloned(), None)
    };
    let call_li = match (&where_clause, oracle) {
      (Some(expr), true) => {
        let mut out = Vec::new();
        collect_sequence_call_of_expr(expr, &mut out);
        out
      }
      _ => Vec::new(),
    };
    let previous = self.seq_slot.take();
    if !call_li.is_empty() {
      self.seq_slot = Some(SequenceSlot {
        base,
        call_li: call_li.clone(),
        cursor: 0,
      });
    }
    let filter = match &where_clause {
      Some(expr) => Some(self.lower_expr(expr, &scope)?.0),
      None => None,
    };
    self.seq_slot = previous;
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
      returning_into_li: delete.returning_into_li.clone(),
      returning_old_new: None,
      sys_col_li: Vec::new(),
      fk_li,
    })))?;
    if !call_li.is_empty() {
      self
        .plan
        .push_dml_sequence(node, DmlSequencePlan { base, call_li });
    }
    if let Some(limit) = rownum_limit {
      self.plan.push_dml_rownum_limit(node, limit);
    }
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
    let oracle = is_oracle::<D>();
    let call_li = if oracle {
      let mut out = Vec::new();
      collect_sequence_call_of_expr(&merge.on, &mut out);
      for when in &merge.when_li {
        if let Some(condition) = &when.condition {
          collect_sequence_call_of_expr(condition, &mut out);
        }
        match &when.action {
          MergeAction::Update {
            set_li,
            delete_where,
          } => {
            for assignment in set_li {
              collect_sequence_call_of_expr(&assignment.value, &mut out);
            }
            if let Some(delete_where) = delete_where {
              collect_sequence_call_of_expr(delete_where, &mut out);
            }
          }
          MergeAction::Insert { value_li, .. } => {
            out.extend(collect_sequence_call_li_of_exprs(value_li.iter()));
          }
          MergeAction::Delete | MergeAction::DoNothing => {}
        }
      }
      out
    } else {
      Vec::new()
    };
    let previous = self.seq_slot.take();
    if !call_li.is_empty() {
      self.seq_slot = Some(SequenceSlot {
        base: combined.width(),
        call_li: call_li.clone(),
        cursor: 0,
      });
    }
    let (on, _) = self.lower_expr(&merge.on, &combined)?;
    let when_start = self.plan.mark_merge_when();
    let mut delete_expr_li = Vec::with_capacity(merge.when_li.len());
    for when in &merge.when_li {
      delete_expr_li.push(self.bind_merge_when(&table, when, &combined)?);
    }
    self.seq_slot = previous;
    let when_li = self.plan.merge_range_tail(when_start)?;
    let (returning_li, out_li) = self.bind_returning(&table, alias, &merge.returning_li)?;
    self.check_returning_into(merge.returning_li.len(), &merge.returning_into_li)?;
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
      returning_into_li: merge.returning_into_li.clone(),
      returning_old_new: None,
      sys_col_li: Vec::new(),
      fk_li,
    })))?;
    for (index, delete_where) in delete_expr_li.into_iter().enumerate() {
      if let Some(expr) = delete_where {
        let index =
          u32::try_from(index).map_err(|_| Error::Internal("MERGE arm count exceeds u32"))?;
        self.plan.push_merge_delete_where(node, index, expr);
      }
    }
    if !call_li.is_empty() {
      self.plan.push_dml_sequence(
        node,
        DmlSequencePlan {
          base: combined.width(),
          call_li,
        },
      );
    }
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
  ) -> Result<Option<ExprId>> {
    let condition = match &when.condition {
      Some(expr) => Some(self.lower_expr(expr, scope)?.0),
      None => None,
    };
    let mut delete_where = None;
    let action = match &when.action {
      MergeAction::DoNothing => MergeActionPlan::Nothing,
      MergeAction::Delete => MergeActionPlan::Delete,
      MergeAction::Update {
        set_li,
        delete_where: update_delete_where,
      } => {
        let start = self.plan.mark_assignment();
        for assignment in set_li {
          let name = fold::<D>(&assignment.target);
          let col = col_by_name::<D>(table, &name).ok_or_else(|| Error::UndefinedColumn {
            name: name.into_boxed_str(),
          })?;
          let (value, _) = self.lower_expr(&assignment.value, scope)?;
          self.plan.push_assignment(Assignment {
            col_id: col.col_id,
            value,
          })?;
        }
        if let Some(predicate) = update_delete_where {
          // Evaluated on `updated target ++ source`, which is exactly the
          // `combined` slot layout the executor rebuilds after the update.
          delete_where = Some(self.lower_expr(predicate, scope)?.0);
        }
        MergeActionPlan::Update {
          assignment_li: self.plan.assignment_range_tail(start)?,
        }
      }
      MergeAction::Insert {
        column_li,
        value_li,
      } => {
        let target_col_cnt = if column_li.is_empty() {
          table.active_col_li().count()
        } else {
          column_li.len()
        };
        if value_li.len() != target_col_cnt {
          return Err(Error::ColumnCount {
            expected: target_col_cnt,
            found: value_li.len(),
          });
        }
        let col_start = self.plan.mark_col_ref();
        if column_li.is_empty() {
          for col in table.active_col_li() {
            self.plan.push_col_ref(col.col_id)?;
          }
        } else {
          for ident in column_li {
            let name = fold::<D>(ident);
            let col = col_by_name::<D>(table, &name).ok_or_else(|| Error::UndefinedColumn {
              name: name.into_boxed_str(),
            })?;
            self.plan.push_col_ref(col.col_id)?;
          }
        }
        let col_range = self.plan.col_range_tail(col_start)?;
        let value_start = self.plan.mark_expr_ref();
        // `INSERT` values read the source columns at their `combined` offset,
        // the same layout `condition` uses and the executor rebuilds by padding
        // an absent target with NULLs.
        for expr in value_li {
          let (id, _) = self.lower_expr(expr, scope)?;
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
    Ok(delete_where)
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

  /// Rejects a `RETURNING ... INTO` clause whose bind count differs from the
  /// number of returned expressions.
  fn check_returning_into(&self, item_cnt: usize, bind_li: &[ParamRef]) -> Result<()> {
    if !bind_li.is_empty() && bind_li.len() != item_cnt {
      return Err(Error::ReturningIntoCount {
        items: item_cnt,
        binds: bind_li.len(),
      });
    }
    Ok(())
  }

  fn target_column_li(
    &mut self,
    table: &TableSnapshot,
    column_li: &[anydb_sql_ir::Ident],
  ) -> Result<Vec<anydb_base::ColId>> {
    let mut out = Vec::with_capacity(column_li.len());
    for ident in column_li {
      let name = fold::<D>(ident);
      let col = col_by_name::<D>(table, &name).ok_or_else(|| Error::UndefinedColumn {
        name: name.into_boxed_str(),
      })?;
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

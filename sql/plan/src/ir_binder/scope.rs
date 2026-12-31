//! Query scopes, FROM resolution and target-list projection.

use super::{conflict::synthetic_values_name, *};

/// Column visible to name resolution while binding one query.
#[derive(Clone)]
pub(super) struct ScopeCol {
  pub(super) name: String,
  pub(super) alias: String,
  pub(super) slot: u32,
  pub(super) sql_type: SqlType,
  pub(super) nullable: bool,
  /// Hidden from unqualified lookup (for example a `USING` duplicate).
  pub(super) hidden: bool,
  /// Hidden from `*` and `alias.*` expansion, but still addressable by name.
  pub(super) star_hidden: bool,
}

/// One query scope.
#[derive(Clone, Default)]
pub(super) struct Scope {
  col_li: Vec<ScopeCol>,
}

impl Scope {
  /// Width of one row in slots.
  pub(super) fn width(&self) -> u32 {
    self
      .col_li
      .iter()
      .map(|col| col.slot.saturating_add(1))
      .max()
      .unwrap_or(0)
  }

  /// Appends one pseudo column that only qualified or explicit lookup sees.
  pub(super) fn push_hidden(&mut self, name: &str, slot: u32, sql_type: SqlType) {
    self.col_li.push(ScopeCol {
      name: name.into(),
      alias: String::new(),
      slot,
      sql_type,
      nullable: true,
      hidden: false,
      star_hidden: true,
    });
  }

  /// Appends one hidden-from-`*` slot used by a proposed conflict row.
  ///
  /// `name_visible` keeps every slot encoded for the executor-facing
  /// `full_projection` layout while excluding the slot from name resolution.
  pub(super) fn push_conflict_slot(
    &mut self,
    name: &str,
    slot: u32,
    sql_type: SqlType,
    nullable: bool,
    name_visible: bool,
  ) {
    self.col_li.push(ScopeCol {
      name: name.into(),
      alias: String::new(),
      slot,
      sql_type,
      nullable,
      hidden: !name_visible,
      star_hidden: true,
    });
  }

  /// Whether `name` is addressable by unqualified lookup in this scope.
  ///
  /// A column hidden from unqualified lookup does not count, mirroring
  /// [`Scope::resolve`], so callers cannot mistake an encoded-only slot for an
  /// addressable name.
  pub(super) fn has_name(&self, name: &str) -> bool {
    self
      .col_li
      .iter()
      .any(|col| !col.hidden && col.name.eq_ignore_ascii_case(name))
  }

  /// Appends `right` after shifting every slot by `offset`.
  pub(super) fn append(&mut self, right: &Scope, offset: u32) {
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
  ///
  /// The column name follows the dialect's column case rule while the
  /// qualifier is a table alias and follows the table case rule, so a
  /// MariaDB `T.a` and a `T.*` expansion agree on the same alias spelling.
  pub(super) fn resolve(
    &self,
    qualifier_li: &[String],
    name: &str,
    column_case_sensitive: bool,
    alias_case_sensitive: bool,
  ) -> Result<&ScopeCol> {
    let mut found = None;
    for col in &self.col_li {
      if !ident_eq(column_case_sensitive, &col.name, name) {
        continue;
      }
      if qualifier_li.is_empty() {
        if col.hidden {
          continue;
        }
      } else if !qualifier_li
        .last()
        .is_some_and(|qualifier| ident_eq(alias_case_sensitive, qualifier, col.alias.as_str()))
      {
        continue;
      }
      if found.is_some() {
        return Err(Error::AmbiguousColumn { name: name.into() });
      }
      found = Some(col);
    }
    found.ok_or_else(|| Error::UndefinedColumn { name: name.into() })
  }
}
impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  /// Builds the output-scope mapping used to bind `ORDER BY` after `Project`.
  pub(super) fn output_scope(&self, col_li: &[OutputCol]) -> Result<Scope> {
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
      let slot =
        u32::try_from(slot).map_err(|_| Error::Internal("projection width exceeds u32"))?;
      scope.col_li.push(ScopeCol {
        name,
        alias: String::new(),
        slot,
        sql_type: col.sql_type,
        nullable: col.nullable,
        hidden: false,
        star_hidden: false,
      });
    }
    Ok(scope)
  }

  pub(super) fn bind_from_li(&mut self, from_li: &[FromItem]) -> Result<(PlanId, Scope)> {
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
          let slot =
            u32::try_from(slot).map_err(|_| Error::Internal("projection width exceeds u32"))?;
          scope.col_li.push(ScopeCol {
            name,
            alias: alias.clone(),
            slot,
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
            let col = scope.resolve(
              &[],
              &name,
              D::COLUMN_CASE_SENSITIVE,
              D::TABLE_CASE_SENSITIVE,
            )?;
            (col.slot, col.sql_type, col.nullable)
          };
          let (right_slot, right_ty, right_nullable) = {
            let col = right_scope.resolve(
              &[],
              &name,
              D::COLUMN_CASE_SENSITIVE,
              D::TABLE_CASE_SENSITIVE,
            )?;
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
          if using_li
            .iter()
            .any(|ident| ident_eq(D::COLUMN_CASE_SENSITIVE, &fold::<D>(ident), &col.name))
          {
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

  pub(super) fn scope_of_table(&self, table: &TableSnapshot, alias: String) -> Scope {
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
    // Hidden row-identifier columns are addressable for data-modification
    // statements but never appear in `*` expansion.
    for col in hidden_pk_col_li::<D>(table) {
      scope.col_li.push(ScopeCol {
        name: fold_name::<D>(col.name.as_str()),
        alias: alias.clone(),
        slot,
        sql_type: col.pg_type,
        nullable: false,
        hidden: false,
        star_hidden: true,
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

  /// Builds the `existing || proposed` scope pair of one conflict clause.
  ///
  /// The executor decodes the locked row and the proposed insert row with
  /// `full_projection`, so every non-dropped column keeps its declaration
  /// position. The proposed scope therefore keeps encoding the full
  /// `!dropped` slot layout even while an online `ADD COLUMN` backfill is in
  /// flight, while its name-resolution set stays narrowed to the public
  /// active columns plus the hidden primary key, mirroring the existing row:
  /// MariaDB reports an unknown column when `VALUES(col)` names a column
  /// that is not public yet, so a `WriteOnly` / `WriteReorg` / `DeleteOnly`
  /// reference fails with [`Error::UndefinedColumn`] instead of silently
  /// reading the maintained placeholder. The implicit `_rowid` of a table
  /// without a user primary key belongs to the hidden primary key and stays
  /// readable by name on both rows, matching the plain table scope of
  /// data-modification statements.
  pub(super) fn conflict_scope_li(
    &self,
    table: &TableSnapshot,
    alias: String,
  ) -> Result<(Scope, Scope)> {
    let full_width = table
      .meta
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .count();
    let Ok(full_width) = u32::try_from(full_width) else {
      return Err(Error::Internal("table width exceeds u32"));
    };
    table.meta.pk_col_li()?;
    let hidden_pk = hidden_pk_col_li::<D>(table);
    let mut existing = Scope::default();
    let mut proposed = Scope::default();
    let mut slot = 0u32;
    for col in table.meta.column_li.iter().filter(|col| !col.dropped) {
      let physical = slot;
      slot = slot.saturating_add(1);
      let name = fold_name::<D>(col.name.as_str());
      let values_name = synthetic_values_name::<D>(&name);
      // Public active columns and the hidden primary key own their name on
      // both rows; every other column keeps only its slot.
      let name_visible =
        col.state.is_public() || hidden_pk.iter().any(|pk| pk.col_id == col.col_id);
      if col.state.is_public() {
        existing.col_li.push(ScopeCol {
          name,
          alias: alias.clone(),
          slot: physical,
          sql_type: col.pg_type,
          nullable: !col.not_null,
          hidden: false,
          star_hidden: false,
        });
      } else if name_visible {
        existing.col_li.push(ScopeCol {
          name,
          alias: alias.clone(),
          slot: physical,
          sql_type: col.pg_type,
          nullable: false,
          hidden: false,
          star_hidden: true,
        });
      }
      proposed.push_conflict_slot(
        &values_name,
        full_width.saturating_add(physical),
        col.pg_type,
        !col.not_null,
        name_visible,
      );
    }
    Ok((existing, proposed))
  }

  /// Validates the database and schema qualifiers in front of one table
  /// alias, mirroring relation resolution.
  ///
  /// `db.t.col`, `schema.t.col` and `db.schema.t.col` must name the current
  /// database and an existing schema level by level; a dialect system schema
  /// such as `information_schema` or `pg_catalog` is accepted in the schema
  /// position, and the trailing alias is matched against the visible scopes
  /// by [`Scope::resolve`].
  pub(super) fn validate_qualifier_li(&self, qualifier_li: &[String]) -> Result<()> {
    let Some(alias_end) = qualifier_li.len().checked_sub(1) else {
      return Ok(());
    };
    match &qualifier_li[..alias_end] {
      [] => Ok(()),
      [db_or_schema] => match D::NAMESPACE_MODEL {
        NamespaceModel::TwoLevel if S::system_schema_of(db_or_schema).is_some() => Ok(()),
        NamespaceModel::TwoLevel => self
          .validate_db_name(qualifier_li, db_or_schema)
          .map(|_| ()),
        _ => self.validate_schema_name(self.ctx.db_id, db_or_schema),
      },
      [db_name, schema] => {
        let db_id = self.validate_db_name(qualifier_li, db_name)?;
        self.validate_schema_name(db_id, schema)
      }
      _ => Err(Error::Unsupported(
        "qualified name with more than three parts",
      )),
    }
  }

  /// Resolves one leading database qualifier to its identifier.
  fn validate_db_name(&self, qualifier_li: &[String], db_name: &str) -> Result<DatabaseId> {
    let current = fold_name::<D>(self.ctx.current_db_name.as_str());
    if db_name == current {
      return Ok(self.ctx.db_id);
    }
    if !self.ctx.allow_cross_db {
      return Err(Error::CrossDatabase {
        name: qualifier_li.join(".").into_boxed_str(),
      });
    }
    self
      .catalog
      .database_by_name(db_name)
      .map(|database| database.db_id)
      .ok_or_else(|| Error::UndefinedDatabase {
        name: db_name.into(),
      })
  }

  /// Resolves one schema qualifier, accepting the dialect's system schema.
  fn validate_schema_name(&self, db_id: DatabaseId, schema: &str) -> Result<()> {
    if S::system_schema_of(schema).is_some() || self.catalog.schema_by_name(db_id, schema).is_some()
    {
      return Ok(());
    }
    Err(Error::UndefinedSchema {
      schema: schema.into(),
    })
  }

  pub(super) fn bind_target_li(
    &mut self,
    item_li: &[SelectItem],
    scope: &Scope,
  ) -> Result<TargetOut> {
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
                type_mod: -1,
                nullable: col.nullable,
                name: col.name.clone(),
              },
              &mut project_li,
              &mut out_li,
            )?;
          }
        }
        IrExpr::QualifiedStar { qualifier_li } => {
          let qualifier_li: Vec<String> = qualifier_li.iter().map(fold::<D>).collect();
          self.validate_qualifier_li(&qualifier_li)?;
          let qualifier = qualifier_li.last().cloned().unwrap_or_default();
          let mut expanded = 0usize;
          for col in scope.col_li.iter().filter(|col| {
            !col.hidden
              && !col.star_hidden
              && ident_eq(D::TABLE_CASE_SENSITIVE, &col.alias, &qualifier)
          }) {
            expanded += 1;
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
                type_mod: -1,
                nullable: col.nullable,
                name: col.name.clone(),
              },
              &mut project_li,
              &mut out_li,
            )?;
          }
          if expanded == 0 {
            // An alias that matches no visible relation is a resolution
            // failure, not an empty projection, so `t.*` and `t.a` disagree
            // only in message rather than in one failing and the other
            // passing silently.
            return Err(Error::MissingFromEntry {
              table: qualifier.into_boxed_str(),
            });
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
              type_mod: -1,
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

  /// Binds a `LISTAGG` target list from the aggregate result columns.
  ///
  /// The aggregate node emits one result column per `LISTAGG`, so each target
  /// item reads its own column with a known text type.
  pub(super) fn bind_agg_target_li(
    &mut self,
    item_li: &[SelectItem],
    slot_li: &[Option<u32>],
  ) -> Result<TargetOut> {
    let mut project_li = Vec::with_capacity(item_li.len());
    let mut out_li = Vec::with_capacity(item_li.len());
    for (item, slot) in item_li.iter().zip(slot_li.iter()) {
      let Some(slot) = *slot else {
        return Err(Error::Unsupported(
          "non-aggregate target expression with LISTAGG",
        ));
      };
      let ty = ExprTy {
        sql_type: SqlType::Text,
        nullable: true,
      };
      let expr = self.plan.push_expr(ExprNode::Column(slot), ty)?;
      let name = match &item.alias {
        Some(alias) => fold::<D>(alias),
        None => output_name::<D>(&item.expr),
      };
      self.push_projection_expr(
        OutSpec {
          expr,
          sql_type: ty.sql_type,
          type_mod: -1,
          nullable: ty.nullable,
          name,
        },
        &mut project_li,
        &mut out_li,
      )?;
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
      type_mod: spec.type_mod,
      elem_type: None,
      enum_type_oid: None,
      nullable: spec.nullable,
      hidden: false,
    });
    Ok(())
  }

  // --- catalog ------------------------------------------------------------
}

//! Relation, schema and system-catalog resolution.

use super::*;
use crate::opt::order::table_order_li;

impl<'c, C: CatalogView, D: SqlDialect, S: SysCatalogProvider> IrBinder<'c, C, D, S> {
  pub(super) fn scan_table(&mut self, table: &TableSnapshot) -> Result<PlanId> {
    table.meta.pk_col_li()?;
    let col_start = self.plan.mark_col_ref();
    for col in table.active_col_li().chain(hidden_pk_col_li::<D>(table)?) {
      self.plan.push_col_ref(col.col_id)?;
    }
    let col_li = self.plan.col_range_tail(col_start)?;
    push_table_source(&mut self.plan, table)?;
    self.plan.push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: table.meta.table_id,
      schema_sig: table.meta.table_version,
      col_li,
      key_slot: try_primary_key_slot(table)?,
      sys_col_li: system_col_li::<D>(table),
      filter: None,
      tier_policy: table.meta.tier_policy,
      order_li: table_order_li(&table.meta),
    })))
  }

  // --- target list --------------------------------------------------------

  pub(super) fn resolve_relation_source(&self, name: &ObjectName) -> Result<BoundRelation> {
    let part_li: Vec<String> = name.part_li.iter().map(fold::<D>).collect();
    let (db_id, schema_id, relation_name) = self.resolve_relation(&part_li)?;
    if let Some(schema_name) = S::system_schema_name_of_id(schema_id) {
      let table =
        S::relation(schema_name, &relation_name).ok_or_else(|| Error::UndefinedTable {
          name: relation_name.clone().into_boxed_str(),
        })?;
      return Ok(BoundRelation {
        table,
        kind: RelationKind::SysView,
      });
    }
    if let Some(table) = catalog_table::<C, D>(self.catalog, schema_id, &relation_name) {
      Self::reject_rls_bypass(table, self.role)?;
      return Ok(BoundRelation {
        table: table.clone(),
        kind: RelationKind::Table,
      });
    }
    if let Some(view) = catalog_view::<C, D>(self.catalog, schema_id, &relation_name) {
      let column_li = view
        .col_li
        .iter()
        .enumerate()
        .map(|(index, col)| {
          let col_id = u32::try_from(index + 1).ok()?;
          Some(ColumnMeta::new(
            ColId::new(col_id),
            col.name.as_str(),
            col.sql_type,
          ))
        })
        .collect::<Option<Vec<_>>>()
        .ok_or(Error::Internal("view column count exceeds u32"))?;
      let table = TableSnapshot {
        meta: anydb_catalog::TableMeta {
          org_id: self.ctx.org_id,
          db_id,
          schema_id,
          table_id: TableId::new(u64::from(view.view_id)),
          name: view.name.clone(),
          pg_oid: 0,
          phys_table_id: i64::from(view.view_id),
          temporary: false,
          unlogged: false,
          replica_identity: ReplicaIdentity::Default,
          replica_identity_index_id: None,
          relallfrozen: 0,
          table_version: 1,
          identity_col: None,
          column_li,
          constraint_li: Vec::new(),
          foreign_key_li: Vec::new(),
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
      name: relation_name.into_boxed_str(),
    })
  }

  /// Resolves a name that must name an ordinary base table.
  pub(super) fn resolve_base_table(&self, name: &ObjectName) -> Result<TableSnapshot> {
    let relation = self.resolve_relation_source(name)?;
    if relation.kind == RelationKind::Table {
      return Ok(relation.table);
    }
    Err(Error::InsufficientPrivilege(Box::new(
      InsufficientPrivilegeError {
        relation: relation.table.meta.name.clone(),
        reason: "cannot modify a view or system catalog",
      },
    )))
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

  pub(super) fn scan_relation(&mut self, relation: &BoundRelation) -> Result<PlanId> {
    match relation.kind {
      RelationKind::Table => self.scan_table(&relation.table),
      RelationKind::View { view_id } => self.plan.push_node(PlanNode::ViewScan(ViewScanNode {
        view_id,
        col_len: u32::try_from(relation.table.meta.column_li.len())
          .map_err(|_| Error::Internal("relation column count exceeds u32"))?,
        filter: None,
      })),
      RelationKind::SysView => {
        let view_id = relation.table.meta.pg_oid;
        self
          .plan
          .push_node(PlanNode::SysViewScan(Box::new(SysViewScanNode {
            view_id,
            col_len: u32::try_from(relation.table.meta.column_li.len())
              .map_err(|_| Error::Internal("relation column count exceeds u32"))?,
            cap_mask: self.role.cap_mask,
            // An org-wide metering view aggregates every database, so
            // clamping it to the session database would hide rows.
            db_filter: (!S::is_org_scope_view(view_id)).then_some(self.ctx.db_id),
            bucket_time_range: None,
            filter: None,
          })))
      }
    }
  }

  /// Schema names searched for an unqualified relation, in order.
  fn search_path_candidate_li(&self) -> Vec<String> {
    let mut out = Vec::new();
    let mut push = |raw: &str| {
      let name = fold_path_entry::<D>(raw, self.ctx.user_name.as_str());
      if !out.contains(&name) {
        out.push(name);
      }
    };
    match D::NAMESPACE_MODEL {
      NamespaceModel::ThreeLevel => {
        if self.ctx.search_path.is_empty() {
          for entry in D::default_search_path() {
            push(entry);
          }
        } else {
          for entry in &self.ctx.search_path {
            push(entry.as_str());
          }
        }
      }
      NamespaceModel::TwoLevel => {
        push(self.ctx.current_db_name.as_str());
        for entry in D::default_search_path() {
          push(entry);
        }
      }
      NamespaceModel::UserAsSchema => {
        push(self.ctx.user_name.as_str());
        for entry in D::default_search_path() {
          push(entry);
        }
      }
    }
    out
  }

  fn resolve_relation(&self, part_li: &[String]) -> Result<(DatabaseId, SchemaId, String)> {
    let db_id = self.ctx.db_id;
    let one = |name: &str| -> Result<(SchemaId, String)> {
      // Every dialect, not only PostgreSQL, resolves its implicit system
      // schema before the user search path.
      if S::implicit_system_schema().is_some_and(|schema| S::is_system_relation(schema, name)) {
        return Ok((S::system_schema_id(), String::from(name)));
      }
      for schema_name in self.search_path_candidate_li() {
        if let Some(schema_id) = S::system_schema_of(&schema_name) {
          if S::is_system_relation(&schema_name, name) {
            return Ok((schema_id, String::from(name)));
          }
          continue;
        }
        if let Some(schema) = self.catalog.schema_by_name(db_id, &schema_name) {
          let schema_id = schema.schema_id;
          if catalog_table::<C, D>(self.catalog, schema_id, name).is_some()
            || catalog_view::<C, D>(self.catalog, schema_id, name).is_some()
          {
            return Ok((schema_id, String::from(name)));
          }
        }
      }
      Err(Error::UndefinedTable { name: name.into() })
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
              name: part_li.join(".").into_boxed_str(),
            });
          }
          self
            .catalog
            .database_by_name(schema)
            .ok_or_else(|| Error::UndefinedDatabase {
              name: schema.clone().into_boxed_str(),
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
            name: part_li.join(".").into_boxed_str(),
          });
        }
        let db_id = if db_name == &fold_name::<D>(self.ctx.current_db_name.as_str()) {
          self.ctx.db_id
        } else {
          self
            .catalog
            .database_by_name(db_name)
            .ok_or_else(|| Error::UndefinedDatabase {
              name: db_name.clone().into_boxed_str(),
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
    let Some(schema_id) = S::system_schema_of(schema) else {
      return Ok(None);
    };
    if !S::is_system_relation(schema, name) {
      return Err(Error::UndefinedTable { name: name.into() });
    }
    Ok(Some(schema_id))
  }

  fn schema_id(&self, db_id: DatabaseId, name: &str) -> Result<SchemaId> {
    self
      .catalog
      .schema_by_name(db_id, name)
      .map(|schema| schema.schema_id)
      .ok_or_else(|| Error::UndefinedSchema {
        schema: name.into(),
      })
  }
}

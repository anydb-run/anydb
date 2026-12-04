//! Offline `schema.sql` builder for the PostgreSQL AST front end.
//!
//! Parsing and catalog materialization stay in this crate so the shared
//! `anydb_plan` crate keeps zero dependencies on the PostgreSQL parser.

use anydb_base::{
  ColId, DatabaseId, IndexId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId, TierPolicy,
  TimeoutCeiling,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, EnumLabelMeta, EnumTypeMeta,
  Error as AnyDbCatalogError, FIRST_USER_OID, GeneratedKind, IndexKeyAttr, IndexMeta, IndexState,
  ReplicaIdentity, TableMeta,
};
use anydb_parser::{
  AlterActionKind, AlterObject, Constraint, CreateObject, Expr, IndexDef, Literal, Node, NodeList,
  Parsed, PolicyCommand, PolicyDef, SequenceDef, SetExpr, Stmt, StmtId, StmtOptionValue,
  TableConstraint, TableDef, TypeDefKind, TypeName, ViewDef, parse,
};
use anydb_plan::{
  DefaultValue, Error, ForeignKey, PolicyMeta, Result, SchemaMeta, SchemaSnapshot,
  SchemaSnapshotContent, SequenceMeta, TableSnapshot, ViewColumn, ViewMeta,
  catalog::{
    OFFLINE_DB_ID, OFFLINE_DB_NAME, OFFLINE_TENANT_ID, PUBLIC_SCHEMA, resolve_type_and_elem,
    schema_signature,
  },
};
use hipstr::LocalHipStr;

use crate::binder::{canonical_index_elem, index_elem_attr, parse_error};

fn hip(text: impl AsRef<str>) -> LocalHipStr<'static> {
  LocalHipStr::from(String::from(text.as_ref()))
}

/// Declared SQL type, optional array element type and optional enum OID.
type ColumnType = (SqlType, Option<SqlType>, Option<u32>);

// --- DDL builder ----------------------------------------------------------

struct Builder {
  tenant_id: TenantId,
  db_id: DatabaseId,
  db_name: String,
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
  view_li: Vec<ViewMeta>,
  sequence_li: Vec<SequenceMeta>,
  enum_li: Vec<EnumTypeMeta>,
  default_li: Vec<DefaultValue>,
  next_table: u32,
  next_index: u32,
  next_view: u32,
  next_oid: u32,
}

impl Builder {
  fn new(tenant_id: TenantId, db_id: DatabaseId, db_name: &str) -> Self {
    let public = SchemaMeta {
      schema_id: SchemaId::new(1),
      db_id,
      name: hip(PUBLIC_SCHEMA),
      owner_role_id: RoleId::new(1),
    };
    Self {
      tenant_id,
      db_id,
      db_name: String::from(db_name),
      schema_li: vec![public],
      table_li: Vec::new(),
      view_li: Vec::new(),
      sequence_li: Vec::new(),
      enum_li: Vec::new(),
      default_li: Vec::new(),
      next_table: 1,
      next_index: 1,
      next_view: 1,
      next_oid: FIRST_USER_OID + 10_000,
    }
  }

  fn alloc_oid(&mut self) -> u32 {
    let oid = self.next_oid;
    self.next_oid = self.next_oid.saturating_add(1);
    oid
  }

  fn build(mut self, sql: &str) -> Result<SchemaSnapshot> {
    let parsed = parse(sql).map_err(parse_error)?;
    for &stmt_id in &parsed.stmt_li {
      self.apply_stmt(&parsed, stmt_id, sql)?;
    }
    for table in &mut self.table_li {
      table.meta.table_version = schema_signature(table);
    }
    let db_li = vec![DatabaseMeta {
      pg_oid: self.db_id.get() as u32,
      db_id: self.db_id,
      owner_role_id: RoleId::new(1),
      name: hip(&self.db_name),
      datlocale: hip("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: hip("C"),
      ctype: hip("C"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
    }];
    Ok(
      SchemaSnapshot::from_parts(SchemaSnapshotContent {
        tenant_id: self.tenant_id,
        db_li,
        schema_li: self.schema_li,
        table_li: self.table_li,
        view_li: self.view_li,
        sequence_li: self.sequence_li,
        default_li: self.default_li,
        role_member_li: Vec::new(),
      })
      .with_enum_li(self.enum_li),
    )
  }

  fn apply_stmt(&mut self, parsed: &Parsed<'_>, stmt_id: StmtId, sql: &str) -> Result<()> {
    let stmt = parsed.arena.stmt(stmt_id);
    match stmt {
      Stmt::Create(create) => self.apply_create(parsed, &create.object, sql),
      Stmt::Alter(alter) => match &alter.object {
        AlterObject::Table(table) => self.apply_alter_table(parsed, table, sql),
        AlterObject::Type(table) => self.apply_alter_type(parsed, table, sql),
        _ => Ok(()),
      },
      _ => Ok(()),
    }
  }

  fn apply_create(&mut self, parsed: &Parsed<'_>, object: &CreateObject, sql: &str) -> Result<()> {
    match object {
      CreateObject::Schema(def) => {
        let Some(name) = single_name(parsed, def.name) else {
          return Err(Error::InvalidParameter("CREATE SCHEMA without a name"));
        };
        if self.schema_by_name(name).is_none() {
          let schema_id = SchemaId::new(self.schema_li.len() as u64 + 1);
          self.schema_li.push(SchemaMeta {
            schema_id,
            db_id: self.db_id,
            name: hip(name),
            owner_role_id: RoleId::new(1),
          });
        }
        Ok(())
      }
      CreateObject::Table(def) => self.create_table(parsed, def, sql),
      CreateObject::Index(def) => self.create_index(parsed, def, sql),
      CreateObject::Policy(def) => self.create_policy(parsed, def, sql),
      CreateObject::View(def) => self.create_view(parsed, def),
      CreateObject::Sequence(def) => self.create_sequence(parsed, def),
      CreateObject::Type(def) if def.kind == TypeDefKind::Enum => self.create_enum(parsed, def),
      _ => Ok(()),
    }
  }

  fn create_enum(&mut self, parsed: &Parsed<'_>, def: &anydb_parser::TypeDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, type_name) = self.resolve_schema(&part_li)?;
    if self
      .enum_li
      .iter()
      .any(|item| item.schema_id == schema_id && item.name.as_str() == type_name)
    {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(Error::InvalidParameter("type already exists"));
    }
    let pg_oid = self.alloc_oid();
    let array_oid = self.alloc_oid();
    let mut label_li = Vec::new();
    for &element_id in parsed.arena.list_slice(def.element_li) {
      if let Some(label) = literal_of(parsed, element_id) {
        let label_oid = self.alloc_oid();
        label_li.push(EnumLabelMeta {
          name: hip(&label),
          pg_oid: label_oid,
          sort_order: label_li.len() as f32 + 1.0,
        });
      }
    }
    self.enum_li.push(EnumTypeMeta {
      pg_oid,
      array_oid,
      schema_id,
      name: hip(&type_name),
      label_li,
    });
    Ok(())
  }

  fn enum_mut(&mut self, schema_id: SchemaId, name: &str) -> Option<&mut EnumTypeMeta> {
    self
      .enum_li
      .iter_mut()
      .find(|item| item.schema_id == schema_id && item.name.as_str() == name)
  }

  fn apply_alter_type(
    &mut self,
    parsed: &Parsed<'_>,
    table: &anydb_parser::AlterTable,
    sql: &str,
  ) -> Result<()> {
    let part_li = name_text(parsed, table.name);
    let (schema_id, type_name) = self.resolve_schema(&part_li)?;
    let mut rename_to = None;
    for &action_id in parsed.arena.list_slice(table.action_li) {
      let Node::AlterAction(action) = parsed.arena.node(action_id) else {
        continue;
      };
      let text = action.span.slice(sql);
      let lower = text.to_ascii_lowercase();
      if lower.starts_with("add value") {
        let Some(label) = first_quoted(text) else {
          continue;
        };
        let if_not_exists = lower.contains("if not exists");
        let exists = self
          .enum_mut(schema_id, &type_name)
          .is_some_and(|item| item.has_label(&label));
        if exists && if_not_exists {
          continue;
        }
        let pg_oid = self.alloc_oid();
        let position = value_position(&lower);
        let Some(enum_meta) = self.enum_mut(schema_id, &type_name) else {
          continue;
        };
        enum_meta.push_label(&label, pg_oid);
        if let Some((anchor, after)) = position
          && let Some(slot) = enum_meta
            .label_li
            .iter()
            .position(|item| item.name.as_str() == anchor)
        {
          let moved = enum_meta
            .label_li
            .pop()
            .ok_or(Error::Internal("enum label insertion lost its label"))?;
          let at = if after { slot + 1 } else { slot };
          enum_meta.label_li.insert(at, moved);
          enum_meta.renumber();
        }
      } else if lower.starts_with("rename value") {
        let quote_li = quoted_li(text);
        if quote_li.len() >= 2
          && let Some(enum_meta) = self.enum_mut(schema_id, &type_name)
          && let Some(label) = enum_meta
            .label_li
            .iter_mut()
            .find(|item| item.name.as_str() == quote_li[0])
        {
          label.name = hip(&quote_li[1]);
        }
      } else if lower.starts_with("rename to")
        && let Some(new_name) = quoted_li(text).first()
      {
        rename_to = Some(new_name.clone());
      }
    }
    if let Some(new_name) = rename_to
      && let Some(enum_meta) = self.enum_mut(schema_id, &type_name)
    {
      enum_meta.name = hip(&new_name);
    }
    Ok(())
  }

  fn schema_by_name(&self, name: &str) -> Option<SchemaId> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.name.as_str() == name)
      .map(|schema| schema.schema_id)
  }

  fn resolve_schema(&self, part_li: &[&str]) -> Result<(SchemaId, String)> {
    match part_li {
      [name] => Ok((
        self
          .schema_by_name(PUBLIC_SCHEMA)
          .ok_or_else(|| Error::UndefinedSchema {
            schema: String::from(PUBLIC_SCHEMA),
          })?,
        String::from(*name),
      )),
      [schema, name] => Ok((
        self
          .schema_by_name(schema)
          .ok_or_else(|| Error::UndefinedSchema {
            schema: String::from(*schema),
          })?,
        String::from(*name),
      )),
      _ => Err(Error::InvalidParameter("qualified name has too many parts")),
    }
  }

  fn table_mut(&mut self, schema_id: SchemaId, name: &str) -> Option<&mut TableSnapshot> {
    self
      .table_li
      .iter_mut()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn table_index(&self, schema_id: SchemaId, name: &str) -> Option<usize> {
    self
      .table_li
      .iter()
      .position(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn create_table(&mut self, parsed: &Parsed<'_>, def: &TableDef, sql: &str) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    if self.table_index(schema_id, &table_name).is_some() {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(Error::Catalog(AnyDbCatalogError::InvalidTable {
        reason: "table already exists",
      }));
    }
    let table_id = TableId::new(u64::from(self.next_table));
    self.next_table = self.next_table.saturating_add(1);
    let pg_oid = FIRST_USER_OID + table_id.get() as u32;
    let mut column_li: Vec<ColumnMeta> = Vec::new();
    let mut constraint_li: Vec<ConstraintMeta> = Vec::new();
    let mut fk_li: Vec<ForeignKey> = Vec::new();
    let mut auto_id_col_li: Vec<ColId> = Vec::new();
    let mut column_pk_li: Vec<ColId> = Vec::new();
    for &element_id in parsed.arena.list_slice(def.element_li) {
      match parsed.arena.node(element_id) {
        Node::Column(column) => {
          let col_id = ColId::new(u32::try_from(column_li.len() + 1).unwrap_or(u32::MAX));
          let mut not_null = false;
          let mut attgenerated = GeneratedKind::None;
          let mut identity = false;
          for &constraint_id in parsed.arena.list_slice(column.constraint_li) {
            let Node::Constraint { node, .. } = parsed.arena.node(constraint_id) else {
              continue;
            };
            match node {
              Constraint::NotNull => not_null = true,
              Constraint::PrimaryKey => {
                not_null = true;
                column_pk_li.push(col_id);
              }
              Constraint::Generated { stored, .. } => {
                attgenerated = match stored {
                  Some(false) => GeneratedKind::Virtual,
                  _ => GeneratedKind::Stored,
                };
              }
              Constraint::Identity { .. } => identity = true,
              Constraint::Unique => constraint_li.push(ConstraintMeta {
                name: hip(format!("{}_{}_key", table_name, column.name.as_str())),
                pg_oid: 0,
                kind: ConstraintKind::Unique,
                conenforced: true,
                conperiod: false,
                col_li: vec![col_id],
                expr_raw: None,
              }),
              Constraint::Default(_) => {
                self.default_li.push(DefaultValue {
                  table_id,
                  col_id,
                  expr: String::from("DEFAULT"),
                });
              }
              Constraint::References { table, column_li } => {
                let fk_name = hip(format!("{}_fkey", column.name.as_str()));
                constraint_li.push(ConstraintMeta {
                  name: fk_name.clone(),
                  pg_oid: 0,
                  kind: ConstraintKind::ForeignKey,
                  conenforced: true,
                  conperiod: false,
                  col_li: vec![col_id],
                  expr_raw: None,
                });
                fk_li.push(ForeignKey {
                  name: fk_name,
                  col_li: vec![col_id],
                  ref_table: hip(
                    name_text(parsed, *table)
                      .last()
                      .copied()
                      .unwrap_or_default(),
                  ),
                  ref_schema: name_text(parsed, *table)
                    .get(name_text(parsed, *table).len().saturating_sub(2))
                    .map(|name| hip(*name)),
                  ref_col_name_li: name_text(parsed, *column_li).into_iter().map(hip).collect(),
                });
              }
              _ => {}
            }
          }
          let serial = match parsed.arena.node(column.type_name) {
            Node::Type(ty) => matches!(
              type_text(parsed, ty).to_ascii_lowercase().as_str(),
              "serial" | "serial4" | "bigserial" | "serial8" | "smallserial" | "serial2"
            ),
            _ => false,
          };
          if identity || serial {
            auto_id_col_li.push(col_id);
          }
          let (pg_type, elem_type, enum_type_oid) =
            self.type_and_elem_of(parsed, column.type_name)?;
          column_li.push(ColumnMeta {
            col_id,
            name: hip(column.name.as_str()),
            pg_type,
            elem_type,
            typmod: -1,
            not_null,
            default_val: None,
            attgenerated,
            dropped: false,
            enum_type_oid,
          });
        }
        Node::TableConstraint(table) => {
          Self::apply_table_constraint(
            parsed,
            table,
            &mut column_li,
            &mut constraint_li,
            &mut fk_li,
            sql,
          )?;
        }
        _ => {}
      }
    }
    if !column_pk_li.is_empty()
      && !constraint_li
        .iter()
        .any(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    {
      constraint_li.push(ConstraintMeta {
        name: hip(format!("{table_name}_pkey")),
        pg_oid: 0,
        kind: ConstraintKind::PrimaryKey,
        conenforced: true,
        conperiod: false,
        col_li: column_pk_li,
        expr_raw: None,
      });
    }
    let pk_col_li: Vec<ColId> = constraint_li
      .iter()
      .filter(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
      .flat_map(|constraint| constraint.col_li.iter().copied())
      .collect();
    for col in &mut column_li {
      if pk_col_li.contains(&col.col_id) {
        col.not_null = true;
      }
    }
    // PostgreSQL 17+ exposes a first-class `NOT NULL` constraint for every
    // not-null column, including the ones implied by the primary key.
    for col in &column_li {
      if !col.not_null {
        continue;
      }
      let covered = constraint_li.iter().any(|constraint| {
        constraint.kind == ConstraintKind::NotNull && constraint.col_li == [col.col_id]
      });
      if !covered {
        constraint_li.push(ConstraintMeta::not_null(
          &format!("{}_{}_not_null", table_name, col.name.as_str()),
          vec![col.col_id],
        ));
      }
    }
    for constraint in &mut constraint_li {
      if constraint.pg_oid == 0 {
        constraint.pg_oid = self.alloc_oid();
      }
    }
    let (scope_id, phys_table_id) = table_layout(parsed, def, table_id)?;
    let meta = TableMeta {
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      schema_id,
      table_id,
      name: hip(&table_name),
      pg_oid,
      phys_table_id,
      scope_id,
      temporary: def.temporary,
      unlogged: def.unlogged,
      replica_identity: ReplicaIdentity::Default,
      relallfrozen: 0,
      table_version: 1,
      column_li,
      constraint_li,
      index_li: Vec::new(),
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner: RoleId::new(1),
    };
    self.table_li.push(TableSnapshot {
      meta,
      policy_li: Vec::new(),
      fk_li,
      auto_id_col_li,
      rls: false,
    });
    Ok(())
  }

  fn apply_table_constraint(
    parsed: &Parsed<'_>,
    table: &TableConstraint<'_>,
    col_li: &mut [ColumnMeta],
    constraint_li: &mut Vec<ConstraintMeta>,
    fk_li: &mut Vec<ForeignKey>,
    sql: &str,
  ) -> Result<()> {
    let name_li = name_text(parsed, table.column_li);
    let col_id_li: Vec<ColId> = name_li
      .iter()
      .filter_map(|name| {
        col_li
          .iter()
          .find(|col| col.name.as_str() == *name)
          .map(|col| col.col_id)
      })
      .collect();
    let name = table
      .name
      .as_ref()
      .map(|ident| String::from(ident.as_str()))
      .unwrap_or_else(|| format!("constraint_{}", constraint_li.len()));
    match &table.constraint {
      Constraint::PrimaryKey => {
        for col in col_li.iter_mut() {
          if col_id_li.contains(&col.col_id) {
            col.not_null = true;
          }
        }
        constraint_li.push(ConstraintMeta {
          name: hip(&name),
          pg_oid: 0,
          kind: ConstraintKind::PrimaryKey,
          conenforced: true,
          conperiod: false,
          col_li: col_id_li,
          expr_raw: None,
        });
      }
      Constraint::Unique => constraint_li.push(ConstraintMeta {
        name: hip(&name),
        pg_oid: 0,
        kind: ConstraintKind::Unique,
        conenforced: true,
        conperiod: false,
        col_li: col_id_li,
        expr_raw: None,
      }),
      Constraint::Check(_) => constraint_li.push(ConstraintMeta {
        name: hip(&name),
        pg_oid: 0,
        kind: ConstraintKind::Check,
        conenforced: true,
        conperiod: false,
        col_li: col_id_li,
        expr_raw: Some(Vec::from(sql.as_bytes())),
      }),
      Constraint::References {
        table: ref_table,
        column_li,
      } => {
        constraint_li.push(ConstraintMeta {
          name: hip(&name),
          pg_oid: 0,
          kind: ConstraintKind::ForeignKey,
          conenforced: true,
          conperiod: false,
          col_li: col_id_li.clone(),
          expr_raw: None,
        });
        let ref_name_li = name_text(parsed, *ref_table);
        fk_li.push(ForeignKey {
          name: hip(&name),
          col_li: col_id_li,
          ref_table: hip(ref_name_li.last().copied().unwrap_or_default()),
          ref_schema: ref_name_li
            .get(ref_name_li.len().saturating_sub(2))
            .map(|schema| hip(*schema)),
          ref_col_name_li: name_text(parsed, *column_li).into_iter().map(hip).collect(),
        });
      }
      _ => {}
    }
    Ok(())
  }

  fn create_index(&mut self, parsed: &Parsed<'_>, def: &IndexDef, sql: &str) -> Result<()> {
    let part_li = name_text(parsed, def.table);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let index_name = def
      .name
      .map(|list| name_text(parsed, list).join("."))
      .unwrap_or_else(|| format!("{table_name}_idx"));
    let index_id = IndexId::new(u64::from(self.next_index));
    let pg_oid = FIRST_USER_OID + self.next_index;
    self.next_index = self.next_index.saturating_add(1);
    let table = self
      .table_mut(schema_id, &table_name)
      .ok_or_else(|| Error::UndefinedTable {
        name: table_name.clone(),
      })?;
    if table
      .meta
      .index_li
      .iter()
      .any(|index| index.name.as_str() == index_name.as_str())
    {
      if def.if_not_exists {
        return Ok(());
      }
      return Err(Error::Catalog(AnyDbCatalogError::InvalidTable {
        reason: "index already exists",
      }));
    }
    let mut key_col_li = Vec::new();
    let mut key_attr_li = Vec::new();
    let mut expr_li = Vec::new();
    for &element_id in parsed.arena.list_slice(def.element_li) {
      let Node::IndexElem(element) = parsed.arena.node(element_id) else {
        continue;
      };
      if let Some(name) = index_element_name(parsed, element.expr) {
        let col = table
          .col_by_name(name)
          .ok_or_else(|| Error::UndefinedColumn {
            name: String::from(name),
          })?;
        let (coll, opclass) = index_elem_attr(&parsed.arena, element);
        key_col_li.push(col.col_id);
        key_attr_li.push(IndexKeyAttr::new(&coll, &opclass));
      } else {
        expr_li.push(canonical_index_elem(&parsed.arena, element));
      }
    }
    if key_attr_li.iter().all(IndexKeyAttr::is_default) {
      key_attr_li.clear();
    }
    let mut include_col_li = Vec::new();
    for name in name_text(parsed, def.include_li) {
      let col = table
        .col_by_name(name)
        .ok_or_else(|| Error::UndefinedColumn {
          name: String::from(name),
        })?;
      include_col_li.push(col.col_id);
    }
    let pred_raw = def
      .where_clause
      .map(|expr| Vec::from(expr_span(parsed, expr).slice(sql).as_bytes()));
    let expr_raw = (!expr_li.is_empty()).then(|| crate::encode_index_expr_raw(&expr_li));
    table.meta.index_li.push(IndexMeta {
      index_id,
      name: hip(&index_name),
      pg_oid,
      key_col_li,
      key_attr_li,
      include_col_li,
      unique: def.unique,
      nulls_not_distinct: def.nulls_not_distinct,
      expr_raw,
      pred_raw,
      state: IndexState::Public,
    });
    Ok(())
  }

  fn create_policy(&mut self, parsed: &Parsed<'_>, def: &PolicyDef, sql: &str) -> Result<()> {
    let part_li = name_text(parsed, def.table);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let policy_name = name_text(parsed, def.name).join(".");
    let using_expr = def
      .using
      .map(|expr| hip(expr_span(parsed, expr).slice(sql)));
    let check_expr = def
      .check
      .map(|expr| hip(expr_span(parsed, expr).slice(sql)));
    let table = self
      .table_mut(schema_id, &table_name)
      .ok_or_else(|| Error::UndefinedTable {
        name: table_name.clone(),
      })?;
    let policy = PolicyMeta {
      table_id: table.meta.table_id,
      name: hip(&policy_name),
      using_expr,
      check_expr,
      enabled: true,
      permissive: def.permissive.unwrap_or(true),
      command: def.command.unwrap_or(PolicyCommand::All),
      role_li: name_text(parsed, def.role_li)
        .into_iter()
        .map(hip)
        .collect(),
    };
    table
      .policy_li
      .retain(|item| item.name.as_str() != policy.name.as_str());
    table.policy_li.push(policy);
    Ok(())
  }

  fn create_view(&mut self, parsed: &Parsed<'_>, def: &ViewDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, view_name) = self.resolve_schema(&part_li)?;
    let col_li = if !def.column_li.is_empty() {
      name_text(parsed, def.column_li)
        .into_iter()
        .map(|name| ViewColumn {
          name: hip(name),
          sql_type: SqlType::Unknown,
          nullable: true,
        })
        .collect()
    } else {
      def
        .query
        .map(|query| view_column_li(parsed, query))
        .unwrap_or_default()
    };
    let view_id = self.next_view;
    self.next_view = self.next_view.saturating_add(1);
    self.view_li.push(ViewMeta {
      view_id,
      schema_id,
      name: hip(&view_name),
      col_li,
    });
    Ok(())
  }

  fn create_sequence(&mut self, parsed: &Parsed<'_>, def: &SequenceDef) -> Result<()> {
    let part_li = name_text(parsed, def.name);
    let (schema_id, sequence_name) = self.resolve_schema(&part_li)?;
    let pg_oid = self.alloc_oid();
    self.sequence_li.push(SequenceMeta {
      pg_oid,
      schema_id,
      name: hip(&sequence_name),
    });
    Ok(())
  }

  fn apply_alter_table(
    &mut self,
    parsed: &Parsed<'_>,
    table: &anydb_parser::AlterTable,
    sql: &str,
  ) -> Result<()> {
    let part_li = name_text(parsed, table.name);
    let (schema_id, table_name) = self.resolve_schema(&part_li)?;
    let mut rls = None;
    let mut force_rls = None;
    for &action_id in parsed.arena.list_slice(table.action_li) {
      let Node::AlterAction(action) = parsed.arena.node(action_id) else {
        continue;
      };
      if action.kind == AlterActionKind::RowLevelSecurity {
        let text = action.span.slice(sql).to_ascii_lowercase();
        if text.contains("disable") {
          rls = Some(false);
        } else if text.contains("no force") {
          force_rls = Some(false);
        } else if text.contains("force") {
          force_rls = Some(true);
        } else if text.contains("enable") {
          rls = Some(true);
        }
      }
    }
    if (rls.is_some() || force_rls.is_some())
      && let Some(table) = self.table_mut(schema_id, &table_name)
    {
      if let Some(enabled) = rls {
        table.rls = enabled;
        table.meta.rls = enabled;
      }
      if let Some(forced) = force_rls {
        table.meta.force_rls = forced;
      }
    }
    Ok(())
  }

  fn type_and_elem_of(
    &self,
    parsed: &Parsed<'_>,
    node_id: anydb_parser::NodeId,
  ) -> Result<ColumnType> {
    let Node::Type(ty) = parsed.arena.node(node_id) else {
      return Err(Error::Internal("type name node expected"));
    };
    if let Some(builtin) = ty.builtin {
      if ty.array_dim > 0 {
        return Ok((SqlType::AnyArray, Some(builtin), None));
      }
      return Ok((builtin, None, None));
    }
    let part_li = name_text(parsed, ty.name);
    if let Some(oid) = self.enum_oid_at(&part_li) {
      return if ty.array_dim > 0 {
        Ok((SqlType::AnyArray, Some(SqlType::Text), Some(oid)))
      } else {
        Ok((SqlType::Text, None, Some(oid)))
      };
    }
    let text = type_text(parsed, ty);
    let (base, elem) = resolve_type_and_elem(&text).ok_or_else(|| Error::UndefinedObject {
      name: format!("type {text}"),
    })?;
    Ok((base, elem, None))
  }

  fn enum_oid_at(&self, part_li: &[&str]) -> Option<u32> {
    let (schema_name, type_name) = match part_li {
      [name] => (PUBLIC_SCHEMA, *name),
      [_db, schema, name] => (*schema, *name),
      [schema, name] => (*schema, *name),
      _ => return None,
    };
    let schema_id = self.schema_by_name(schema_name)?;
    self
      .enum_li
      .iter()
      .find(|item| item.schema_id == schema_id && item.name.as_str() == type_name)
      .map(|item| item.pg_oid)
  }
}

/// Reads one string literal node.
fn literal_of(parsed: &Parsed<'_>, id: anydb_parser::NodeId) -> Option<String> {
  let Node::Expr(expr) = parsed.arena.node(id) else {
    return None;
  };
  match expr {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => Some(value.to_string()),
    _ => None,
  }
}

/// Every single-quoted literal in `text`, in source order.
fn quoted_li(text: &str) -> Vec<String> {
  let byte_li = text.as_bytes();
  let mut out = Vec::new();
  let mut idx = 0;
  while idx < byte_li.len() {
    if byte_li[idx] != b'\'' {
      idx += 1;
      continue;
    }
    idx += 1;
    let mut value = String::new();
    while idx < byte_li.len() {
      if byte_li[idx] == b'\'' {
        if byte_li.get(idx + 1) == Some(&b'\'') {
          value.push('\'');
          idx += 2;
          continue;
        }
        idx += 1;
        break;
      }
      let ch = text[idx..].chars().next().unwrap_or('\0');
      value.push(ch);
      idx += ch.len_utf8();
    }
    out.push(value);
  }
  out
}

/// First single-quoted literal in `text`.
fn first_quoted(text: &str) -> Option<String> {
  quoted_li(text).into_iter().next()
}

/// Anchor and direction of `ADD VALUE ... BEFORE|AFTER anchor`.
fn value_position(text: &str) -> Option<(String, bool)> {
  let lower = text.to_ascii_lowercase();
  let (offset, after) = if let Some(pos) = lower.find(" before ") {
    (pos + 8, false)
  } else {
    let pos = lower.find(" after ")?;
    (pos + 7, true)
  };
  first_quoted(text.get(offset..)?).map(|anchor| (anchor, after))
}

fn name_text<'p>(parsed: &'p Parsed<'_>, list: NodeList) -> Vec<&'p str> {
  parsed
    .arena
    .list_slice(list)
    .iter()
    .filter_map(|&id| match parsed.arena.node(id) {
      Node::Ident(ident) => Some(ident.as_str()),
      _ => None,
    })
    .collect()
}

fn single_name<'p>(parsed: &'p Parsed<'_>, list: NodeList) -> Option<&'p str> {
  name_text(parsed, list).into_iter().next()
}

fn type_text(parsed: &Parsed<'_>, ty: &TypeName) -> String {
  let mut text = name_text(parsed, ty.name).join(" ");
  for _ in 0..ty.array_dim {
    text.push_str("[]");
  }
  text
}

fn expr_span(parsed: &Parsed<'_>, expr: anydb_parser::ExprAstId) -> anydb_parser::Span {
  parsed.arena.expr(expr).span()
}

fn index_element_name<'p>(
  parsed: &'p Parsed<'_>,
  mut expr: anydb_parser::ExprAstId,
) -> Option<&'p str> {
  while let Expr::Collate { expr: inner, .. } = parsed.arena.expr(expr) {
    expr = *inner;
  }
  let Expr::ColumnRef { field_li, .. } = parsed.arena.expr(expr) else {
    return None;
  };
  name_text(parsed, *field_li).into_iter().last()
}

fn view_column_li(parsed: &Parsed<'_>, query: StmtId) -> Vec<ViewColumn> {
  let stmt = parsed.arena.stmt(query);
  let Some(select) = stmt.as_select() else {
    return Vec::new();
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return Vec::new();
  };
  parsed
    .arena
    .list_slice(core.target_li)
    .iter()
    .filter_map(|&id| {
      let Node::Target(target) = parsed.arena.node(id) else {
        return None;
      };
      let name = if let Some(alias) = &target.alias {
        alias.as_str().to_owned()
      } else {
        match parsed.arena.expr(target.expr) {
          Expr::ColumnRef { field_li, .. } => name_text(parsed, *field_li)
            .into_iter()
            .last()
            .unwrap_or("?column?")
            .to_owned(),
          Expr::Func { name, .. } => name_text(parsed, *name)
            .into_iter()
            .last()
            .unwrap_or("?column?")
            .to_owned(),
          _ => String::from("?column?"),
        }
      };
      Some(ViewColumn {
        name: hip(&name),
        sql_type: SqlType::Unknown,
        nullable: true,
      })
    })
    .collect()
}

/// Reads the Mode A layout options of one `CREATE TABLE`.
fn table_layout(
  parsed: &Parsed<'_>,
  def: &TableDef,
  table_id: TableId,
) -> Result<(Option<ScopeId>, i64)> {
  let mut scope_id = None;
  let mut phys_table_id = None;
  for &option_id in parsed.arena.list_slice(def.option_li) {
    let Node::Option(option) = parsed.arena.node(option_id) else {
      continue;
    };
    let name = option.name.as_str().to_ascii_lowercase();
    let Some(value) = &option.value else {
      continue;
    };
    let text = match value {
      StmtOptionValue::Name(ident) => ident.as_str().to_owned(),
      StmtOptionValue::Literal(Literal::Number { text, .. }) => String::from(*text),
      _ => continue,
    };
    let raw: i64 = text
      .trim_matches('\'')
      .parse()
      .map_err(|_| Error::InvalidParameter("invalid table storage option"))?;
    if name == "scope_id" || name == "scope" {
      scope_id = Some(ScopeId::new(raw.max(0) as u64));
    } else if name == "phys_table_id" || name == "phys" {
      phys_table_id = Some(raw);
    }
  }
  let phys = phys_table_id.unwrap_or(1_024 + table_id.get() as i64);
  Ok((scope_id, phys))
}

/// Constructors that parse a PostgreSQL DDL script into a detached snapshot.
pub trait SchemaSnapshotExt: Sized {
  /// Parses `sql` and builds a virtual catalog without any storage handle.
  fn from_ddl(sql: &str) -> Result<Self>;

  /// Builds the virtual catalog for a caller-selected database identifier.
  fn from_ddl_for_db(sql: &str, db_id: DatabaseId) -> Result<Self>;

  /// Builds a snapshot for an explicit tenant, database and name.
  fn from_ddl_full(
    sql: &str,
    tenant_id: TenantId,
    db_id: DatabaseId,
    db_name: &str,
  ) -> Result<Self>;
}

impl SchemaSnapshotExt for SchemaSnapshot {
  fn from_ddl(sql: &str) -> Result<Self> {
    Builder::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME).build(sql)
  }

  fn from_ddl_for_db(sql: &str, db_id: DatabaseId) -> Result<Self> {
    Builder::new(OFFLINE_TENANT_ID, db_id, OFFLINE_DB_NAME).build(sql)
  }

  fn from_ddl_full(
    sql: &str,
    tenant_id: TenantId,
    db_id: DatabaseId,
    db_name: &str,
  ) -> Result<Self> {
    Builder::new(tenant_id, db_id, db_name).build(sql)
  }
}

/// Parses `sql` into a snapshot on the offline tenant and database.
pub fn snapshot_from_ddl(sql: &str) -> Result<SchemaSnapshot> {
  <SchemaSnapshot as SchemaSnapshotExt>::from_ddl(sql)
}

/// Parses `sql` into a snapshot on the offline tenant and `db_id`.
pub fn snapshot_from_ddl_for_db(sql: &str, db_id: DatabaseId) -> Result<SchemaSnapshot> {
  <SchemaSnapshot as SchemaSnapshotExt>::from_ddl_for_db(sql, db_id)
}

/// Parses `sql` into a snapshot for an explicit tenant and database.
pub fn snapshot_from_ddl_full(
  sql: &str,
  tenant_id: TenantId,
  db_id: DatabaseId,
  db_name: &str,
) -> Result<SchemaSnapshot> {
  <SchemaSnapshot as SchemaSnapshotExt>::from_ddl_full(sql, tenant_id, db_id, db_name)
}

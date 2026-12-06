//! Evaluation of the PostgreSQL 19 system information functions.
//!
//! [`SysFuncEval`] reads and mutates the session GUC overlay through the shared
//! state on [`SysContext`], so `set_config` is visible to every following
//! `current_setting`. Definition functions delegate to `anydb_pg_gen`, keeping
//! one deparser for `pg_get_expr`, `pg_get_viewdef` and `EXPLAIN`.

use core::{cell::RefCell, mem::take};
use std::rc::Rc;

use anydb_base::{Oid, OwnedDatum, RoleScope, SchemaId, SqlArray, SqlType, TenantId};
use anydb_catalog::{ConstraintMeta, IndexMeta, TableMeta};
use anydb_pg_err::OidMap;
use anydb_pg_gen::{
  ArgMode, FunctionArgMeta, FunctionMeta, format_type, pg_get_constraintdef, pg_get_expr,
  pg_get_function_arguments, pg_get_function_identity_arguments, pg_get_function_result,
  pg_get_functiondef, pg_get_indexdef, pg_get_partbounddef, pg_get_partkeydef, pg_get_ruledef,
  pg_get_triggerdef, pg_get_viewdef, quote_ident, quote_literal,
};

use crate::{
  advisory::{AdvisoryKey, AdvisoryLockState, AdvisoryScope},
  datum, dict,
  error::{Error, Result},
  oid::snapshot_oid_map,
  relation::{INFORMATION_SCHEMA, PG_CATALOG, relation_by_oid, relation_in},
  scan::{SysContext, effective_index_li},
  source::{MetaSource, schema_pg_oid},
  usage,
};

/// Evaluator bound to one session and one catalog source.
pub struct SysFuncEval<'a, S: MetaSource> {
  /// Session metadata.
  pub ctx: &'a SysContext,
  /// Catalog source used by size and definition functions.
  pub source: &'a S,
}

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Builds an evaluator over the session GUC overlay.
  pub fn new(ctx: &'a SysContext, source: &'a S) -> Self {
    ctx.guc.borrow_mut().seed(&ctx.setting_li);
    Self { ctx, source }
  }

  /// Evaluates one system function.
  pub fn eval(&mut self, name: &str, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
      "version" => Ok(datum::text("PostgreSQL 19.0 on anydb 0.1")),
      "current_database" | "current_catalog" => Ok(datum::text(&self.ctx.session.db_name)),
      "current_schema" => Ok(
        self
          .resolve_current_schema()
          .map_or(OwnedDatum::Null, |schema| datum::text(schema.as_str())),
      ),
      "current_schemas" => {
        let include_implicit = arg_li.first().and_then(datum::as_bool).unwrap_or(false);
        Ok(OwnedDatum::Array(
          self.current_schema_array(include_implicit)?,
        ))
      }
      "current_user" | "session_user" | "current_role" | "user" => {
        Ok(datum::text(&self.ctx.session.user_name))
      }
      "current_tenant" => Ok(datum::text(&self.ctx.session.tenant_name)),
      "pg_backend_pid" => Ok(OwnedDatum::Int4(self.ctx.backend_pid)),
      "pg_is_in_recovery" | "pg_is_wal_replay_paused" => Ok(OwnedDatum::Bool(false)),
      "pg_is_other_temp_schema" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        Ok(OwnedDatum::Bool(false))
      }
      "pg_relation_is_publishable" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_relation_is_publishable")?;
        let publishable = self
          .source
          .table_by_oid(self.tenant(), self.db(), oid)
          .is_some_and(|table| !table.meta.temporary && !table.meta.unlogged);
        Ok(OwnedDatum::Bool(publishable))
      }
      "pg_encoding_to_char" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let encoding = self.int_arg(arg_li, 0, "pg_encoding_to_char")?;
        Ok(datum::text(match encoding {
          6 => "UTF8",
          0 => "SQL_ASCII",
          1 => "EUC_JP",
          _ => "",
        }))
      }
      "pg_get_keywords" => Ok(datum::text(KEYWORD_LI)),
      "nextval" => {
        let Some(value) = arg_li.first() else {
          return Ok(OwnedDatum::Null);
        };
        let resolved = match value {
          OwnedDatum::Null => return Ok(OwnedDatum::Null),
          OwnedDatum::Text(text) => self.sequence_by_name(text.as_str()),
          other => datum::as_i64(other)
            .and_then(|oid| u32::try_from(oid).ok())
            .and_then(|oid| self.sequence_by_oid(oid)),
        };
        let Some((schema_id, name)) = resolved else {
          return Err(Error::NotFound(String::from("sequence")));
        };
        let Some(state) = &self.ctx.sequence else {
          return Err(Error::NotFound(String::from("sequence state")));
        };
        let next = state.borrow_mut().nextval(
          self.ctx.session.tenant_id,
          self.ctx.session.db_id,
          schema_id,
          &name,
        )?;
        Ok(OwnedDatum::Int8(next))
      }
      "pg_tablespace_location" => Ok(datum::text("")),
      "current_setting" => self.current_setting(arg_li),
      "set_config" => self.set_config(arg_li),
      "pg_show_all_settings" => Ok(datum::text(self.ctx.guc.borrow().render())),
      "pg_get_expr" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let raw = self.text_arg(arg_li, 0, "pg_get_expr")?;
        let rel_oid = arg_li.get(1).and_then(datum::as_i64).unwrap_or(0);
        let rel_oid = u32::try_from(rel_oid).unwrap_or(0);
        let pretty = arg_li.get(2).and_then(datum::as_bool).unwrap_or(false);
        Ok(datum::text(pg_get_expr(raw.as_bytes(), rel_oid, pretty)?))
      }
      "pg_get_indexdef" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_get_indexdef")?;
        let col_no = arg_li
          .get(1)
          .and_then(datum::as_i64)
          .and_then(|raw| i32::try_from(raw).ok())
          .unwrap_or(0);
        let pretty = arg_li.get(2).and_then(datum::as_bool).unwrap_or(false);
        let (schema, table, index) = self
          .find_index(oid)
          .ok_or_else(|| Error::NotFound(format!("index {oid}")))?;
        Ok(datum::text(pg_get_indexdef(
          &schema, &table, &index, col_no, pretty,
        )?))
      }
      "pg_get_constraintdef" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_get_constraintdef")?;
        let pretty = arg_li.get(1).and_then(datum::as_bool).unwrap_or(false);
        let (schema, table, constraint) = self
          .find_constraint(oid)
          .ok_or_else(|| Error::NotFound(format!("constraint {oid}")))?;
        Ok(datum::text(pg_get_constraintdef(
          &schema,
          &table,
          &constraint,
          pretty,
        )?))
      }
      "pg_get_triggerdef" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_get_triggerdef")?;
        let pretty = arg_li.get(1).and_then(datum::as_bool).unwrap_or(false);
        let trigger = self
          .find_in_scope(|tenant, db| self.source.trigger_by_oid(tenant, db, oid))
          .ok_or_else(|| Error::NotFound(format!("trigger {oid}")))?;
        Ok(datum::text(pg_get_triggerdef(&trigger, pretty)))
      }
      "pg_get_ruledef" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_get_ruledef")?;
        let pretty = arg_li.get(1).and_then(datum::as_bool).unwrap_or(false);
        let rule = self
          .find_in_scope(|tenant, db| self.source.rule_by_oid(tenant, db, oid))
          .ok_or_else(|| Error::NotFound(format!("rule {oid}")))?;
        Ok(datum::text(pg_get_ruledef(&rule, pretty)))
      }
      "pg_get_partkeydef" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_get_partkeydef")?;
        let (strategy, col_li) = self
          .find_in_scope(|tenant, db| self.source.partition_key(tenant, db, oid))
          .ok_or_else(|| Error::NotFound(format!("partitioned table {oid}")))?;
        let col_ref_li: Vec<&str> = col_li.iter().map(String::as_str).collect();
        Ok(datum::text(pg_get_partkeydef(strategy, &col_ref_li)))
      }
      "pg_get_partbounddef" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_get_partbounddef")?;
        let bound = self
          .find_in_scope(|tenant, db| self.source.partition_bound(tenant, db, oid))
          .ok_or_else(|| Error::NotFound(format!("partition {oid}")))?;
        Ok(datum::text(pg_get_partbounddef(&bound)))
      }
      "pg_get_functiondef"
      | "pg_get_function_arguments"
      | "pg_get_function_identity_arguments"
      | "pg_get_function_result" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_get_functiondef")?;
        let func = self.function_meta(oid)?;
        Ok(datum::text(match lower.as_str() {
          "pg_get_functiondef" => pg_get_functiondef(&func, false),
          "pg_get_function_arguments" => pg_get_function_arguments(&func),
          "pg_get_function_identity_arguments" => pg_get_function_identity_arguments(&func),
          _ => pg_get_function_result(&func),
        }))
      }
      "pg_get_viewdef" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let pretty = arg_li.get(1).and_then(datum::as_bool).unwrap_or(false);
        match arg_li.first() {
          Some(OwnedDatum::Oid(oid)) => {
            let raw = self
              .view_definition(*oid)
              .ok_or_else(|| Error::NotFound(format!("view {oid}")))?;
            Ok(datum::text(pg_get_viewdef(raw.as_bytes(), pretty)?))
          }
          Some(OwnedDatum::Int8(_)) | Some(OwnedDatum::Int4(_)) | Some(OwnedDatum::Int2(_)) => {
            let oid = self.uint_arg(arg_li, 0, "pg_get_viewdef")?;
            let raw = self
              .view_definition(oid)
              .ok_or_else(|| Error::NotFound(format!("view {oid}")))?;
            Ok(datum::text(pg_get_viewdef(raw.as_bytes(), pretty)?))
          }
          Some(OwnedDatum::Text(text)) => {
            if let Some(oid) = self.regclass_oid(text.as_str())
              && let Some(raw) = self.view_definition(oid)
            {
              return Ok(datum::text(pg_get_viewdef(raw.as_bytes(), pretty)?));
            }
            Ok(datum::text(pg_get_viewdef(
              text.as_str().as_bytes(),
              pretty,
            )?))
          }
          _ => Err(Error::InvalidArgument {
            function: String::from("pg_get_viewdef"),
            reason: "argument is not a view OID or definition",
          }),
        }
      }
      "quote_ident" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        Ok(datum::text(quote_ident(self.text_arg(
          arg_li,
          0,
          "quote_ident",
        )?)))
      }
      "quote_literal" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        Ok(datum::text(quote_literal(self.text_arg(
          arg_li,
          0,
          "quote_literal",
        )?)))
      }
      "format_type" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "format_type")?;
        let typmod = arg_li
          .get(1)
          .and_then(datum::as_i64)
          .and_then(|raw| i32::try_from(raw).ok())
          .unwrap_or(-1);
        Ok(datum::text(self.format_type(oid, typmod)))
      }
      "pg_typeof" => Ok(datum::text(match arg_li.first() {
        Some(value) => datum_type_name(value),
        None => "unknown",
      })),
      "to_regclass" => {
        let Some(value) = arg_li.first() else {
          return Ok(OwnedDatum::Null);
        };
        match value {
          OwnedDatum::Null => Ok(OwnedDatum::Null),
          OwnedDatum::Text(text) => Ok(
            self
              .regclass_oid(text.as_str())
              .map_or(OwnedDatum::Null, OwnedDatum::Oid),
          ),
          other => datum::as_i64(other)
            .and_then(|oid| u32::try_from(oid).ok())
            .filter(|oid| self.relation_exists(*oid))
            .map_or(Ok(OwnedDatum::Null), |oid| Ok(OwnedDatum::Oid(oid))),
        }
      }
      "has_table_privilege"
      | "has_database_privilege"
      | "has_schema_privilege"
      | "has_function_privilege"
      | "has_sequence_privilege"
      | "pg_has_role" => {
        if arg_li.iter().any(OwnedDatum::is_null) {
          return Ok(OwnedDatum::Null);
        }
        if lower == "has_table_privilege" {
          let oid = match arg_li.first() {
            Some(OwnedDatum::Text(name)) => self.regclass_oid(name.as_str()).unwrap_or(0),
            Some(other) => datum::as_i64(other)
              .and_then(|raw| u32::try_from(raw).ok())
              .unwrap_or(0),
            None => 0,
          };
          return Ok(OwnedDatum::Bool(oid != 0 && self.relation_exists(oid)));
        }
        Ok(OwnedDatum::Bool(true))
      }
      "obj_description" | "shobj_description" | "col_description" => Ok(OwnedDatum::Null),
      "pg_relation_size" | "pg_table_size" | "pg_total_relation_size" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = match arg_li.first() {
          Some(OwnedDatum::Text(name)) => self
            .regclass_oid(name.as_str())
            .ok_or_else(|| Error::UnknownRelation(name.to_string()))?,
          Some(other) => datum::as_i64(other)
            .and_then(|raw| u32::try_from(raw).ok())
            .ok_or_else(|| Error::InvalidArgument {
              function: String::from("pg_relation_size"),
              reason: "argument is not a relation OID or name",
            })?,
          None => return Ok(OwnedDatum::Null),
        };
        let total = lower == "pg_total_relation_size";
        Ok(OwnedDatum::Int8(self.relation_byte(oid, total) as i64))
      }
      "pg_database_size" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        self.database_size(arg_li)
      }
      "pg_tablespace_size" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        Ok(OwnedDatum::Int8(0))
      }
      "pg_size_pretty" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let raw = self.int_arg(arg_li, 0, "pg_size_pretty")?;
        Ok(datum::text(usage::pg_size_pretty(raw)))
      }
      "pg_blocking_pids" => Ok(OwnedDatum::Array(SqlArray::empty(SqlType::Int4))),
      "pg_cancel_backend" | "pg_terminate_backend" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let pid = self.int_arg(arg_li, 0, "pg_cancel_backend")?;
        // The host writes `SYS_CANCEL_SIGNAL` and CDC delivers it to the owning
        // node. This evaluator reports delivery acceptance for a live pid.
        Ok(OwnedDatum::Bool(pid > 0 && pid <= i64::from(i32::MAX)))
      }
      "pg_get_userbyid" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_get_userbyid")?;
        let name = self
          .find_in_scope(|tenant, _| self.source.role_by_oid(tenant, oid))
          .map_or_else(
            || self.ctx.session.user_name.clone(),
            |role| role.name.to_string(),
          );
        Ok(datum::text(name))
      }
      "aclexplode" => Ok(OwnedDatum::Array(SqlArray::empty(SqlType::Text))),
      "pg_advisory_lock" => self.advisory(arg_li, false, true),
      "pg_try_advisory_lock" => self.advisory(arg_li, false, false),
      "pg_advisory_xact_lock" => self.advisory(arg_li, true, true),
      "pg_try_advisory_xact_lock" => self.advisory(arg_li, true, false),
      "pg_advisory_unlock" => {
        if arg_li.iter().any(OwnedDatum::is_null) {
          return Ok(OwnedDatum::Null);
        }
        let key = self.advisory_key("pg_advisory_unlock", arg_li)?;
        let state = self.advisory_state("pg_advisory_unlock")?;
        Ok(OwnedDatum::Bool(state.borrow_mut().release(
          self.advisory_scope(),
          self.advisory_session(),
          key,
        )))
      }
      "pg_advisory_unlock_all" => {
        let state = self.advisory_state("pg_advisory_unlock_all")?;
        state
          .borrow_mut()
          .release_session(self.advisory_scope(), self.advisory_session());
        Ok(OwnedDatum::Null)
      }
      _ => Err(Error::NotFound(format!("function {name}"))),
    }
  }

  /// Commits transaction-local GUC overrides into the session overlay.
  pub fn commit_local(&self) {
    self.ctx.guc.borrow_mut().commit_local();
  }

  /// Rolls back transaction-local GUC overrides.
  pub fn rollback_local(&self) {
    self.ctx.guc.borrow_mut().rollback_local();
  }

  fn tenant(&self) -> TenantId {
    self.ctx.session.tenant_id
  }

  fn db(&self) -> anydb_base::DatabaseId {
    self.ctx.session.db_id
  }

  fn view_definition(&self, oid: u32) -> Option<String> {
    self.source.view_definition(self.tenant(), self.db(), oid)
  }

  fn relation_exists(&self, oid: u32) -> bool {
    if relation_by_oid(oid).is_some() {
      return true;
    }
    let tenant = self.tenant();
    let db = self.db();
    if self.source.table_by_oid(tenant, db, oid).is_some()
      || self.source.view_by_oid(tenant, db, oid).is_some()
    {
      return true;
    }
    let mut index = 0;
    while let Some(sequence) = self.source.sequence_at(tenant, db, index) {
      if sequence.pg_oid == oid {
        return true;
      }
      index += 1;
    }
    false
  }

  fn format_type(&self, oid: u32, typmod: i32) -> String {
    if oid == 0 {
      return String::from("-");
    }
    if let Some(item) = self.source.enum_by_oid(self.tenant(), self.db(), oid) {
      return item.name.to_string();
    }
    match OidMap::from_oid(Oid(oid)) {
      Some(sql_type) => format_type(sql_type, typmod),
      None => String::from("???"),
    }
  }

  /// Finds an index by its PostgreSQL OID across every visible scope.
  fn find_in_scope<T>(
    &self,
    mut find: impl FnMut(TenantId, anydb_base::DatabaseId) -> Option<T>,
  ) -> Option<T> {
    for (tenant, db) in self.ctx.scope_li(self.source) {
      if let Some(value) = find(tenant, db) {
        return Some(value);
      }
    }
    None
  }

  fn find_index(&self, oid: u32) -> Option<(String, TableMeta, IndexMeta)> {
    let oid_map = snapshot_oid_map(self.source, self.ctx);
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(table) = self.source.table_at(tenant, db, index) {
        let found = effective_index_li(&table, &oid_map)
          .into_iter()
          .find(|(item, _)| item.pg_oid == oid)
          .map(|(item, _)| item);
        if let Some(found) = found {
          let schema = self
            .source
            .schema_by_id(tenant, db, table.meta.schema_id)
            .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
          return Some((schema, table.meta, found));
        }
        index += 1;
      }
    }
    None
  }

  /// Finds a constraint by its derived PostgreSQL OID.
  fn find_constraint(&self, oid: u32) -> Option<(String, TableMeta, ConstraintMeta)> {
    let oid_map = snapshot_oid_map(self.source, self.ctx);
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(table) = self.source.table_at(tenant, db, index) {
        let found = table
          .meta
          .constraint_li
          .iter()
          .enumerate()
          .find(|(slot, _)| {
            oid_map.constraint(tenant, db, table.meta.pg_oid, *slot as u32) == Some(oid)
          })
          .map(|(_, constraint)| constraint.clone());
        if let Some(found) = found {
          let schema = self
            .source
            .schema_by_id(tenant, db, table.meta.schema_id)
            .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
          return Some((schema, table.meta, found));
        }
        index += 1;
      }
    }
    None
  }

  /// Builds a function descriptor from `pg_proc` dictionary or user routines.
  fn function_meta(&self, oid: u32) -> Result<FunctionMeta> {
    if let Some(row) = dict::proc_by_oid(oid) {
      let arg_li = row
        .arg_li
        .iter()
        .map(|arg_oid| FunctionArgMeta {
          mode: ArgMode::In,
          name: None,
          sql_type: OidMap::from_oid(Oid(*arg_oid)).unwrap_or(SqlType::Unknown),
          typmod: -1,
          default_expr: None,
        })
        .collect();
      return Ok(FunctionMeta {
        schema: String::from("pg_catalog"),
        name: String::from(row.name),
        arg_li,
        return_type: OidMap::from_oid(Oid(row.rettype)).unwrap_or(SqlType::Unknown),
        language: if row.lang == 13 {
          String::from("c")
        } else {
          String::from("internal")
        },
        body: String::from(row.src),
        expression_body: false,
      });
    }
    let routine = self
      .ctx
      .scope_li(self.source)
      .into_iter()
      .find_map(|(tenant, db)| {
        self
          .source
          .routine_li(tenant, db)
          .into_iter()
          .find(|routine| routine.oid == oid)
      })
      .ok_or_else(|| Error::NotFound(format!("function {oid}")))?;
    let schema = self.routine_schema_name(routine.namespace_oid);
    let language = dict::LANGUAGE_LI
      .iter()
      .find(|lang| lang.oid == routine.lang)
      .map_or_else(|| String::from("sql"), |lang| String::from(lang.name));
    let arg_li = routine
      .arg_ty_li
      .iter()
      .enumerate()
      .map(|(idx, arg_oid)| FunctionArgMeta {
        mode: ArgMode::In,
        name: routine
          .arg_name_li
          .get(idx)
          .filter(|n| !n.is_empty())
          .cloned(),
        sql_type: oid_to_sql_type(*arg_oid),
        typmod: -1,
        default_expr: None,
      })
      .collect();
    Ok(FunctionMeta {
      schema,
      name: routine.name,
      arg_li,
      return_type: oid_to_sql_type(routine.rettype),
      language,
      body: routine.src,
      expression_body: false,
    })
  }

  fn routine_schema_name(&self, namespace_oid: u32) -> String {
    if namespace_oid == 11 {
      return String::from(PG_CATALOG);
    }
    if namespace_oid == 0 || namespace_oid == 2_200 {
      return String::from("public");
    }
    for (tenant, db) in self.ctx.scope_li(self.source) {
      let mut index = 0;
      while let Some(schema) = self.source.schema_at(tenant, db, index) {
        if schema_pg_oid(schema.schema_id) == namespace_oid {
          return schema.name.to_string();
        }
        index += 1;
      }
    }
    String::from("public")
  }

  /// Resolves a table by OID and returns its storage size.
  fn relation_byte(&self, oid: u32, total: bool) -> u64 {
    let tenant = self.tenant();
    let db = self.db();
    let Some(table) = self.source.table_by_oid(tenant, db, oid) else {
      return 0;
    };
    let heap_byte = self
      .ctx
      .usage
      .table_li
      .iter()
      .filter(|row| {
        row.tenant_id == tenant && row.db_id == db && row.table_id == table.meta.table_id
      })
      .map(|row| row.storage_byte)
      .fold(0_u64, u64::saturating_add);
    if !total {
      return heap_byte;
    }
    heap_byte.saturating_add(
      self
        .ctx
        .usage
        .table_li
        .iter()
        .filter(|row| {
          row.tenant_id == tenant && row.db_id == db && row.table_id == table.meta.table_id
        })
        .map(|row| row.index_byte)
        .fold(0_u64, u64::saturating_add),
    )
  }

  /// Builds the `current_schemas` array of existing schema names.
  fn current_schema_array(&self, include_implicit: bool) -> Result<SqlArray> {
    let mut item_li: Vec<OwnedDatum> = Vec::new();
    let mut push = |name: &str| {
      if item_li
        .iter()
        .any(|item| datum::as_text(item) == Some(name))
      {
        return;
      }
      item_li.push(OwnedDatum::Text(name.into()));
    };
    if include_implicit {
      push(PG_CATALOG);
    }
    for schema in self.explicit_search_path() {
      if self.schema_id(&schema).is_some() {
        push(&schema);
      }
    }
    SqlArray::from_owned_slice(SqlType::Name, &item_li).map_err(|_| Error::InvalidArgument {
      function: String::from("current_schemas"),
      reason: "cannot encode schema array",
    })
  }

  /// Resolves a sequence by its possibly qualified name.
  fn sequence_by_name(&self, text: &str) -> Option<(SchemaId, String)> {
    let (schema_name, seq_name) = split_qualified(text)?;
    let tenant = self.tenant();
    let db = self.db();
    let schema_li: Vec<SchemaId> = match schema_name {
      Some(schema) => vec![self.schema_id(&schema)?],
      None => self
        .search_path()
        .into_iter()
        .filter_map(|schema| self.schema_id(&schema))
        .collect(),
    };
    for schema_id in schema_li {
      let mut index = 0;
      while let Some(meta) = self.source.sequence_at(tenant, db, index) {
        index += 1;
        if meta.schema_id == schema_id && meta.name.as_str() == seq_name {
          return Some((schema_id, seq_name));
        }
      }
    }
    None
  }

  /// Resolves a sequence by its PostgreSQL OID.
  fn sequence_by_oid(&self, oid: u32) -> Option<(SchemaId, String)> {
    let tenant = self.tenant();
    let db = self.db();
    let mut index = 0;
    while let Some(meta) = self.source.sequence_at(tenant, db, index) {
      index += 1;
      if meta.pg_oid == oid {
        return Some((meta.schema_id, meta.name.as_str().to_owned()));
      }
    }
    None
  }

  /// Resolves a possibly qualified relation name (table, view, index, sequence) to its OID.
  pub fn regclass_oid(&self, text: &str) -> Option<u32> {
    if let Ok(oid) = text.trim().parse::<u32>() {
      return self.relation_exists(oid).then_some(oid);
    }
    let (schema_name, rel_name) = split_qualified(text)?;
    if let Some(schema) = schema_name {
      if let Some(spec) = relation_in(&schema, &rel_name) {
        return Some(spec.oid);
      }
      let schema_id = self.schema_id(&schema)?;
      return self.relation_oid_in_schema(schema_id, &rel_name);
    }
    for schema in self.search_path() {
      if let Some(spec) = relation_in(&schema, &rel_name) {
        return Some(spec.oid);
      }
      if let Some(schema_id) = self.schema_id(&schema)
        && let Some(oid) = self.relation_oid_in_schema(schema_id, &rel_name)
      {
        return Some(oid);
      }
    }
    None
  }

  fn relation_oid_in_schema(&self, schema_id: SchemaId, rel_name: &str) -> Option<u32> {
    let tenant = self.tenant();
    let db = self.db();
    if let Some(table) = self.source.table_by_name(tenant, db, schema_id, rel_name) {
      return Some(table.meta.pg_oid);
    }
    let mut view_idx = 0;
    while let Some(view) = self.source.view_at(tenant, db, view_idx) {
      if view.schema_id == schema_id && view.name.as_str() == rel_name {
        return Some(view.view_id);
      }
      view_idx += 1;
    }
    let oid_map = snapshot_oid_map(self.source, self.ctx);
    let mut seq_idx = 0;
    while let Some(sequence) = self.source.sequence_at(tenant, db, seq_idx) {
      if sequence.schema_id == schema_id && sequence.name.as_str() == rel_name {
        return if sequence.pg_oid > 0 {
          Some(sequence.pg_oid)
        } else {
          oid_map.sequence(tenant, db, schema_id, seq_idx as u32)
        };
      }
      seq_idx += 1;
    }
    let mut table_idx = 0;
    while let Some(table) = self.source.table_at(tenant, db, table_idx) {
      if table.meta.schema_id == schema_id
        && let Some((idx, _)) = effective_index_li(&table, &oid_map)
          .into_iter()
          .find(|(idx, _)| idx.name.as_str() == rel_name)
      {
        return Some(idx.pg_oid);
      }
      table_idx += 1;
    }
    None
  }

  /// Resolves the first existing schema along `search_path`.
  fn resolve_current_schema(&self) -> Option<String> {
    for candidate in self.explicit_search_path() {
      if candidate.is_empty() {
        continue;
      }
      if self.schema_id(&candidate).is_some() {
        return Some(candidate);
      }
    }
    None
  }

  /// Explicit `search_path` entries without the implicit `pg_catalog`.
  fn explicit_search_path(&self) -> Vec<String> {
    let raw = self
      .ctx
      .guc
      .borrow()
      .get("search_path")
      .map_or_else(|| String::from("public"), str::to_owned);
    raw
      .split(',')
      .map(|part| self.expand_schema(part.trim().trim_matches('"')))
      .collect()
  }

  fn expand_schema(&self, schema: &str) -> String {
    if schema == "$user" {
      self.ctx.session.user_name.clone()
    } else {
      String::from(schema)
    }
  }

  /// Resolves an explicit schema name in the session database.
  fn schema_id(&self, name: &str) -> Option<SchemaId> {
    if name.eq_ignore_ascii_case(PG_CATALOG) {
      return Some(SchemaId::new(0));
    }
    if name.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
      return Some(SchemaId::new(u64::MAX));
    }
    let tenant = self.tenant();
    let db = self.db();
    let mut index = 0;
    while let Some(schema) = self.source.schema_at(tenant, db, index) {
      if schema.name.as_str().eq_ignore_ascii_case(name) {
        return Some(schema.schema_id);
      }
      index += 1;
    }
    None
  }

  /// Schemas of the implicit and explicit `search_path`, in lookup order.
  fn search_path(&self) -> Vec<String> {
    let mut path = vec![String::from(PG_CATALOG)];
    let raw = self.ctx.guc.borrow().get("search_path").map(str::to_owned);
    if let Some(raw) = raw {
      for part in raw.split(',') {
        let schema = self.expand_schema(part.trim().trim_matches('"'));
        if schema.is_empty() || schema.eq_ignore_ascii_case(PG_CATALOG) {
          continue;
        }
        path.push(schema);
      }
    }
    path
  }

  /// Implements both `pg_database_size(oid)` and `pg_database_size(name)`.
  fn database_size(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let target = match arg_li.first() {
      Some(OwnedDatum::Text(name)) => Some((None, Some(name.to_string()))),
      Some(other) => datum::as_i64(other)
        .and_then(|raw| u32::try_from(raw).ok())
        .map(|oid| (Some(oid), None)),
      None => None,
    };
    let Some((oid, name)) = target else {
      return Err(Error::InvalidArgument {
        function: String::from("pg_database_size"),
        reason: "argument is not a database OID or name",
      });
    };
    for tenant in self.visible_tenant_li() {
      let mut index = 0;
      while let Some(meta) = self.source.database_at(tenant, index) {
        let matched = match (&oid, &name) {
          (Some(oid), _) => meta.pg_oid == *oid,
          (_, Some(name)) => meta.name.as_str() == name.as_str(),
          _ => false,
        };
        if matched && self.ctx.session.admits(tenant, meta.db_id) {
          return Ok(OwnedDatum::Int8(self.ctx.usage.database_byte(
            &self.ctx.session,
            tenant,
            meta.db_id,
            self.ctx.now_ts,
          ) as i64));
        }
        index += 1;
      }
    }
    match name {
      Some(name) => Err(Error::UndefinedDatabase(name)),
      None => Ok(OwnedDatum::Null),
    }
  }

  /// Tenants the session may enumerate.
  fn visible_tenant_li(&self) -> Vec<TenantId> {
    if !matches!(self.ctx.session.scope, RoleScope::ClusterSuperuser) {
      return vec![self.ctx.session.tenant_id];
    }
    let mut tenant_li = Vec::new();
    let mut index = 0;
    while let Some(tenant) = self.source.tenant_at(index) {
      tenant_li.push(tenant);
      index += 1;
    }
    if tenant_li.is_empty() {
      tenant_li.push(self.ctx.session.tenant_id);
    }
    tenant_li
  }

  /// Looks up a table descriptor by OID under the session clamp.
  pub fn table_by_oid(&self, oid: u32) -> Option<TableMeta> {
    self
      .source
      .table_by_oid(self.tenant(), self.db(), oid)
      .map(|table| table.meta)
  }

  fn current_setting(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let name = self.text_arg(arg_li, 0, "current_setting")?.to_owned();
    let missing_ok = arg_li.get(1).and_then(datum::as_bool).unwrap_or(false);
    let value = self.ctx.guc.borrow().get(&name).map(str::to_owned);
    match value {
      Some(value) => Ok(datum::text(value)),
      None if missing_ok => Ok(OwnedDatum::Null),
      None => Err(Error::InvalidArgument {
        function: String::from("current_setting"),
        reason: "unrecognized configuration parameter",
      }),
    }
  }

  fn set_config(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    let name = self.text_arg(arg_li, 0, "set_config")?.to_owned();
    let value = arg_li.get(1).and_then(datum::to_text);
    let is_local = arg_li.get(2).and_then(datum::as_bool).unwrap_or(false);
    let changed = self
      .ctx
      .guc
      .borrow_mut()
      .set(&name, value.as_deref(), is_local);
    Ok(changed.map_or(OwnedDatum::Null, |value| datum::text(value.as_str())))
  }

  fn advisory_scope(&self) -> AdvisoryScope {
    AdvisoryScope::new(self.ctx.session.tenant_id, self.ctx.session.db_id)
  }

  fn advisory_session(&self) -> u64 {
    u64::try_from(self.ctx.backend_pid).unwrap_or(0)
  }

  fn advisory_state(&self, function: &str) -> Result<&Rc<RefCell<AdvisoryLockState>>> {
    self
      .ctx
      .advisory
      .as_ref()
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "advisory lock table is not attached",
      })
  }

  fn advisory_key(&self, function: &str, arg_li: &[OwnedDatum]) -> Result<AdvisoryKey> {
    match arg_li.len() {
      1 => Ok(AdvisoryKey::Big(self.int_arg(arg_li, 0, function)?)),
      2 => {
        let left = self.int_arg(arg_li, 0, function)?;
        let right = self.int_arg(arg_li, 1, function)?;
        let left = i32::try_from(left).map_err(|_| Error::InvalidArgument {
          function: String::from(function),
          reason: "first key exceeds int4",
        })?;
        let right = i32::try_from(right).map_err(|_| Error::InvalidArgument {
          function: String::from(function),
          reason: "second key exceeds int4",
        })?;
        Ok(AdvisoryKey::Pair(left, right))
      }
      _ => Err(Error::InvalidArgument {
        function: String::from(function),
        reason: "advisory lock takes one or two keys",
      }),
    }
  }

  fn advisory(&self, arg_li: &[OwnedDatum], xact: bool, blocking: bool) -> Result<OwnedDatum> {
    let fn_name = match (xact, blocking) {
      (false, true) => "pg_advisory_lock",
      (false, false) => "pg_try_advisory_lock",
      (true, true) => "pg_advisory_xact_lock",
      (true, false) => "pg_try_advisory_xact_lock",
    };
    if arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(OwnedDatum::Null);
    }
    let key = self.advisory_key(fn_name, arg_li)?;
    let scope = self.advisory_scope();
    let state_rc = self.advisory_state(fn_name)?;
    let mut state = state_rc.borrow_mut();
    match state.acquire(scope, self.advisory_session(), key, xact, blocking) {
      Ok(granted) => {
        if blocking {
          Ok(OwnedDatum::Null)
        } else {
          Ok(OwnedDatum::Bool(granted))
        }
      }
      Err(err @ Error::LockNotAvailable(_)) => {
        *self.ctx.advisory_wait.borrow_mut() = Some(state.notify_for(scope, key));
        Err(err)
      }
      Err(err) => Err(err),
    }
  }

  fn int_arg(&self, arg_li: &[OwnedDatum], index: usize, function: &str) -> Result<i64> {
    arg_li
      .get(index)
      .and_then(datum::as_i64)
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "argument is not an integer",
      })
  }

  fn uint_arg(&self, arg_li: &[OwnedDatum], index: usize, function: &str) -> Result<u32> {
    let raw = self.int_arg(arg_li, index, function)?;
    u32::try_from(raw).map_err(|_| Error::InvalidArgument {
      function: String::from(function),
      reason: "argument is not a valid OID",
    })
  }

  fn text_arg<'b>(
    &'b self,
    arg_li: &'b [OwnedDatum],
    index: usize,
    function: &str,
  ) -> Result<&'b str> {
    arg_li
      .get(index)
      .and_then(datum::as_text)
      .ok_or_else(|| Error::InvalidArgument {
        function: String::from(function),
        reason: "argument is not text",
      })
  }
}

fn nullable(arg_li: &[OwnedDatum], index: usize) -> bool {
  arg_li.get(index).is_none_or(OwnedDatum::is_null)
}

/// Splits a possibly quoted `schema.name`, honouring `""` escapes.
///
/// Unquoted parts fold to lower case like PostgreSQL; quoted parts keep their
/// exact spelling and may themselves contain dots.
fn split_qualified(text: &str) -> Option<(Option<String>, String)> {
  let raw = text.trim();
  if raw.is_empty() {
    return None;
  }
  let mut part_li: Vec<(bool, String)> = Vec::new();
  let mut current = String::new();
  let mut quoted = false;
  let mut part_quoted = false;
  let mut char_iter = raw.chars().peekable();
  while let Some(ch) = char_iter.next() {
    match ch {
      '"' if quoted && char_iter.peek() == Some(&'"') => {
        let _ = char_iter.next();
        current.push('"');
      }
      '"' => {
        quoted = !quoted;
        part_quoted = true;
      }
      '.' if !quoted => {
        part_li.push((part_quoted, take(&mut current)));
        part_quoted = false;
      }
      _ => current.push(ch),
    }
  }
  if quoted {
    return None;
  }
  part_li.push((part_quoted, current));
  let fold = |(is_quoted, part): (bool, String)| -> String {
    if is_quoted {
      part
    } else {
      part.trim().to_ascii_lowercase()
    }
  };
  if part_li.len() > 2 || part_li.iter().all(|(_, part)| part.trim().is_empty()) {
    return None;
  }
  let name = fold(part_li.pop()?);
  if name.is_empty() {
    return None;
  }
  Some((part_li.pop().map(fold), name))
}

fn oid_to_sql_type(oid: u32) -> SqlType {
  OidMap::from_oid(Oid(oid))
    .or_else(|| OidMap::element_type(Oid(oid)).map(|_| SqlType::AnyArray))
    .unwrap_or(SqlType::Unknown)
}

/// PostgreSQL type name of one evaluated datum.
fn datum_type_name(value: &OwnedDatum) -> &'static str {
  match value {
    OwnedDatum::Null => "unknown",
    OwnedDatum::Bool(_) => "boolean",
    OwnedDatum::Int1(_) => "i8",
    OwnedDatum::Uint1(_) => "u8",
    OwnedDatum::Int2(_) => "smallint",
    OwnedDatum::Uint2(_) => "u16",
    OwnedDatum::Int4(_) => "integer",
    OwnedDatum::Uint4(_) => "u32",
    OwnedDatum::Int8(_) => "bigint",
    OwnedDatum::Uint8(_) => "u64",
    OwnedDatum::Int128(_) => "i128",
    OwnedDatum::Uint128(_) => "u128",
    OwnedDatum::Float4(_) => "real",
    OwnedDatum::Float8(_) => "double precision",
    OwnedDatum::Text(_) => "text",
    OwnedDatum::Bytea(_) => "bytea",
    OwnedDatum::Uuid(_) => "uuid",
    OwnedDatum::Timestamp(_) => "timestamp with time zone",
    OwnedDatum::Date(_) => "date",
    OwnedDatum::Time(_) => "time without time zone",
    OwnedDatum::TimeTz(..) => "time with time zone",
    OwnedDatum::Interval(_) => "interval",
    OwnedDatum::Vector(_) => "vector",
    OwnedDatum::Oid(_) => "oid",
    OwnedDatum::Jsonb(_) => "jsonb",
    OwnedDatum::Inet(_) => "inet",
    OwnedDatum::Numeric(_) => "numeric",
    OwnedDatum::Array(_) => "anyarray",
  }
}

const KEYWORD_LI: &str = "abort,absolute,access,action,add,admin,after,aggregate,all,also,alter,always,analyse,analyze,and,any,array,as,asc,asensitive,assertion,assignment,asymmetric,at,atomic,attach,attribute,authorization,backward,before,begin,between,bigint,binary,bit,boolean,both,breadth,by,cache,call,called,cascade,cascaded,case,cast,catalog,catalog_name,chain,char,character,characteristics,check,checkpoint,class,close,cluster,coalesce,collate,collation,column,columns,comment,comments,commit,committed,compression,concurrently,configuration,conflict,connection,constraint,constraints,content,continue,conversion,copy,cost,create,cross,csv,cube,current,current_catalog,current_date,current_role,current_schema,current_time,current_timestamp,current_user,cursor,cycle,data,database,day,deallocate,dec,decimal,declare,default,defaults,deferrable,deferred,definer,delete,delimiter,delimiters,depends,depth,desc,detach,dictionary,disable,discard,distinct,do,document,domain,double,drop,each,else,enable,encoding,encrypted,end,enum,error,escape,event,except,exclude,excluding,exclusive,execute,exists,explain,expression,extension,external,extract,false,family,fetch,filter,finalize,first,float,following,for,force,foreign,format,forward,freeze,from,full,function,functions,generated,global,grant,granted,greatest,group,grouping,groups,handler,having,header,hold,hour,identity,if,ilike,immediate,immutable,implicit,import,in,include,including,increment,indent,index,indexes,inherit,inherits,initially,inline,inner,inout,input,insensitive,insert,instead,int,integer,intersect,interval,into,invoker,is,isnull,isolation,join,json,json_array,json_arrayagg,json_exists,json_object,json_objectagg,json_query,json_scalar,json_serialize,json_table,json_value,keep,key,keys,label,language,large,last,lateral,leading,leakproof,least,left,level,like,limit,listen,load,local,localtime,localtimestamp,location,lock,locked,logged,mapping,match,matched,materialized,maxvalue,merge,merge_action,method,minute,minvalue,mode,month,move,name,names,national,natural,nchar,nclob,new,next,nfc,nfd,nfkc,nfkd,no,none,nothing,not,notnull,nowait,null,nullif,nulls,numeric,object,of,off,offset,oids,old,omit,on,only,operator,option,options,or,order,ordinality,others,out,outer,over,overlaps,overlay,overriding,owned,owner,parallel,parameter,parser,partial,partition,passing,password,past,path,placing,plan,plans,policy,position,preceding,precision,prepare,prepared,preserve,primary,prior,privileges,procedural,procedure,procedures,program,publication,quote,range,read,real,reassign,recheck,recursive,ref,references,referencing,refresh,reindex,relative,release,rename,repeatable,replace,replica,reset,restart,restrict,return,returning,returns,revoke,right,role,rollback,rollup,routine,routines,row,rows,rule,savepoint,scalar,schema,schemas,scroll,search,second,security,select,sequence,sequences,serializable,server,session,session_user,set,sets,share,show,similar,simple,skip,smallint,snapshot,some,sql,stable,standalone,start,statement,statistics,stdin,stdout,storage,stored,strict,string,strip,subscription,substring,support,symmetric,sysid,system,system_user,table,tables,tablesample,tablespace,temp,template,temporary,text,then,ties,time,timestamp,to,trailing,transaction,transform,treat,trigger,trim,true,truncate,trusted,type,types,uescape,unbounded,uncommitted,unencrypted,union,unique,unknown,unlisten,unlogged,until,update,user,using,vacuum,valid,validate,validator,value,varchar,variadic,varying,verbose,version,view,views,volatile,when,where,whitespace,window,with,within,without,work,wrapper,write,xml,xmlattributes,xmlconcat,xmlelement,xmlexists,xmlforest,xmlnamespaces,xmlparse,xmlpi,xmlroot,xmlserialize,xmltable,year,yes,zone";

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
use ihash::HashSet;

use crate::{
  SetvalRequest,
  advisory::{
    AdvisoryKey, AdvisoryLockState, AdvisoryMode, AdvisoryOp, AdvisoryRemote, AdvisoryReply,
    AdvisoryScope,
  },
  datum, dict,
  error::{Error, Result},
  oid::snapshot_oid_map,
  relation::{INFORMATION_SCHEMA, PG_CATALOG, relation_by_oid, relation_in},
  scan::{GucWrite, SysContext, effective_index_li},
  source::{ActivityMeta, BackendSignal, BackendSignalKind, MetaSource, schema_pg_oid},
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
      "current_user" | "current_role" | "user" => Ok(datum::text(&self.ctx.session.user_name)),
      "session_user" => Ok(datum::text(&self.ctx.session.login_user_name)),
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
        let Some((schema_id, name)) = self.resolve_seq_arg(arg_li)? else {
          return Ok(OwnedDatum::Null);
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
      "setval" => {
        let Some((schema_id, name)) = self.resolve_seq_arg(arg_li)? else {
          return Ok(OwnedDatum::Null);
        };
        if nullable(arg_li, 1) {
          return Ok(OwnedDatum::Null);
        }
        let val = self.int_arg(arg_li, 1, "setval")?;
        if arg_li.len() >= 3 && nullable(arg_li, 2) {
          return Ok(OwnedDatum::Null);
        }
        let is_called = arg_li.get(2).and_then(datum::as_bool).unwrap_or(true);
        let Some(state) = &self.ctx.sequence else {
          return Err(Error::NotFound(String::from("sequence state")));
        };
        let done = state.borrow_mut().request_setval(SetvalRequest {
          tenant_id: self.ctx.session.tenant_id,
          db_id: self.ctx.session.db_id,
          schema_id,
          name,
          value: val,
          is_called,
        })?;
        Ok(OwnedDatum::Int8(done))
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
      "format" => self.format_pg(arg_li),
      "hashtext" => self.eval_hashtext(arg_li),
      "hashtextextended" => self.eval_hashtextextended(arg_li),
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
      "has_table_privilege" | "has_column_privilege" | "has_any_column_privilege" => {
        if arg_li.iter().any(OwnedDatum::is_null) {
          return Ok(OwnedDatum::Null);
        }
        // Two-argument forms name the table first; the overloaded forms put
        // the inspected role first.
        let table_idx = match lower.as_str() {
          "has_table_privilege" | "has_any_column_privilege" if arg_li.len() == 2 => 0,
          "has_column_privilege" if arg_li.len() == 3 => 0,
          _ => 1,
        };
        let oid = self.relation_oid_arg(arg_li.get(table_idx));
        Ok(OwnedDatum::Bool(oid != 0 && self.relation_exists(oid)))
      }
      "has_database_privilege"
      | "has_schema_privilege"
      | "has_function_privilege"
      | "has_sequence_privilege"
      | "has_parameter_privilege" => {
        if arg_li.iter().any(OwnedDatum::is_null) {
          return Ok(OwnedDatum::Null);
        }
        Ok(OwnedDatum::Bool(true))
      }
      "pg_relation_is_updatable" => {
        if arg_li.iter().any(OwnedDatum::is_null) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.relation_oid_arg(arg_li.first());
        // PostgreSQL reports the bitmask of INSERT|UPDATE|DELETE (8|4|16) for
        // an ordinary table and zero for a relation without an updatable path.
        let updatable = self
          .source
          .table_by_oid(self.tenant(), self.db(), oid)
          .is_some();
        Ok(OwnedDatum::Int4(if updatable { 28 } else { 0 }))
      }
      "pg_has_role" => self.eval_pg_has_role(arg_li),
      "pg_table_is_visible" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_table_is_visible")?;
        Ok(OwnedDatum::Bool(self.relation_exists(oid)))
      }
      "pg_type_is_visible" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_type_is_visible")?;
        Ok(OwnedDatum::Bool(self.type_is_visible(oid)))
      }
      "pg_function_is_visible" => {
        if nullable(arg_li, 0) {
          return Ok(OwnedDatum::Null);
        }
        let oid = self.uint_arg(arg_li, 0, "pg_function_is_visible")?;
        Ok(OwnedDatum::Bool(self.function_is_visible(oid)))
      }
      "parse_ident" => self.parse_ident(arg_li),
      "pg_get_serial_sequence" => self.get_serial_sequence(arg_li),
      "information_schema._pg_char_max_length" => {
        if arg_li.iter().any(OwnedDatum::is_null) {
          return Ok(OwnedDatum::Null);
        }
        let typid = self.uint_arg(arg_li, 0, "_pg_char_max_length")?;
        let typmod = self.int_arg(arg_li, 1, "_pg_char_max_length")?;
        Ok(match (typid, typmod) {
          (1042 | 1043, mod_) if mod_ >= 4 => {
            OwnedDatum::Int4(i32::try_from(mod_ - 4).unwrap_or(i32::MAX))
          }
          _ => OwnedDatum::Null,
        })
      }
      "information_schema._pg_truetypid" => {
        let (atttypid, _, typoid, typbase, _) = truetype_parts(arg_li);
        let (Some(atttypid), Some(typoid)) = (atttypid, typoid) else {
          // Degrade to the first scalar argument when a composite row is not
          // available, matching the direct-call form `_pg_truetypid(oid, oid)`.
          return Ok(
            arg_li
              .first()
              .filter(|value| !value.is_null())
              .cloned()
              .unwrap_or(OwnedDatum::Null),
          );
        };
        Ok(OwnedDatum::Oid(if atttypid != typoid {
          atttypid
        } else {
          typbase.unwrap_or(0)
        }))
      }
      "information_schema._pg_truetypmod" => {
        let (atttypid, atttypmod, typoid, _, typtypmod) = truetype_parts(arg_li);
        let (Some(atttypid), Some(typoid)) = (atttypid, typoid) else {
          return Ok(
            arg_li
              .first()
              .filter(|value| !value.is_null())
              .cloned()
              .unwrap_or(OwnedDatum::Null),
          );
        };
        let value = if atttypid != typoid {
          atttypmod.unwrap_or(-1)
        } else {
          typtypmod.unwrap_or(-1)
        };
        Ok(OwnedDatum::Int4(value))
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
        // Both overloads are declared `STRICT`: a NULL in any argument,
        // including the two-argument timeout, yields NULL.
        if arg_li.iter().any(OwnedDatum::is_null) {
          return Ok(OwnedDatum::Null);
        }
        self.backend_signal(&lower, arg_li)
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
      // `LISTEN` registration lives in the session host; the evaluator exposes
      // the channels that host attached to this context.
      "pg_listening_channels" => {
        let ref_li: Vec<&str> = self
          .ctx
          .listening_channel_li
          .iter()
          .map(String::as_str)
          .collect();
        SqlArray::from_text_slice(&ref_li)
          .map(OwnedDatum::Array)
          .map_err(|_| Error::InvalidArgument {
            function: String::from("pg_listening_channels"),
            reason: "cannot build channel array",
          })
      }
      "pg_advisory_lock" => self.advisory(arg_li, false, true, false),
      "pg_try_advisory_lock" => self.advisory(arg_li, false, false, false),
      "pg_advisory_xact_lock" => self.advisory(arg_li, true, true, false),
      "pg_try_advisory_xact_lock" => self.advisory(arg_li, true, false, false),
      "pg_advisory_lock_shared" => self.advisory(arg_li, false, true, true),
      "pg_try_advisory_lock_shared" => self.advisory(arg_li, false, false, true),
      "pg_advisory_xact_lock_shared" => self.advisory(arg_li, true, true, true),
      "pg_try_advisory_xact_lock_shared" => self.advisory(arg_li, true, false, true),
      "pg_advisory_unlock" | "pg_advisory_unlock_shared" => {
        if arg_li.iter().any(OwnedDatum::is_null) {
          return Ok(OwnedDatum::Null);
        }
        let shared = lower == "pg_advisory_unlock_shared";
        let key = self.advisory_key(&lower, arg_li)?;
        if self.advisory_remote().is_some() {
          let op = AdvisoryOp::Unlock { key, shared };
          return match self.advisory_remote_reply(op) {
            Some(AdvisoryReply::Unlocked(released)) => Ok(OwnedDatum::Bool(released)),
            _ => self
              .advisory_remote_request(op)
              .map(|()| OwnedDatum::Bool(false)),
          };
        }
        let state = self.advisory_state(&lower)?;
        Ok(OwnedDatum::Bool(state.borrow_mut().release(
          self.advisory_scope(),
          self.advisory_session(),
          key,
          shared,
        )))
      }
      "pg_advisory_unlock_all" => {
        if self.advisory_remote().is_some() {
          let op = AdvisoryOp::UnlockAll;
          return match self.advisory_remote_reply(op) {
            Some(AdvisoryReply::Unlocked(_)) => Ok(OwnedDatum::Null),
            _ => self.advisory_remote_request(op).map(|()| OwnedDatum::Null),
          };
        }
        let state = self.advisory_state("pg_advisory_unlock_all")?;
        state
          .borrow_mut()
          .release_session(self.advisory_scope(), self.advisory_session());
        Ok(OwnedDatum::Null)
      }
      _ => Err(Error::NotFound(format!("function {name}"))),
    }
  }

  fn resolve_seq_arg(
    &self,
    arg_li: &[OwnedDatum],
  ) -> Result<Option<(anydb_base::SchemaId, String)>> {
    let Some(value) = arg_li.first() else {
      return Ok(None);
    };
    let resolved = match value {
      OwnedDatum::Null => return Ok(None),
      OwnedDatum::Text(text) => self.sequence_by_name(text.as_str()),
      other => datum::as_i64(other)
        .and_then(|oid| u32::try_from(oid).ok())
        .and_then(|oid| self.sequence_by_oid(oid)),
    };
    resolved
      .map(Some)
      .ok_or_else(|| Error::NotFound(String::from("sequence")))
  }
}

mod backend;
mod misc;
mod query;
mod support;

use self::support::*;

/// Extracts `(atttypid, atttypmod, typ.oid, typ.typbasetype, typ.typtypmod)`.
///
/// Composite `pg_attribute`/`pg_type` rows reach the evaluator as packed
/// arrays; a direct scalar call is also accepted for the two-OID form.
type TrueTypeParts = (
  Option<u32>,
  Option<i32>,
  Option<u32>,
  Option<u32>,
  Option<i32>,
);

fn truetype_parts(arg_li: &[OwnedDatum]) -> TrueTypeParts {
  let att = arg_li.first();
  let typ = arg_li.get(1);
  let atttypid = att
    .and_then(|row| row_field(row, 2))
    .or_else(|| att.cloned())
    .and_then(|value| datum::as_i64(&value))
    .and_then(|raw| u32::try_from(raw).ok());
  let atttypmod = att
    .and_then(|row| row_field(row, 8))
    .and_then(|value| datum::as_i64(&value))
    .and_then(|raw| i32::try_from(raw).ok());
  let typoid = typ
    .and_then(|row| row_field(row, 0))
    .or_else(|| typ.cloned())
    .and_then(|value| datum::as_i64(&value))
    .and_then(|raw| u32::try_from(raw).ok());
  let typbase = typ
    .and_then(|row| row_field(row, 24))
    .and_then(|value| datum::as_i64(&value))
    .and_then(|raw| u32::try_from(raw).ok());
  let typtypmod = typ
    .and_then(|row| row_field(row, 25))
    .and_then(|value| datum::as_i64(&value))
    .and_then(|raw| i32::try_from(raw).ok());
  (atttypid, atttypmod, typoid, typbase, typtypmod)
}

/// Reads one positional field of a composite datum stored as a packed array.
fn row_field(value: &OwnedDatum, idx: usize) -> Option<OwnedDatum> {
  match value {
    OwnedDatum::Array(array) => array.as_ref().get_owned(idx),
    _ => None,
  }
}

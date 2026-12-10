//! PostgreSQL implementation of the compile-time system-view provider.
//!
//! [`SysViewProviderSpi`] is a zero-sized metadata marker answering the
//! context-free questions the planner asks. Session-dependent work such as
//! builtin evaluation and relation materialization lives on [`PgSysViewProvider`]
//! through [`SysViewHostSpi`], so the executor never names a PostgreSQL type.

use core::cell::{Cell, RefCell};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{OwnedDatum, SchemaId, SqlType};
use anydb_exec::{DataRow, Error as ExecError, Result as ExecResult, SysViewHostSpi};
use anydb_sql_dialect::SysViewProviderSpi;
use ihash::HashMap;

use crate::{
  Error, INFORMATION_SCHEMA, INFORMATION_SCHEMA_ID, Lookup, MetaSource, PG_CATALOG,
  PG_CATALOG_SCHEMA_ID, SnapshotSource, SysContext, SysFuncEval, VirtualSysTableScan,
  is_billing_view, is_readonly_system_id, is_system_schema, is_tenant_scope_view, relation_by_oid,
  relation_in, schema_pg_oid, system_schema_of,
};

/// System-view provider carrying one session's catalog snapshot.
#[derive(Debug, Clone)]
pub struct PgSysViewProvider {
  /// Session identity, settings and metering snapshot.
  pub ctx: SysContext,
  /// Catalog snapshot of visible objects.
  pub source: SnapshotSource,
  /// Open streaming scans, keyed by handle.
  pub scan_map: RefCell<HashMap<u32, ScanCursor>>,
  /// Next scan handle.
  pub scan_seq: Cell<u32>,
}

/// One open virtual scan.
#[derive(Debug, Clone)]
pub enum ScanCursor {
  /// Materialization deferred until the first batch is requested, retaining
  /// the optional `attrelid` point-lookup key.
  Pending { view_id: u32, attrelid: Option<u32> },
  /// Materialized rows consumed from the front one batch at a time.
  Ready(VecDeque<DataRow>),
}

impl PgSysViewProvider {
  /// Builds a provider over one session and catalog snapshot.
  pub fn new(ctx: SysContext, source: SnapshotSource) -> Self {
    Self {
      ctx,
      source,
      scan_map: RefCell::new(HashMap::default()),
      scan_seq: Cell::new(1),
    }
  }

  /// Ends the transaction-local GUC overlay on commit.
  ///
  /// PostgreSQL drops every `SET LOCAL` value at `COMMIT`; only an explicit
  /// session-level `SET` survives, so the overlay is discarded rather than
  /// merged into the session map.
  pub fn commit_guc(&self) {
    self.ctx.guc.borrow_mut().commit_local();
  }

  /// Rolls back transaction-local GUC overrides.
  pub fn rollback_guc(&self) {
    self.ctx.guc.borrow_mut().rollback_local();
  }

  /// Clones the attached cluster advisory handle, if any.
  pub fn advisory_remote_cloned(&self) -> Option<Rc<crate::AdvisoryRemote>> {
    self.ctx.advisory_remote.clone()
  }

  /// Replaces the attached cluster advisory handle so nested hosts share one session log.
  pub fn set_advisory_remote(&mut self, remote: Option<Rc<crate::AdvisoryRemote>>) {
    self.ctx.advisory_remote = remote;
  }

  /// Materializes one virtual relation with the pushed `attrelid` point lookup.
  pub fn scan_row_attrelid(&self, view_id: u32, attrelid: Option<u32>) -> ExecResult<Vec<DataRow>> {
    let spec =
      relation_by_oid(view_id).ok_or_else(|| ExecError::UnknownRelation(view_id.to_string()))?;
    let lookup = attrelid.map_or_else(Lookup::none, Lookup::by_attrelid);
    let mut scan = VirtualSysTableScan::new(spec, &self.source, &self.ctx, lookup);
    Ok(scan.collect())
  }
}

impl SysViewProviderSpi for PgSysViewProvider {
  fn is_system_schema(schema: &str) -> bool {
    is_system_schema(schema)
  }

  fn implicit_system_schema() -> Option<&'static str> {
    Some(PG_CATALOG)
  }

  fn system_schema_id() -> SchemaId {
    PG_CATALOG_SCHEMA_ID
  }

  fn system_schema_name() -> &'static str {
    PG_CATALOG
  }

  fn system_schema_of(schema: &str) -> Option<SchemaId> {
    system_schema_of(schema)
  }

  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    if schema.eq_ignore_ascii_case(PG_CATALOG) {
      Some(PG_CATALOG)
    } else if schema.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
      Some(INFORMATION_SCHEMA)
    } else {
      None
    }
  }

  fn system_schema_name_of_id(schema_id: SchemaId) -> Option<&'static str> {
    if schema_id == PG_CATALOG_SCHEMA_ID {
      Some(PG_CATALOG)
    } else if schema_id == INFORMATION_SCHEMA_ID {
      Some(INFORMATION_SCHEMA)
    } else {
      None
    }
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    relation_in(schema, name).is_some()
  }

  fn is_billing_view(view_id: u32) -> bool {
    is_billing_view(view_id)
  }

  fn is_tenant_scope_view(view_id: u32) -> bool {
    is_tenant_scope_view(view_id)
  }

  fn is_readonly_system_id(id: u32) -> bool {
    is_readonly_system_id(id) || is_billing_view(id)
  }

  fn is_typeof_fn(name: &str) -> bool {
    name.eq_ignore_ascii_case("pg_typeof") || name.eq_ignore_ascii_case("typeof")
  }
}

impl SysViewHostSpi for PgSysViewProvider {
  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    let mut eval = SysFuncEval::new(&self.ctx, &self.source);
    eval.eval(name, arg_li).map_err(to_exec_error)
  }

  fn resolve_relation_id(&self, text: &str) -> ExecResult<u32> {
    let eval = SysFuncEval::new(&self.ctx, &self.source);
    eval
      .regclass_oid(text)
      .ok_or_else(|| ExecError::UnknownRelation(text.to_owned()))
  }

  fn resolve_reg_id(&self, target: SqlType, text: &str) -> ExecResult<u32> {
    let eval = SysFuncEval::new(&self.ctx, &self.source);
    eval.resolve_reg_id(target, text).map_err(to_exec_error)
  }

  fn render_reg_name(&self, target: SqlType, oid: u32) -> ExecResult<String> {
    let eval = SysFuncEval::new(&self.ctx, &self.source);
    eval.render_reg_name(target, oid).map_err(to_exec_error)
  }

  fn resolve_namespace_id(&self, text: &str) -> ExecResult<u32> {
    let trimmed = text.trim();
    if let Ok(oid) = trimmed.parse::<u32>() {
      return Ok(oid);
    }
    // Quoted identifiers keep their case and unescape `""`; unquoted names
    // fold to lower case, matching PostgreSQL's identifier rules.
    let (name, quoted) = match trimmed
      .strip_prefix('"')
      .and_then(|rest| rest.strip_suffix('"'))
    {
      Some(body) => (body.replace("\"\"", "\""), true),
      None => (trimmed.to_ascii_lowercase(), false),
    };
    let matches = |candidate: &str| {
      if quoted {
        candidate == name
      } else {
        candidate.eq_ignore_ascii_case(&name)
      }
    };
    if matches(PG_CATALOG) {
      return Ok(schema_pg_oid(SchemaId::new(0)));
    }
    if matches(INFORMATION_SCHEMA) {
      return Ok(schema_pg_oid(SchemaId::new(u64::MAX)));
    }
    let tenant = self.ctx.session.tenant_id;
    let db = self.ctx.session.db_id;
    let mut index = 0;
    while let Some(schema) = self.source.schema_at(tenant, db, index) {
      if matches(schema.name.as_str()) {
        return Ok(schema_pg_oid(schema.schema_id));
      }
      index += 1;
    }
    Err(ExecError::SysView {
      sqlstate: "3F000",
      message: format!("schema \"{name}\" does not exist"),
    })
  }

  fn setting(&self, name: &str) -> Option<String> {
    let mut guc = self.ctx.guc.borrow_mut();
    guc.seed(&self.ctx.setting_li);
    guc.get(name).map(str::to_owned)
  }

  fn open_scan(&self, view_id: u32, key_opt: Option<u32>) -> ExecResult<u32> {
    let scan_id = self.scan_seq.get();
    self.scan_seq.set(scan_id.wrapping_add(1));
    self.scan_map.borrow_mut().insert(
      scan_id,
      ScanCursor::Pending {
        view_id,
        attrelid: key_opt,
      },
    );
    Ok(scan_id)
  }

  fn next_batch(&self, scan_id: u32, limit: usize) -> ExecResult<Vec<DataRow>> {
    let mut map = self.scan_map.borrow_mut();
    let cursor = map
      .get_mut(&scan_id)
      .ok_or_else(|| ExecError::Invalid("system scan handle is closed"))?;
    if let ScanCursor::Pending { view_id, attrelid } = *cursor {
      *cursor = ScanCursor::Ready(self.scan_row_attrelid(view_id, attrelid)?.into());
    }
    let ScanCursor::Ready(row_li) = cursor else {
      return Ok(Vec::new());
    };
    let take = limit.min(row_li.len());
    // Draining the front keeps one copy per row; slicing a `Vec` on every
    // batch would copy the whole remaining tail.
    Ok(row_li.drain(..take).collect())
  }

  fn close_scan(&self, scan_id: u32) {
    self.scan_map.borrow_mut().remove(&scan_id);
  }

  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    let name = value.as_datum().sql_type().unwrap_or(fallback_ty).name();
    Ok(OwnedDatum::Text(name.into()))
  }

  fn wait_advisory(&self) -> impl Future<Output = ExecResult<()>> {
    let remote = self.ctx.advisory_remote.clone();
    let notify = self.ctx.advisory_wait.borrow_mut().take();
    async move {
      if let Some(remote) = remote {
        return remote.run_pending().await.map_err(to_exec_error);
      }
      if let Some(notify) = notify {
        notify.notified().await;
      }
      Ok(())
    }
  }

  fn refill_sequence(&self) -> impl Future<Output = ExecResult<()>> {
    let hook = self.ctx.sequence_refill.clone();
    async move {
      let Some(hook) = hook else {
        return Err(ExecError::SequenceRefill);
      };
      hook.call().await.map_err(to_exec_error)
    }
  }

  fn begin_eval(&self) {
    if let Some(state) = &self.ctx.sequence {
      state.borrow_mut().begin_eval();
    }
    if let Some(remote) = &self.ctx.advisory_remote {
      remote.reset_eval();
    }
  }

  fn reset_eval_cursor(&self) {
    if let Some(state) = &self.ctx.sequence {
      state.borrow_mut().reset_eval_cursor();
    }
    if let Some(remote) = &self.ctx.advisory_remote {
      remote.reset_cursor();
    }
  }

  fn finish_eval(&self) {
    if let Some(state) = &self.ctx.sequence {
      state.borrow_mut().finish_eval();
    }
    if let Some(remote) = &self.ctx.advisory_remote {
      remote.reset_eval();
    }
  }
}

/// Maps a system-view failure into the executor diagnostic carrier.
fn to_exec_error(err: Error) -> ExecError {
  match err {
    Error::LockNotAvailable(_) => ExecError::AdvisoryLockWait,
    Error::SequenceRefill => ExecError::SequenceRefill,
    _ => ExecError::SysView {
      sqlstate: err.sqlstate(),
      message: err.to_string(),
    },
  }
}

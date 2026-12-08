//! Transactional synchronous PL/pgSQL SQL host (`PlSessionHost`).
//!
//! Preloads active table snapshots from the caller's session/transaction,
//! evaluates embedded SQL statements synchronously through `anydb_plan` and
//! `anydb_exec`, maintains an undo log for `EXCEPTION` savepoint rollback, and
//! flushes surviving mutations back cleanly when the routine finishes.

mod boundary;
mod eval;
mod eval_fn;
mod host;
mod insert;
mod memtable;
mod nested;
mod sql_host;
mod util;

use core::{cmp::Ordering, mem::take, ops::Range};
use std::{borrow::Cow, collections::BTreeSet, rc::Rc};

use anydb_base::{ColId, DatabaseId, OwnedDatum, RoleId, RoleScope, SqlType, TableId, TenantId};
use anydb_catalog::{ConstraintKind, GeneratedKind, TableMeta};
use anydb_exec::{
  DataRow, Error, EvalEnv, NoSysViewProvider, SlotValue, cmp_datum, dialect_policy, eval_expr_env,
  predicate_holds_env,
};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_pg_binder::bind_sql;
use anydb_pg_err::OidMap;
use anydb_plan::{
  AggFunc, AggregateNode, BindContext, CatalogView, ConflictAction, ExprTy, PlanId, PlanIr,
  PlanNode, PlanRef, RoleContext, Slot, StmtKind, SubqueryKind, SubqueryRef, TableFunc,
  TableSnapshot, WindowNode,
};
use anydb_plpgsql::{
  ColumnDesc, Error as PlError, Notice, NoticeLevel, PlSqlHost, Result as PlResult, SqlOutcome,
};
use anydb_plugin_spi::LocalPluginCallCtx;
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{JoinKind, SortDir};
use anydb_sysview::{PgSysViewProvider, RELATION_LI};
use anydb_trigger::RowImage;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::{DEFAULT_SCHEMA_ID, EmbedCatalog},
  sql::{
    exec_bridge::{
      PgHost, datum_element_li, generate_series, jsonb_array_element_li, jsonb_each_col_li,
      jsonb_object_key_li,
    },
    util::split_sql_stmt_li,
  },
};

/// Undo record enabling exact KV rollback to an `EXCEPTION` savepoint.
#[derive(Debug, Clone)]
enum PlUndo {
  Insert {
    table: String,
    index: usize,
  },
  Update {
    table: String,
    index: usize,
    old_row: DataRow,
  },
  Delete {
    table: String,
    index: usize,
    old_row: DataRow,
  },
  Ddl,
}

/// Synchronous PL/pgSQL & trigger SQL host backed by an undo-capable table snapshot.
pub(crate) struct PlSessionHost {
  catalog: EmbedCatalog,
  bind_ctx: BindContext<PgDialect>,
  role_ctx: RoleContext,
  table_map: HashMap<String, PlMemTable>,
  dirty_set: BTreeSet<String>,
  undo_li: Vec<PlUndo>,
  savepoint_li: Vec<usize>,
  plan_li: Vec<PlanIr>,
  plan_cache: HashMap<String, u32>,
  sys_host: Option<Rc<PgHost>>,
  /// Statement timestamp shared by every expression this host evaluates.
  stmt_now_micro: Option<i64>,
  /// Utility/DDL statements queued by `EXECUTE` / inline SQL to dispatch on commit.
  pub pending_ddl_li: Vec<String>,
  pub notice_li: Vec<(NoticeLevel, String)>,
  pub txn_commit: bool,
  pub txn_rollback: bool,
  sql_call_depth: u8,
  /// Per-execution CTE result stack (outermost plan at bottom, nested calls push on top).
  cte_stack: Vec<HashMap<PlanId, Vec<DataRow>>>,
}

impl Default for PlSessionHost {
  fn default() -> Self {
    Self::empty()
  }
}

impl PlSessionHost {
  /// Pins every expression evaluated by this host to one statement timestamp.
  #[must_use]
  pub fn with_now_micro(mut self, now_micro: i64) -> Self {
    self.stmt_now_micro = Some(now_micro);
    self
  }

  /// Evaluation environment shared by expression and predicate paths.
  ///
  /// The statement timestamp stays fixed for the whole host lifetime; a
  /// standalone host without one keeps the legacy live-clock fallback.
  pub(crate) fn eval_env(&self) -> EvalEnv<'_, PgSysViewProvider> {
    let host = self.sys_host.as_deref();
    EvalEnv {
      host,
      policy: dialect_policy::<PgDialect>(),
      now_micro: self.stmt_now_micro,
      effect: host.and_then(|host| host.effect()),
    }
  }
}

pub(crate) use boundary::*;
pub(crate) use memtable::PlMemTable;
pub(crate) use util::*;

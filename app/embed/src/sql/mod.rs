//! Embedded SQL session over `anydb_parser -> anydb_plan -> anydb_exec -> anydb_sysview -> anydb_gen`.
//!
//! Data queries run through `TiKvPushdownSplitter + Compiler + PhysExec`,
//! DML routes through transactional `TableStore` + constraints + triggers +
//! partition routing + GIN maintenance, and DDL mutates `EngineCtx` catalog
//! while invalidating cached snapshots and plans via `catalog_epoch`.

use anydb_parser::{CreateObject, Node, NodeId};
use anydb_pg_proto::pg_error;

use crate::{
  catalog_store::{
    MetaKey, delete_ext_row, extension_object, live_routine_sig_li, persist_c_func_row,
  },
  cluster::{SessionActivity, SessionCancel, embedded_pid},
};
mod ddl;
pub(crate) mod dml;
pub(crate) mod exec_bridge;
mod repl_pub;
pub(crate) mod util;

use core::{
  cell::RefCell, fmt::Write as _, future::Future, mem::take, pin::Pin, str::from_utf8,
  time::Duration,
};
use std::{borrow::Cow, rc::Rc, time::Instant};

use anydb_base::{
  ColId, DatabaseId, EffectiveTimeout, EngineKind, Oid, OwnedDatum, RoleId, SqlType, TenantId,
  TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind, Tso, UsageSlice, now_us,
};
use anydb_catalog::{BoundedLru, DatabaseMeta, SchemaFence, TableMeta};
use anydb_engine_spi::{SessionIdentity, UsageSinkSpi};
use anydb_exec::UsageAccumulator;
use anydb_expr::{EvalCtx, EvalEffect, cast_datum};
use anydb_fts::TiKvGinStore;
use anydb_parser::{Expr, Parsed, Stmt, StmtId, WithClause, parse};
use anydb_pg_binder::{bind_sql, rls::Cmd as RlsCmd};
use anydb_pg_err::{
  OidMap, PgDiag, SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_NO_ACTIVE_SQL_TRANSACTION, SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED,
  SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_proto::{
  BindReq, CLIENT_ENCODING, CopyOutStart, DATE_STYLE, DecodeBuf, ExecOutput, FieldDescription,
  FormatCode, GucDelta, GucSetting, INTEGER_DATETIMES, NotificationItem, PgResult, RowBatch,
  SERVER_ENCODING, SERVER_VERSION, SERVER_VERSION_NUM, STANDARD_CONFORMING_STRINGS, SqlSessionSpi,
  StmtDescription, TIME_ZONE, TransactionStatus, decode_pg_array_binary_with, decode_pg_array_text,
  encode_datum_text, encode_datum_typed,
};
use anydb_pg_repl::{SnapshotRecord, snapshot_key};
use anydb_pg_server::notify::{
  Notification, NotifyBuffer, NotifySender, encode_notification_tagged, notify_log_key,
};
use anydb_plan::{
  BindContext, CatalogView, Error as PlanError, ForeignKey, PlanIr, PlanNode, PolicyMeta,
  RoleContext, StmtKind, opt::prune_columns,
};
use anydb_plpgsql::{
  ExprAst as PlExprAst, FunctionKind as PlFunctionKind, SqlAst as PlSqlAst, SqlPiece as PlSqlPiece,
  Stmt as PlStmt,
};
use anydb_plugin_spi::PluginScope;
use anydb_store::{Error as StoreError, IsolationLevel, SqlTxn, SqlTxnCfg, TxnOutcome};
use anydb_sysview::ReplicationSlotMeta;
use anydb_usage::UsageSink;
use hio::{
  Either, select, spawn_local,
  sync::Mutex,
  time::{sleep, timeout_at},
  try_current_driver, yield_now,
};
use hio_sync::{AbortToken, Notify};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use itoa::Buffer as ItoaBuffer;
use zmij::Buffer as ZmijBuffer;

use self::{
  ddl::try_exec_ddl,
  dml::{CopyInPayload, CopyOutPayload, build_pl_host, flush_pl_host, run_dml},
  exec_bridge::{
    AnalyzeTarget, BridgeCtx, build_usage_snapshot, execute_analyze, execute_explain,
    execute_query_plan_rc, store_diag,
  },
  repl_pub::try_exec_repl_pub_query,
};
use crate::{
  engine::{CatalogDirectory, EmbedCatalog, EngineCtx, SequenceEvalGuard},
  metric::RuntimeMetric,
  plugin_txn::{DbUndoOp, PluginTxnState, apply_db_undo_op},
  tier2::{GinDocAllocator, GinInflightGuard, GinOp, GinPending, GinWriteCtx, Tier2Error},
};

/// GUC controlling deferred identity allocation.
pub const ON_CONFLICT_DEFER_AUTOID: &str = "anydb.on_conflict_defer_autoid";
/// GUC holding the statement timeout.
pub const GUC_STMT: &str = "statement_timeout";
/// GUC holding the transaction timeout.
pub const GUC_TXN: &str = "transaction_timeout";
/// GUC holding the lock timeout.
pub const GUC_LOCK: &str = "lock_timeout";
/// GUC holding the idle-session timeout.
pub const GUC_IDLE_SESSION: &str = "idle_session_timeout";
/// GUC holding the idle-in-transaction timeout.
pub const GUC_IDLE_TXN: &str = "idle_in_transaction_session_timeout";
/// Fixed capacity of the per-session bound plan cache.
const PLAN_CACHE_CAP: usize = 256;

/// Builds and boxes one lazily created future outside the caller's async frame.
///
/// A debug-profile `async` body reserves stack for every future temporary it
/// creates directly. Routing the construction through this non-inlined helper
/// moves that reservation into a transient frame, which keeps the session's
/// poll frames small enough for the default 2 MiB test-thread stack.
#[inline(never)]
pub(crate) fn pinned<'a, F, Fut>(make: F) -> Pin<Box<Fut>>
where
  F: FnOnce() -> Fut + 'a,
  Fut: Future + 'a,
{
  Box::pin(make())
}

#[derive(Debug, Clone)]
struct CachedPlan {
  epoch: u64,
  role_id: RoleId,
  bypass_rls: bool,
  plan: Rc<PlanIr>,
}

#[derive(Debug, Clone)]
struct CachedPlanEntry {
  trimmed_sql: Rc<str>,
  plan: Rc<PlanIr>,
  col_name_li: Rc<Vec<String>>,
  col_ty_li: Rc<Vec<SqlType>>,
  inferred_param_li: Rc<Vec<u32>>,
  can_fast_exec: bool,
}

/// One parsed prepared statement.
#[derive(Debug, Clone)]
struct Prepared {
  trimmed_sql: Rc<str>,
  can_fast_exec: bool,
  param_oid_li: Rc<Vec<u32>>,
  col_name_li: Rc<Vec<String>>,
  col_ty_li: Rc<Vec<SqlType>>,
  cached_plan: Option<CachedPlan>,
}

/// One bound portal.
#[derive(Debug, Clone, Default)]
struct Portal {
  stmt: String,
  param_format_li: Vec<FormatCode>,
  param_val_li: Vec<Option<Vec<u8>>>,
  result_format_li: Vec<FormatCode>,
  row_off: usize,
  /// Materialized result of the first `Execute`.
  cache: Option<PortalCache>,
}

/// Null cell marker inside [`PortalCache::flat_span_li`].
const FLAT_NULL_START: u32 = u32::MAX;

/// Materialized output of one portal or multi-statement execution.
#[derive(Debug, Clone, Default)]
struct PortalCache {
  col_name_li: Vec<String>,
  col_ty_li: Vec<SqlType>,
  col_fmt_li: Vec<FormatCode>,
  row_li: Vec<Vec<Option<Vec<u8>>>>,
  flat_buf: Vec<u8>,
  flat_span_li: Vec<(u32, u32)>,
  flat_row_cnt: usize,
  flat_col_cnt: usize,
  tag: String,
  copy_out: Option<CopyOutPayload>,
  copy_in: Option<CopyInPayload>,
}

impl PortalCache {
  #[inline]
  fn row_cnt(&self) -> usize {
    if self.flat_col_cnt > 0 {
      self.flat_row_cnt
    } else {
      self.row_li.len()
    }
  }

  fn to_output<'a>(&'a self, start: usize, end: usize, suspended: bool) -> ExecOutput<'a> {
    render_output_slice(self, start, end, suspended)
  }
}

/// Shared row-batch renderer used by [`PortalCache`] and [`MultiOut`].
fn render_output_slice<'a>(
  out: &'a PortalCache,
  start: usize,
  end: usize,
  suspended: bool,
) -> ExecOutput<'a> {
  if let Some(copy) = &out.copy_out {
    return ExecOutput::CopyOut(CopyOutStart {
      binary: copy.binary,
      col_format_li: Cow::Borrowed(copy.col_format_li.as_slice()),
      cmd_tag: Cow::Borrowed(out.tag.as_str()),
    });
  }
  if let Some(copy) = &out.copy_in {
    let col_format_li = vec![
      if copy.binary {
        FormatCode::Binary
      } else {
        FormatCode::Text
      };
      copy.col_cnt
    ];
    return ExecOutput::CopyIn {
      binary: copy.binary,
      col_format_li: Cow::Owned(col_format_li),
    };
  }
  let total = out.row_cnt();
  if out.col_name_li.is_empty() && total == 0 {
    return ExecOutput::Command {
      cmd_tag: Cow::Borrowed(out.tag.as_str()),
    };
  }
  let col_li = out
    .col_name_li
    .iter()
    .zip(&out.col_ty_li)
    .enumerate()
    .map(|(i, (name, ty))| {
      let fmt = out.col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
      FieldDescription::new(name, *ty, fmt)
    })
    .collect();
  let start = start.min(total);
  let end = end.min(total);
  let row_li = if out.flat_col_cnt > 0 {
    let col_cnt = out.flat_col_cnt;
    let buf = out.flat_buf.as_slice();
    (start..end)
      .map(|row_idx| {
        let base = row_idx * col_cnt;
        let fields: Vec<Option<&[u8]>> = out.flat_span_li[base..base + col_cnt]
          .iter()
          .map(|&(pos, len)| {
            if pos == FLAT_NULL_START {
              None
            } else {
              let start = pos as usize;
              Some(&buf[start..start + len as usize])
            }
          })
          .collect();
        Cow::Owned(fields)
      })
      .collect()
  } else {
    out.row_li[start..end]
      .iter()
      .map(|row| Cow::Owned(row.iter().map(|value| value.as_deref()).collect()))
      .collect()
  };
  ExecOutput::RowSet(RowBatch {
    col_li,
    row_li,
    cmd_tag: Cow::Borrowed(out.tag.as_str()),
    suspended,
  })
}

struct PlanRunArgs<'a> {
  sql: &'a str,
  plan: Rc<PlanIr>,
  col_name_li: Option<Rc<Vec<String>>>,
  col_ty_li: Option<Rc<Vec<SqlType>>>,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  max_row: Option<usize>,
  param_li: Vec<OwnedDatum>,
  result_fmt_li: &'a [FormatCode],
  catalog: Rc<EmbedCatalog>,
}

/// Pins the descriptor version of the single DML target in `plan`.
///
/// The binder records `schema_sig` as the `table_version` observed when the
/// plan was produced. Re-arming the transaction fence before execution makes
/// the store reject the commit if an online DDL changed that descriptor in the
/// meantime, so a cached plan cannot write under a stale schema.
fn plan_schema_fence(plan: &PlanIr, catalog: &impl CatalogView) -> Option<SchemaFence> {
  let (table_id, version) = match plan.node(plan.root())? {
    PlanNode::Insert(node) if node.schema_sig != 0 => (node.table_id, node.schema_sig),
    PlanNode::Update(node) if node.schema_sig != 0 => (node.table_id, node.schema_sig),
    PlanNode::Delete(node) if node.schema_sig != 0 => (node.table_id, node.schema_sig),
    PlanNode::Merge(node) if node.schema_sig != 0 => (node.table_id, node.schema_sig),
    PlanNode::Copy(node) if node.from_stdin && node.schema_sig != 0 => {
      (node.table_id?, node.schema_sig)
    }
    _ => return None,
  };
  let meta = &catalog.table_by_id(table_id)?.meta;
  Some(SchemaFence {
    tenant_id: meta.tenant_id,
    db_id: meta.db_id,
    schema_id: meta.schema_id,
    table_id,
    version,
  })
}

/// Owned output of one statement in a multi-statement simple query.
type MultiOut = PortalCache;

/// Table metadata plus the identity column, policies and foreign keys.
#[derive(Debug, Clone)]
pub struct EmbedTable {
  /// Catalog descriptor.
  pub meta: TableMeta,
  /// Generated identity column.
  pub identity_col: Option<ColId>,
  /// Row-level security policies attached to this table.
  pub policy_li: Vec<PolicyMeta>,
  /// Foreign keys declared on this table.
  pub fk_li: Vec<ForeignKey>,
}

/// Owned result of one embedded statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryOutcome {
  /// Column names in result order.
  pub col_li: Vec<String>,
  /// Rows in record order; `None` is SQL `NULL`.
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  /// Completion tag.
  pub tag: String,
  /// Whether a portal still holds unread rows.
  pub suspended: bool,
}

/// SQLSTATE reported when a `COPY` input stream cannot be decoded.
const SQLSTATE_BAD_COPY: &str = "22P04";
/// SQLSTATE reported when `DECLARE` reuses an open cursor name.
const SQLSTATE_DUPLICATE_CURSOR: &str = "42P03";
/// SQLSTATE reported when `FETCH` or `CLOSE` names an unknown cursor.
const SQLSTATE_INVALID_CURSOR_NAME: &str = "34000";

/// One decoded `COPY FROM STDIN` field: `None` is SQL NULL.
type CopyCell = Option<Vec<u8>>;
/// One decoded `COPY FROM STDIN` row.
type CopyRow = Vec<CopyCell>;
/// Every decoded row of one `COPY FROM STDIN` stream.
type CopyRowLi = Vec<CopyRow>;

/// Buffered `COPY FROM STDIN` input and its target statement.
struct CopyInState {
  /// Statement, wire format and column count of the open copy.
  payload: CopyInPayload,
  /// Raw `CopyData` payloads received so far.
  buf: Vec<u8>,
}

/// One materialized SQL cursor opened by `DECLARE`.
///
/// Rows are encoded with the text format at declaration time; `FETCH` copies
/// the requested slice back into the statement output.
struct SqlCursor {
  /// Column names of the cursor query.
  col_name_li: Vec<String>,
  /// Column types of the cursor query.
  col_ty_li: Vec<SqlType>,
  /// Text-encoded result cells.
  cell_li: Vec<Option<Vec<u8>>>,
  /// Cells per row.
  col_cnt: usize,
  /// Row count materialized at declaration time.
  row_cnt: usize,
  /// Index of the next row returned by `FETCH NEXT`.
  pos: usize,
}

/// Direction and row count of one `FETCH` or `MOVE`.
#[derive(Debug, Clone, Copy)]
enum FetchDir {
  /// One row after the current position.
  Next,
  /// One row before the current position.
  Prior,
  /// First row.
  First,
  /// Last row.
  Last,
  /// Every remaining row.
  All,
  /// `FORWARD [count]`; `None` means one row.
  Forward(Option<usize>),
  /// `BACKWARD [count]`; `None` means one row.
  Backward(Option<usize>),
}

impl SqlCursor {
  /// Advances the cursor and returns the `[start, end)` row range to emit.
  fn range_of(&mut self, dir: FetchDir) -> (usize, usize) {
    let total = self.row_cnt;
    match dir {
      FetchDir::Next => {
        let start = self.pos.min(total);
        let end = (start + 1).min(total);
        self.pos = end;
        (start, end)
      }
      FetchDir::Prior => self.step_back(1),
      FetchDir::First => {
        if total == 0 {
          self.pos = 0;
          (0, 0)
        } else {
          self.pos = 1;
          (0, 1)
        }
      }
      FetchDir::Last => {
        if total == 0 {
          (0, 0)
        } else {
          self.pos = total;
          (total - 1, total)
        }
      }
      FetchDir::All => {
        let start = self.pos.min(total);
        self.pos = total;
        (start, total)
      }
      FetchDir::Forward(None) => {
        let start = self.pos.min(total);
        let end = (start + 1).min(total);
        self.pos = end;
        (start, end)
      }
      FetchDir::Forward(Some(count)) => {
        let start = self.pos.min(total);
        let end = start.saturating_add(count).min(total);
        self.pos = end;
        (start, end)
      }
      FetchDir::Backward(None) => self.step_back(1),
      FetchDir::Backward(Some(count)) => self.step_back(count),
    }
  }

  /// Moves back up to `count` rows and returns the rows crossed.
  fn step_back(&mut self, count: usize) -> (usize, usize) {
    let end = self.pos;
    let start = end.saturating_sub(count);
    self.pos = start;
    (start, end)
  }
}

/// Embedded executor bound to one authenticated session.
pub struct EmbedSqlSession {
  engine: Rc<EngineCtx>,
  auth: SessionIdentity,
  /// PostgreSQL row-level security bypass privilege of the authenticated role.
  bypass_rls: bool,
  session_timeout: TimeoutCfg,
  txn: Option<Rc<Mutex<SqlTxn>>>,
  txn_start: Option<Instant>,
  txn_state: TransactionStatus,
  guc: HashMap<String, String>,
  prepared: HashMap<String, Prepared>,
  portal: HashMap<String, Portal>,
  cursor: HashMap<String, SqlCursor>,
  epoch: u64,
  cached_epoch: u64,
  cached_catalog: Option<Rc<EmbedCatalog>>,
  plan_cache_epoch: u64,
  plan_cache: Option<BoundedLru<String, Rc<CachedPlanEntry>>>,
  plan_key_buf: String,
  col_name_li: Vec<String>,
  col_ty_li: Vec<SqlType>,
  col_fmt_li: Vec<FormatCode>,
  out_row_li: Vec<Vec<Option<Vec<u8>>>>,
  out_flat_buf: Vec<u8>,
  out_flat_span_li: Vec<(u32, u32)>,
  out_flat_row_cnt: usize,
  out_flat_col_cnt: usize,
  out_tag: String,
  out_copy: Option<CopyOutPayload>,
  out_copy_in: Option<CopyInPayload>,
  /// Chunks of the active `COPY TO STDOUT` stream pulled by the server.
  active_copy_out: Vec<Vec<u8>>,
  /// Read offset into `active_copy_out`.
  copy_out_off: usize,
  copy_in_state: Option<CopyInState>,
  out_suspended: bool,
  /// Outputs of the statements completed by the current simple query.
  multi_out: Vec<MultiOut>,
  /// Worker sink forwarding billing slices to the Infra core.
  usage_sink: Option<UsageSink>,
  usage: UsageAccumulator,
  window_start_ms: u64,
  auto_id_fetch_cnt: u64,
  /// Whether `ON CONFLICT` may defer an identity allocation.
  defer_autoid: bool,
  /// Worker counters shared with `/metrics`.
  metric: Rc<RuntimeMetric>,
  /// Tier-2 session identifier used for `LISTEN`/`NOTIFY` fan-out.
  tier2_id: u64,
  /// Event-driven wake handle signalled by the Tier-2 notification fan-out.
  notify_wake: Rc<Notify>,
  /// Wire backend process id published by the server.
  backend_pid: u32,
  /// Local cancel source registered in the node-level activity view.
  cancel: Option<SessionCancel>,
  /// Notifications staged inside the current transaction.
  notify_buf: NotifyBuffer,
  /// GIN mutations staged until the current transaction commits.
  gin_pending: Rc<RefCell<GinPending>>,
  /// Session state saved by `SET LOCAL`, restored when the transaction ends.
  local_guc_undo_li: Vec<LocalGucUndo>,
  /// Undo-log length at each open savepoint, keyed by savepoint name.
  guc_savepoint_li: Vec<(String, usize)>,
  /// Transaction-scoped plugin undo log, present only inside `BEGIN`.
  plugin_txn: Option<Rc<RefCell<PluginTxnState>>>,
  /// Registry/database-view undo marks of each open plugin savepoint.
  plugin_savepoint_li: Vec<(String, usize, usize)>,
  /// Whether the current transaction rejects writes.
  txn_read_only: bool,
  /// Isolation level applied to the next explicit transaction.
  default_isolation: Option<IsolationLevel>,
  /// Statement budget of the current PG simple-query batch.
  simple_batch_budget: TimeoutBudget,
}

/// One `SET LOCAL` undo entry, restored in reverse order at transaction end.
enum LocalGucUndo {
  /// Previous text value of one GUC key.
  Guc { key: String, old: Option<String> },
  /// Previous timeout configuration.
  Timeout(TimeoutCfg),
  /// Previous `on_conflict_defer_autoid` flag.
  DeferAutoId(bool),
}

impl Drop for EmbedSqlSession {
  fn drop(&mut self) {
    self.rollback_plugin_in_memory();
    self.engine.tier2.drop_session(self.tier2_id);
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.unregister_session(pid);
    let advisory = Rc::clone(&self.engine.advisory);
    let tenant = self.auth.tenant_id;
    let db = self.auth.db_id;
    let session = self.advisory_session();
    // Stage the leases synchronously so the next advisory operation of this
    // core deletes them before acquiring, even though `Drop` cannot await.
    advisory.stage_release_all(tenant, db, session);
    // A disconnected client must not leave advisory leases or TiKV pessimistic
    // locks behind until their TTL expires, so flush them on the reactor that
    // owns this session.
    if try_current_driver().is_some() {
      spawn_local(async move {
        let _ = advisory.flush_pending_release(TimeoutBudget::empty()).await;
      });
      if let Some(txn_rc) = self.txn.take() {
        spawn_local(async move {
          let _ = txn_rc.lock().await.rollback().await;
        });
      }
    }
  }
}

struct DispatchReq<'a> {
  sql: &'a str,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  max_row: Option<usize>,
  param_li: Vec<OwnedDatum>,
  result_fmt_li: &'a [FormatCode],
}

/// One data-modifying CTE statement plus its execution budget.
struct CteDmlReq<'a> {
  text: &'a str,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  max_row: Option<usize>,
  param_li: Vec<OwnedDatum>,
  result_fmt_li: &'a [FormatCode],
}

/// Materialized result of one modifying CTE.
struct CteOutput<'a> {
  col_name_li: &'a [String],
  col_ty_li: &'a [SqlType],
  buf: &'a [u8],
  span_li: &'a [(u32, u32)],
  row_cnt: usize,
  col_cnt: usize,
}

impl EmbedSqlSession {
  /// Opens a session for one authenticated login.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx>, auth: SessionIdentity) -> Self {
    let defer_autoid = engine.on_conflict_defer_autoid;
    let metric = Rc::clone(&engine.metric);
    let usage_sink = engine.usage_sink.borrow().clone();
    let tier2_id = engine.tier2.new_session();
    let notify_wake = engine.tier2.wake_handle(tier2_id);
    let plan_cache = BoundedLru::new(PLAN_CACHE_CAP).ok();
    let bypass_rls = auth.is_superuser;
    let session_pid = embedded_pid(engine.node_id, tier2_id);
    let activity = SessionActivity {
      tenant_id: auth.tenant_id,
      db_id: auth.db_id,
      datid: u32::try_from(auth.db_id.get()).unwrap_or(u32::MAX),
      datname: auth.db_name.to_string(),
      usename: auth.role_name.to_string(),
      usesysid: u32::try_from(auth.role_id.get()).unwrap_or(u32::MAX),
      application_name: String::new(),
      backend_start: now_us() / 1_000_000,
      query: String::new(),
      state: String::from("idle"),
    };
    let cancel = Some(SessionCancel::register(&engine, session_pid, activity));
    Self {
      engine,
      auth,
      bypass_rls,
      session_timeout: TimeoutCfg::default(),
      txn: None,
      txn_start: None,
      txn_state: TransactionStatus::Idle,
      guc: HashMap::new(),
      prepared: HashMap::new(),
      portal: HashMap::new(),
      cursor: HashMap::new(),
      epoch: 1,
      cached_epoch: 0,
      cached_catalog: None,
      plan_cache_epoch: 0,
      plan_cache,
      plan_key_buf: String::with_capacity(256),
      col_name_li: Vec::new(),
      col_ty_li: Vec::new(),
      col_fmt_li: Vec::new(),
      out_row_li: Vec::new(),
      out_flat_buf: Vec::new(),
      out_flat_span_li: Vec::new(),
      out_flat_row_cnt: 0,
      out_flat_col_cnt: 0,
      out_tag: String::new(),
      out_copy: None,
      out_copy_in: None,
      active_copy_out: Vec::new(),
      copy_out_off: 0,
      copy_in_state: None,
      out_suspended: false,
      multi_out: Vec::new(),
      usage_sink,
      usage: UsageAccumulator::new(),
      window_start_ms: util::unix_now_ms(),
      auto_id_fetch_cnt: 0,
      defer_autoid,
      metric,
      tier2_id,
      notify_wake,
      backend_pid: 0,
      cancel,
      notify_buf: NotifyBuffer::new(),
      gin_pending: Rc::new(RefCell::new(GinPending::default())),
      local_guc_undo_li: Vec::new(),
      guc_savepoint_li: Vec::new(),
      plugin_txn: None,
      plugin_savepoint_li: Vec::new(),
      txn_read_only: false,
      default_isolation: None,
      simple_batch_budget: TimeoutBudget::empty(),
    }
  }

  /// Overrides the row-level security bypass privilege resolved at login.
  ///
  /// The direct constructor derives it from the superuser flag, which matches
  /// a seeded superuser; the wire server always passes the explicit catalog
  /// privilege so a non-superuser role with `BYPASSRLS` keeps its exemption.
  #[must_use]
  pub fn with_bypass_rls(mut self, bypass_rls: bool) -> Self {
    self.bypass_rls = bypass_rls;
    self
  }

  /// Applies one undo entry recorded by `SET LOCAL`.
  fn apply_local_undo(&mut self, item: LocalGucUndo) {
    match item {
      LocalGucUndo::Guc { key, old } => match old {
        Some(value) => {
          self.guc.insert(key, value);
        }
        None => {
          self.guc.remove(&key);
        }
      },
      LocalGucUndo::Timeout(old) => self.session_timeout = old,
      LocalGucUndo::DeferAutoId(old) => self.defer_autoid = old,
    }
  }

  /// Restores every `SET LOCAL` change at transaction end.
  fn restore_local_guc(&mut self) {
    while let Some(item) = self.local_guc_undo_li.pop() {
      self.apply_local_undo(item);
    }
    self.guc_savepoint_li.clear();
  }

  /// Rolls back `SET LOCAL` changes made inside the named savepoint.
  fn rollback_local_guc_to(&mut self, name: &str) {
    let Some(mark) = self
      .guc_savepoint_li
      .iter()
      .rev()
      .find(|(saved, _)| saved == name)
      .map(|(_, mark)| *mark)
    else {
      return;
    };
    while self.local_guc_undo_li.len() > mark {
      if let Some(item) = self.local_guc_undo_li.pop() {
        self.apply_local_undo(item);
      }
    }
  }

  /// Applies one GUC assignment, recording an undo entry for `SET LOCAL`.
  async fn apply_guc(&mut self, key: &str, val: &str, is_local: bool) -> PgResult<()> {
    let key = key.to_ascii_lowercase();
    if !is_local {
      // A session-level SET supersedes an earlier SET LOCAL on the same key,
      // so the transaction end must not revert it.
      self
        .local_guc_undo_li
        .retain(|item| !matches!(item, LocalGucUndo::Guc { key: saved, .. } if saved == &key));
    }
    if is_timeout_guc(&key) {
      if is_local {
        self
          .local_guc_undo_li
          .push(LocalGucUndo::Timeout(self.session_timeout));
      }
      self.set_timeout_guc(&key, util::parse_duration_ms(val)?)?;
    }
    if key == ON_CONFLICT_DEFER_AUTOID {
      if is_local {
        self
          .local_guc_undo_li
          .push(LocalGucUndo::DeferAutoId(self.defer_autoid));
      }
      self.defer_autoid = parse_bool_text(val)?;
    }
    if is_local {
      self.local_guc_undo_li.push(LocalGucUndo::Guc {
        key: key.clone(),
        old: self.guc.get(&key).cloned(),
      });
    }
    // Session GUCs live only in this session's map. The core-shared registry
    // is never mutated, so one tenant cannot observe another tenant's value.
    if self.engine.plugin_host.native_abi_enabled()
      && (key.contains('.') || self.engine.plugin_reg.borrow().get_guc(&key).is_some())
    {
      self.engine.plugin_host.sync_guc_to_abi(&key, val);
    }
    self.guc.insert(key, val.to_owned());
    Ok(())
  }

  async fn release_xact_advisory(&self) {
    let _ = self
      .engine
      .advisory
      .release_xact(
        self.auth.tenant_id,
        self.auth.db_id,
        self.advisory_session(),
      )
      .await;
  }

  /// Backend process id exposed to `pg_backend_pid` and advisory locks.
  fn backend_pid(&self) -> i32 {
    if self.backend_pid != 0 {
      return i32::try_from(self.backend_pid).unwrap_or(i32::MAX).max(1);
    }
    i32::try_from(embedded_pid(self.engine.node_id, self.tier2_id))
      .unwrap_or(i32::MAX)
      .max(1)
  }

  /// Advisory lock session identifier matching [`Self::backend_pid`].
  fn advisory_session(&self) -> u64 {
    u64::try_from(self.backend_pid()).unwrap_or(0)
  }

  /// Cancel token of this session, used to interrupt executor waits.
  fn cancel_token(&self) -> Option<AbortToken> {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.session_cancel_token(pid)
  }

  /// Consumes one delivered cancel and installs a fresh source for later ones.
  fn rearm_session_cancel(&mut self) {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    if let Some(cancel) = self.cancel.as_mut() {
      cancel.take_cancelled(&self.engine, pid);
    }
  }

  /// Whether `sql` observes cluster state that the cached view must refresh.
  fn needs_cluster_view(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    lower.contains("pg_stat_activity")
      || lower.contains("pg_stat_replication")
      || lower.contains("pg_cancel_backend")
      || lower.contains("pg_terminate_backend")
  }

  /// SQL text of one portal, used for the `pg_stat_activity` query column.
  fn portal_sql_text(&self, portal: &str) -> Rc<str> {
    self
      .portal
      .get(portal)
      .and_then(|bound| self.prepared.get(&bound.stmt))
      .map_or_else(|| Rc::from(""), |prepared| Rc::clone(&prepared.trimmed_sql))
  }

  /// Diagnostic for a remote cancel or administrator terminate.
  fn remote_cancel_diag(&self) -> Box<PgDiag> {
    if self.is_terminated() {
      Box::new(PgDiag::new(
        SQLSTATE_ADMIN_SHUTDOWN,
        "terminating connection due to administrator command",
      ))
    } else {
      Box::new(PgDiag::new(SQLSTATE_QUERY_CANCELED, "canceling statement"))
    }
  }

  /// Marks the backend active and applies the per-statement cluster hooks.
  ///
  /// Both simple and extended query execution go through this path, so
  /// `pg_stat_activity`, advisory renewal and cancel delivery observe the same
  /// state transitions.
  async fn begin_execution(
    &mut self,
    session_pid: u32,
    sql: &str,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let remote_cancel = self
      .cancel
      .as_mut()
      .is_some_and(|cancel| cancel.take_cancelled(&self.engine, session_pid));
    if remote_cancel || self.is_terminated() {
      return Err(self.remote_cancel_diag());
    }
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(pg_error(kind.sqlstate(), kind.message()));
    }
    self.engine.mark_session(session_pid, "active", sql);
    if let Some(application_name) = self.guc.get("application_name") {
      self
        .engine
        .set_session_application(session_pid, application_name);
    }
    if Self::needs_cluster_view(sql) {
      let _ = self.engine.refresh_cluster_view(budget).await;
    }
    if self.engine.advisory.held_cnt() > 0 {
      let _ = self.engine.advisory.renew_all(budget).await;
    }
    Ok(())
  }

  /// Flushes staged cluster work and returns the backend to `idle`.
  ///
  /// Called on both the success and error paths so an early failure never
  /// strands the session as `active` in `pg_stat_activity`.
  async fn finish_execution(engine: &EngineCtx, session_pid: u32, budget: TimeoutBudget) {
    if !engine.signal_li.borrow().is_empty() {
      let _ = engine.flush_cancel_signal_li(budget).await;
    }
    engine.mark_session(session_pid, "idle", "");
  }

  /// Runs one portal after [`Self::begin_execution`] marked it active.
  async fn execute_portal_inner<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    Box::pin(async move {
      let started = Instant::now();
      let budget = stricter(timeout, self.budget_at(started));
      if self.txn_state == TransactionStatus::FailedTransaction {
        return Err(failed_txn_diag());
      }
      // A cancel that arrived before the portal runs must win over both a
      // fresh execution and a suspended-portal fetch.
      if abort.is_aborted() {
        let _ = self.abort_statement().await;
        return Err(self.remote_cancel_diag());
      }
      self.sync_plugin_scope();
      let need_run = self
        .portal
        .get(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?
        .cache
        .is_none();

      if need_run {
        let (
          stmt_name,
          trimmed_sql,
          can_fast_exec,
          cached_plan,
          param_oid_li,
          col_name_li,
          col_ty_li,
          param_fmt_li,
          param_val_li,
          result_fmt_li,
        ) = {
          let bound = self
            .portal
            .get(portal)
            .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
          let prepared = self
            .prepared
            .get(&bound.stmt)
            .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
          let epoch = self.engine.catalog_epoch();
          let hit = prepared.cached_plan.as_ref().and_then(|cached| {
            (cached.epoch == epoch
              && cached.role_id == self.auth.role_id
              && cached.bypass_rls == self.bypass_rls)
              .then(|| Rc::clone(&cached.plan))
          });
          (
            bound.stmt.clone(),
            Rc::clone(&prepared.trimmed_sql),
            prepared.can_fast_exec,
            hit,
            Rc::clone(&prepared.param_oid_li),
            Rc::clone(&prepared.col_name_li),
            Rc::clone(&prepared.col_ty_li),
            bound.param_format_li.clone(),
            bound.param_val_li.clone(),
            bound.result_format_li.clone(),
          )
        };
        if can_fast_exec {
          if self.txn_state == TransactionStatus::FailedTransaction {
            return Err(failed_txn_diag());
          }
          self.reset_output();
          let catalog = self.catalog_snapshot(budget).await?;
          let plan = match cached_plan {
            Some(hit) => hit,
            None => {
              let entry = self.bind_cached(&catalog, &trimmed_sql)?;
              let bound_plan = Rc::clone(&entry.plan);
              let epoch = self.engine.catalog_epoch();
              if let Some(prepared) = self.prepared.get_mut(&stmt_name) {
                prepared.cached_plan = Some(CachedPlan {
                  epoch,
                  role_id: self.auth.role_id,
                  bypass_rls: self.bypass_rls,
                  plan: Rc::clone(&bound_plan),
                });
              }
              bound_plan
            }
          };
          let param_li = if !param_val_li.is_empty() {
            Self::decode_param_li(&plan, &param_oid_li, &param_fmt_li, &param_val_li)?
          } else {
            Vec::new()
          };
          let outcome = match self.cancel_token() {
            Some(token) => {
              match select(
                Box::pin(self.run_plan(PlanRunArgs {
                  sql: &trimmed_sql,
                  plan,
                  col_name_li: Some(col_name_li),
                  col_ty_li: Some(col_ty_li),
                  budget,
                  abort,
                  max_row: None,
                  param_li,
                  result_fmt_li: &result_fmt_li,
                  catalog,
                })),
                token.aborted(),
              )
              .await
              {
                Either::Left(outcome) => outcome,
                Either::Right(()) => {
                  let _ = self.abort_statement().await;
                  return Err(self.remote_cancel_diag());
                }
              }
            }
            None => {
              Box::pin(self.run_plan(PlanRunArgs {
                sql: &trimmed_sql,
                plan,
                col_name_li: Some(col_name_li),
                col_ty_li: Some(col_ty_li),
                budget,
                abort,
                max_row: None,
                param_li,
                result_fmt_li: &result_fmt_li,
                catalog,
              }))
              .await
            }
          };
          if outcome.is_err() && self.txn_state == TransactionStatus::InTransaction {
            let _ = self.abort_statement().await;
          }
          outcome?;
        } else {
          let catalog = self.catalog_snapshot(budget).await?;
          let param_li = if !param_val_li.is_empty() {
            match cached_plan {
              Some(hit) => {
                Self::decode_param_li(&hit, &param_oid_li, &param_fmt_li, &param_val_li)?
              }
              None => match self.bind_cached(&catalog, &trimmed_sql) {
                Ok(entry) => {
                  Self::decode_param_li(&entry.plan, &param_oid_li, &param_fmt_li, &param_val_li)?
                }
                // Data-modifying CTEs bind only after their `RETURNING`
                // columns are materialized, so the declared parameter types
                // drive the initial decode.
                Err(_) => Self::decode_param_li_oid(&param_oid_li, &param_fmt_li, &param_val_li)?,
              },
            }
          } else {
            Vec::new()
          };
          let result = match self.cancel_token() {
            Some(token) => {
              match select(
                Box::pin(self.dispatch(DispatchReq {
                  sql: &trimmed_sql,
                  budget,
                  abort,
                  max_row: None,
                  param_li,
                  result_fmt_li: &result_fmt_li,
                })),
                token.aborted(),
              )
              .await
              {
                Either::Left(result) => result,
                Either::Right(()) => {
                  let _ = self.abort_statement().await;
                  return Err(self.remote_cancel_diag());
                }
              }
            }
            None => {
              Box::pin(self.dispatch(DispatchReq {
                sql: &trimmed_sql,
                budget,
                abort,
                max_row: None,
                param_li,
                result_fmt_li: &result_fmt_li,
              }))
              .await
            }
          };
          result?;
        }
        let built = PortalCache {
          col_name_li: take(&mut self.col_name_li),
          col_ty_li: take(&mut self.col_ty_li),
          col_fmt_li: take(&mut self.col_fmt_li),
          row_li: take(&mut self.out_row_li),
          flat_buf: take(&mut self.out_flat_buf),
          flat_span_li: take(&mut self.out_flat_span_li),
          flat_row_cnt: take(&mut self.out_flat_row_cnt),
          flat_col_cnt: take(&mut self.out_flat_col_cnt),
          tag: take(&mut self.out_tag),
          copy_out: take(&mut self.out_copy),
          copy_in: take(&mut self.out_copy_in),
        };
        if let Some(bound) = self.portal.get_mut(portal) {
          bound.row_off = 0;
          bound.cache = Some(built);
        }
      }

      let (offset, total, end, suspended) = {
        let bound = self
          .portal
          .get(portal)
          .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
        let Some(cache) = bound.cache.as_ref() else {
          return Err(internal("portal cache is missing"));
        };
        let total = cache.row_cnt();
        let offset = bound.row_off;
        let limit = if max_row == 0 {
          total
        } else {
          max_row as usize
        };
        let end = offset.saturating_add(limit).min(total);
        (offset, total, end, end < total)
      };
      if let Some(bound) = self.portal.get_mut(portal) {
        bound.row_off = end;
      }
      self.flush_usage();
      self.active_copy_out.clear();
      self.copy_out_off = 0;
      if let Some(cache) = self
        .portal
        .get_mut(portal)
        .and_then(|bound| bound.cache.as_mut())
        && let Some(copy) = cache.copy_out.as_mut()
      {
        self.active_copy_out = take(&mut copy.chunk_li);
      }
      let bound = self
        .portal
        .get(portal)
        .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
      let Some(cache) = bound.cache.as_ref() else {
        return Err(internal("portal cache is missing"));
      };
      Ok(cache.to_output(offset.min(total), end, suspended))
    })
    .await
  }

  /// Runs the statement batch after [`Self::begin_execution`] marked it active.
  async fn execute_simple_inner<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Box::pin(async move {
      let stmt_li = split_statement(sql);
      self.multi_out.clear();
      self.multi_out.reserve(stmt_li.len().max(1));
      for text in stmt_li {
        self.reset_output();
        if abort.is_aborted() || self.cancel_token().is_some_and(|token| token.is_aborted()) {
          let _ = pinned(|| self.abort_statement()).await;
          return Err(self.remote_cancel_diag());
        }
        let started = Instant::now();
        let budget = stricter(timeout, self.budget_at(started));
        let result = match self.cancel_token() {
          Some(token) => {
            match select(
              Box::pin(self.dispatch(DispatchReq {
                sql: text,
                budget,
                abort,
                max_row: None,
                param_li: Vec::new(),
                result_fmt_li: &[],
              })),
              token.aborted(),
            )
            .await
            {
              Either::Left(result) => result,
              Either::Right(()) => {
                let _ = pinned(|| self.abort_statement()).await;
                return Err(self.remote_cancel_diag());
              }
            }
          }
          None => {
            Box::pin(self.dispatch(DispatchReq {
              sql: text,
              budget,
              abort,
              max_row: None,
              param_li: Vec::new(),
              result_fmt_li: &[],
            }))
            .await
          }
        };
        result?;
        let out = MultiOut {
          col_name_li: take(&mut self.col_name_li),
          col_ty_li: take(&mut self.col_ty_li),
          col_fmt_li: take(&mut self.col_fmt_li),
          row_li: take(&mut self.out_row_li),
          flat_buf: take(&mut self.out_flat_buf),
          flat_span_li: take(&mut self.out_flat_span_li),
          flat_row_cnt: take(&mut self.out_flat_row_cnt),
          flat_col_cnt: take(&mut self.out_flat_col_cnt),
          tag: take(&mut self.out_tag),
          copy_out: take(&mut self.out_copy),
          copy_in: take(&mut self.out_copy_in),
        };
        self.multi_out.push(out);
      }
      self.flush_usage();
      // Move COPY TO chunks into the streaming cursor before rendering the
      // borrowed output headers.
      self.active_copy_out.clear();
      self.copy_out_off = 0;
      for entry in &mut self.multi_out {
        if let Some(copy) = entry.copy_out.as_mut() {
          self.active_copy_out = take(&mut copy.chunk_li);
          break;
        }
      }
      Ok(
        self
          .multi_out
          .iter()
          .map(|out| out.to_output(0, out.row_cnt(), false))
          .collect(),
      )
    })
    .await
  }

  /// Appends committed notifications to the durable `SYS_NOTIFY_LOG`.
  ///
  /// The log is written in its own auxiliary transaction so a cross-node
  /// listener observes the ordered `engine/cdc` change stream. Local sessions
  /// are fanned out synchronously by the caller, so this path only feeds the
  /// cluster stream.
  async fn persist_notify_log(&self, notification_li: &[Notification]) {
    if notification_li.is_empty() {
      return;
    }
    let Ok(mut txn) = self.engine.begin_aux_txn(TimeoutBudget::empty()).await else {
      return;
    };
    let Ok(ts) = self.engine.tso.tso().await else {
      return;
    };
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    for (seq, notification) in notification_li.iter().enumerate() {
      let key = notify_log_key(
        self.auth.tenant_id,
        self.auth.db_id,
        ts,
        u64::try_from(seq).unwrap_or(0),
      );
      let sender = NotifySender {
        node_id: self.engine.node_id,
        core_id: u32::try_from(self.engine.core_id.get()).unwrap_or(u32::MAX),
        pid,
      };
      if txn
        .put(&key, &encode_notification_tagged(sender, notification))
        .is_err()
      {
        return;
      }
    }
    let _ = txn.commit().await;
  }

  /// Commits one transaction while publishing its GIN in-flight window.
  ///
  /// The registration is armed before `commit().await` and outlives the KV
  /// durability point, so a concurrent snapshot reader never sees committed
  /// rows while the index update is still pending. The commit then yields once
  /// so such a reader can evaluate residual predicates against the durable row
  /// set, and the registration is released only after the staged mutations
  /// reach `gin_map`.
  async fn commit_txn(
    &self,
    txn_rc: Rc<Mutex<SqlTxn>>,
    budget: TimeoutBudget,
  ) -> Result<TxnOutcome, StoreError> {
    let mut txn = txn_rc.lock().await;
    let guard = self.gin_commit_guard(&txn);
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    let start_ts = txn.start_ts();
    for (seq, notification) in self.notify_buf.pending_li().enumerate() {
      let key = notify_log_key(
        self.auth.tenant_id,
        self.auth.db_id,
        start_ts,
        u64::try_from(seq).unwrap_or(0),
      );
      let sender = NotifySender {
        node_id: self.engine.node_id,
        core_id: u32::try_from(self.engine.core_id.get()).unwrap_or(u32::MAX),
        pid,
      };
      if let Err(err) = txn.put(&key, &encode_notification_tagged(sender, notification)) {
        let _ = txn.rollback().await;
        if let Some(guard) = guard {
          guard.abort();
        }
        return Err(err);
      }
    }
    let commit_res = txn.commit().await;
    drop(txn);
    let outcome = match commit_res {
      Ok(outcome) => outcome,
      Err(err) => {
        if let Some(guard) = guard {
          guard.abort();
        }
        return Err(err);
      }
    };
    if guard.is_some() {
      // Hand the core to concurrent readers before the index catches up.
      yield_now().await;
    }
    Box::pin(self.gin_commit(guard, outcome.commit_ts, budget)).await;
    Ok(outcome)
  }

  /// Arms an in-flight registration when a GIN mutation is staged.
  fn gin_commit_guard(&self, txn: &SqlTxn) -> Option<GinInflightGuard> {
    (!self.gin_pending.borrow().is_empty())
      .then(|| self.engine.tier2.gin_inflight_begin(txn.start_ts()))
  }

  /// Applies staged GIN mutations in an independent system transaction and
  /// releases their in-flight registration.
  ///
  /// The staged buffer is drained on every successful data commit so savepoint
  /// records never leak into the next transaction, even without GIN mutations.
  /// Until the auxiliary transaction commits, the in-flight guard keeps
  /// residual elision disabled.
  async fn gin_commit(
    &self,
    guard: Option<GinInflightGuard>,
    commit_ts: u64,
    budget: TimeoutBudget,
  ) {
    let op_li = self.gin_pending.borrow_mut().take();
    let Some(guard) = guard else {
      return;
    };
    if !op_li.is_empty() && Box::pin(self.apply_gin_op_li(op_li, budget)).await.is_err() {
      // A partial apply leaves the index inconsistent; dropping the unresolved
      // guard marks the core stale and keeps residual elision disabled.
      return;
    }
    guard.finish(commit_ts);
  }

  /// Writes one batch of GIN mutations through a dedicated transaction.
  async fn apply_gin_op_li(&self, op_li: Vec<GinOp>, budget: TimeoutBudget) -> Result<(), String> {
    let mut txn = self
      .engine
      .begin_aux_txn(budget)
      .await
      .map_err(|err| err.to_string())?;
    let ctx = GinWriteCtx {
      tenant_id: self.auth.tenant_id,
      db_id: self.auth.db_id,
      now_ms: util::unix_now_ms(),
      budget,
    };
    {
      let mut store = TiKvGinStore::new(&mut txn);
      let alloc = GinDocAllocator::new(&self.engine.auto_id);
      self
        .engine
        .tier2
        .gin_apply_op_li(&mut store, &alloc, ctx, op_li)
        .await?;
    }
    txn.commit().await.map_err(|err| err.to_string())?;
    Ok(())
  }

  /// Drops staged GIN mutations after a rollback or statement failure.
  fn gin_discard(&self) {
    self.gin_pending.borrow_mut().clear();
  }

  /// Stages notifications raised by `pg_notify` expression evaluation.
  fn stage_eval_notify(&mut self, effect: &EvalEffect) -> PgResult<()> {
    for (channel, payload) in &effect.notify_li {
      let notification = Notification::new(channel, payload)
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
      self
        .notify_buf
        .notify_one(notification)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    Ok(())
  }

  /// Notifications delivered to this session and not yet consumed.
  pub fn take_notification_li(&mut self) -> Vec<(String, String)> {
    self
      .engine
      .tier2
      .take_pending(self.tier2_id)
      .into_iter()
      .map(|(_, channel, payload)| (channel.to_string(), payload.to_string()))
      .collect()
  }

  /// Inserts one decoded `COPY FROM STDIN` row set through the normal planner.
  async fn insert_copy_row_li(
    &mut self,
    insert_sql: &str,
    binary: bool,
    row_li: &[CopyRow],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<u64> {
    Box::pin(async move {
      const STMT: &str = "anydb$copy_in";
      const PORTAL: &str = "anydb$copy_in";
      self
        .parse(STMT, insert_sql, &[], TimeoutBudget::empty(), abort)
        .await?;
      let fmt_code = if binary {
        FormatCode::Binary
      } else {
        FormatCode::Text
      };
      let mut cnt = 0_u64;
      for row in row_li {
        if abort.is_aborted() {
          self.abort_statement().await?;
          return Err(pg_error(
            SQLSTATE_QUERY_CANCELED,
            "canceling statement due to user request",
          ));
        }
        let fmt_li = vec![fmt_code; row.len()];
        let val_li: Vec<Option<&[u8]>> = row.iter().map(|value| value.as_deref()).collect();
        self
          .bind(BindReq {
            portal: PORTAL,
            stmt: STMT,
            param_format_li: &fmt_li,
            param_val_li: &val_li,
            result_format_li: &[],
          })
          .await?;
        let out = self.execute_portal(PORTAL, 0, timeout, abort).await?;
        drop(out);
        cnt = cnt.saturating_add(1);
      }
      self.close_stmt(STMT).await?;
      self.close_portal(PORTAL).await?;
      Ok(cnt)
    })
    .await
  }

  /// Routes one key through the partition directory of `table`.
  pub fn partition_for(&self, table: &str, key: i64) -> Option<Result<i64, String>> {
    self
      .engine
      .tier2
      .partition_for(self.auth.tenant_id, self.auth.db_id, table, key)
  }

  /// Evaluates the row-security policies of `table` for the session role.
  pub fn rls_visible(
    &self,
    table: &str,
    cmd: RlsCmd,
    pred_li: &[(&str, bool)],
  ) -> Option<Result<bool, String>> {
    let table_id = self
      .engine
      .dir
      .borrow()
      .table(self.auth.tenant_id, self.auth.db_id, table)
      .map(|embed| embed.meta.table_id.get())?;
    Some(
      self
        .engine
        .tier2
        .rls_visible(table_id, self.auth.role_id, cmd, pred_li),
    )
  }

  /// Authentication facts of the session.
  #[inline]
  pub const fn auth(&self) -> &SessionIdentity {
    &self.auth
  }

  /// Durable auto-increment reservations issued by this session.
  #[inline]
  pub const fn auto_id_fetch_cnt(&self) -> u64 {
    self.auto_id_fetch_cnt
  }

  /// Drains the billing slice accumulated since the previous call and reports
  /// every non-zero delta through the worker sink.
  pub fn take_usage(&mut self, node_id: u64) -> UsageSlice {
    let delta = self.usage.commit(self.auth.tenant_id, self.auth.db_id);
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      node_id,
      self.auth.tenant_id,
      self.auth.db_id,
      self.auth.role_id,
    );
    slice.sql_cpu_us = delta.sql_cpu_us;
    slice.tikv_cpu_us = delta.tikv_cpu_us;
    slice.read_op_cnt = delta.processed_key_cnt;
    slice.processed_byte_cnt = delta.processed_byte_cnt;
    slice.write_byte_cnt = delta.write_byte_cnt;
    slice.window_start_ms = self.window_start_ms;
    if !slice.is_zero()
      && let Some(sink) = &self.usage_sink
    {
      let _ = sink.record_slice(slice);
    }
    self.window_start_ms = util::unix_now_ms();
    self.metric.record_usage_flush();
    slice
  }

  /// Effective deadlines after the tenant, database, role and session layers.
  #[must_use]
  pub fn effective_timeout(&self) -> EffectiveTimeout {
    EffectiveTimeout::resolve(
      self.session_timeout,
      self.auth.tenant_ceiling,
      self.auth.db_ceiling,
      self.auth.role_ceiling,
    )
  }

  /// Budget from the effective policy, anchoring `transaction_timeout` at `BEGIN`.
  ///
  /// `lock_timeout` only counts while a statement is waiting on a lock, so it
  /// stays `None` on the general statement budget and is armed around
  /// `SqlTxn::lock_key_li` via [`SqlTxnCfg::with_lock_wait_ms`].
  #[must_use]
  pub fn budget_at(&self, now: Instant) -> TimeoutBudget {
    let eff = self.effective_timeout();
    let txn_anchor = self.txn_start.unwrap_or(now);
    TimeoutBudget::new(
      deadline(eff.statement_ms, now),
      deadline(eff.transaction_ms, txn_anchor),
      None,
    )
  }

  fn set_timeout_guc(&mut self, key: &str, ms: u64) -> PgResult<()> {
    let kind = match key {
      GUC_STMT => TimeoutKind::Statement,
      GUC_TXN => TimeoutKind::Transaction,
      GUC_LOCK => TimeoutKind::Lock,
      GUC_IDLE_SESSION => TimeoutKind::IdleSession,
      GUC_IDLE_TXN => TimeoutKind::IdleInTransaction,
      _ => return Ok(()),
    };
    let parent = self.auth.tenant_ceiling.limit(kind);
    TimeoutCeiling::validate_explicit_set(kind, ms, parent).map_err(|_| {
      PgDiag::new(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "timeout exceeds tenant limit",
      )
    })?;
    match kind {
      TimeoutKind::Statement => self.session_timeout.statement_ms = ms,
      TimeoutKind::Transaction => self.session_timeout.transaction_ms = ms,
      TimeoutKind::Lock => self.session_timeout.lock_ms = ms,
      TimeoutKind::IdleSession => self.session_timeout.idle_session_ms = ms,
      TimeoutKind::IdleInTransaction => self.session_timeout.idle_in_txn_ms = ms,
    }
    Ok(())
  }

  fn reset_guc(&mut self, key: &str) {
    match key {
      GUC_STMT => self.session_timeout.statement_ms = 0,
      GUC_TXN => self.session_timeout.transaction_ms = 0,
      GUC_LOCK => self.session_timeout.lock_ms = 0,
      GUC_IDLE_SESSION => self.session_timeout.idle_session_ms = 0,
      GUC_IDLE_TXN => self.session_timeout.idle_in_txn_ms = 0,
      _ => {}
    }
    self.guc.remove(key);
  }

  /// Executes one simple statement against the embedded engine.
  async fn dispatch(&mut self, req: DispatchReq<'_>) -> PgResult<()> {
    Box::pin(async move {
      let DispatchReq {
        sql,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
      } = req;
      let stripped = strip_comment(sql);
      let text = stripped.trim().trim_end_matches(';').trim();
      self.reset_output();
      self.sync_plugin_scope();
      if text.is_empty() {
        return Ok(());
      }
      if eq_kw(text, "COMMIT") || eq_kw(text, "END") || starts_with_kw(text, "COMMIT") {
        return pinned(|| self.exec_commit(budget)).await;
      }
      if util::has_kw_prefix(text, &["ROLLBACK", "TO"]) {
        return pinned(|| self.exec_rollback_to(text)).await;
      }
      if eq_kw(text, "ROLLBACK") || eq_kw(text, "ABORT") || starts_with_kw(text, "ROLLBACK") {
        return pinned(|| self.exec_rollback()).await;
      }

      if self.txn_state == TransactionStatus::FailedTransaction {
        return Err(failed_txn_diag());
      }

      if self.txn_read_only
        && self.txn_state == TransactionStatus::InTransaction
        && statement_writes(text)
      {
        return Err(pg_error(
          "25006",
          "cannot execute a write statement in a read-only transaction",
        ));
      }

      if util::has_kw_prefix(text, &["SET", "CONSTRAINTS"])
        || command_starts(text, "SET CONSTRAINTS")
      {
        // This engine enforces immediate constraints already, so both
        // `DEFERRED` and `IMMEDIATE` leave the session unchanged.
        self.out_tag = String::from("SET CONSTRAINTS");
        return Ok(());
      }
      if starts_with_kw(text, "SET") {
        return pinned(|| self.exec_set(text, budget)).await;
      }
      if starts_with_kw(text, "RESET") {
        return self.exec_reset(text);
      }
      if starts_with_kw(text, "SHOW") {
        return self.exec_show(text);
      }
      if command_starts(text, "DISCARD") {
        let arg = text
          .get(7..)
          .unwrap_or_default()
          .trim()
          .trim_end_matches(';')
          .trim();
        if arg.eq_ignore_ascii_case("PLANS") || arg.eq_ignore_ascii_case("ALL") {
          self.plan_cache = None;
          self.plan_cache_epoch = 0;
        }
        if arg.eq_ignore_ascii_case("ALL") {
          // A pooled connection must not inherit any state from its previous
          // owner: prepared statements, portals, cursors, GUCs, local GUC
          // undo, advisory locks and LISTEN registrations.
          self.prepared.clear();
          self.portal.clear();
          self.cursor.clear();
          self.guc.clear();
          self.session_timeout = TimeoutCfg::default();
          self.defer_autoid = self.engine.on_conflict_defer_autoid;
          self.local_guc_undo_li.clear();
          self.guc_savepoint_li.clear();
          self.txn_read_only = false;
          self
            .engine
            .tier2
            .unlisten(self.tier2_id, self.auth.tenant_id, self.auth.db_id, None)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
          let _ = self
            .engine
            .advisory
            .release_all(
              self.auth.tenant_id,
              self.auth.db_id,
              self.advisory_session(),
            )
            .await;
          self.notify_buf.rollback();
          self.reset_output();
        }
        self.out_tag = String::from("DISCARD");
        return Ok(());
      }
      if command_starts(text, "ANALYZE") || command_starts(text, "ANALYSE") {
        return pinned(|| self.exec_analyze(text, budget, abort)).await;
      }
      // Maintenance and notification statements never change query results in
      // this embedded single-node engine, so acknowledge them without work.
      for (kw, tag) in [
        ("REINDEX", "REINDEX"),
        ("VACUUM", "VACUUM"),
        ("CLUSTER", "CLUSTER"),
        ("COMMENT", "COMMENT"),
      ] {
        if command_starts(text, kw) {
          self.out_tag = String::from(tag);
          return Ok(());
        }
      }
      if eq_kw(text, "BEGIN")
        || starts_with_kw(text, "BEGIN")
        || util::has_kw_prefix(text, &["START", "TRANSACTION"])
      {
        return pinned(|| self.exec_begin(text, budget)).await;
      }
      if starts_with_kw(text, "SAVEPOINT") {
        return pinned(|| self.exec_savepoint(text)).await;
      }
      if starts_with_kw(text, "RELEASE") {
        return pinned(|| self.exec_release(text)).await;
      }
      if starts_with_kw(text, "DECLARE") {
        return pinned(|| self.exec_declare(text, budget, abort)).await;
      }
      if starts_with_kw(text, "FETCH") {
        return self.exec_fetch(text, false);
      }
      if starts_with_kw(text, "MOVE") {
        return self.exec_fetch(text, true);
      }
      if starts_with_kw(text, "CLOSE") {
        return self.exec_close(text);
      }

      if starts_with_kw(text, "WITH")
        && pinned(|| {
          self.exec_cte_dml(CteDmlReq {
            text,
            budget,
            abort,
            max_row,
            param_li: param_li.clone(),
            result_fmt_li,
          })
        })
        .await?
      {
        return Ok(());
      }

      if is_tier2_candidate(text) {
        match pinned(|| self.exec_tier2(text, budget, abort)).await {
          Ok(true) => return Ok(()),
          Ok(false) => {}
          Err(diag) => {
            let _ = pinned(|| self.abort_statement()).await;
            return Err(diag);
          }
        }
      }

      if let Some(res) = try_exec_repl_pub_query(&self.engine, &self.auth, text) {
        self.col_name_li = res.col_name_li;
        self.col_ty_li = res.col_ty_li;
        self.col_fmt_li = res.col_fmt_li;
        self.out_row_li = res.row_li;
        self.out_tag = res.tag;
        return Ok(());
      }

      if is_ddl_keyword(text) {
        let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
        let explicit = self.txn_state == TransactionStatus::InTransaction;
        if self.txn.is_none() {
          self.txn = Some(Rc::new(Mutex::new(
            pinned(|| self.begin_txn_with(budget, IsolationLevel::ReadCommitted)).await?,
          )));
        }
        let ddl_guc_update_li = Rc::new(RefCell::new(Vec::new()));
        let ddl_outcome = {
          let txn_rc = self.txn.clone();
          let mut overlay_empty = true;
          let mut txn_start_ts = 0_u64;
          if let Some(rc) = txn_rc.as_ref() {
            let guard = rc.lock().await;
            overlay_empty = guard.overlay().is_empty();
            txn_start_ts = guard.start_ts();
          }
          let bridge_owned = txn_rc.as_ref().map(|rc| BridgeCtx {
            engine: &self.engine,
            auth: &self.auth,
            bypass_rls: self.bypass_rls,
            txn: Rc::clone(rc),
            overlay_empty,
            txn_start_ts,
            gin_pending: Rc::clone(&self.gin_pending),
            gin_pushdown_ok: false,
            catalog: Some(catalog.as_ref()),
            guc: &self.guc,
            guc_update_li: Rc::clone(&ddl_guc_update_li),
            budget,
            abort,
            backend_pid: self.backend_pid(),
            usage_snapshot: build_usage_snapshot(
              &self.engine,
              self.auth.tenant_id,
              self.auth.db_id,
              0,
            ),
            effect: Rc::new(RefCell::new(EvalEffect::default())),
          });
          Box::pin(try_exec_ddl(
            ddl::PluginDdl {
              engine: &self.engine,
              auth: &self.auth,
              txn: self.plugin_txn.as_ref(),
              budget,
            },
            txn_rc,
            catalog.as_ref(),
            bridge_owned.as_ref(),
            text,
          ))
          .await
        };
        for (key, value) in ddl_guc_update_li.borrow_mut().drain(..) {
          self.guc.insert(key, value);
        }
        match ddl_outcome {
          Ok(Some(tag)) => {
            if !explicit {
              if let Some(txn_rc) = self.txn.take()
                && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
              {
                self.gin_discard();
                let _ = pinned(|| self.abort_statement()).await;
                return Err(store_error_diag(err));
              }
              self.release_xact_advisory().await;
            }
            // Publish the new epoch only after the storage commit succeeded.
            self.engine.bump_catalog_epoch();
            self.cached_catalog = None;
            self.out_tag = tag;
            return Ok(());
          }
          Ok(None) => {}
          Err(diag) => {
            let _ = pinned(|| self.abort_statement()).await;
            return Err(diag);
          }
        }
      }

      let this = &mut *self;
      let outcome = pinned(move || {
        this.exec_planned(DispatchReq {
          sql: text,
          budget,
          abort,
          max_row,
          param_li,
          result_fmt_li,
        })
      })
      .await;
      if outcome.is_err() && self.txn_state == TransactionStatus::InTransaction {
        let _ = pinned(|| self.abort_statement()).await;
      }
      outcome
    })
    .await
  }

  /// Runs Tier-2 PL/pgSQL, `LISTEN`/`NOTIFY` and function/procedure registration.
  async fn exec_tier2(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<bool> {
    self
      .engine
      .sync_catalog_if_dirty_budget(budget)
      .await
      .map_err(store_diag)?;
    if starts_with_kw(text, "DO") || starts_with_ci(text, "DO$") {
      match do_session_plan(text) {
        Some(plan) => Box::pin(self.do_session_run(&plan, budget, abort)).await?,
        None => {
          self.run_pl_routine(text, None, budget).await?;
        }
      }
      self.reset_output();
      self.out_tag = String::from("DO");
      return Ok(true);
    }
    let replace = util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE"]);
    let is_fn = (util::has_kw_prefix(text, &["CREATE", "FUNCTION"])
      || util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE", "FUNCTION"]))
      && is_plpgsql_routine(text);
    let is_proc = !is_fn
      && (util::has_kw_prefix(text, &["CREATE", "PROCEDURE"])
        || util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE", "PROCEDURE"]))
      && is_plpgsql_routine(text);
    if is_fn || is_proc {
      let (sig_text, sig) = self
        .engine
        .tier2
        .function_sig_key(text)
        .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err))?;
      let local_exists =
        self
          .engine
          .tier2
          .routine_sig_exists(self.auth.tenant_id, self.auth.db_id, &sig);
      let routine_schema_id = ddl::schema_id_for_name(&self.engine, &self.auth, &sig.schema)?;
      // Another node may have persisted this signature in `SYS_META_EXT`
      // without this core observing the invalidation yet.
      let live_object_id = if local_exists {
        None
      } else {
        live_routine_sig_li(
          &self.engine.catalog,
          self.auth.tenant_id,
          self.auth.db_id,
          routine_schema_id,
          budget,
        )
        .await
        .map_err(store_diag)?
        .into_iter()
        .find(|(stored_sig, _)| stored_sig.eq_ignore_ascii_case(&sig_text))
        .map(|(_, object_id)| object_id)
      };
      if !replace && (local_exists || live_object_id.is_some()) {
        return Err(pg_error(
          "42723",
          format!("function \"{sig_text}\" already exists"),
        ));
      }
      // Reuse the existing catalog identity on `OR REPLACE` so the persisted
      // row is updated instead of duplicated.
      if let Some(object_id) = live_object_id {
        self.engine.tier2.record_routine_meta(
          self.auth.tenant_id,
          self.auth.db_id,
          &sig_text,
          routine_schema_id,
          object_id,
        );
      }
      // Persist first, then apply to the in-memory routine registry.
      ddl::persist_routine_obj(&self.engine, &self.auth, &sig_text, text, budget).await?;
      self
        .engine
        .tier2
        .register_function_sig(self.auth.tenant_id, self.auth.db_id, text, true)
        .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err))?;
      self.engine.bump_catalog_epoch();
      self.cached_catalog = None;
      self.out_tag = String::from(if is_fn {
        "CREATE FUNCTION"
      } else {
        "CREATE PROCEDURE"
      });
      return Ok(true);
    }
    if starts_with_kw(text, "CALL") {
      let name = routine_name(text)
        .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing routine name"))?;
      if !self
        .engine
        .tier2
        .has_function(self.auth.tenant_id, self.auth.db_id, &name)
      {
        return Err(pg_error(
          anydb_pg_err::SQLSTATE_UNDEFINED_FUNCTION,
          format!("procedure \"{name}\" does not exist"),
        ));
      }
      self.run_pl_routine(text, Some(&name), budget).await?;
      self.out_tag = String::from("CALL");
      return Ok(true);
    }
    if is_simple_select_call(text)
      && let Some(name) = routine_name(text)
      && self
        .engine
        .tier2
        .has_function(self.auth.tenant_id, self.auth.db_id, &name)
    {
      let scalar = self.run_pl_routine(text, Some(&name), budget).await?;
      let value = scalar.unwrap_or(OwnedDatum::Null);
      let ty = value_type(&value);
      self.col_name_li = vec![name];
      self.col_ty_li = vec![ty];
      self.col_fmt_li = vec![FormatCode::Text];
      self.out_row_li = vec![vec![datum_text(&value)]];
      self.out_tag = String::from("SELECT 1");
      return Ok(true);
    }
    if starts_with_kw(text, "LISTEN") {
      let channel = ident_after(text, "LISTEN")
        .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "missing channel name"))?;
      self
        .engine
        .tier2
        .listen(
          self.tier2_id,
          self.auth.tenant_id,
          self.auth.db_id,
          &channel,
        )
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err))?;
      self.out_tag = String::from("LISTEN");
      return Ok(true);
    }
    if starts_with_kw(text, "UNLISTEN") {
      let raw = text[9..].trim().trim_end_matches(';').trim();
      let channel = (!raw.eq_ignore_ascii_case("*")).then_some(raw);
      self
        .engine
        .tier2
        .unlisten(self.tier2_id, self.auth.tenant_id, self.auth.db_id, channel)
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err))?;
      self.out_tag = String::from("UNLISTEN");
      return Ok(true);
    }
    if starts_with_kw(text, "NOTIFY") {
      let (channel, payload) =
        parse_notify(text).ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "invalid NOTIFY"))?;
      let notification = Notification::new(&channel, &payload)
        .map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
      self
        .notify_buf
        .notify_one(notification)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      if self.txn_state == TransactionStatus::Idle {
        let committed = self.notify_buf.commit();
        self.persist_notify_log(&committed).await;
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          self.auth.tenant_id,
          self.auth.db_id,
          &committed,
        );
      }
      self.out_tag = String::from("NOTIFY");
      return Ok(true);
    }
    Ok(false)
  }

  async fn run_pl_routine(
    &mut self,
    text: &str,
    routine: Option<&str>,
    budget: TimeoutBudget,
  ) -> PgResult<Option<OwnedDatum>> {
    let explicit = self.txn_state == TransactionStatus::InTransaction;
    if self.txn.is_none() {
      self.txn = Some(Rc::new(Mutex::new(
        self
          .begin_txn_with(budget, IsolationLevel::ReadCommitted)
          .await?,
      )));
    }
    let Some(txn_rc) = self.txn.clone() else {
      return Err(internal("transaction was not started"));
    };
    let (res, host_commit, host_rollback) = {
      let mut guard = txn_rc.lock().await;
      let mut host = build_pl_host(
        &self.engine,
        &self.auth,
        self.bypass_rls,
        &mut guard,
        dml::PlHostOpts {
          full_snapshot: true,
          budget,
        },
        &self.guc,
      )
      .await?;
      let eval_guard = SequenceEvalGuard::new(Rc::clone(&self.engine.sequence));
      let scalar = loop {
        let res = match routine {
          Some(name) => self
            .engine
            .tier2
            .invoke_function_with_host(self.auth.tenant_id, self.auth.db_id, name, &[], &mut host)
            .unwrap_or_else(|| {
              Err(Tier2Error::message(format!(
                "function \"{name}\" does not exist"
              )))
            })
            .map(|cr| cr.scalar),
          None => self
            .engine
            .tier2
            .run_do_with_host(text, &mut host)
            .map(|_| None),
        };
        match res {
          Ok(scalar) => break scalar,
          Err(Tier2Error::SequenceRefill) => {
            if let Err(err) = self.engine.refill_sequence_pending(budget).await {
              return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
            }
            self.engine.sequence.borrow_mut().reset_eval_cursor();
            // A fresh host discards every staged write and notice from the
            // interrupted attempt before the routine is rerun.
            host = build_pl_host(
              &self.engine,
              &self.auth,
              self.bypass_rls,
              &mut guard,
              dml::PlHostOpts {
                full_snapshot: true,
                budget,
              },
              &self.guc,
            )
            .await?;
          }
          Err(err) => return Err(pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string())),
        }
      };
      drop(eval_guard);
      flush_pl_host(
        &self.engine,
        &mut host,
        &mut guard,
        &self.gin_pending,
        budget,
      )
      .await?;
      (Ok(scalar), host.txn_commit, host.txn_rollback)
    };
    if host_rollback {
      if let Some(rc) = self.txn.take() {
        let _ = rc.lock().await.rollback().await;
      }
      self.release_xact_advisory().await;
      self.gin_discard();
      self.notify_buf.rollback();
      self.txn_start = None;
      self.txn_state = TransactionStatus::Idle;
    } else if host_commit || !explicit {
      if let Some(rc) = self.txn.take()
        && let Err(err) = self.commit_txn(rc, budget).await
      {
        self.release_xact_advisory().await;
        self.gin_discard();
        return Err(store_error_diag(err));
      }
      // Transaction-level locks are released only once the commit is durable.
      self.release_xact_advisory().await;
      if host_commit {
        let committed = self.notify_buf.commit();
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          self.auth.tenant_id,
          self.auth.db_id,
          &committed,
        );
        self.txn_start = None;
        self.txn_state = TransactionStatus::Idle;
      }
    }
    res
  }

  /// Executes a `DO` block whose body only needs conditional and SQL
  /// statements, routing each SQL statement through the session so utility
  /// statements observe and mutate the real catalog.
  async fn do_session_run(
    &mut self,
    plan: &DoPlan,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let explicit = self.txn_state == TransactionStatus::InTransaction;
    if self.txn.is_none() {
      let txn = self
        .begin_txn_with(budget, IsolationLevel::ReadCommitted)
        .await?;
      self.txn = Some(Rc::new(Mutex::new(txn)));
    }
    if !explicit {
      self.txn_state = TransactionStatus::InTransaction;
    }
    let outcome = Box::pin(self.do_stmt_run(plan, &plan.stmt_li, budget, abort)).await;
    match outcome {
      Ok(()) => {
        if !explicit {
          if let Some(txn_rc) = self.txn.take()
            && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
          {
            self.release_xact_advisory().await;
            self.txn_state = TransactionStatus::Idle;
            return Err(store_error_diag(err));
          }
          self.release_xact_advisory().await;
          self.txn_start = None;
          self.txn_state = TransactionStatus::Idle;
        }
        Ok(())
      }
      Err(diag) => {
        if !explicit {
          let _ = pinned(|| self.abort_statement()).await;
        }
        Err(diag)
      }
    }
  }

  /// Runs a supported `DO` statement list.
  async fn do_stmt_run(
    &mut self,
    plan: &DoPlan,
    stmt_li: &[PlStmt],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    for stmt in stmt_li {
      match stmt {
        PlStmt::Null => {}
        PlStmt::Sql(sql) => {
          let text = do_sql_text(sql);
          if text.trim().is_empty() {
            continue;
          }
          Box::pin(self.dispatch(DispatchReq {
            sql: &text,
            budget,
            abort,
            max_row: None,
            param_li: Vec::new(),
            result_fmt_li: &[],
          }))
          .await?;
        }
        PlStmt::If { branch_li, else_li } => {
          let mut matched = false;
          for (cond, body) in branch_li {
            if self.do_cond_eval(plan, cond, budget, abort).await? {
              Box::pin(self.do_stmt_run(plan, body, budget, abort)).await?;
              matched = true;
              break;
            }
          }
          if !matched {
            Box::pin(self.do_stmt_run(plan, else_li, budget, abort)).await?;
          }
        }
        _ => {
          return Err(pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, "DO statement"));
        }
      }
    }
    Ok(())
  }

  /// Evaluates one `IF` condition through the session and returns its truth.
  async fn do_cond_eval(
    &mut self,
    plan: &DoPlan,
    cond: &PlExprAst,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<bool> {
    let expr_text = cond.span.slice(plan.body_src.as_str());
    let sql = format!("SELECT ({expr_text})");
    Box::pin(self.dispatch(DispatchReq {
      sql: &sql,
      budget,
      abort,
      max_row: None,
      param_li: Vec::new(),
      result_fmt_li: &[],
    }))
    .await?;
    // Planned query results are packed into the flat output buffers; only
    // maintenance statements fill the row vector.
    let cell = self
      .out_flat_span_li
      .first()
      .filter(|(start, _)| *start != FLAT_NULL_START)
      .and_then(|(start, len)| {
        self
          .out_flat_buf
          .get(*start as usize..start.saturating_add(*len) as usize)
      })
      .or_else(|| {
        self
          .out_row_li
          .first()
          .and_then(|row| row.first())
          .and_then(|value| value.as_deref())
      });
    Ok(matches!(cell, Some(b"t" | b"true" | b"TRUE" | b"1")))
  }

  /// Database scope owned by this authenticated session.
  fn plugin_scope(&self) -> PluginScope {
    PluginScope::new(self.auth.tenant_id, self.auth.db_id)
  }

  /// Selects this session's database view for scope-less registry lookups.
  fn sync_plugin_scope(&self) {
    self
      .engine
      .plugin_reg
      .borrow_mut()
      .set_scope(self.plugin_scope());
  }

  /// Ensures an explicit transaction owns a plugin undo log.
  fn ensure_plugin_txn(&mut self) {
    let scope = self.plugin_scope();
    if self.plugin_txn.is_none() {
      self.plugin_txn = Some(Rc::new(RefCell::new(PluginTxnState::new(scope))));
    }
    self.sync_plugin_scope();
  }

  /// Applies every plugin undo operation after `delta_mark`/`db_mark`.
  async fn rollback_plugin_to(&mut self, delta_mark: usize, db_mark: usize, budget: TimeoutBudget) {
    let Some(state_rc) = self.plugin_txn.as_ref().map(Rc::clone) else {
      return;
    };
    let mut undone_li: Vec<DbUndoOp> = Vec::new();
    {
      let mut state = state_rc.borrow_mut();
      let scope = state.delta.scope();
      let registry_op_li = state.delta.rollback_to(delta_mark);
      self
        .engine
        .plugin_reg
        .borrow_mut()
        .apply_undo_li_in(scope, registry_op_li);
      while state.db_undo_li.len() > db_mark {
        if let Some(op) = state.db_undo_li.pop() {
          undone_li.push(op);
        }
      }
    }
    for op in &undone_li {
      apply_db_undo_op(&self.engine.plugin_host, op);
    }
    self.reconcile_plugin_catalog(&undone_li, budget).await;
  }

  /// Restores `SYS_META_EXT` rows touched by `undone_li` to their previous state.
  async fn reconcile_plugin_catalog(&self, undone_li: &[DbUndoOp], budget: TimeoutBudget) {
    reconcile_plugin_undo(&self.engine, undone_li, budget).await;
  }

  /// Reverts the whole plugin transaction without awaiting catalog cleanup.
  fn rollback_plugin_in_memory(&mut self) {
    let Some(state_rc) = self.plugin_txn.as_ref().map(Rc::clone) else {
      return;
    };
    let mut state = state_rc.borrow_mut();
    let scope = state.delta.scope();
    let registry_op_li = state.delta.take_all();
    self
      .engine
      .plugin_reg
      .borrow_mut()
      .apply_undo_li_in(scope, registry_op_li);
    while let Some(op) = state.db_undo_li.pop() {
      apply_db_undo_op(&self.engine.plugin_host, &op);
    }
  }

  /// Ends the plugin transaction, rolling it back when requested.
  async fn finish_plugin_txn(&mut self, commit: bool, budget: TimeoutBudget) {
    if !commit {
      self.rollback_plugin_to(0, 0, budget).await;
    }
    self.plugin_txn = None;
    self.plugin_savepoint_li.clear();
  }

  /// Starts or keeps the transaction of an explicit `BEGIN` block.
  async fn exec_begin(&mut self, text: &str, budget: TimeoutBudget) -> PgResult<()> {
    if self.txn.is_none() {
      let txn_start = Instant::now();
      let anchored = TimeoutBudget::new(
        budget.stmt_deadline,
        deadline(self.effective_timeout().transaction_ms, txn_start),
        budget.lock_deadline,
      );
      let effective_budget = stricter(anchored, self.budget_at(txn_start));
      let isolation = if contains_ci(text, "ISOLATION") {
        isolation_of(text)
      } else {
        self
          .default_isolation
          .unwrap_or(IsolationLevel::ReadCommitted)
      };
      let txn = self.begin_txn_with(effective_budget, isolation).await?;
      self.txn_start = Some(txn_start);
      self.txn = Some(Rc::new(Mutex::new(txn)));
      // A nested `BEGIN` is a no-op in PostgreSQL and must keep savepoints.
      self.plugin_savepoint_li.clear();
    }
    self.ensure_plugin_txn();
    self.txn_state = TransactionStatus::InTransaction;
    self.out_tag = String::from("BEGIN");
    Ok(())
  }

  async fn exec_savepoint(&mut self, text: &str) -> PgResult<()> {
    let name = savepoint_name(text, "SAVEPOINT")?;
    let Some(txn_rc) = self.txn.as_ref() else {
      return Err(no_txn_diag("SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .savepoint(name)
      .map_err(store_error_diag)?;
    self.gin_pending.borrow_mut().savepoint(name);
    self
      .notify_buf
      .savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self
      .guc_savepoint_li
      .push((name.to_owned(), self.local_guc_undo_li.len()));
    self.ensure_plugin_txn();
    let (delta_mark, db_mark) = self
      .plugin_txn
      .as_ref()
      .map_or((0, 0), |state| state.borrow().mark());
    self
      .plugin_savepoint_li
      .push((name.to_owned(), delta_mark, db_mark));
    self.out_tag = String::from("SAVEPOINT");
    Ok(())
  }

  async fn exec_release(&mut self, text: &str) -> PgResult<()> {
    let name = savepoint_name(text, "RELEASE")?;
    let Some(txn_rc) = self.txn.as_ref() else {
      return Err(no_txn_diag("RELEASE SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .release_savepoint(name)
      .map_err(store_error_diag)?;
    self.gin_pending.borrow_mut().release(name);
    self
      .notify_buf
      .release_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    if let Some(pos) = self
      .guc_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    {
      self.guc_savepoint_li.remove(pos);
    }
    if let Some(pos) = self
      .plugin_savepoint_li
      .iter()
      .rposition(|(saved, ..)| saved == name)
    {
      self.plugin_savepoint_li.remove(pos);
    }
    self.out_tag = String::from("RELEASE");
    Ok(())
  }

  async fn exec_rollback_to(&mut self, text: &str) -> PgResult<()> {
    let name = savepoint_name(text, "ROLLBACK TO")?;
    let Some(txn_rc) = self.txn.as_ref() else {
      return Err(no_txn_diag("ROLLBACK TO SAVEPOINT"));
    };
    txn_rc
      .lock()
      .await
      .rollback_to_savepoint(name)
      .await
      .map_err(store_error_diag)?;
    self.gin_pending.borrow_mut().rollback_to(name);
    self
      .notify_buf
      .rollback_to_savepoint(name)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    self.rollback_local_guc_to(name);
    let mark = self
      .plugin_savepoint_li
      .iter()
      .rposition(|(saved, ..)| saved == name);
    if let Some(pos) = mark {
      let (_, delta_mark, db_mark) = self.plugin_savepoint_li[pos];
      self
        .rollback_plugin_to(delta_mark, db_mark, TimeoutBudget::empty())
        .await;
      // PostgreSQL discards every savepoint established after the target, so
      // stale child marks must not survive a nested `ROLLBACK TO`.
      self.plugin_savepoint_li.truncate(pos + 1);
    }
    self.txn_state = TransactionStatus::InTransaction;
    self.out_tag = String::from("ROLLBACK");
    Ok(())
  }

  async fn exec_commit(&mut self, budget: TimeoutBudget) -> PgResult<()> {
    self.txn_start = None;
    // Non-holdable cursors close when their transaction ends.
    self.cursor.clear();
    if self.txn_state == TransactionStatus::FailedTransaction {
      if let Some(txn_rc) = self.txn.take() {
        let _ = txn_rc.lock().await.rollback().await;
      }
      // Transaction-level advisory locks are released only after the rollback
      // completed, so a waiter never observes the lock before the abort.
      self.release_xact_advisory().await;
      self.gin_discard();
      self.notify_buf.rollback();
      self.restore_local_guc();
      self.finish_plugin_txn(false, budget).await;
      self.txn_read_only = false;
      self.txn_state = TransactionStatus::Idle;
      self.out_tag = String::from("ROLLBACK");
      return Ok(());
    }
    if let Some(txn_rc) = self.txn.take()
      && let Err(err) = self.commit_txn(txn_rc, budget).await
    {
      self.release_xact_advisory().await;
      self.gin_discard();
      self.notify_buf.rollback();
      self.restore_local_guc();
      self.finish_plugin_txn(false, budget).await;
      self.txn_read_only = false;
      self.txn_state = TransactionStatus::Idle;
      return Err(store_error_diag(err));
    }
    // The commit is durable before the transaction-level locks disappear, so
    // a waiter that acquires them observes this transaction's writes.
    self.release_xact_advisory().await;
    self.finish_plugin_txn(true, budget).await;
    self.restore_local_guc();
    self.txn_read_only = false;
    let committed = self.notify_buf.commit();
    self.engine.tier2.deliver_from(
      u32::try_from(self.backend_pid()).unwrap_or(0),
      self.auth.tenant_id,
      self.auth.db_id,
      &committed,
    );
    self.txn_state = TransactionStatus::Idle;
    self.out_tag = String::from("COMMIT");
    Ok(())
  }

  async fn exec_rollback(&mut self) -> PgResult<()> {
    self.txn_start = None;
    // Non-holdable cursors close when their transaction ends.
    self.cursor.clear();
    let rollback_err = if let Some(txn_rc) = self.txn.take() {
      txn_rc.lock().await.rollback().await.err()
    } else {
      None
    };
    // Release only after the rollback settled, so an aborted transaction never
    // drops its locks before its writes are discarded.
    self.release_xact_advisory().await;
    // A failed rollback must not leave staged mutations or session state for
    // the next statement, so reset everything before reporting the error.
    self.gin_discard();
    self.notify_buf.rollback();
    self.restore_local_guc();
    self.finish_plugin_txn(false, TimeoutBudget::empty()).await;
    self.txn_read_only = false;
    self.txn_state = TransactionStatus::Idle;
    self.out_tag = String::from("ROLLBACK");
    if let Some(err) = rollback_err {
      return Err(store_diag(err));
    }
    Ok(())
  }

  /// Materializes `DECLARE ... CURSOR FOR <query>` into the statement output.
  async fn exec_declare(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let (name, query) = parse_declare(text)
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "syntax error in DECLARE CURSOR"))?;
    if find_keyword(text, "WITH HOLD", 0).is_some() {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "holdable cursors are not supported",
      ));
    }
    if self.txn_state != TransactionStatus::InTransaction {
      return Err(pg_error(
        SQLSTATE_NO_ACTIVE_SQL_TRANSACTION,
        "DECLARE CURSOR can only be used in transaction blocks",
      ));
    }
    if self.cursor.contains_key(&name) {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_CURSOR,
        format!("cursor \"{name}\" already exists"),
      ));
    }
    self
      .exec_planned(DispatchReq {
        sql: query,
        budget,
        abort,
        max_row: None,
        param_li: Vec::new(),
        result_fmt_li: &[],
      })
      .await?;
    let col_cnt = self.out_flat_col_cnt;
    let cell_li = self
      .out_flat_span_li
      .iter()
      .map(|&(pos, len)| {
        (pos != FLAT_NULL_START).then(|| {
          let start = pos as usize;
          self.out_flat_buf[start..start + len as usize].to_vec()
        })
      })
      .collect();
    let cursor = SqlCursor {
      col_name_li: take(&mut self.col_name_li),
      col_ty_li: take(&mut self.col_ty_li),
      cell_li,
      col_cnt,
      row_cnt: self.out_flat_row_cnt,
      pos: 0,
    };
    // The query result belongs to the cursor, not to the DECLARE response.
    self.reset_output();
    self.cursor.insert(name, cursor);
    self.out_tag = String::from("DECLARE CURSOR");
    Ok(())
  }

  /// Serves `FETCH` (or `MOVE`) from one materialized cursor.
  fn exec_fetch(&mut self, text: &str, move_only: bool) -> PgResult<()> {
    let (name, dir) = parse_fetch(text)
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "syntax error in FETCH"))?;
    let (col_name_li, col_ty_li, row_li, taken) = {
      let Some(cursor) = self.cursor.get_mut(&name) else {
        return Err(pg_error(
          SQLSTATE_INVALID_CURSOR_NAME,
          format!("cursor \"{name}\" does not exist"),
        ));
      };
      let (start, end) = cursor.range_of(dir);
      let row_li = if move_only || cursor.col_cnt == 0 {
        Vec::new()
      } else {
        (start..end)
          .map(|row| {
            let base = row * cursor.col_cnt;
            cursor.cell_li[base..base + cursor.col_cnt].to_vec()
          })
          .collect()
      };
      (
        cursor.col_name_li.clone(),
        cursor.col_ty_li.clone(),
        row_li,
        end - start,
      )
    };
    if !move_only {
      self.col_name_li = col_name_li;
      self.col_ty_li = col_ty_li;
      self.col_fmt_li = vec![FormatCode::Text; self.col_ty_li.len()];
      self.out_row_li = row_li;
    }
    let verb = if move_only { "MOVE" } else { "FETCH" };
    self.out_tag = format!("{verb} {taken}");
    Ok(())
  }

  /// Closes one cursor or every cursor of the session.
  fn exec_close(&mut self, text: &str) -> PgResult<()> {
    let rest = text
      .get("CLOSE".len()..)
      .unwrap_or_default()
      .trim()
      .trim_end_matches(';')
      .trim();
    if rest.eq_ignore_ascii_case("ALL") {
      self.cursor.clear();
    } else {
      let name = clean_ident(rest);
      if self.cursor.remove(&name).is_none() {
        return Err(pg_error(
          SQLSTATE_INVALID_CURSOR_NAME,
          format!("cursor \"{name}\" does not exist"),
        ));
      }
    }
    self.out_tag = String::from("CLOSE CURSOR");
    Ok(())
  }

  async fn exec_set(&mut self, sql: &str, budget: TimeoutBudget) -> PgResult<()> {
    let mut rest = sql[3..].trim();
    let lower = rest.to_ascii_lowercase();
    let is_local = if lower.starts_with("local ") {
      rest = rest[6..].trim_start();
      true
    } else if lower.starts_with("session ") {
      rest = rest[8..].trim_start();
      false
    } else {
      false
    };
    if rest
      .get(..11)
      .is_some_and(|head| head.eq_ignore_ascii_case("search_path"))
    {
      let mut tail = rest.get(11..).unwrap_or_default().trim_start();
      if let Some(inner) = tail.strip_prefix('=') {
        tail = inner.trim_start();
      } else if tail
        .get(..3)
        .is_some_and(|head| head.eq_ignore_ascii_case("to "))
      {
        tail = tail.get(3..).unwrap_or_default().trim_start();
      }
      let tail = tail.trim_end_matches(';').trim();
      if is_local {
        self.local_guc_undo_li.push(LocalGucUndo::Guc {
          key: String::from("search_path"),
          old: self.guc.get("search_path").cloned(),
        });
      }
      if tail.eq_ignore_ascii_case("default") {
        self.guc.remove("search_path");
      } else {
        self.guc.insert(
          String::from("search_path"),
          util::canonical_search_path(tail),
        );
      }
      self.out_tag = String::from("SET");
      return Ok(());
    }
    if eq_kw(rest, "TRANSACTION")
      || (starts_with_ci(rest, "TRANSACTION") && rest[11..].starts_with(char::is_whitespace))
    {
      // PostgreSQL treats `SET TRANSACTION` outside a block as a no-op, so the
      // read-only flag must only change for an open transaction.
      if self.txn_state == TransactionStatus::InTransaction {
        if contains_ci(rest, "READ ONLY") {
          self.txn_read_only = true;
        } else if contains_ci(rest, "READ WRITE") {
          self.txn_read_only = false;
        }
      }
      if contains_ci(rest, "ISOLATION LEVEL") {
        let isolation = isolation_of(rest);
        self.default_isolation = Some(isolation);
        if self.txn_state == TransactionStatus::InTransaction {
          let overlay_empty = match self.txn.as_ref() {
            Some(rc) => rc.lock().await.overlay().is_empty(),
            None => true,
          };
          if !overlay_empty {
            return Err(pg_error(
              "25001",
              "SET TRANSACTION ISOLATION LEVEL must be called before any query",
            ));
          }
          if let Some(rc) = self.txn.take() {
            rc.lock().await.rollback().await.map_err(store_diag)?;
            self.gin_discard();
          }
          let txn = self.begin_txn_with(budget, isolation).await?;
          self.txn = Some(Rc::new(Mutex::new(txn)));
        }
      }
      if contains_ci(rest, "SNAPSHOT") {
        if self.txn_state != TransactionStatus::InTransaction {
          return Err(pg_error(
            "25001",
            "SET TRANSACTION SNAPSHOT can only be used in a transaction block",
          ));
        }
        let snap_name = extract_snapshot_name(rest).ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_SYNTAX_ERROR,
            "SET TRANSACTION SNAPSHOT requires a quoted snapshot identifier",
          )
        })?;
        let key = snapshot_key(self.auth.tenant_id.get(), self.auth.db_id.get(), &snap_name);
        let raw = self
          .engine
          .catalog
          .get_raw(&key, budget)
          .await
          .map_err(store_diag)?
          .ok_or_else(|| {
            PgDiag::new(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              format!("invalid snapshot identifier \"{snap_name}\""),
            )
          })?;
        let record = SnapshotRecord::decode(&raw)
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        // `SnapshotRecord.ttl_ms` is stored in PD TSO physical milliseconds, so
        // the liveness check must read the same clock: the active TSO source is
        // the mock cluster in tests and PD in a real deployment.
        let now_ms = Tso::new(self.engine.tso.tso().await.map_err(store_diag)?).physical_ms();
        if record.db_id != self.auth.db_id.get() || !record.is_live(now_ms) {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("invalid snapshot identifier \"{snap_name}\""),
          ));
        }
        let isolation = if let Some(txn_rc) = self.txn.take() {
          let mut guard = txn_rc.lock().await;
          if !guard.overlay().is_empty() {
            self.txn = Some(Rc::clone(&txn_rc));
            return Err(pg_error(
              "25001",
              "SET TRANSACTION SNAPSHOT must be called before any query",
            ));
          }
          let iso = guard.isolation();
          if let Err(err) = guard.rollback().await {
            self.gin_discard();
            return Err(store_diag(err));
          }
          self.gin_discard();
          iso
        } else {
          IsolationLevel::ReadCommitted
        };
        let pinned = self
          .begin_txn_with_snapshot(budget, isolation, Some(record.snapshot_ts))
          .await?;
        self.txn = Some(Rc::new(Mutex::new(pinned)));
      }
      self.out_tag = String::from("SET");
      return Ok(());
    }
    if rest
      .get(..9)
      .is_some_and(|head| head.eq_ignore_ascii_case("time zone"))
      && rest.as_bytes().get(9).is_some_and(u8::is_ascii_whitespace)
    {
      let tail = rest[9..].trim().trim_end_matches(';').trim();
      if tail.eq_ignore_ascii_case("local") || tail.eq_ignore_ascii_case("default") {
        if is_local {
          self.local_guc_undo_li.push(LocalGucUndo::Guc {
            key: String::from("timezone"),
            old: self.guc.get("timezone").cloned(),
          });
        }
        self.reset_guc("timezone");
      } else {
        self
          .apply_guc("timezone", util::unquote(tail), is_local)
          .await?;
      }
      self.out_tag = String::from("SET");
      return Ok(());
    }
    let (key, value) = split_assignment(rest)
      .or_else(|| split_to_assignment(rest))
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "SET requires name = value"))?;
    let value = util::unquote(value.trim());
    self.apply_guc(key.trim(), value, is_local).await?;
    self.out_tag = String::from("SET");
    Ok(())
  }

  fn exec_reset(&mut self, sql: &str) -> PgResult<()> {
    let key = sql[5..].trim().to_ascii_lowercase();
    if key == "all" {
      self.session_timeout = TimeoutCfg::default();
      self.defer_autoid = self.engine.on_conflict_defer_autoid;
      self.guc.clear();
    } else {
      self.reset_guc(&key);
      if key == ON_CONFLICT_DEFER_AUTOID {
        self.defer_autoid = self.engine.on_conflict_defer_autoid;
      }
    }
    self.out_tag = String::from("RESET");
    Ok(())
  }

  /// Collects statistics for `ANALYZE` / `ANALYSE`.
  ///
  /// Statistics are maintenance data, so they commit through an auxiliary
  /// transaction even when the statement runs inside an explicit transaction.
  async fn exec_analyze(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
    }
    let spec_li = parse_analyze_spec(text)?;
    let target_li = self.analyze_target_li(&spec_li)?;
    if target_li.is_empty() {
      self.out_tag = String::from("ANALYZE");
      return Ok(());
    }
    let txn_rc = Rc::new(Mutex::new(
      self
        .engine
        .begin_aux_txn(budget)
        .await
        .map_err(store_diag)?,
    ));
    let outcome =
      execute_analyze(&self.engine, Rc::clone(&txn_rc), &target_li, budget, abort).await;
    match outcome {
      Ok(()) => {
        let mut txn = txn_rc.lock().await;
        txn.commit().await.map_err(store_diag)?;
        self.out_tag = String::from("ANALYZE");
        Ok(())
      }
      Err(err) => {
        let mut txn = txn_rc.lock().await;
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Resolves parsed `ANALYZE` targets against the session catalog.
  fn analyze_target_li(&self, spec_li: &[AnalyzeSpec]) -> PgResult<Vec<AnalyzeTarget>> {
    let dir = self.engine.dir.borrow();
    if spec_li.is_empty() {
      let mut out = Vec::new();
      for (_, embed) in dir.table_li(self.auth.tenant_id, self.auth.db_id) {
        out.push(analyze_target(embed.meta.clone(), &[])?);
      }
      return Ok(out);
    }
    let mut out = Vec::with_capacity(spec_li.len());
    for spec in spec_li {
      let Some(embed) = analyze_relation(&dir, self.auth.tenant_id, self.auth.db_id, &spec.part_li)
      else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{}\" does not exist", spec.part_li.join(".")),
        ));
      };
      out.push(analyze_target(embed.meta.clone(), &spec.col_li)?);
    }
    Ok(out)
  }

  fn exec_show(&mut self, sql: &str) -> PgResult<()> {
    let raw_key = sql[4..].trim().to_ascii_lowercase();
    let key = if raw_key == "time zone" {
      String::from("timezone")
    } else {
      raw_key
    };
    let value = self
      .guc
      .get(&key)
      .cloned()
      .or_else(|| {
        self
          .engine
          .plugin_reg
          .borrow()
          .get_guc(&key)
          .map(str::to_owned)
      })
      .unwrap_or_else(|| self.default_guc(&key));
    self.set_single_text_column(&key, &value);
    self.out_tag = String::from("SHOW");
    Ok(())
  }

  fn default_guc(&self, key: &str) -> String {
    if let Some(val) = self.engine.plugin_reg.borrow().get_guc(key) {
      return val.to_owned();
    }
    match key {
      GUC_STMT => u64_text(self.effective_timeout().statement_ms),
      GUC_TXN => u64_text(self.effective_timeout().transaction_ms),
      GUC_LOCK => u64_text(self.effective_timeout().lock_ms),
      GUC_IDLE_SESSION => u64_text(self.effective_timeout().idle_session_ms),
      GUC_IDLE_TXN => u64_text(self.effective_timeout().idle_in_txn_ms),
      ON_CONFLICT_DEFER_AUTOID => if self.defer_autoid { "on" } else { "off" }.to_owned(),
      "server_version" => String::from(SERVER_VERSION),
      "server_version_num" => String::from(SERVER_VERSION_NUM),
      "server_encoding" => String::from(SERVER_ENCODING),
      "client_encoding" => String::from(CLIENT_ENCODING),
      "standard_conforming_strings" => String::from(STANDARD_CONFORMING_STRINGS),
      "integer_datetimes" => String::from(INTEGER_DATETIMES),
      "datestyle" => String::from(DATE_STYLE),
      "timezone" => String::from(TIME_ZONE),
      "search_path" => String::from("\"$user\", public"),
      "transaction_isolation" | "default_transaction_isolation" => String::from("read committed"),
      "transaction_read_only" | "default_transaction_read_only" => String::from("off"),
      "max_identifier_length" => String::from("63"),
      "session_replication_role" => String::from("origin"),
      "is_superuser" => if self.auth.is_superuser { "on" } else { "off" }.into(),
      _ => String::new(),
    }
  }

  async fn catalog_snapshot(&mut self, budget: TimeoutBudget) -> PgResult<Rc<EmbedCatalog>> {
    self
      .engine
      .sync_catalog_if_dirty_budget(budget)
      .await
      .map_err(store_diag)?;
    let epoch = self.engine.catalog_epoch();
    if self.cached_epoch == epoch
      && let Some(cached) = &self.cached_catalog
    {
      return Ok(Rc::clone(cached));
    }
    let tenant_id = self.auth.tenant_id;
    let db_id = self.auth.db_id;
    let database = self
      .engine
      .catalog
      .get_database(tenant_id, db_id, budget)
      .await
      .map_err(store_diag)?
      .unwrap_or_else(|| DatabaseMeta {
        pg_oid: db_id.get() as u32,
        db_id,
        owner_role_id: self.auth.role_id,
        name: LocalHipStr::from(self.auth.db_name.as_str()),
        datlocale: LocalHipStr::from("C"),
        datlocprovider: 'c',
        encoding: 6,
        collate: LocalHipStr::from("C"),
        ctype: LocalHipStr::from("C"),
        timeout_ceiling: self.auth.db_ceiling,
        max_conn: 0,
      });
    let role_li = self
      .engine
      .catalog
      .list_role_li(tenant_id, budget)
      .await
      .map_err(store_diag)?;
    let raw_member_li = self
      .engine
      .catalog
      .list_role_member_li(tenant_id, budget)
      .await
      .map_err(store_diag)?;
    let mut role_name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
    for role in &role_li {
      role_name_by_id.insert(role.role_id, role.name.clone());
    }
    let role_member_li = raw_member_li
      .into_iter()
      .filter_map(|(member_id, grant_id, _)| {
        let grant_name = role_name_by_id.get(&grant_id)?.clone();
        let member_name = role_name_by_id.get(&member_id)?.clone();
        Some((grant_name, member_name))
      })
      .collect();
    let db_oid = database.pg_oid;
    let db_name = database.name.to_string();
    let mut built =
      self
        .engine
        .build_catalog_snapshot(tenant_id, db_id, database, self.auth.role_id);
    built.role_member_li = role_member_li;
    built.role_li = role_li;
    built.replication_slot_li = self
      .engine
      .repl_backend(tenant_id.get(), db_id.get())
      .list_repl_slot_li()
      .await
      .map_err(store_diag)?
      .into_iter()
      .map(|slot| ReplicationSlotMeta {
        name: slot.name,
        plugin: slot.plugin,
        slot_type: String::from("logical"),
        datoid: db_oid,
        database: Some(db_name.clone()),
        temporary: slot.temporary,
        active: slot.lease_owner != 0,
        active_pid: None,
        restart_lsn: slot.restart_lsn,
        confirmed_flush_lsn: slot.confirmed_flush_lsn,
        two_phase: slot.two_phase,
        failover: slot.failover,
        inactive_since: None,
      })
      .collect();
    let built = Rc::new(built);
    self.cached_epoch = epoch;
    self.cached_catalog = Some(Rc::clone(&built));
    Ok(built)
  }

  fn ensure_plan_cache(&mut self, epoch: u64) {
    if self.plan_cache_epoch != epoch {
      self.plan_cache = BoundedLru::new(PLAN_CACHE_CAP).ok();
      self.plan_cache_epoch = epoch;
    }
  }

  fn effective_time_zone(&self) -> String {
    self
      .guc
      .get("timezone")
      .cloned()
      .unwrap_or_else(|| self.default_guc("timezone"))
  }

  fn format_plan_key(&mut self, sql: &str) {
    self.plan_key_buf.clear();
    let search_path = self
      .guc
      .get("search_path")
      .map_or("\"$user\", public", String::as_str);
    let tz = self.guc.get("timezone").map_or(TIME_ZONE, String::as_str);
    let _ = write!(
      self.plan_key_buf,
      "{}:{}:{}:{}:{}",
      self.auth.role_id.get(),
      u8::from(self.bypass_rls),
      search_path,
      tz,
      sql
    );
  }

  fn lookup_plan_cache(&mut self, epoch: u64, sql: &str) -> Option<Rc<CachedPlanEntry>> {
    self.ensure_plan_cache(epoch);
    self.format_plan_key(sql);
    self
      .plan_cache
      .as_ref()
      .and_then(|cache| cache.get(&self.plan_key_buf))
  }

  fn build_cached_entry(
    &self,
    sql: &str,
    plan: Rc<PlanIr>,
    can_fast_exec: bool,
  ) -> Rc<CachedPlanEntry> {
    let name_li = plan.name_li();
    let col_name_li: Vec<String> = plan
      .output_li()
      .iter()
      .map(|out| {
        name_li
          .get(out.name_id as usize)
          .map_or_else(String::new, |col_name| col_name.as_str().to_owned())
      })
      .collect();
    let col_ty_li: Vec<SqlType> = plan.output_li().iter().map(|out| out.sql_type).collect();
    let inferred_param_li: Vec<u32> = plan
      .param_li()
      .iter()
      .map(|info| {
        if info.sql_type == SqlType::Unknown {
          OidMap::oid(SqlType::Text).0
        } else {
          OidMap::oid(info.sql_type).0
        }
      })
      .collect();
    Rc::new(CachedPlanEntry {
      trimmed_sql: Rc::from(sql),
      plan,
      col_name_li: Rc::new(col_name_li),
      col_ty_li: Rc::new(col_ty_li),
      inferred_param_li: Rc::new(inferred_param_li),
      can_fast_exec,
    })
  }

  fn bind_cached(&mut self, catalog: &EmbedCatalog, sql: &str) -> PgResult<Rc<CachedPlanEntry>> {
    let epoch = self.engine.catalog_epoch();
    if let Some(hit) = self.lookup_plan_cache(epoch, sql) {
      return Ok(hit);
    }
    let search_li = util::effective_search_path(Some(&self.guc));
    let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
    let tz = self.effective_time_zone();
    let ctx = BindContext::new(
      self.auth.tenant_id,
      self.auth.db_id,
      self.auth.db_name.as_str(),
      self.auth.role_name.as_str(),
    )
    .with_search_path(&path_ref_li)
    .with_time_zone(&tz);
    let role = RoleContext {
      role_id: self.auth.role_id,
      is_superuser: self.auth.is_superuser,
      bypass_rls: self.bypass_rls,
      scope: self.auth.scope,
    };
    let mut raw_plan = bind_sql(catalog, ctx, role, sql).map_err(plan_diag)?;
    let _ = prune_columns(&mut raw_plan);
    let plan = Rc::new(raw_plan);
    let can_fast_exec = is_query_or_dml_plan(&plan)
      && !is_simple_select_call(sql)
      && try_exec_repl_pub_query(&self.engine, &self.auth, sql).is_none();
    let entry = self.build_cached_entry(sql, plan, can_fast_exec);
    if let Some(cache) = self.plan_cache.as_ref() {
      cache.insert(self.plan_key_buf.clone(), Rc::clone(&entry));
    }
    Ok(entry)
  }

  async fn exec_planned(&mut self, req: DispatchReq<'_>) -> PgResult<()> {
    let DispatchReq {
      sql,
      budget,
      abort,
      max_row,
      param_li,
      result_fmt_li,
    } = req;
    let catalog = pinned(|| self.catalog_snapshot(budget)).await?;
    let entry = self.bind_cached(&catalog, sql)?;
    self
      .run_plan(PlanRunArgs {
        sql,
        plan: Rc::clone(&entry.plan),
        col_name_li: Some(Rc::clone(&entry.col_name_li)),
        col_ty_li: Some(Rc::clone(&entry.col_ty_li)),
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
        catalog,
      })
      .await
  }

  async fn run_plan(&mut self, args: PlanRunArgs<'_>) -> PgResult<()> {
    Box::pin(async move {
      let PlanRunArgs {
        sql,
        plan,
        col_name_li,
        col_ty_li,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
        catalog,
      } = args;
      let stmt_kind = plan.stmt_kind();
      let (name_li, col_ty_li) = match (col_name_li, col_ty_li) {
        (Some(names), Some(tys)) => ((*names).clone(), (*tys).clone()),
        _ => {
          let output_li = plan.output_li();
          let names = output_li
            .iter()
            .map(|out| {
              plan
                .name_li()
                .get(out.name_id as usize)
                .map_or_else(String::new, |name| name.as_str().to_owned())
            })
            .collect();
          let tys = output_li.iter().map(|out| out.sql_type).collect();
          (names, tys)
        }
      };
      let out_col_cnt = col_ty_li.len();
      let explicit = self.txn_state == TransactionStatus::InTransaction;
      let schema_fence = plan_schema_fence(&plan, catalog.as_ref());
      if self.txn.is_none() {
        self.txn = Some(Rc::new(Mutex::new(
          self
            .begin_txn_with(budget, IsolationLevel::ReadCommitted)
            .await?,
        )));
      }
      let Some(txn_rc) = self.txn.clone() else {
        return Err(internal("transaction was not started"));
      };
      let (overlay_empty, txn_start_ts) = {
        let mut guard = txn_rc.lock().await;
        guard.set_budget(budget);
        guard.set_lock_wait_ms(self.effective_timeout().lock_ms);
        if let Some(fence) = schema_fence {
          guard.set_schema_fence(fence);
        }
        (guard.overlay().is_empty(), guard.start_ts())
      };
      // GIN entries are published at commit only. A multi-statement
      // transaction has no index view of its own writes, and a snapshot older
      // than the newest applied commit cannot trust the candidate set.
      let gin_pushdown_ok = !explicit && self.engine.tier2.gin_snapshot_ready(txn_start_ts);
      let started = Instant::now();
      let backend_pid = self.backend_pid();
      let usage_snapshot = build_usage_snapshot(
        &self.engine,
        self.auth.tenant_id,
        self.auth.db_id,
        self.usage.pending().sql_cpu_us,
      );
      let eval_effect = Rc::new(RefCell::new(EvalEffect::default()));
      let guc_update_li = Rc::new(RefCell::new(Vec::new()));
      let bridge = BridgeCtx {
        engine: &self.engine,
        auth: &self.auth,
        bypass_rls: self.bypass_rls,
        txn: txn_rc,
        overlay_empty,
        txn_start_ts,
        gin_pending: Rc::clone(&self.gin_pending),
        gin_pushdown_ok,
        catalog: Some(catalog.as_ref()),
        guc: &self.guc,
        guc_update_li: Rc::clone(&guc_update_li),
        budget,
        abort,
        backend_pid,
        usage_snapshot,
        effect: Rc::clone(&eval_effect),
      };

      let root = plan.root();
      let defer_autoid = self.defer_autoid;
      let exec_fut = async {
        match plan.node(root) {
          Some(PlanNode::Ddl(_)) => Ok((Vec::new(), 0usize, String::new(), 0u64, None, None, None)),
          Some(PlanNode::Explain(node)) => {
            let text = Box::pin(execute_explain(
              &bridge,
              &plan,
              &node.option_li,
              node.input,
              param_li,
            ))
            .await?;
            Ok((
              Vec::new(),
              0usize,
              String::from("EXPLAIN"),
              0u64,
              Some(text),
              None,
              None,
            ))
          }
          Some(PlanNode::Insert(_))
          | Some(PlanNode::Update(_))
          | Some(PlanNode::Delete(_))
          | Some(PlanNode::Merge(_))
          | Some(PlanNode::Copy(_)) => {
            let out =
              pinned(|| run_dml(&bridge, &plan, root, &param_li, defer_autoid, sql)).await?;
            Ok((
              out.row_li,
              out.affected_cnt,
              out.tag,
              out.auto_id_fetch_cnt,
              None,
              out.copy_out,
              out.copy_in,
            ))
          }
          _ => {
            let row_li = Box::pin(execute_query_plan_rc(
              &bridge,
              Rc::clone(&plan),
              param_li,
              None,
            ))
            .await?;
            let cnt = row_li.len();
            Ok((row_li, cnt, String::new(), 0u64, None, None, None))
          }
        }
      };

      let outcome = match budget.effective_deadline() {
        Some(deadline) => match timeout_at(deadline, exec_fut).await {
          Ok(res) => res,
          Err(_) => {
            let kind = budget
              .expired_kind(Instant::now())
              .unwrap_or(TimeoutKind::Statement);
            Err(pg_error(kind.sqlstate(), kind.message()))
          }
        },
        None => exec_fut.await,
      };
      drop(bridge);
      for (key, value) in guc_update_li.borrow_mut().drain(..) {
        self.guc.insert(key, value);
      }
      // CPU accounting excludes the deferred sleep below.
      let elapsed = started.elapsed();
      self
        .usage
        .record_sql_cpu(u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX));

      // `pg_notify` stages in the transaction and `pg_sleep` runs after the
      // rows are materialized, so both stay cancellable and rollback-safe.
      let outcome = match outcome {
        Ok(tuple) => {
          let (staged, sleep_sec) = {
            let effect = eval_effect.borrow();
            (self.stage_eval_notify(&effect), effect.sleep_sec)
          };
          match staged {
            Ok(()) => match delay_abortable(sleep_sec, abort).await {
              Ok(()) => Ok(tuple),
              Err(diag) => Err(diag),
            },
            Err(diag) => Err(diag),
          }
        }
        Err(diag) => Err(diag),
      };

      match outcome {
        Ok((mut row_li, row_cnt, tag, auto_id_fetch_cnt, explain_text, copy_out, copy_in)) => {
          if !explicit {
            if let Some(txn_rc) = self.txn.take()
              && let Err(err) = pinned(|| self.commit_txn(txn_rc, budget)).await
            {
              self.release_xact_advisory().await;
              self.gin_discard();
              self.notify_buf.rollback();
              return Err(store_error_diag(err));
            }
            self.release_xact_advisory().await;
            let committed = self.notify_buf.commit();
            self.engine.tier2.deliver_from(
              u32::try_from(self.backend_pid()).unwrap_or(0),
              self.auth.tenant_id,
              self.auth.db_id,
              &committed,
            );
          }
          self.metric.record_request();
          self.metric.record_auto_id(auto_id_fetch_cnt);
          self.auto_id_fetch_cnt = self.auto_id_fetch_cnt.saturating_add(auto_id_fetch_cnt);
          if let Some(copy) = copy_out {
            self.out_copy = Some(copy);
            self.out_tag = tag;
            return Ok(());
          }
          if let Some(copy) = copy_in {
            self.copy_in_state = Some(CopyInState {
              payload: copy.clone(),
              buf: Vec::new(),
            });
            self.out_copy_in = Some(copy);
            return Ok(());
          }
          if let Some(text) = explain_text {
            self.col_name_li = vec![String::from("QUERY PLAN")];
            self.col_ty_li = vec![SqlType::Text];
            self.col_fmt_li = vec![FormatCode::Text];
            self.out_row_li = text
              .lines()
              .map(|line| vec![Some(line.as_bytes().to_vec())])
              .collect();
            self.out_tag = String::from("EXPLAIN");
            return Ok(());
          }
          if stmt_kind == StmtKind::Copy {
            self.col_name_li = vec![String::from("COPY")];
            self.col_ty_li = vec![SqlType::Text];
            self.col_fmt_li = vec![FormatCode::Text];
            self.out_row_li = row_li
              .drain(..)
              .map(|row| row.iter().map(datum_text).collect())
              .collect();
          } else if !col_ty_li.is_empty() {
            let col_fmt_li = resolve_col_fmt_li(&col_ty_li, result_fmt_li);
            self.col_name_li = name_li;
            self.out_flat_buf.clear();
            self.out_flat_span_li.clear();
            self
              .out_flat_span_li
              .reserve(row_li.len().saturating_mul(out_col_cnt));
            for row in row_li.drain(..) {
              for i in 0..out_col_cnt {
                let Some(val) = row.get(i).filter(|v| !v.is_null()) else {
                  self.out_flat_span_li.push((FLAT_NULL_START, 0));
                  continue;
                };
                let ty = col_ty_li.get(i).copied().unwrap_or(SqlType::Unknown);
                let fmt = col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
                let start = self.out_flat_buf.len();
                encode_row_cell_into(&mut self.out_flat_buf, val, ty, fmt);
                let len = self.out_flat_buf.len() - start;
                let start = u32::try_from(start)
                  .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
                let len = u32::try_from(len)
                  .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
                self.out_flat_span_li.push((start, len));
              }
              self.out_flat_row_cnt += 1;
            }
            self.out_flat_col_cnt = out_col_cnt;
            self.col_ty_li = col_ty_li;
            self.col_fmt_li = col_fmt_li;
          } else {
            self.out_row_li.clear();
            self.col_fmt_li.clear();
          }
          self.out_tag = match stmt_kind {
            StmtKind::Select => command_tag("SELECT", row_cnt),
            StmtKind::Insert => command_tag("INSERT 0", row_cnt),
            StmtKind::Update => command_tag("UPDATE", row_cnt),
            StmtKind::Delete => command_tag("DELETE", row_cnt),
            StmtKind::Merge => command_tag("MERGE", row_cnt),
            _ => tag,
          };
          if let Some(limit) = max_row {
            self.apply_portal_limit(limit);
          }
          Ok(())
        }
        Err(diag) => {
          // Keep explicit transactions alive in Failed state so ROLLBACK TO SAVEPOINT works.
          if explicit {
            self.txn_state = TransactionStatus::FailedTransaction;
          } else {
            if let Some(txn_rc) = self.txn.take() {
              let mut guard = txn_rc.lock().await;
              let _ = pinned(|| guard.rollback()).await;
            }
            self.release_xact_advisory().await;
            self.gin_discard();
            self.notify_buf.rollback();
            self.txn_start = None;
            self.txn_state = TransactionStatus::Idle;
          }
          Err(diag)
        }
      }
    })
    .await
  }

  fn reset_output(&mut self) {
    self.col_name_li.clear();
    self.col_ty_li.clear();
    self.col_fmt_li.clear();
    self.out_row_li.clear();
    self.out_flat_buf.clear();
    self.out_flat_span_li.clear();
    self.out_flat_row_cnt = 0;
    self.out_flat_col_cnt = 0;
    self.out_suspended = false;
    self.out_tag.clear();
    self.out_copy = None;
    self.out_copy_in = None;
  }

  async fn abort_statement(&mut self) -> PgResult<()> {
    // A cancel delivered mid-statement has been consumed; arm a fresh source
    // so a later statement is not immediately cancelled again.
    self.rearm_session_cancel();
    let explicit = self.txn_state == TransactionStatus::InTransaction
      || self.txn_state == TransactionStatus::FailedTransaction;
    if explicit {
      self.txn_state = TransactionStatus::FailedTransaction;
    } else {
      if let Some(txn_rc) = self.txn.take() {
        let _ = txn_rc.lock().await.rollback().await;
      }
      // Releasing after the rollback keeps an aborted statement from exposing
      // its transaction-level locks before its writes are gone.
      self.release_xact_advisory().await;
      self.gin_discard();
      self.notify_buf.rollback();
      self.txn_start = None;
      self.txn_state = TransactionStatus::Idle;
    }
    Ok(())
  }

  fn flush_usage(&mut self) {
    if self.usage_sink.is_none() {
      return;
    }
    let _ = self.take_usage(u64::from(self.engine.node_id));
  }

  fn apply_portal_limit(&mut self, max_row: usize) {
    if self.out_flat_col_cnt > 0 {
      if max_row == 0 || self.out_flat_row_cnt <= max_row {
        return;
      }
      self.out_flat_row_cnt = max_row;
      self
        .out_flat_span_li
        .truncate(max_row.saturating_mul(self.out_flat_col_cnt));
      self.out_suspended = true;
      return;
    }
    let total = self.out_row_li.len();
    if max_row == 0 || total <= max_row {
      return;
    }
    self.out_row_li.truncate(max_row);
    self.out_suspended = true;
  }

  async fn begin_txn_with(
    &self,
    budget: TimeoutBudget,
    isolation: IsolationLevel,
  ) -> PgResult<SqlTxn> {
    self.begin_txn_with_snapshot(budget, isolation, None).await
  }

  async fn begin_txn_with_snapshot(
    &self,
    budget: TimeoutBudget,
    isolation: IsolationLevel,
    snapshot_ts: Option<u64>,
  ) -> PgResult<SqlTxn> {
    let mut cfg = SqlTxnCfg::new()
      .with_budget(budget)
      .with_lock_wait_ms(self.effective_timeout().lock_ms)
      .with_isolation(isolation)
      .with_rc_check_ts(self.engine.enable_rc_check_ts);
    if let Some(ts) = snapshot_ts {
      cfg = cfg.with_snapshot_ts(ts);
    }
    match &self.engine.real_client {
      Some(client) => SqlTxn::begin_tikv(client.clone(), cfg)
        .await
        .map_err(store_diag),
      None => SqlTxn::begin_mock(
        self.engine.cluster.clone(),
        self.engine.keyspace.clone(),
        cfg,
      )
      .await
      .map_err(store_diag),
    }
  }

  fn set_single_text_column(&mut self, name: &str, value: &str) {
    self.col_name_li = vec![name.to_owned()];
    self.col_ty_li = vec![SqlType::Text];
    self.col_fmt_li = vec![FormatCode::Text];
    self.out_row_li = vec![vec![Some(value.as_bytes().to_vec())]];
  }

  /// Casts one owned parameter datum to the binder-inferred slot type.
  fn cast_param_datum(value: &OwnedDatum, to: SqlType) -> Option<OwnedDatum> {
    let ctx = EvalCtx::new(&[], &[]);
    cast_datum(value.as_datum(), to, &ctx)
      .ok()
      .map(OwnedDatum::from)
  }

  fn decode_param_li(
    plan: &PlanIr,
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
    param_val_li: &[Option<Vec<u8>>],
  ) -> PgResult<Vec<OwnedDatum>> {
    let mut out = Vec::with_capacity(param_val_li.len());
    let mut decode_buf = DecodeBuf::new();
    for (index, value) in param_val_li.iter().enumerate() {
      let Some(raw) = value else {
        out.push(OwnedDatum::Null);
        continue;
      };
      let raw_oid = param_oid_li.get(index).copied().unwrap_or(0);
      let plan_ty = plan.param_li().get(index).map(|info| info.sql_type);
      let array_elem = OidMap::element_type(Oid::new(raw_oid));
      let raw_ty = if array_elem.is_some() {
        SqlType::AnyArray
      } else {
        OidMap::from_oid(Oid::new(raw_oid))
          .or(plan_ty)
          .unwrap_or(SqlType::Text)
      };
      let fmt = param_fmt_li.get(index).copied().unwrap_or(FormatCode::Text);
      let decoded = if let Some(elem_ty) = array_elem {
        let arr = match fmt {
          FormatCode::Binary => decode_pg_array_binary_with(raw, |oid| {
            OidMap::from_oid(Oid::new(oid)).or(Some(elem_ty))
          }),
          FormatCode::Text => decode_pg_array_text(elem_ty, raw),
        }
        .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        OwnedDatum::Array(arr)
      } else {
        match fmt {
          FormatCode::Binary => decode_buf
            .decode_binary(raw_ty, raw)
            .map(OwnedDatum::from)
            .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?,
          FormatCode::Text => match decode_buf.decode_text(raw_ty, raw) {
            Ok(datum) => OwnedDatum::from(datum),
            Err(_) => datum_from_text(raw_ty, raw),
          },
        }
      };
      // A client-declared parameter type may differ from the type the binder
      // inferred for the same slot (psycopg declares `%s::int4` as `int2` when
      // the value is small). Apply the plan cast so the executor never sees a
      // datum of the wrong type.
      let decoded = match plan_ty {
        Some(to) if to != raw_ty && !matches!(to, SqlType::AnyArray | SqlType::Unknown) => {
          Self::cast_param_datum(&decoded, to).ok_or_else(|| {
            PgDiag::new(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              format!("cannot cast parameter {} to {}", index + 1, to.name()),
            )
          })?
        }
        _ => decoded,
      };
      out.push(decoded);
    }
    Ok(out)
  }
  /// Executes a statement whose `WITH` clause contains data-modifying CTEs.
  ///
  /// Each modifying CTE runs first and its `RETURNING` rows are materialized
  /// into a `VALUES` CTE, so the remaining statement sees the same rows a
  /// single PostgreSQL execution would expose. Returns `false` when the
  /// statement has no data-modifying CTE.
  async fn exec_cte_dml(&mut self, req: CteDmlReq<'_>) -> PgResult<bool> {
    let CteDmlReq {
      text,
      budget,
      abort,
      max_row,
      param_li,
      result_fmt_li,
    } = req;
    let Ok(parsed) = parse(text) else {
      return Ok(false);
    };
    let [stmt_id] = parsed.stmt_li.as_slice() else {
      return Ok(false);
    };
    let with = stmt_with(parsed.stmt(*stmt_id));
    let Some(with) = with else {
      return Ok(false);
    };
    let cte_li = parsed.arena.list_slice(with.cte_li);
    if !cte_li
      .iter()
      .any(|&cte_id| cte_is_data_modifying(&parsed, cte_id))
    {
      return Ok(false);
    }
    let autocommit = self.txn_state != TransactionStatus::InTransaction;
    if autocommit {
      let txn = pinned(|| self.begin_txn_with(budget, IsolationLevel::ReadCommitted)).await?;
      self.txn = Some(Rc::new(Mutex::new(txn)));
      self.txn_state = TransactionStatus::InTransaction;
    }
    let result = Box::pin(self.run_cte_dml_phases(
      &parsed,
      CteDmlReq {
        text,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
      },
    ))
    .await;
    if autocommit {
      let txn = self.txn.take();
      self.txn_state = TransactionStatus::Idle;
      match (&result, txn) {
        (Ok(()), Some(txn)) => {
          if let Err(err) = self.commit_txn(txn, budget).await {
            self.release_xact_advisory().await;
            self.gin_discard();
            self.notify_buf.rollback();
            return Err(store_error_diag(err));
          }
          self.release_xact_advisory().await;
        }
        (Err(_), Some(txn)) => {
          let _ = txn.lock().await.rollback().await;
          self.release_xact_advisory().await;
          self.gin_discard();
          self.notify_buf.rollback();
        }
        _ => {}
      }
    }
    result.map(|()| true)
  }

  /// Resolves parameter and output types of a data-modifying CTE statement.
  ///
  /// The modifying CTEs are replaced by empty typed `VALUES` relations, which
  /// lets the binder infer the parameter types of every phase without running
  /// any data change.
  async fn cte_dml_describe(
    &mut self,
    catalog: &EmbedCatalog,
    text: &str,
  ) -> PgResult<Option<(Rc<Vec<u32>>, Rc<Vec<String>>, Rc<Vec<SqlType>>)>> {
    let Ok(parsed) = parse(text) else {
      return Ok(None);
    };
    let [stmt_id] = parsed.stmt_li.as_slice() else {
      return Ok(None);
    };
    let Some(with) = stmt_with(parsed.stmt(*stmt_id)) else {
      return Ok(None);
    };
    let cte_li = parsed.arena.list_slice(with.cte_li);
    if !cte_li
      .iter()
      .any(|&cte_id| cte_is_data_modifying(&parsed, cte_id))
    {
      return Ok(None);
    }
    let mut def_li: Vec<String> = Vec::new();
    let mut replacement_li: Vec<(usize, usize, String)> = Vec::new();
    let mut inferred: Vec<u32> = Vec::new();
    for &cte_id in cte_li {
      let Node::Cte(cte) = parsed.arena.node(cte_id) else {
        continue;
      };
      if !cte_is_data_modifying(&parsed, cte_id) {
        def_li.push(cte.span.slice(text).to_owned());
        continue;
      }
      if !data_modifying_returns(&parsed, cte.query) {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "data-modifying CTE without RETURNING",
        ));
      }
      let Some(span) = data_modifying_span(&parsed, cte.query) else {
        return Ok(None);
      };
      let query = span.slice(text);
      let standalone = if def_li.is_empty() {
        query.to_owned()
      } else {
        format!("WITH {} {}", def_li.join(", "), query)
      };
      let entry = self.bind_cached(catalog, &standalone)?;
      merge_param_oid_into(&mut inferred, &entry.inferred_param_li);
      let def = cte_types_def(cte.name.as_str(), &entry.col_name_li, &entry.col_ty_li);
      def_li.push(def.clone());
      replacement_li.push((cte.span.start() as usize, cte.span.end() as usize, def));
    }
    replacement_li.sort_by_key(|(start, ..)| *start);
    let rewritten = splice_replace(text, &replacement_li);
    let entry = self.bind_cached(catalog, &rewritten)?;
    merge_param_oid_into(&mut inferred, &entry.inferred_param_li);
    Ok(Some((
      Rc::new(inferred),
      Rc::clone(&entry.col_name_li),
      Rc::clone(&entry.col_ty_li),
    )))
  }

  /// Runs the two phases of [`Self::exec_cte_dml`] inside one transaction.
  async fn run_cte_dml_phases(
    &mut self,
    parsed: &anydb_parser::Parsed<'_>,
    req: CteDmlReq<'_>,
  ) -> PgResult<()> {
    let CteDmlReq {
      text,
      budget,
      abort,
      max_row,
      param_li,
      result_fmt_li,
    } = req;
    let cte_li = stmt_with(parsed.stmt(parsed.stmt_li[0]))
      .map(|with| parsed.arena.list_slice(with.cte_li))
      .unwrap_or_default();
    let mut def_li: Vec<String> = Vec::new();
    let mut replacement_li: Vec<(usize, usize, String)> = Vec::new();
    for &cte_id in cte_li {
      let Node::Cte(cte) = parsed.arena.node(cte_id) else {
        continue;
      };
      if !cte_is_data_modifying(parsed, cte_id) {
        def_li.push(cte.span.slice(text).to_owned());
        continue;
      }
      if !data_modifying_returns(parsed, cte.query) {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "data-modifying CTE without RETURNING",
        ));
      }
      let Some(span) = data_modifying_span(parsed, cte.query) else {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "data-modifying CTE statement",
        ));
      };
      let query = span.slice(text);
      let standalone = if def_li.is_empty() {
        query.to_owned()
      } else {
        let mut sql = String::with_capacity(text.len());
        sql.push_str("WITH ");
        sql.push_str(&def_li.join(", "));
        sql.push(' ');
        sql.push_str(query);
        sql
      };
      self.reset_output();
      self
        .exec_planned(DispatchReq {
          sql: &standalone,
          budget,
          abort,
          max_row: None,
          param_li: param_li.clone(),
          result_fmt_li: &[],
        })
        .await?;
      let def = cte_values_def(
        cte.name.as_str(),
        CteOutput {
          col_name_li: &self.col_name_li,
          col_ty_li: &self.col_ty_li,
          buf: &self.out_flat_buf,
          span_li: &self.out_flat_span_li,
          row_cnt: self.out_flat_row_cnt,
          col_cnt: self.out_flat_col_cnt,
        },
      );
      self.reset_output();
      def_li.push(def.clone());
      replacement_li.push((cte.span.start() as usize, cte.span.end() as usize, def));
    }
    replacement_li.sort_by_key(|(start, ..)| *start);
    let rewritten = splice_replace(text, &replacement_li);
    self.reset_output();
    self
      .exec_planned(DispatchReq {
        sql: &rewritten,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
      })
      .await
  }

  /// Decodes parameters from their declared OIDs when no plan is available.
  fn decode_param_li_oid(
    param_oid_li: &[u32],
    param_fmt_li: &[FormatCode],
    param_val_li: &[Option<Vec<u8>>],
  ) -> PgResult<Vec<OwnedDatum>> {
    let mut out = Vec::with_capacity(param_val_li.len());
    let mut decode_buf = DecodeBuf::new();
    for (index, value) in param_val_li.iter().enumerate() {
      let Some(raw) = value else {
        out.push(OwnedDatum::Null);
        continue;
      };
      let raw_oid = param_oid_li.get(index).copied().unwrap_or(0);
      let array_elem = OidMap::element_type(Oid::new(raw_oid));
      let raw_ty = if array_elem.is_some() {
        SqlType::AnyArray
      } else {
        OidMap::from_oid(Oid::new(raw_oid)).unwrap_or(SqlType::Text)
      };
      let fmt = param_fmt_li.get(index).copied().unwrap_or(FormatCode::Text);
      let decoded = if let Some(elem_ty) = array_elem {
        let arr = match fmt {
          FormatCode::Binary => decode_pg_array_binary_with(raw, |oid| {
            OidMap::from_oid(Oid::new(oid)).or(Some(elem_ty))
          }),
          FormatCode::Text => decode_pg_array_text(elem_ty, raw),
        }
        .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        OwnedDatum::Array(arr)
      } else {
        match fmt {
          FormatCode::Binary => decode_buf
            .decode_binary(raw_ty, raw)
            .map(OwnedDatum::from)
            .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?,
          FormatCode::Text => datum_from_text(raw_ty, raw),
        }
      };
      out.push(decoded);
    }
    Ok(out)
  }
}

impl SqlSessionSpi for EmbedSqlSession {
  fn txn_status(&self) -> TransactionStatus {
    self.txn_state
  }

  fn can_dehydrate(&self) -> bool {
    self.txn_state == TransactionStatus::Idle
      && self.copy_in_state.is_none()
      && !self.engine.tier2.is_listening(self.tier2_id)
      && self.cursor.is_empty()
      && !self.engine.advisory.session_holds(
        self.auth.tenant_id,
        self.auth.db_id,
        self.advisory_session(),
      )
  }

  fn is_terminated(&self) -> bool {
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.session_terminated(pid)
  }

  async fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Box::pin(async move {
      let metric = Rc::clone(&self.metric);
      let _active = metric.enter_active();
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      if let Err(diag) = self.begin_execution(session_pid, sql, timeout).await {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(diag);
      }
      if abort.is_aborted() {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
      }
      let result = Box::pin(self.execute_simple_inner(sql, timeout, abort)).await;
      Self::finish_execution(&engine, session_pid, timeout).await;
      result
    })
    .await
  }

  async fn begin_simple_batch(
    &mut self,
    timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    if self.txn.is_none() {
      let txn = self
        .begin_txn_with(timeout, IsolationLevel::ReadCommitted)
        .await?;
      self.txn = Some(Rc::new(Mutex::new(txn)));
      self.txn_start = Some(Instant::now());
    }
    self.simple_batch_budget = timeout;
    self.txn_state = TransactionStatus::InTransaction;
    Ok(())
  }

  async fn end_simple_batch(&mut self, commit: bool) -> PgResult<()> {
    if commit {
      if let Some(txn_rc) = self.txn.take() {
        if let Err(err) = self.commit_txn(txn_rc, self.simple_batch_budget).await {
          self.release_xact_advisory().await;
          self.gin_discard();
          self.notify_buf.rollback();
          self.txn_start = None;
          self.txn_state = TransactionStatus::Idle;
          return Err(store_error_diag(err));
        }
        let committed = self.notify_buf.commit();
        self.engine.tier2.deliver_from(
          u32::try_from(self.backend_pid()).unwrap_or(0),
          self.auth.tenant_id,
          self.auth.db_id,
          &committed,
        );
      }
    } else {
      if let Some(txn_rc) = self.txn.take() {
        let _ = txn_rc.lock().await.rollback().await;
      }
      self.gin_discard();
      self.notify_buf.rollback();
    }
    self.release_xact_advisory().await;
    self.txn_start = None;
    self.txn_state = TransactionStatus::Idle;
    Ok(())
  }

  async fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
    }
    self.sync_plugin_scope();
    let raw_oid_li: Vec<u32> = param_oid_li.iter().map(|oid| oid.get()).collect();
    let param_oid_li = raw_oid_li.as_slice();
    let stripped = strip_comment(sql);
    let text = stripped.trim().trim_end_matches(';').trim();
    self
      .engine
      .sync_catalog_if_dirty_budget(timeout)
      .await
      .map_err(store_diag)?;
    let epoch = self.engine.catalog_epoch();
    if let Some(entry) = self.lookup_plan_cache(epoch, text) {
      let merged_param_oid_li = merge_param_oid_li(param_oid_li, &entry.inferred_param_li);
      let cached_plan = Some(CachedPlan {
        epoch,
        role_id: self.auth.role_id,
        bypass_rls: self.bypass_rls,
        plan: Rc::clone(&entry.plan),
      });
      if let Some(slot) = self.prepared.get_mut(name) {
        slot.trimmed_sql = Rc::clone(&entry.trimmed_sql);
        slot.can_fast_exec = entry.can_fast_exec;
        slot.param_oid_li = merged_param_oid_li;
        slot.col_name_li = Rc::clone(&entry.col_name_li);
        slot.col_ty_li = Rc::clone(&entry.col_ty_li);
        slot.cached_plan = cached_plan;
      } else {
        self.prepared.insert(
          name.to_owned(),
          Prepared {
            trimmed_sql: Rc::clone(&entry.trimmed_sql),
            can_fast_exec: entry.can_fast_exec,
            param_oid_li: merged_param_oid_li,
            col_name_li: Rc::clone(&entry.col_name_li),
            col_ty_li: Rc::clone(&entry.col_ty_li),
            cached_plan,
          },
        );
      }
      return Ok(());
    }

    let is_query_or_dml = if text.is_empty() {
      false
    } else {
      let parsed = parse(text).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
      parsed.stmt_li.first().is_some_and(|&stmt_id| {
        matches!(
          parsed.stmt(stmt_id),
          Stmt::Select(_)
            | Stmt::Insert(_)
            | Stmt::Update(_)
            | Stmt::Delete(_)
            | Stmt::Merge(_)
            | Stmt::Copy(_)
        )
      })
    };
    let catalog = self.catalog_snapshot(timeout).await?;
    if let Some((inferred_param_li, col_name_li, col_ty_li)) =
      self.cte_dml_describe(&catalog, text).await?
    {
      let slot = Prepared {
        trimmed_sql: Rc::from(text),
        can_fast_exec: false,
        param_oid_li: merge_param_oid_li(param_oid_li, &inferred_param_li),
        col_name_li,
        col_ty_li,
        cached_plan: None,
      };
      if let Some(existing) = self.prepared.get_mut(name) {
        *existing = slot;
      } else {
        self.prepared.insert(name.to_owned(), slot);
      }
      return Ok(());
    }
    let epoch = self.engine.catalog_epoch();
    let (trimmed_sql, col_name_li, col_ty_li, inferred_param_li, can_fast_exec, cached_plan) =
      match self.bind_cached(&catalog, text) {
        Ok(entry) => {
          let cached = Some(CachedPlan {
            epoch,
            role_id: self.auth.role_id,
            bypass_rls: self.bypass_rls,
            plan: Rc::clone(&entry.plan),
          });
          (
            Rc::clone(&entry.trimmed_sql),
            Rc::clone(&entry.col_name_li),
            Rc::clone(&entry.col_ty_li),
            Rc::clone(&entry.inferred_param_li),
            entry.can_fast_exec,
            cached,
          )
        }
        Err(diag) if is_query_or_dml => return Err(diag),
        Err(_) => (
          Rc::from(text),
          Rc::new(Vec::new()),
          Rc::new(Vec::new()),
          Rc::new(Vec::new()),
          false,
          None,
        ),
      };
    let merged_param_oid_li = merge_param_oid_li(param_oid_li, &inferred_param_li);
    if let Some(slot) = self.prepared.get_mut(name) {
      slot.trimmed_sql = trimmed_sql;
      slot.can_fast_exec = can_fast_exec;
      slot.param_oid_li = merged_param_oid_li;
      slot.col_name_li = col_name_li;
      slot.col_ty_li = col_ty_li;
      slot.cached_plan = cached_plan;
    } else {
      self.prepared.insert(
        name.to_owned(),
        Prepared {
          trimmed_sql,
          can_fast_exec,
          param_oid_li: merged_param_oid_li,
          col_name_li,
          col_ty_li,
          cached_plan,
        },
      );
    }
    Ok(())
  }

  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
    let BindReq {
      portal,
      stmt,
      param_format_li,
      param_val_li,
      result_format_li,
    } = req;
    self.sync_plugin_scope();
    if !self.prepared.contains_key(stmt) {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "unknown statement",
      ));
    }
    let parsed_param_fmt = expand_format_code_li(param_format_li, param_val_li.len())?;
    let col_cnt = self.prepared.get(stmt).map_or(0, |p| p.col_ty_li.len());
    let parsed_result_fmt = expand_format_code_li(result_format_li, col_cnt)?;
    let param_val_li = param_val_li
      .iter()
      .map(|value| value.map(<[u8]>::to_vec))
      .collect();
    self.portal.insert(
      portal.to_owned(),
      Portal {
        stmt: stmt.to_owned(),
        param_format_li: parsed_param_fmt,
        param_val_li,
        result_format_li: parsed_result_fmt,
        row_off: 0,
        cache: None,
      },
    );
    Ok(())
  }

  async fn describe_stmt<'s>(&'s self, stmt: &str) -> PgResult<StmtDescription<'s>> {
    let prepared = self
      .prepared
      .get(stmt)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
    let col_li = prepared
      .col_name_li
      .iter()
      .zip(prepared.col_ty_li.iter())
      .map(|(name, ty)| FieldDescription::new(name, *ty, FormatCode::Text))
      .collect();
    Ok(StmtDescription {
      param_oid_li: prepared
        .param_oid_li
        .iter()
        .copied()
        .map(Oid::new)
        .collect(),
      field_li: col_li,
    })
  }

  async fn describe_portal<'s>(&'s self, portal: &str) -> PgResult<Vec<FieldDescription<'s>>> {
    let bound = self
      .portal
      .get(portal)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown portal"))?;
    let prepared = self
      .prepared
      .get(&bound.stmt)
      .ok_or_else(|| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "unknown statement"))?;
    Ok(
      prepared
        .col_name_li
        .iter()
        .zip(prepared.col_ty_li.iter())
        .enumerate()
        .map(|(i, (name, ty))| {
          let fmt = bound
            .result_format_li
            .get(i)
            .copied()
            .unwrap_or(FormatCode::Text);
          FieldDescription::new(name, *ty, fmt)
        })
        .collect(),
    )
  }

  async fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    Box::pin(async move {
      let metric = Rc::clone(&self.metric);
      let _active = metric.enter_active();
      let engine = Rc::clone(&self.engine);
      let session_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
      let sql_text = self.portal_sql_text(portal);
      if let Err(diag) = self
        .begin_execution(session_pid, sql_text.as_ref(), timeout)
        .await
      {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(diag);
      }
      if abort.is_aborted() {
        let _ = pinned(|| self.abort_statement()).await;
        Self::finish_execution(&engine, session_pid, timeout).await;
        return Err(self.remote_cancel_diag());
      }
      let result = Box::pin(self.execute_portal_inner(portal, max_row, timeout, abort)).await;
      Self::finish_execution(&engine, session_pid, timeout).await;
      result
    })
    .await
  }

  async fn copy_in_data(
    &mut self,
    data: &[u8],
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      self.copy_in_state = None;
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"));
    }
    let Some(state) = self.copy_in_state.as_mut() else {
      return Err(pg_error(
        SQLSTATE_PROTOCOL_VIOLATION,
        "COPY data outside COPY FROM STDIN",
      ));
    };
    state.buf.extend_from_slice(data);
    Ok(())
  }

  async fn next_copy_out(
    &mut self,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Option<Vec<u8>>> {
    if abort.is_aborted() {
      self.active_copy_out.clear();
      self.copy_out_off = 0;
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling COPY stream"));
    }
    let Some(chunk) = self.active_copy_out.get_mut(self.copy_out_off) else {
      return Ok(None);
    };
    self.copy_out_off = self.copy_out_off.saturating_add(1);
    Ok(Some(take(chunk)))
  }

  async fn wait_notification(&mut self, abort: &AbortToken) {
    let wake = Rc::clone(&self.notify_wake);
    let _ = select(wake.notified(), abort.aborted()).await;
  }

  async fn copy_in_finish(&mut self, timeout: TimeoutBudget, abort: &AbortToken) -> PgResult<u64> {
    Box::pin(async move {
      let Some(state) = self.copy_in_state.take() else {
        return Err(pg_error(
          SQLSTATE_PROTOCOL_VIOLATION,
          "COPY FROM STDIN is not active",
        ));
      };
      let binary = state.payload.binary;
      let row_li = if binary {
        decode_copy_binary(&state.buf, state.payload.col_cnt)?
      } else {
        decode_copy_text(&state.buf, state.payload.delimiter, state.payload.col_cnt)?
      };
      self
        .insert_copy_row_li(&state.payload.insert_sql, binary, &row_li, timeout, abort)
        .await
    })
    .await
  }

  async fn copy_in_abort(&mut self) -> PgResult<()> {
    self.copy_in_state = None;
    if self.txn_state == TransactionStatus::InTransaction {
      self.mark_failed().await?;
    } else {
      self.exec_rollback().await?;
    }
    Ok(())
  }

  fn take_notification_li(&mut self) -> Vec<NotificationItem> {
    self
      .engine
      .tier2
      .take_pending(self.tier2_id)
      .into_iter()
      .map(|(pid, channel, payload)| NotificationItem {
        process_id: i32::try_from(pid).unwrap_or(i32::MAX),
        channel,
        payload,
      })
      .collect()
  }

  fn has_listen(&self) -> bool {
    self.engine.tier2.is_listening(self.tier2_id)
  }

  fn set_backend_pid(&mut self, pid: u32) {
    let old_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.backend_pid = pid;
    let new_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    let Some(cancel) = self.cancel.as_mut() else {
      return;
    };
    let activity = SessionActivity {
      tenant_id: self.auth.tenant_id,
      db_id: self.auth.db_id,
      datid: u32::try_from(self.auth.db_id.get()).unwrap_or(u32::MAX),
      datname: self.auth.db_name.to_string(),
      usename: self.auth.role_name.to_string(),
      usesysid: u32::try_from(self.auth.role_id.get()).unwrap_or(u32::MAX),
      application_name: String::new(),
      backend_start: now_us() / 1_000_000,
      query: String::new(),
      state: String::from("idle"),
    };
    cancel.rebind(&self.engine, old_pid, new_pid, activity);
  }

  async fn close_stmt(&mut self, stmt: &str) -> PgResult<()> {
    self.prepared.remove(stmt);
    self.portal.retain(|_, portal| portal.stmt != stmt);
    Ok(())
  }

  async fn close_portal(&mut self, portal: &str) -> PgResult<()> {
    self.portal.remove(portal);
    Ok(())
  }

  async fn set_guc(&mut self, key: &str, val: &str) -> PgResult<()> {
    self.apply_guc(key, val, false).await
  }

  fn get_guc(&self, key: &str) -> Option<Cow<'_, str>> {
    let key = key.to_ascii_lowercase();
    if let Some(val) = self.guc.get(&key) {
      return Some(Cow::Borrowed(val.as_str()));
    }
    if let Some(val) = self.engine.plugin_reg.borrow().get_guc(&key) {
      return Some(Cow::Owned(val.to_owned()));
    }
    Some(Cow::Owned(self.default_guc(&key)))
  }

  fn timeout_cfg(&self) -> TimeoutCfg {
    self.session_timeout
  }

  async fn abort_and_rollback(&mut self) -> PgResult<()> {
    self.portal.clear();
    self.reset_output();
    if let Some(txn_rc) = self.txn.take() {
      let _ = txn_rc.lock().await.rollback().await;
    }
    self.release_xact_advisory().await;
    // Rolled-back writes must never reach a later statement's GIN commit.
    self.gin_discard();
    self.notify_buf.rollback();
    self.txn_start = None;
    self.txn_state = TransactionStatus::Idle;
    Ok(())
  }

  async fn mark_failed(&mut self) -> PgResult<()> {
    self.portal.clear();
    self.reset_output();
    self.abort_statement().await
  }

  fn guc_delta(&self) -> GucDelta {
    GucDelta {
      setting_li: self
        .guc
        .iter()
        .map(|(key, val)| GucSetting {
          key: LocalHipStr::from(key.clone()),
          val: LocalHipStr::from(val.clone()),
        })
        .collect(),
    }
  }

  async fn restore_guc_delta(&mut self, delta: &GucDelta) -> PgResult<()> {
    for setting in &delta.setting_li {
      self
        .set_guc(setting.key.as_str(), setting.val.as_str())
        .await?;
    }
    self.epoch = self.epoch.saturating_add(1);
    Ok(())
  }
}

// --- format & comment helpers ----------------------------------------------

fn expand_format_code_li(raw_li: &[FormatCode], slot_cnt: usize) -> PgResult<Vec<FormatCode>> {
  let parsed = raw_li.to_vec();
  if slot_cnt == 0 {
    if parsed.len() > 1 {
      return Err(pg_error(
        SQLSTATE_PROTOCOL_VIOLATION,
        format!("bind supplies {} format codes for 0 slots", parsed.len()),
      ));
    }
    return Ok(parsed);
  }
  match parsed.as_slice() {
    [] => Ok(vec![FormatCode::Text; slot_cnt]),
    [single] => Ok(vec![*single; slot_cnt]),
    many if many.len() == slot_cnt => Ok(parsed),
    _ => Err(pg_error(
      SQLSTATE_PROTOCOL_VIOLATION,
      format!(
        "bind supplies {} format codes for {slot_cnt} slots",
        parsed.len()
      ),
    )),
  }
}

fn resolve_col_fmt_li(col_ty_li: &[SqlType], req: &[FormatCode]) -> Vec<FormatCode> {
  match req {
    [] => vec![FormatCode::Text; col_ty_li.len()],
    [single] => vec![*single; col_ty_li.len()],
    many => (0..col_ty_li.len())
      .map(|i| many.get(i).copied().unwrap_or(FormatCode::Text))
      .collect(),
  }
}

fn encode_row_cell_into(buf: &mut Vec<u8>, val: &OwnedDatum, col_ty: SqlType, fmt: FormatCode) {
  if fmt == FormatCode::Text && matches!(val, OwnedDatum::Float4(_) | OwnedDatum::Float8(_)) {
    push_datum_text_into(buf, val);
    return;
  }
  let start = buf.len();
  let effective_ty = if col_ty == SqlType::Unknown {
    val.as_datum().sql_type().unwrap_or(SqlType::Text)
  } else {
    col_ty
  };
  if encode_datum_typed(effective_ty, val.as_datum(), fmt, buf).is_ok() {
    return;
  }
  buf.truncate(start);
  push_datum_text_into(buf, val);
}

/// Strips SQL line comments (`--`) and nested block comments (`/* ... */`)
/// while preserving `'...'`, `"..."` and `$tag$...$tag$` literals intact.
fn strip_comment(sql: &str) -> Cow<'_, str> {
  let raw = sql.as_bytes();
  if !sql.contains("--") && !sql.contains("/*") {
    return Cow::Borrowed(sql);
  }
  let mut out = String::with_capacity(sql.len());
  let mut idx = 0;
  let mut block_depth = 0_u32;
  let mut in_single = false;
  let mut in_escape_single = false;
  let mut in_double = false;
  let mut dollar_tag: Option<&str> = None;

  while idx < raw.len() {
    if block_depth > 0 {
      if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
        block_depth = block_depth.saturating_add(1);
        idx += 2;
      } else if raw[idx] == b'*' && raw.get(idx + 1) == Some(&b'/') {
        block_depth -= 1;
        idx += 2;
        if block_depth == 0 {
          out.push(' ');
        }
      } else {
        idx += 1;
      }
      continue;
    }

    if let Some(tag) = dollar_tag {
      if raw[idx] == b'$' && sql[idx..].starts_with(tag) {
        out.push_str(tag);
        idx += tag.len();
        dollar_tag = None;
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      continue;
    }

    if in_single {
      if in_escape_single && raw[idx] == b'\\' {
        out.push('\\');
        idx += 1;
        if idx < raw.len() {
          let ch = sql[idx..].chars().next().unwrap_or('\0');
          out.push(ch);
          idx += ch.len_utf8();
        }
        continue;
      }
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '\'' {
        if raw.get(idx) == Some(&b'\'') {
          out.push('\'');
          idx += 1;
        } else {
          in_single = false;
          in_escape_single = false;
        }
      }
      continue;
    }

    if in_double {
      let ch = sql[idx..].chars().next().unwrap_or('\0');
      out.push(ch);
      idx += ch.len_utf8();
      if ch == '"' {
        if raw.get(idx) == Some(&b'"') {
          out.push('"');
          idx += 1;
        } else {
          in_double = false;
        }
      }
      continue;
    }

    if raw[idx] == b'-' && raw.get(idx + 1) == Some(&b'-') {
      idx += 2;
      while idx < raw.len() && raw[idx] != b'\n' {
        idx += 1;
      }
      if idx < raw.len() {
        out.push('\n');
        idx += 1;
      }
      continue;
    }

    if raw[idx] == b'/' && raw.get(idx + 1) == Some(&b'*') {
      block_depth = 1;
      idx += 2;
      continue;
    }

    if (raw[idx] == b'e' || raw[idx] == b'E')
      && raw.get(idx + 1) == Some(&b'\'')
      && (idx == 0 || !(raw[idx - 1].is_ascii_alphanumeric() || raw[idx - 1] == b'_'))
    {
      in_single = true;
      in_escape_single = true;
      out.push(raw[idx] as char);
      out.push('\'');
      idx += 2;
      continue;
    }

    if raw[idx] == b'\'' {
      in_single = true;
      in_escape_single = false;
      out.push('\'');
      idx += 1;
      continue;
    }

    if raw[idx] == b'"' {
      in_double = true;
      out.push('"');
      idx += 1;
      continue;
    }

    if raw[idx] == b'$'
      && let Some(end) = util::parse_dollar_tag(&sql[idx..])
    {
      let tag = &sql[idx..idx + end];
      out.push_str(tag);
      idx += end;
      dollar_tag = Some(tag);
      continue;
    }

    let ch = sql[idx..].chars().next().unwrap_or('\0');
    out.push(ch);
    idx += ch.len_utf8();
  }
  Cow::Owned(out)
}

fn split_statement(sql: &str) -> Vec<&str> {
  if let Ok(parsed) = parse(sql)
    && !parsed.stmt_li.is_empty()
  {
    let mut out: Vec<&str> = parsed
      .stmt_li
      .iter()
      .map(|id| parsed.stmt(*id).span().slice(sql).trim())
      .filter(|text| !text.is_empty())
      .collect();
    if out.is_empty() {
      out.push("");
    }
    return out;
  }
  let mut out: Vec<&str> = util::split_top_level(sql, ';')
    .into_iter()
    .map(str::trim)
    .filter(|text| !text.is_empty())
    .collect();
  if out.is_empty() {
    out.push("");
  }
  out
}

pub(crate) fn clean_ident(text: &str) -> String {
  let text = text.trim().trim_matches('"');
  text
    .rsplit('.')
    .next()
    .unwrap_or(text)
    .trim_matches('"')
    .to_owned()
}

fn resolve_exact_type_and_elem(raw: &str) -> Option<(SqlType, Option<SqlType>)> {
  let trimmed = raw.trim().trim_matches('"').to_ascii_lowercase();
  let no_mod = trimmed
    .find('(')
    .map_or(trimmed.as_str(), |pos| trimmed[..pos].trim());
  let stripped = no_mod
    .strip_prefix("public.")
    .or_else(|| no_mod.strip_prefix("pg_catalog."))
    .unwrap_or(no_mod)
    .trim_matches('"');
  if let Some(base) = stripped.strip_suffix("[]")
    && let Some(elem) = match_scalar_type_name(base)
  {
    return Some((SqlType::AnyArray, Some(elem)));
  }
  if let Some(elem_name) = stripped.strip_prefix('_')
    && let Some(elem) = match_scalar_type_name(elem_name)
  {
    return Some((SqlType::AnyArray, Some(elem)));
  }
  match_scalar_type_name(stripped).map(|exact| (exact, None))
}

pub(crate) fn resolve_drop_arg_type(raw: &str) -> Option<(SqlType, Option<SqlType>)> {
  let normalized = raw.split_whitespace().collect::<Vec<_>>().join(" ");
  let lower = normalized.to_ascii_lowercase();
  let rest = if lower.starts_with("out ") {
    return None;
  } else if let Some(tail) = lower.strip_prefix("in ") {
    tail.trim()
  } else if let Some(tail) = lower.strip_prefix("inout ") {
    tail.trim()
  } else if let Some(tail) = lower.strip_prefix("variadic ") {
    tail.trim()
  } else {
    lower.as_str()
  };
  if let Some(exact) = resolve_exact_type_and_elem(rest) {
    return Some(exact);
  }
  let after_name = rest.split_once(' ').map_or(rest, |(_, tail)| tail.trim());
  Some(resolve_type_and_elem(after_name))
}

pub(crate) fn resolve_type_and_elem(raw: &str) -> (SqlType, Option<SqlType>) {
  if let Some(exact) = resolve_exact_type_and_elem(raw) {
    return exact;
  }
  let trimmed = raw.trim().trim_matches('"').to_ascii_lowercase();
  let stripped = trimmed
    .strip_prefix("public.")
    .or_else(|| trimmed.strip_prefix("pg_catalog."))
    .unwrap_or(&trimmed)
    .trim_matches('"');
  let fallback = if stripped.contains("uint128") || stripped.contains("u128") {
    SqlType::Uint128
  } else if stripped.contains("int128") || stripped.contains("i128") {
    SqlType::Int128
  } else if stripped.contains("uint8") || stripped.contains("u64") {
    SqlType::Uint8
  } else if stripped.contains("uint4") || stripped.contains("u32") {
    SqlType::Uint4
  } else if stripped.contains("uint2") || stripped.contains("u16") {
    SqlType::Uint2
  } else if stripped.contains("uint1") || stripped.contains("u8") {
    SqlType::Uint1
  } else if stripped.contains("int8") || stripped.contains("bigint") {
    SqlType::Int8
  } else if stripped.contains("int4") || stripped.contains("integer") {
    SqlType::Int4
  } else if stripped.contains("int2") || stripped.contains("smallint") {
    SqlType::Int2
  } else if stripped.contains("int1") || stripped.contains("i8") {
    SqlType::Int1
  } else if stripped.contains("bool") {
    SqlType::Bool
  } else if stripped.contains("float8") || stripped.contains("double") {
    SqlType::Float8
  } else if stripped.contains("float4") || stripped.contains("real") {
    SqlType::Float4
  } else if stripped.contains("numeric") || stripped.contains("decimal") {
    SqlType::Numeric
  } else if stripped.contains("vector") {
    SqlType::Vector
  } else if stripped.contains("jsonb") {
    SqlType::Jsonb
  } else if stripped.contains("json") {
    SqlType::Json
  } else if stripped.contains("uuid") {
    SqlType::Uuid
  } else {
    SqlType::Text
  };
  (fallback, None)
}

fn match_scalar_type_name(raw: &str) -> Option<SqlType> {
  let clean = raw
    .trim()
    .trim_matches('"')
    .strip_prefix("public.")
    .or_else(|| raw.trim().trim_matches('"').strip_prefix("pg_catalog."))
    .unwrap_or(raw.trim().trim_matches('"'))
    .trim_matches('"');
  Some(match clean {
    "i8" | "int1" => SqlType::Int1,
    "u8" | "uint1" => SqlType::Uint1,
    "i16" | "int2" | "smallint" => SqlType::Int2,
    "u16" | "uint2" => SqlType::Uint2,
    "i32" | "int" | "int4" | "integer" => SqlType::Int4,
    "u32" | "uint4" => SqlType::Uint4,
    "i64" | "int8" | "bigint" => SqlType::Int8,
    "u64" | "uint8" => SqlType::Uint8,
    "i128" | "int16" => SqlType::Int128,
    "u128" | "uint16" => SqlType::Uint128,
    "bool" | "boolean" => SqlType::Bool,
    "float4" | "real" | "f32" => SqlType::Float4,
    "float8" | "double precision" | "float" | "f64" => SqlType::Float8,
    "numeric" | "decimal" => SqlType::Numeric,
    "vector" => SqlType::Vector,
    "text" => SqlType::Text,
    "varchar" | "character varying" => SqlType::Varchar,
    "bpchar" | "char" | "character" => SqlType::Bpchar,
    "bytea" => SqlType::Bytea,
    "uuid" => SqlType::Uuid,
    "json" => SqlType::Json,
    "jsonb" => SqlType::Jsonb,
    "date" => SqlType::Date,
    "time" | "time without time zone" => SqlType::Time,
    "timetz" | "time with time zone" => SqlType::TimeTz,
    "timestamp" | "timestamp without time zone" => SqlType::Timestamp,
    "timestamptz" | "timestamp with time zone" => SqlType::TimestampTz,
    "interval" => SqlType::Interval,
    "inet" => SqlType::Inet,
    "cidr" => SqlType::Cidr,
    name if name.ends_with("range") || name.ends_with("multirange") => SqlType::Text,
    "oid" => SqlType::Oid,
    "void" => SqlType::Void,
    _ => return None,
  })
}

fn deadline(ms: u64, now: Instant) -> Option<Instant> {
  (ms != 0)
    .then(|| Duration::from_millis(ms))
    .and_then(|span| now.checked_add(span))
}

fn stricter(left: TimeoutBudget, right: TimeoutBudget) -> TimeoutBudget {
  TimeoutBudget::new(
    earlier(left.stmt_deadline, right.stmt_deadline),
    earlier(left.txn_deadline, right.txn_deadline),
    earlier(left.lock_deadline, right.lock_deadline),
  )
}

fn earlier(left: Option<Instant>, right: Option<Instant>) -> Option<Instant> {
  match (left, right) {
    (Some(left), Some(right)) => Some(left.min(right)),
    (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
    (None, None) => None,
  }
}

fn plan_diag(err: PlanError) -> Box<PgDiag> {
  Box::new(err.to_diag())
}

fn store_error_diag(err: StoreError) -> Box<PgDiag> {
  let message = match &err {
    StoreError::Serialization(_) => {
      String::from("could not serialize access due to read/write dependencies among transactions")
    }
    _ => err.to_string(),
  };
  pg_error(err.sqlstate(), message)
}

fn internal(message: &str) -> Box<PgDiag> {
  pg_error(SQLSTATE_INTERNAL_ERROR, message)
}

fn value_type(value: &OwnedDatum) -> SqlType {
  value.as_datum().sql_type().unwrap_or(SqlType::Text)
}

fn ident_after(text: &str, keyword: &str) -> Option<String> {
  let rest = text.get(keyword.len()..)?.trim();
  let name = clean_ident(rest.trim_end_matches(';').trim());
  (!name.is_empty()).then_some(name)
}

fn starts_with_ci(text: &str, prefix: &str) -> bool {
  text
    .get(..prefix.len())
    .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

/// One parsed `ANALYZE` relation target.
struct AnalyzeSpec {
  /// Identifier parts of the relation, outermost schema first.
  part_li: Vec<String>,
  /// Explicit column names; empty analyzes every column.
  col_li: Vec<String>,
}

/// Resolves one parsed relation path against the catalog directory.
fn analyze_relation<'a>(
  dir: &'a CatalogDirectory,
  tenant_id: TenantId,
  db_id: DatabaseId,
  part_li: &[String],
) -> Option<&'a EmbedTable> {
  let name = part_li.last()?;
  if part_li.len() < 2 {
    return dir.table(tenant_id, db_id, name);
  }
  let schema_name = part_li.get(part_li.len() - 2)?;
  let schema = dir.schema(tenant_id, db_id, schema_name)?;
  dir.table_in(tenant_id, db_id, schema.schema_id, name)
}

/// Parses `ANALYZE` / `ANALYSE [(options)] [table [(columns)] [, ...]]`.
fn parse_analyze_spec(text: &str) -> PgResult<Vec<AnalyzeSpec>> {
  let rest = text.get(7..).unwrap_or_default().trim();
  let rest = if let Some(after) = rest.strip_prefix('(') {
    let Some((_, tail)) = after.split_once(')') else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "ANALYZE option list is not closed",
      ));
    };
    tail.trim()
  } else {
    rest
  };
  if rest.is_empty() {
    return Ok(Vec::new());
  }
  let mut out = Vec::new();
  for part in util::split_top_level(rest, ',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    let (table_raw, col_raw) = split_analyze_column_li(part)?;
    let Some(part_li) = analyze_ident_part_li(table_raw) else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "ANALYZE relation name is empty",
      ));
    };
    let mut col_li = Vec::new();
    if let Some(cols) = col_raw {
      for col in util::split_top_level(cols, ',') {
        let col = col.trim();
        if col.is_empty() {
          continue;
        }
        let Some(name) = unquote_analyze_ident(col) else {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "ANALYZE column name is empty",
          ));
        };
        col_li.push(name);
      }
    }
    out.push(AnalyzeSpec { part_li, col_li });
  }
  Ok(out)
}

/// Splits one `relation [(columns)]` item at the first unquoted `(`.
fn split_analyze_column_li(part: &str) -> PgResult<(&str, Option<&str>)> {
  let mut quoted = false;
  for (idx, byte) in part.bytes().enumerate() {
    match byte {
      b'"' => quoted = !quoted,
      b'(' if !quoted => {
        let tail = &part[idx + 1..];
        let Some(cols) = tail.trim_end().strip_suffix(')') else {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "ANALYZE column list is not closed",
          ));
        };
        return Ok((part[..idx].trim(), Some(cols)));
      }
      _ => {}
    }
  }
  Ok((part.trim(), None))
}

/// Splits a relation path on unquoted dots and normalizes each identifier.
fn analyze_ident_part_li(raw: &str) -> Option<Vec<String>> {
  let mut out = Vec::new();
  let mut quoted = false;
  let mut start = 0_usize;
  for (idx, byte) in raw.bytes().enumerate() {
    match byte {
      b'"' => quoted = !quoted,
      b'.' if !quoted => {
        out.push(unquote_analyze_ident(&raw[start..idx])?);
        start = idx + 1;
      }
      _ => {}
    }
  }
  out.push(unquote_analyze_ident(&raw[start..])?);
  Some(out)
}

/// Resolves one relation and its column names into an analyze target.
fn analyze_target(meta: TableMeta, col_name_li: &[String]) -> PgResult<AnalyzeTarget> {
  let column_id_li = if col_name_li.is_empty() {
    meta
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .map(|col| col.col_id)
      .collect()
  } else {
    let mut out = Vec::with_capacity(col_name_li.len());
    for name in col_name_li {
      let Some(col) = meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(name))
      else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_COLUMN,
          format!(
            "column \"{name}\" of relation \"{}\" does not exist",
            meta.name.as_str()
          ),
        ));
      };
      out.push(col.col_id);
    }
    out
  };
  Ok(AnalyzeTarget { meta, column_id_li })
}

/// Normalizes one bare or double-quoted identifier.
fn unquote_analyze_ident(raw: &str) -> Option<String> {
  let raw = raw.trim();
  let quoted = raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"');
  let inner = if quoted { &raw[1..raw.len() - 1] } else { raw };
  let out = inner.replace("\"\"", "\"");
  (!out.is_empty()).then_some(if quoted {
    out
  } else {
    out.to_ascii_lowercase()
  })
}

fn eq_kw(text: &str, kw: &str) -> bool {
  text.eq_ignore_ascii_case(kw)
}

fn starts_with_kw(text: &str, kw: &str) -> bool {
  starts_with_ci(text, kw)
    && text
      .as_bytes()
      .get(kw.len())
      .is_some_and(u8::is_ascii_whitespace)
}

/// Whether `text` starts with the command word `kw`, allowing `(` directly after it.
fn command_starts(text: &str, kw: &str) -> bool {
  starts_with_ci(text, kw)
    && text
      .as_bytes()
      .get(kw.len())
      .is_none_or(|byte| !byte.is_ascii_alphanumeric() && *byte != b'_')
}

fn contains_ci(haystack: &str, needle: &str) -> bool {
  let nb = needle.as_bytes();
  if nb.is_empty() {
    return true;
  }
  haystack
    .as_bytes()
    .windows(nb.len())
    .any(|win| win.eq_ignore_ascii_case(nb))
}

fn is_ddl_keyword(text: &str) -> bool {
  let kw_end = text
    .as_bytes()
    .iter()
    .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
    .unwrap_or(text.len());
  let kw = &text[..kw_end];
  kw.eq_ignore_ascii_case("create")
    || kw.eq_ignore_ascii_case("alter")
    || kw.eq_ignore_ascii_case("drop")
    || kw.eq_ignore_ascii_case("truncate")
    || kw.eq_ignore_ascii_case("refresh")
}

/// One `DO` block executed through the session statement dispatcher.
struct DoPlan {
  body_src: String,
  stmt_li: Vec<PlStmt>,
}

/// Parses a `DO` block that the session dispatcher can run directly.
///
/// Only declaration-free blocks built from `IF` and plain SQL statements are
/// eligible, and at least one SQL statement must be a utility command. Every
/// other block goes through the synchronous PL/pgSQL host unchanged.
fn do_session_plan(text: &str) -> Option<DoPlan> {
  let func = anydb_plpgsql::parse_do(text).ok()?;
  if func.kind != PlFunctionKind::Do
    || !func.body.decl_li.is_empty()
    || !func.body.handler_li.is_empty()
    || !do_stmt_supported(&func.body.stmt_li)
    || !do_stmt_has_ddl(&func.body.stmt_li)
  {
    return None;
  }
  Some(DoPlan {
    body_src: func.body_src,
    stmt_li: func.body.stmt_li,
  })
}

/// Whether every statement is an `IF` or a plain SQL statement without `INTO`.
fn do_stmt_supported(stmt_li: &[PlStmt]) -> bool {
  stmt_li.iter().all(|stmt| match stmt {
    PlStmt::Null => true,
    PlStmt::Sql(sql) => sql.into.is_none(),
    PlStmt::If { branch_li, else_li } => {
      branch_li.iter().all(|(_, body)| do_stmt_supported(body)) && do_stmt_supported(else_li)
    }
    _ => false,
  })
}

/// Whether any reachable statement is a utility command.
fn do_stmt_has_ddl(stmt_li: &[PlStmt]) -> bool {
  stmt_li.iter().any(|stmt| match stmt {
    PlStmt::Sql(sql) => do_sql_is_utility(&do_sql_text(sql)),
    PlStmt::If { branch_li, else_li } => {
      branch_li.iter().any(|(_, body)| do_stmt_has_ddl(body)) || do_stmt_has_ddl(else_li)
    }
    _ => false,
  })
}

/// Renders one PL/pgSQL SQL statement with its original token spelling.
fn do_sql_text(sql: &PlSqlAst) -> String {
  let mut out = String::new();
  for piece in &sql.piece_li {
    let raw = match piece {
      PlSqlPiece::Raw(raw) => raw.as_str(),
      PlSqlPiece::Var { text, .. } => text.as_str(),
    };
    if raw.is_empty() {
      continue;
    }
    if !out.is_empty() {
      out.push(' ');
    }
    out.push_str(raw);
  }
  out
}

/// Whether SQL text starts a utility command.
fn do_sql_is_utility(text: &str) -> bool {
  ["CREATE", "ALTER", "DROP", "TRUNCATE"]
    .iter()
    .any(|kw| util::has_kw_prefix(text, &[*kw]))
}

fn is_tier2_candidate(text: &str) -> bool {
  starts_with_kw(text, "DO")
    || starts_with_ci(text, "DO$")
    || util::has_kw_prefix(text, &["CREATE", "FUNCTION"])
    || util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE", "FUNCTION"])
    || util::has_kw_prefix(text, &["CREATE", "PROCEDURE"])
    || util::has_kw_prefix(text, &["CREATE", "OR", "REPLACE", "PROCEDURE"])
    || starts_with_kw(text, "CALL")
    || starts_with_kw(text, "LISTEN")
    || starts_with_kw(text, "UNLISTEN")
    || starts_with_kw(text, "NOTIFY")
    || is_simple_select_call(text)
}

fn is_plpgsql_routine(text: &str) -> bool {
  if let Ok(parsed) = parse(text)
    && let Some(&stmt_id) = parsed.stmt_li.first()
    && let Stmt::Create(create) = parsed.stmt(stmt_id)
    && let CreateObject::Function(def) = &create.object
  {
    let lang = parsed
      .arena
      .list_slice(def.language)
      .last()
      .and_then(|&id| match parsed.arena.node(id) {
        Node::Ident(ident) => Some(ident.name.as_str()),
        Node::Expr(Expr::Literal { span, .. }) => Some(span.slice(text).trim_matches('\'')),
        _ => None,
      });
    return lang.is_some_and(|l| l.eq_ignore_ascii_case("plpgsql"));
  }
  false
}

fn is_query_or_dml_plan(plan: &PlanIr) -> bool {
  matches!(
    plan.stmt_kind(),
    StmtKind::Select
      | StmtKind::Insert
      | StmtKind::Update
      | StmtKind::Delete
      | StmtKind::Merge
      | StmtKind::Copy
  )
}

fn merge_param_oid_li(client_oid_li: &[u32], inferred: &Rc<Vec<u32>>) -> Rc<Vec<u32>> {
  if client_oid_li.iter().all(|oid| *oid == 0) && client_oid_li.len() <= inferred.len() {
    return Rc::clone(inferred);
  }
  let merged_len = client_oid_li.len().max(inferred.len());
  let mut merged = Vec::with_capacity(merged_len);
  for idx in 0..merged_len {
    let client_oid = client_oid_li.get(idx).copied().unwrap_or(0);
    let resolved = if client_oid != 0 {
      client_oid
    } else {
      inferred
        .get(idx)
        .copied()
        .unwrap_or(OidMap::oid(SqlType::Text).0)
    };
    merged.push(resolved);
  }
  Rc::new(merged)
}

fn routine_name(text: &str) -> Option<String> {
  let rest = if starts_with_ci(text, "CALL ") {
    &text[5..]
  } else if starts_with_ci(text, "SELECT ") {
    &text[7..]
  } else {
    return None;
  };
  let rest = rest.trim().trim_end_matches(';').trim();
  let head = rest.split('(').next().unwrap_or("");
  let name = clean_ident(head.split_ascii_whitespace().next().unwrap_or(""));
  (!name.is_empty()).then_some(name)
}

fn is_simple_select_call(text: &str) -> bool {
  let body = text.trim().trim_end_matches(';').trim();
  let Some(rest) = body.get(..7).filter(|h| h.eq_ignore_ascii_case("select ")) else {
    return false;
  };
  let _ = rest;
  let rest = body[7..].trim();
  rest.ends_with("()")
    && rest[..rest.len() - 2]
      .chars()
      .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '.')
}

fn parse_notify(text: &str) -> Option<(String, String)> {
  let rest = text.get(7..)?.trim().trim_end_matches(';').trim();
  let (channel, payload) = match rest.split_once(',') {
    Some((channel, payload)) => (channel.trim(), util::unquote(payload.trim())),
    None => (rest, ""),
  };
  let channel = clean_ident(channel);
  (!channel.is_empty()).then(|| (channel, payload.to_owned()))
}

fn split_assignment(text: &str) -> Option<(&str, &str)> {
  let (key, value) = text.split_once('=')?;
  Some((key.trim(), value.trim()))
}

/// Splits the `SET name TO value` spelling accepted by PostgreSQL.
fn split_to_assignment(text: &str) -> Option<(&str, &str)> {
  let lower = text.to_ascii_lowercase();
  let pos = lower.find(" to ")?;
  Some((text[..pos].trim(), text[pos + 4..].trim()))
}

/// Granularity at which `pg_sleep` observes a cancel request.
const PG_SLEEP_STEP: Duration = Duration::from_millis(10);

/// Sleeps for `sec` seconds while yielding to a cancel request.
async fn delay_abortable(sec: f64, abort: &AbortToken) -> PgResult<()> {
  if !sec.is_finite() || sec <= 0.0 {
    return Ok(());
  }
  let deadline = Instant::now() + Duration::from_secs_f64(sec.min(86_400.0));
  loop {
    if abort.is_aborted() {
      return Err(pg_error(
        SQLSTATE_QUERY_CANCELED,
        "canceling statement due to user request",
      ));
    }
    let now = Instant::now();
    if now >= deadline {
      return Ok(());
    }
    sleep((deadline - now).min(PG_SLEEP_STEP)).await;
  }
}

fn extract_snapshot_name(rest: &str) -> Option<String> {
  let lower = rest.to_ascii_lowercase();
  let pos = lower.find("snapshot")?;
  let tail = rest[pos + 8..].trim_start();
  let after_quote = tail.strip_prefix('\'')?;
  let mut out = String::new();
  let mut iter = after_quote.chars();
  while let Some(ch) = iter.next() {
    if ch == '\'' {
      if iter.clone().next() == Some('\'') {
        let _ = iter.next();
        out.push('\'');
        continue;
      }
      return Some(out);
    }
    out.push(ch);
  }
  None
}

/// Whether a statement mutates data or catalog state, so a read-only
/// transaction must reject it with SQLSTATE 25006.
fn statement_writes(text: &str) -> bool {
  if starts_with_kw(text, "COPY") {
    return contains_ci(text, "FROM");
  }
  [
    "INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "CREATE", "ALTER", "DROP", "GRANT",
    "REVOKE", "COMMENT", "VACUUM", "ANALYZE", "REINDEX", "CLUSTER", "CALL",
  ]
  .iter()
  .any(|kw| starts_with_kw(text, kw))
}

fn isolation_of(text: &str) -> IsolationLevel {
  if contains_ci(text, "SERIALIZABLE") {
    IsolationLevel::Serializable
  } else if contains_ci(text, "REPEATABLE READ") {
    IsolationLevel::RepeatableRead
  } else {
    IsolationLevel::ReadCommitted
  }
}

fn savepoint_name<'a>(text: &'a str, prefix: &str) -> PgResult<&'a str> {
  let rest = text.get(prefix.len()..).map_or(text, str::trim).trim();
  let rest = if rest
    .get(..9)
    .is_some_and(|head| head.eq_ignore_ascii_case("SAVEPOINT"))
  {
    rest[9..].trim()
  } else {
    rest
  };
  let name = util::unquote(rest);
  if name.is_empty() {
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "savepoint name is missing"));
  }
  Ok(name)
}

fn no_txn_diag(command: &str) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_NO_ACTIVE_SQL_TRANSACTION,
    format!("{command} can only be used in transaction blocks"),
  )
}

fn failed_txn_diag() -> Box<PgDiag> {
  pg_error(
    "25P02",
    "current transaction is aborted, commands ignored until end of transaction block",
  )
}

/// Whether `byte` can appear inside an unquoted SQL identifier.
fn ident_byte(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}

/// Finds a case-insensitive keyword delimited by non-identifier bytes.
fn find_keyword(text: &str, kw: &str, from: usize) -> Option<usize> {
  let hay = text.get(from..)?;
  let lower = hay.to_ascii_lowercase();
  let needle = kw.to_ascii_lowercase();
  if needle.is_empty() {
    return None;
  }
  let mut offset = 0;
  while let Some(rel) = lower.get(offset..)?.find(&needle) {
    let at = offset + rel;
    let end = at + needle.len();
    let before_ok = at == 0 || !ident_byte(hay.as_bytes()[at - 1]);
    let after_ok = end >= hay.len() || !ident_byte(hay.as_bytes()[end]);
    if before_ok && after_ok {
      return Some(from + at);
    }
    offset = at + 1;
  }
  None
}

/// Splits `DECLARE <name> ... CURSOR ... FOR <query>` into name and query.
fn parse_declare(text: &str) -> Option<(String, &str)> {
  let cursor_pos = find_keyword(text, "CURSOR", 0)?;
  let head = text.get("DECLARE".len()..cursor_pos)?.trim();
  let name = clean_ident(head.split_whitespace().next()?);
  let for_pos = find_keyword(text, "FOR", cursor_pos + "CURSOR".len())?;
  let query = text.get(for_pos + "FOR".len()..)?.trim();
  (!name.is_empty() && !query.is_empty()).then_some((name, query))
}

/// Splits `FETCH [direction] FROM <name>` into name and direction.
fn parse_fetch(text: &str) -> Option<(String, FetchDir)> {
  let rest = text
    .get("FETCH".len()..)?
    .trim()
    .trim_end_matches(';')
    .trim();
  let from_pos = find_keyword(rest, "FROM", 0).or_else(|| find_keyword(rest, "IN", 0))?;
  let tail = rest.get(from_pos..)?.trim_start();
  let name = clean_ident(tail.split_whitespace().nth(1)?);
  let part_li: Vec<&str> = rest.get(..from_pos)?.split_whitespace().collect();
  let dir = match part_li.as_slice() {
    [] => FetchDir::Next,
    [dir] if dir.eq_ignore_ascii_case("next") => FetchDir::Next,
    [dir] if dir.eq_ignore_ascii_case("prior") => FetchDir::Prior,
    [dir] if dir.eq_ignore_ascii_case("first") => FetchDir::First,
    [dir] if dir.eq_ignore_ascii_case("last") => FetchDir::Last,
    [dir] if dir.eq_ignore_ascii_case("all") => FetchDir::All,
    [dir] if dir.eq_ignore_ascii_case("forward") => FetchDir::Forward(None),
    [dir] if dir.eq_ignore_ascii_case("backward") => FetchDir::Backward(None),
    [dir, arg] if dir.eq_ignore_ascii_case("forward") => {
      if arg.eq_ignore_ascii_case("all") {
        FetchDir::All
      } else {
        FetchDir::Forward(Some(arg.parse().ok()?))
      }
    }
    [dir, arg] if dir.eq_ignore_ascii_case("backward") => {
      if arg.eq_ignore_ascii_case("all") {
        FetchDir::Backward(Some(usize::MAX))
      } else {
        FetchDir::Backward(Some(arg.parse().ok()?))
      }
    }
    [count] => {
      let count: i64 = count.parse().ok()?;
      if count >= 0 {
        FetchDir::Forward(Some(usize::try_from(count).ok()?))
      } else {
        FetchDir::Backward(Some(usize::try_from(-count).ok()?))
      }
    }
    _ => return None,
  };
  (!name.is_empty()).then_some((name, dir))
}

/// Borrows the `WITH` clause of a statement that can carry one.
fn stmt_with<'a>(stmt: &'a Stmt<'_>) -> Option<&'a WithClause> {
  match stmt {
    Stmt::Select(select) => select.with.as_ref(),
    Stmt::Insert(insert) => insert.with.as_ref(),
    Stmt::Update(update) => update.with.as_ref(),
    Stmt::Delete(delete) => delete.with.as_ref(),
    Stmt::Merge(merge) => merge.with.as_ref(),
    _ => None,
  }
}

/// Whether one CTE body modifies data and returns rows.
fn cte_is_data_modifying(parsed: &Parsed<'_>, cte_id: NodeId) -> bool {
  let Node::Cte(cte) = parsed.arena.node(cte_id) else {
    return false;
  };
  matches!(
    parsed.stmt(cte.query),
    Stmt::Insert(_) | Stmt::Update(_) | Stmt::Delete(_) | Stmt::Merge(_)
  )
}

/// Source span of a data-modifying statement body.
fn data_modifying_span(parsed: &Parsed<'_>, stmt_id: StmtId) -> Option<anydb_parser::Span> {
  match parsed.stmt(stmt_id) {
    Stmt::Insert(insert) => Some(insert.span),
    Stmt::Update(update) => Some(update.span),
    Stmt::Delete(delete) => Some(delete.span),
    Stmt::Merge(merge) => Some(merge.span),
    _ => None,
  }
}

/// Whether a data-modifying statement returns rows to its CTE.
fn data_modifying_returns(parsed: &Parsed<'_>, stmt_id: StmtId) -> bool {
  match parsed.stmt(stmt_id) {
    Stmt::Insert(insert) => !parsed.arena.list_slice(insert.returning_li).is_empty(),
    Stmt::Update(update) => !parsed.arena.list_slice(update.returning_li).is_empty(),
    Stmt::Delete(delete) => !parsed.arena.list_slice(delete.returning_li).is_empty(),
    Stmt::Merge(merge) => !parsed.arena.list_slice(merge.returning_li).is_empty(),
    _ => false,
  }
}

/// Quotes one identifier for a synthesized `VALUES` CTE.
fn quote_ident(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 2);
  out.push('"');
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
  out
}

/// Renders one text-encoded cell as a typed SQL literal.
fn typed_literal(text: &str, ty: SqlType) -> String {
  let escaped = text.replace('\'', "''");
  match ty {
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Cstring
    | SqlType::Unknown
    | SqlType::AnyArray
    | SqlType::Any
    | SqlType::AnyElement
    | SqlType::AnyNonArray => format!("'{escaped}'"),
    _ => format!("'{escaped}'::{}", ty.name()),
  }
}

/// Builds `name (cols) AS (VALUES ...)` from a materialized CTE result.
fn cte_values_def(name: &str, out: CteOutput<'_>) -> String {
  let CteOutput {
    col_name_li,
    col_ty_li,
    buf,
    span_li,
    row_cnt,
    col_cnt,
  } = out;
  let mut def = String::with_capacity(64 + row_cnt * col_cnt * 8);
  def.push_str(name);
  if !col_name_li.is_empty() {
    def.push_str(" (");
    for (idx, col) in col_name_li.iter().enumerate() {
      if idx > 0 {
        def.push_str(", ");
      }
      let label = if col.is_empty() {
        "column"
      } else {
        col.as_str()
      };
      def.push_str(&quote_ident(label));
    }
    def.push(')');
  }
  def.push_str(" AS (");
  if row_cnt == 0 || col_cnt == 0 {
    def.push_str("SELECT ");
    for col in 0..col_cnt.max(1) {
      if col > 0 {
        def.push_str(", ");
      }
      if col_cnt == 0 {
        def.push_str("NULL");
      } else {
        let ty = col_ty_li.get(col).copied().unwrap_or(SqlType::Unknown);
        def.push_str("NULL::");
        def.push_str(ty.name());
      }
    }
    def.push_str(" WHERE false)");
    return def;
  }
  def.push_str("VALUES ");
  for row in 0..row_cnt {
    if row > 0 {
      def.push_str(", ");
    }
    def.push('(');
    for col in 0..col_cnt {
      if col > 0 {
        def.push_str(", ");
      }
      let (pos, len) = span_li[row * col_cnt + col];
      if pos == FLAT_NULL_START {
        def.push_str("NULL");
      } else {
        let start = pos as usize;
        let text = from_utf8(&buf[start..start + len as usize]).unwrap_or_default();
        let ty = col_ty_li.get(col).copied().unwrap_or(SqlType::Unknown);
        def.push_str(&typed_literal(text, ty));
      }
    }
    def.push(')');
  }
  def.push(')');
  def
}

/// Builds `name (cols) AS (SELECT NULL::type ... WHERE false)` for type probing.
fn cte_types_def(name: &str, col_name_li: &[String], col_ty_li: &[SqlType]) -> String {
  let mut def = String::with_capacity(48 + col_ty_li.len() * 12);
  def.push_str(name);
  if !col_name_li.is_empty() {
    def.push_str(" (");
    for (idx, col) in col_name_li.iter().enumerate() {
      if idx > 0 {
        def.push_str(", ");
      }
      let label = if col.is_empty() {
        "column"
      } else {
        col.as_str()
      };
      def.push_str(&quote_ident(label));
    }
    def.push(')');
  }
  def.push_str(" AS (SELECT ");
  for (idx, ty) in col_ty_li.iter().enumerate() {
    if idx > 0 {
      def.push_str(", ");
    }
    def.push_str("NULL::");
    def.push_str(ty.name());
  }
  if col_ty_li.is_empty() {
    def.push_str("NULL");
  }
  def.push_str(" WHERE false)");
  def
}

/// Merges inferred parameter OIDs by position, keeping the first known type.
fn merge_param_oid_into(dst: &mut Vec<u32>, src: &[u32]) {
  if dst.len() < src.len() {
    dst.resize(src.len(), 0);
  }
  for (slot, &oid) in src.iter().enumerate() {
    if dst[slot] == 0 {
      dst[slot] = oid;
    }
  }
}

/// Replaces non-overlapping byte spans, which must be sorted by start offset.
fn splice_replace(text: &str, replacement_li: &[(usize, usize, String)]) -> String {
  let mut out = String::with_capacity(text.len());
  let mut cursor = 0;
  for (start, end, replacement) in replacement_li {
    if *start < cursor || *end > text.len() {
      continue;
    }
    out.push_str(&text[cursor..*start]);
    out.push_str(replacement);
    cursor = *end;
  }
  out.push_str(&text[cursor..]);
  out
}

fn parse_bool_text(value: &str) -> PgResult<bool> {
  match value.trim().to_ascii_lowercase().as_str() {
    "on" | "true" | "1" | "yes" => Ok(true),
    "off" | "false" | "0" | "no" => Ok(false),
    _ => Err(pg_error(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("invalid boolean value \"{value}\""),
    )),
  }
}

fn is_timeout_guc(key: &str) -> bool {
  matches!(
    key,
    GUC_STMT | GUC_TXN | GUC_LOCK | GUC_IDLE_SESSION | GUC_IDLE_TXN
  )
}

fn datum_from_text(ty: SqlType, raw: &[u8]) -> OwnedDatum {
  let mut buf = DecodeBuf::new();
  if let Ok(datum) = buf.decode_text(ty, raw) {
    return OwnedDatum::from(datum);
  }
  from_utf8(raw).map_or_else(
    |_| OwnedDatum::Bytea(raw.to_vec().into()),
    |text| OwnedDatum::Text(LocalHipStr::from(text)),
  )
}

fn push_datum_text_into(out: &mut Vec<u8>, value: &OwnedDatum) {
  match value {
    OwnedDatum::Null => {}
    OwnedDatum::Bool(v) => out.push(if *v { b't' } else { b'f' }),
    OwnedDatum::Int1(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Uint1(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Int2(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Uint2(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Int4(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Uint4(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Int8(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Uint8(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Int128(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Uint128(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Float4(v) => out.extend_from_slice(ZmijBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Float8(v) => out.extend_from_slice(ZmijBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Oid(v) => out.extend_from_slice(ItoaBuffer::new().format(*v).as_bytes()),
    OwnedDatum::Text(v) => out.extend_from_slice(v.as_bytes()),
    OwnedDatum::Bytea(v) => out.extend_from_slice(v.as_slice()),
    other => {
      if encode_datum_text(other.as_datum(), out).is_err() {
        out.extend_from_slice(format!("{other:?}").as_bytes());
      }
    }
  }
}

pub(crate) fn datum_text(value: &OwnedDatum) -> Option<Vec<u8>> {
  if value.is_null() {
    return None;
  }
  let mut out = Vec::new();
  push_datum_text_into(&mut out, value);
  Some(out)
}

fn u64_text(value: u64) -> String {
  ItoaBuffer::new().format(value).to_owned()
}

fn command_tag(prefix: &str, count: usize) -> String {
  let mut tag = String::with_capacity(prefix.len() + 8);
  tag.push_str(prefix);
  tag.push(' ');
  tag.push_str(ItoaBuffer::new().format(count));
  tag
}

/// Decodes a PostgreSQL text `COPY FROM STDIN` stream into wire-ready rows.
fn decode_copy_text(buf: &[u8], delimiter: u8, col_cnt: usize) -> PgResult<CopyRowLi> {
  let mut out = Vec::new();
  let mut start = 0_usize;
  for (idx, &byte) in buf.iter().enumerate() {
    if byte != b'\n' {
      continue;
    }
    let line = &buf[start..idx];
    start = idx + 1;
    if line == b"\\." {
      return Ok(out);
    }
    out.push(decode_copy_text_row(line, delimiter, col_cnt)?);
  }
  if start < buf.len() {
    let line = &buf[start..];
    if line != b"\\." {
      out.push(decode_copy_text_row(line, delimiter, col_cnt)?);
    }
  }
  Ok(out)
}

/// Decodes one text `COPY` line.
fn decode_copy_text_row(line: &[u8], delimiter: u8, col_cnt: usize) -> PgResult<CopyRow> {
  let mut row = Vec::with_capacity(col_cnt);
  for field in line.split(|&byte| byte == delimiter) {
    if field == b"\\N" {
      row.push(None);
    } else {
      row.push(Some(copy_unescape(field)));
    }
  }
  if row.len() != col_cnt {
    return Err(pg_error(
      SQLSTATE_BAD_COPY,
      format!("COPY row has {} fields, expected {col_cnt}", row.len()),
    ));
  }
  Ok(row)
}

/// Expands the PostgreSQL text `COPY` backslash escapes of one field.
fn copy_unescape(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(raw.len());
  let mut idx = 0_usize;
  while idx < raw.len() {
    let byte = raw[idx];
    if byte != b'\\' {
      out.push(byte);
      idx += 1;
      continue;
    }
    idx += 1;
    let Some(&escaped) = raw.get(idx) else {
      out.push(b'\\');
      break;
    };
    match escaped {
      b'b' => {
        out.push(8);
        idx += 1;
      }
      b'f' => {
        out.push(12);
        idx += 1;
      }
      b'n' => {
        out.push(b'\n');
        idx += 1;
      }
      b'r' => {
        out.push(b'\r');
        idx += 1;
      }
      b't' => {
        out.push(b'\t');
        idx += 1;
      }
      b'v' => {
        out.push(11);
        idx += 1;
      }
      b'\\' => {
        out.push(b'\\');
        idx += 1;
      }
      b'x' => {
        idx += 1;
        let (value, used) = copy_hex(raw, idx, 2);
        if used == 0 {
          out.push(b'x');
        } else {
          out.push(value);
          idx += used;
        }
      }
      b'0'..=b'7' => {
        let (value, used) = copy_octal(raw, idx);
        out.push(value);
        idx += used;
      }
      other => {
        out.push(other);
        idx += 1;
      }
    }
  }
  out
}

/// Reads at most `max` hexadecimal digits and returns the value and count used.
fn copy_hex(raw: &[u8], start: usize, max: usize) -> (u8, usize) {
  let mut value = 0_u16;
  let mut used = 0_usize;
  while used < max {
    let Some(&byte) = raw.get(start + used) else {
      break;
    };
    let Some(digit) = (byte as char).to_digit(16) else {
      break;
    };
    value = (value << 4) | digit as u16;
    used += 1;
  }
  (u8::try_from(value).unwrap_or(0), used)
}

/// Reads at most three octal digits and returns the value and count used.
fn copy_octal(raw: &[u8], start: usize) -> (u8, usize) {
  let mut value = 0_u16;
  let mut used = 0_usize;
  while used < 3 {
    let Some(&byte) = raw.get(start + used) else {
      break;
    };
    if !(b'0'..=b'7').contains(&byte) {
      break;
    }
    value = (value << 3) | u16::from(byte - b'0');
    used += 1;
  }
  (u8::try_from(value).unwrap_or(0), used)
}

/// Decodes a PostgreSQL binary `COPY FROM STDIN` stream into wire-ready rows.
fn decode_copy_binary(buf: &[u8], col_cnt: usize) -> PgResult<CopyRowLi> {
  const SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";
  const HEADER_LEN: usize = 19;
  if buf.len() < HEADER_LEN || &buf[..SIGNATURE.len()] != SIGNATURE {
    return Err(pg_error(SQLSTATE_BAD_COPY, "invalid binary COPY header"));
  }
  let flags = u32::from_be_bytes([buf[11], buf[12], buf[13], buf[14]]);
  let ext_len = u32::from_be_bytes([buf[15], buf[16], buf[17], buf[18]]);
  if flags & 0x7fff_0000 != 0 {
    return Err(pg_error(SQLSTATE_BAD_COPY, "unsupported binary COPY flags"));
  }
  let mut pos = HEADER_LEN
    .checked_add(ext_len as usize)
    .filter(|&end| end <= buf.len())
    .ok_or_else(|| PgDiag::new(SQLSTATE_BAD_COPY, "truncated binary COPY header"))?;
  let mut out = Vec::new();
  loop {
    let Some((&hi, &lo)) = buf.get(pos).zip(buf.get(pos + 1)) else {
      // PostgreSQL ends the stream at `CopyDone`; drivers such as pgx omit
      // the optional `-1` row-count trailer.
      if pos == buf.len() {
        break;
      }
      return Err(pg_error(SQLSTATE_BAD_COPY, "truncated binary COPY row"));
    };
    pos += 2;
    let field_cnt = i16::from_be_bytes([hi, lo]);
    if field_cnt == -1 {
      break;
    }
    if field_cnt < 0 || field_cnt as usize != col_cnt {
      return Err(pg_error(
        SQLSTATE_BAD_COPY,
        "binary COPY row has the wrong field count",
      ));
    }
    let mut row = Vec::with_capacity(col_cnt);
    for _ in 0..col_cnt {
      let Some(bytes) = buf.get(pos..pos + 4) else {
        return Err(pg_error(
          SQLSTATE_BAD_COPY,
          "truncated binary COPY field length",
        ));
      };
      pos += 4;
      let len = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
      if len == -1 {
        row.push(None);
        continue;
      }
      let len = usize::try_from(len)
        .map_err(|_| PgDiag::new(SQLSTATE_BAD_COPY, "negative binary COPY field length"))?;
      let Some(value) = buf.get(pos..pos + len) else {
        return Err(pg_error(SQLSTATE_BAD_COPY, "truncated binary COPY field"));
      };
      pos += len;
      row.push(Some(value.to_vec()));
    }
    out.push(row);
  }
  Ok(out)
}

/// Restores `SYS_META_EXT` rows touched by `undone_li` to their previous state.
async fn reconcile_plugin_undo(engine: &EngineCtx, undone_li: &[DbUndoOp], budget: TimeoutBudget) {
  for op in undone_li {
    match op {
      DbUndoOp::Ext {
        scope,
        name: _,
        prev,
        next,
      } => match prev {
        Some((schema_id, object_id, record)) => {
          let obj = extension_object(scope.tenant_id, scope.db_id, *schema_id, *object_id, record);
          let _ = engine.catalog.put_extension(&obj, budget).await;
          if let Some((next_schema, next_object)) = next
            && (*next_schema, *next_object) != (*schema_id, *object_id)
          {
            let _ = delete_ext_row(
              &engine.catalog,
              scope.tenant_id,
              scope.db_id,
              *next_schema,
              *next_object,
              budget,
            )
            .await;
          }
        }
        None => {
          if let Some((schema_id, object_id)) = next {
            let _ = delete_ext_row(
              &engine.catalog,
              scope.tenant_id,
              scope.db_id,
              *schema_id,
              *object_id,
              budget,
            )
            .await;
          }
        }
      },
      DbUndoOp::CFuncMeta {
        scope,
        name,
        prev,
        next,
      } => match prev {
        // A dropped function must reappear in `SYS_META_EXT`: the restored
        // in-memory record is re-encoded at its original locator so a later
        // catalog reload keeps the function alive.
        Some((schema_id, object_id)) => {
          if let Some(record) =
            engine
              .plugin_host
              .c_func_record_of(scope.tenant_id, scope.db_id, name)
          {
            let key = MetaKey {
              tenant_id: scope.tenant_id,
              db_id: scope.db_id,
              schema_id: *schema_id,
              object_id: *object_id,
            };
            let _ = persist_c_func_row(&engine.catalog, key, &record, budget).await;
          }
          if let Some((next_schema, next_object)) = next
            && (*next_schema, *next_object) != (*schema_id, *object_id)
          {
            let _ = delete_ext_row(
              &engine.catalog,
              scope.tenant_id,
              scope.db_id,
              *next_schema,
              *next_object,
              budget,
            )
            .await;
          }
        }
        None => {
          if let Some((schema_id, object_id)) = next {
            let _ = delete_ext_row(
              &engine.catalog,
              scope.tenant_id,
              scope.db_id,
              *schema_id,
              *object_id,
              budget,
            )
            .await;
          }
        }
      },
      DbUndoOp::CFuncLoaded { .. } => {}
    }
  }
}

//! Embedded SQL session over `anydb_parser -> anydb_plan -> anydb_exec -> anydb_sysview -> anydb_gen`.
//!
//! Data queries run through `TiKvPushdownSplitter + Compiler + PhysExec<B>`.
//! DML routes through the shared `anydb_exec` operators and the stateless
//! `DmlHostSpi`, which owns constraints, triggers, partition routing, partial
//! unique probes and GIN/HNSW maintenance. DDL mutates the `EngineCtx` catalog
//! while invalidating cached snapshots and plans via `catalog_epoch`.

use anydb_parser::{CreateObject, Node};
use anydb_pg_proto::pg_error;
use anydb_runtime::config::DEFAULT_USAGE_FLUSH_MS;

use crate::{
  catalog_store::{
    MetaKey, delete_ext_row, extension_object, live_routine_sig_li, persist_c_func_row,
  },
  cluster::{SessionActivity, SessionCancel, embedded_pid},
};
pub(crate) mod ddl;
pub(crate) mod dml_host;
pub(crate) mod exec_bridge;
mod portal_stream;
mod repl_pub;
pub(crate) use tier2::SessionStmtTriggerReq;
pub(crate) mod util;

use core::{
  cell::{OnceCell, RefCell},
  future::Future,
  mem::take,
  pin::Pin,
  str::from_utf8,
  time::Duration,
};
use std::{borrow::Cow, rc::Rc, time::Instant};

use anydb_base::{
  ColId, DatabaseId, Datum, EffectiveTimeout, EngineKind, Oid, OwnedDatum, RoleId, RoleScope,
  SchemaId, SqlType, TenantId, TimeoutBudget, TimeoutCeiling, TimeoutCfg, TimeoutKind, Tso,
  UsageSlice, now_us,
};
use anydb_catalog::{SchemaFence, TableMeta};
use anydb_engine_spi::{SessionIdentity, UsageSinkSpi};
use anydb_exec::{DataChunk, UsageAccumulator};
use anydb_expr::{EvalCtx, EvalEffect, cast_datum};
use anydb_fts::TiKvGinStore;
use anydb_kv::{KvClient, TiKvClient};
use anydb_parser::{CopyDirection, Expr, Parsed, Stmt, StmtId, parse};
use anydb_pg_binder::bind_sql;
use anydb_pg_err::{
  OidMap, PgDiag, SQLSTATE_ADMIN_SHUTDOWN, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_NO_ACTIVE_SQL_TRANSACTION, SQLSTATE_PROTOCOL_VIOLATION, SQLSTATE_QUERY_CANCELED,
  SQLSTATE_SYNTAX_ERROR, SQLSTATE_UNDEFINED_COLUMN, SQLSTATE_UNDEFINED_DATABASE,
  SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_proto::{
  BindReq, CLIENT_ENCODING, CopyOutStart, CopyOutStep, DATE_STYLE, DecodeBuf, ExecOutput,
  FieldDescription, FormatCode, GucDelta, GucSetting, INTEGER_DATETIMES, NotificationItem,
  PgResult, RowBatch, SERVER_ENCODING, SERVER_VERSION, SERVER_VERSION_NUM,
  STANDARD_CONFORMING_STRINGS, SqlSessionSpi, StmtDescription, TIME_ZONE, TimeZoneSpec,
  TransactionStatus, decode_pg_array_binary_with, decode_pg_array_text, encode_datum_text,
  encode_datum_typed_tz,
};
use anydb_pg_repl::{SnapshotRecord, snapshot_key};
use anydb_pg_server::notify::{
  Notification, NotifyBuffer, NotifySender, encode_notification_tagged, notify_log_key,
};
use anydb_plan::{
  BindContext, CatalogView, Error as PlanError, ForeignKey, PlanIr, PlanNode, PolicyMeta,
  RoleContext, StmtKind,
  opt::prune_columns,
  plan_cache::{PlanKey, PlanScope, SharedPlanCache, shared_plan_cache},
  resolve_role_member,
  rls::Cmd as RlsCmd,
};
use anydb_plpgsql::{ExprAst as PlExprAst, Stmt as PlStmt};
use anydb_plugin_spi::PluginScope;
use anydb_runtime::RuntimeMetric;
use anydb_store::{Error as StoreError, IsolationLevel, SqlTxn, SqlTxnCfg, TxnOutcome};
use anydb_sysview::{GucWrite, ReplicationSlotMeta, SequenceState};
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
  dml_host::{CopyInPayload, CopyOutPayload, HnswBuffer, run_dml},
  exec_bridge::{
    AnalyzeTarget, AutocommitSelectCtx, BridgeCtx, FastFence, PointSelectFastPlan,
    PointUpdateFastPlan, PortalStream, StreamInit, check_plan_table_priv, execute_analyze,
    execute_explain, execute_point_select_autocommit, execute_point_select_fast,
    execute_point_update_fast, execute_query_plan_rc, is_schema_fence_err, prepare_query_stream_rc,
    pull_portal_fut, store_diag,
  },
  repl_pub::try_exec_repl_pub_query,
};
use crate::{
  engine::{EmbedCatalog, EngineCtx, SequenceEvalGuard, TenantCatalog},
  plugin_txn::{DbUndoOp, PluginTxnState},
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
/// Hard cap on named prepared statements per session.
const PREPARED_CAP: usize = 1_024;
/// Hard cap on open portals per session.
const PORTAL_CAP: usize = 1_024;
/// Minimum interval between per-session billing window refreshes.
///
/// Every statement still hands its delta to the Infra ring, but the wall-clock
/// read that stamps the billing window is throttled, so a burst of short
/// statements pays the syscall once per interval instead of once per
/// statement.
const USAGE_FLUSH_INTERVAL: Duration = Duration::from_millis(DEFAULT_USAGE_FLUSH_MS);
/// Statements between two wall-clock reads of the usage flush gate.
const USAGE_CHECK_STRIDE: u64 = 64;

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
  /// Session `TimeZone` the plan was bound and folded under.
  time_zone: String,
  plan: Rc<PlanIr>,
  point_fast: Option<Rc<PointSelectFastPlan>>,
  point_update: Option<Rc<PointUpdateFastPlan>>,
}

#[derive(Debug, Clone)]
struct CachedPlanEntry {
  trimmed_sql: Rc<str>,
  plan: Rc<PlanIr>,
  point_fast: Option<Rc<PointSelectFastPlan>>,
  point_update: Option<Rc<PointUpdateFastPlan>>,
  col_name_li: Rc<Vec<String>>,
  col_ty_li: Rc<Vec<SqlType>>,
  col_tymod_li: Rc<Vec<i32>>,
  inferred_param_li: Rc<Vec<u32>>,
  can_fast_exec: bool,
}

/// One parsed prepared statement.
#[derive(Debug, Clone)]
struct Prepared {
  trimmed_sql: Rc<str>,
  can_fast_exec: bool,
  /// Whether the statement reads cluster state that `pg_stat_activity` caches.
  needs_cluster_view: bool,
  param_oid_li: Rc<Vec<u32>>,
  col_name_li: Rc<Vec<String>>,
  col_ty_li: Rc<Vec<SqlType>>,
  col_tymod_li: Rc<Vec<i32>>,
  cached_plan: Option<CachedPlan>,
}

/// One bound portal.
struct Portal<B: KvClient = TiKvClient> {
  stmt: String,
  param_format_li: Vec<FormatCode>,
  param_buf: Vec<u8>,
  param_span_li: Vec<Option<(u32, u32)>>,
  result_format_li: Vec<FormatCode>,
  row_off: usize,
  /// Active incremental query stream when pulling batches via `pull_portal`.
  stream: Option<PortalStream<B>>,
  /// Materialized result batch of the latest `Execute`.
  cache: Option<PortalCache>,
}

impl<B: KvClient> Default for Portal<B> {
  fn default() -> Self {
    Self {
      stmt: String::new(),
      param_format_li: Vec::new(),
      param_buf: Vec::new(),
      param_span_li: Vec::new(),
      result_format_li: Vec::new(),
      row_off: 0,
      stream: None,
      cache: None,
    }
  }
}

/// Null cell marker inside [`PortalCache::flat_span_li`].
const FLAT_NULL_START: u32 = u32::MAX;

/// Materialized output of one portal or multi-statement execution.
#[derive(Debug, Clone, Default)]
struct PortalCache {
  col_name_li: Vec<String>,
  col_ty_li: Vec<SqlType>,
  col_tymod_li: Vec<i32>,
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
        .with_type_mod(out.col_tymod_li.get(i).copied().unwrap_or(-1))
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
        let field_li: Vec<Option<&[u8]>> = out.flat_span_li[base..base + col_cnt]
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
        Cow::Owned(field_li)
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

struct PlanRunReq<'a> {
  sql: &'a str,
  plan: Rc<PlanIr>,
  /// Resolved direct point-select executor, when the plan matches its shape.
  point_fast: Option<Rc<PointSelectFastPlan>>,
  /// Resolved direct point-update executor, when the plan matches its shape.
  point_update: Option<Rc<PointUpdateFastPlan>>,
  col_name_li: Option<Rc<Vec<String>>>,
  col_ty_li: Option<Rc<Vec<SqlType>>>,
  col_tymod_li: Option<Rc<Vec<i32>>>,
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

/// Buffered `COPY FROM STDIN` input and its target statement.
struct CopyInState {
  /// Statement, wire format and column count of the open copy.
  payload: CopyInPayload,
  /// Incremental decoder of the incoming `CopyData` payloads.
  decoder: copy_stream::CopyInDecoder,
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
  /// Column type modifiers of the cursor query.
  col_tymod_li: Vec<i32>,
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
pub struct EmbedSqlSession<B: KvClient = TiKvClient> {
  engine: Rc<EngineCtx<B>>,
  auth: SessionIdentity,
  /// Immutable login identity restored by `RESET ROLE` and `session_user`.
  login_auth: SessionIdentity,
  /// Row-level security bypass privilege of the login role.
  login_bypass_rls: bool,
  /// PostgreSQL row-level security bypass privilege of the effective role.
  bypass_rls: bool,
  session_timeout: TimeoutCfg,
  txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  txn_start: Option<Instant>,
  /// Wall-clock timestamp fixed for the current statement, in microseconds.
  stmt_now_micro: i64,
  txn_state: TransactionStatus,
  /// Whether the open transaction belongs to a client `BEGIN` block.
  ///
  /// Extended-protocol `Sync` only closes the current pipeline for such a
  /// transaction; an implicit pipeline batch, by contrast, is committed or
  /// rolled back by that same `Sync`.
  explicit_txn: bool,
  /// Suppresses dispatch auto-commits while a PL routine flushes its queued
  /// DDL statements, so the whole routine commits or rolls back as one unit.
  defer_autocommit: bool,
  /// Whether the last autocommit statement hit the schema fence.
  ///
  /// An idle session reloads the catalog and replays the statement once; an
  /// explicit transaction keeps the original `40001` error.
  pub(super) stale_schema_hit: bool,
  guc: HashMap<String, String>,
  prepared: HashMap<String, Prepared>,
  portal: HashMap<String, Portal<B>>,
  /// Portal whose execution is currently driving the session, if any.
  active_portal: RefCell<Option<String>>,
  cursor: HashMap<String, SqlCursor>,
  epoch: u64,
  cached_epoch: u64,
  cached_catalog: Option<Rc<EmbedCatalog>>,
  plan_cache_epoch: u64,
  plan_cache: Option<SharedPlanCache<CachedPlanEntry>>,
  col_name_li: Vec<String>,
  col_ty_li: Vec<SqlType>,
  col_tymod_li: Vec<i32>,
  col_fmt_li: Vec<FormatCode>,
  out_row_li: Vec<Vec<Option<Vec<u8>>>>,
  out_flat_buf: Vec<u8>,
  out_flat_span_li: Vec<(u32, u32)>,
  out_flat_row_cnt: usize,
  out_flat_col_cnt: usize,
  out_tag: String,
  out_copy: Option<CopyOutPayload>,
  out_copy_in: Option<CopyInPayload>,
  /// Active `COPY TO STDOUT` cursor pulled by the server.
  copy_out_stream: Option<copy_stream::CopyOutStream<B>>,
  copy_in_state: Option<CopyInState>,
  out_suspended: bool,
  /// Outputs of the statements completed by the current simple query.
  multi_out: Vec<MultiOut>,
  /// Worker sink forwarding billing slices to the Infra core.
  usage_sink: Option<UsageSink>,
  usage: UsageAccumulator,
  window_start_ms: u64,
  /// Last per-session usage flush, used to throttle the sink send.
  last_usage_flush: Instant,
  /// Statements since the last wall-clock read of the usage gate.
  usage_check_cnt: u64,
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
  /// HNSW graph mutations staged until the current transaction commits.
  hnsw_pending: Rc<RefCell<HnswBuffer>>,
  /// Per-session sequence state isolating `eval_depth`, replay buffers, and `currval`.
  pub(super) sequence: Rc<RefCell<SequenceState>>,
  /// Session state saved by `SET LOCAL`, restored when the transaction ends.
  local_guc_undo_li: Vec<LocalGucUndo>,
  /// Undo-log length at each open savepoint, keyed by savepoint name.
  guc_savepoint_li: Vec<(String, usize)>,
  /// Transaction-scoped plugin undo log, present only inside `BEGIN`.
  plugin_txn: Option<Rc<RefCell<PluginTxnState>>>,
  /// Registry/database-view undo marks of each open plugin savepoint.
  plugin_savepoint_li: Vec<(String, usize)>,
  /// Routine definitions staged until the current transaction commits.
  pending_routine_li: Vec<PendingRoutine>,
  /// Pending-routine length at each open savepoint, keyed by savepoint name.
  routine_savepoint_li: Vec<(String, usize)>,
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
  /// Previous effective role and its row-security bypass privilege.
  Role(Box<SessionIdentity>, bool),
}

/// One `CREATE FUNCTION` / `CREATE PROCEDURE` staged for commit.
struct PendingRoutine {
  /// Original statement text, recompiled when the transaction commits.
  text: String,
  /// Canonical routine signature.
  sig_text: String,
  /// Schema name resolved from creation SQL or session `search_path`.
  schema_name: String,
  /// Schema owning the routine.
  schema_id: SchemaId,
  /// Catalog identity persisted by another node, reused when replacing.
  live_object_id: Option<u64>,
  /// Creator role captured when the definition was staged.
  ///
  /// A later `SET ROLE` in the same transaction must not transfer ownership.
  owner_role_id: RoleId,
}

impl<B: KvClient> Drop for EmbedSqlSession<B> {
  fn drop(&mut self) {
    self.rollback_plugin_in_memory();
    // A throttled statement may leave a billing delta pending; report it before
    // the session leaves the worker.
    let _ = self.take_usage(self.engine.node_id.get());
    self.engine.tier2.drop_session(self.tier2_id);
    let pid = u32::try_from(self.advisory_session()).unwrap_or(0);
    self.engine.unregister_session(pid);
    let advisory = Rc::clone(&self.engine.advisory);
    let wake = Rc::clone(&self.engine.lock_wake);
    let tenant = self.auth.tenant_id;
    let db = self.auth.db_id;
    let session = self.advisory_session();
    // Clear the local counts synchronously so a reconnecting client cannot
    // observe the disconnected session's leases; the durable rows are flushed
    // before the next advisory operation or on the reactor that owns this
    // session.
    advisory.stage_release_all(tenant.get(), db.get(), session);
    if try_current_driver().is_some() {
      spawn_local(async move {
        let _ = advisory.flush_pending(TimeoutBudget::empty()).await;
        wake.signal();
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

// Submodules split from this facade by responsibility.
mod copy;
mod copy_stream;
mod cursor_exec;
mod diag;
mod dispatch;
mod format;
mod guc;
mod maintenance;
mod notify;
mod output;
mod param;
mod plan_cache;
mod plan_run;
mod plugin;
mod portal_exec;
mod prelude;
mod retry;
mod session;
mod simple_exec;
mod spi;
mod sql_type;
mod text;
mod tier2;
mod tier2_lit;
mod txn;

pub(crate) use self::{
  plugin::reconcile_plugin_undo,
  sql_type::{resolve_drop_arg_type, resolve_exact_type_and_elem, resolve_type_and_elem},
  text::clean_ident,
};

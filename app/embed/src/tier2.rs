//! Tier-2 engine state wired into embedded sessions.
//!
//! The module owns the process-local pieces the SQL front end needs above the
//! planner: compiled PL/pgSQL routines, trigger descriptors, partition
//! directories, row-security policies and the `LISTEN`/`NOTIFY` fan-out. Every
//! map is a per-core `RefCell`, so no lock or atomic reaches the session path.

use hio_sync::AbortSource;
mod invalidate;

use core::{
  cell::{Cell, RefCell},
  error::Error as CoreError,
  fmt,
  mem::take,
  str::from_utf8,
};
use std::{env, fs as std_fs, path::PathBuf, process, rc::Rc, thread, time::Instant};

use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId,
  TierPolicy, TimeoutBudget,
};
use anydb_catalog::{GeneratedKind, IndexMeta, TableMeta};
use anydb_exec::AutoIdCache;
use anydb_expr::FuncId;
use anydb_fts::{
  Result as GinResult,
  gin::{GinConfig, GinDocAlloc, GinDocKey, GinStore, GinWriteKey, ShardedGin},
};
use anydb_fts_core::{
  TsConfig, TsQuery, TsVector, parse_or_tokenize_vector, phraseto_tsquery, plainto_tsquery,
  to_tsquery, websearch_to_tsquery,
};
use anydb_index::{Handle, KvHnswIndex, VectorMetric};
use anydb_kv::KvBackend;
use anydb_parser::{
  AstArena, CreateObject, Expr, FunctionDef, Literal, Node, SetExpr, Stmt, parse as parse_pg,
};
use anydb_partition::{
  PartBound, PartValue, Partition, PartitionDirectory, PartitionMeta, PartitionScheme,
  PartitionStrategy, SchemeCfg,
};
use anydb_pg_binder::rls::{Cmd as RlsCmd, RlsPlan, RlsPlanner, RlsPolicy, RlsRequest, RlsRow};
use anydb_pg_err::OidMap;
use anydb_pg_server::notify::Notification;
use anydb_plpgsql::{
  CallCfg, CallResult, CompiledFunction, Error, NoticeLevel, PlSqlHost, Record, RetKind,
  compile_do_block, invoke, invoke_trigger,
};
use anydb_plugin_spi::{PluginFuncDef, PluginVolatility};
use anydb_sql_dialect::PgDialect;
use anydb_trigger::{
  DEFAULT_MAX_STACK_DEPTH, Enable, EngineError, Error as TriggerError, Event, EventSet,
  HostFailure, IndexEntry, Level, ReplRole, RowAction, RowImage, RowView, SpillHandle, StackGuard,
  Timing, TransitionCapture, TransitionName, TransitionSpill, TransitionTable, TriggerHost,
  TriggerMeta, TriggerRunner, TriggerSet,
};
use hio::fs as hio_fs;
use hio_sync::{AbortToken, Notify};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};
use itoa::Buffer as ItoaBuffer;

use crate::{
  catalog_store::LoadedCatalog,
  engine::{EngineCtx, SequenceEvalGuard},
  pl_host::PlSessionHost,
  sql::{
    dml::coerce_for_column,
    resolve_type_and_elem,
    util::{parse_dollar_tag, pg_config_name, split_top_level},
  },
};

/// Messages raised by one `DO` block.
pub type NoticeList = Vec<(NoticeLevel, String)>;

/// Failure of a Tier-2 host operation.
#[derive(Debug)]
pub enum Tier2Error {
  /// A human-readable failure.
  Message(String),
  /// A synchronous `nextval` awaits a distributed reservation.
  ///
  /// The async trigger path reserves the value and reruns the failed phase;
  /// this variant never reaches a client diagnostic.
  SequenceRefill,
}

impl Tier2Error {
  /// Builds one message failure.
  pub(crate) fn message(message: impl Into<String>) -> Self {
    Self::Message(message.into())
  }

  /// Maps one PL/pgSQL failure, preserving the cooperative refill signal.
  pub(crate) fn from_pl(error: anydb_plpgsql::Error) -> Self {
    match error {
      Error::SequenceRefill => Self::SequenceRefill,
      other => Self::Message(other.to_string()),
    }
  }
}

impl fmt::Display for Tier2Error {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Message(message) => out.write_str(message),
      Self::SequenceRefill => out.write_str("sequence refill required"),
    }
  }
}

impl CoreError for Tier2Error {}

impl HostFailure for Tier2Error {
  fn sqlstate(&self) -> &'static str {
    "XX000"
  }
}

/// Target child partition selected by routing a tuple key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionRoute {
  /// Child partition table name.
  pub child_name: String,
  /// Child logical table identifier.
  pub table_id: u64,
  /// Child physical table identifier.
  pub phys_table_id: i64,
}

/// Registered declarative partition scheme and its child partitions.
struct PartitionEntry {
  dir: PartitionDirectory,
  tenant_id: u64,
  db_id: u64,
  root_table_id: u64,
  root_phys_table_id: i64,
  key_col_li: Vec<ColId>,
  strategy: PartitionStrategy,
  child_li: Vec<(String, PartitionMeta, PartBound)>,
}

/// Inverted `ShardedGin` index state for one indexed text column.
struct GinEntry {
  gin: Rc<ShardedGin>,
  col_id: ColId,
  phys_table_id: i64,
  tokenizer: TsConfig,
  /// Whether the column value is raw text tokenized by `tokenizer`.
  ///
  /// Expression indexes and plain text columns hold raw documents, while a
  /// stored `tsvector` column already holds a serialized vector to parse.
  expression: bool,
  index_name: String,
}

/// One GIN index selected for an upsert and the text it indexes.
struct GinTextEntry {
  /// Index operator.
  gin: Rc<ShardedGin>,
  /// Tokenizer of the indexed column.
  tokenizer: TsConfig,
  /// Whether the column value is raw text.
  expression: bool,
  /// Captured column value.
  text: String,
}

/// Snapshot of one declarative partition scheme.
pub(crate) struct PartEntrySnapshot {
  pub parent: String,
  pub root_table_id: u64,
  pub root_phys_table_id: i64,
  pub key_col_li: Vec<ColId>,
  pub strategy: PartitionStrategy,
  pub schema_epoch: u64,
  pub child_li: Vec<(String, PartitionMeta, PartBound)>,
}

/// Snapshot of one registered GIN index definition.
pub(crate) struct GinEntrySnapshot {
  pub table_id: u64,
  pub index_id: u64,
  pub phys_table_id: i64,
  pub col_id: ColId,
  pub tokenizer: TsConfig,
  pub index_name: String,
}

/// Snapshot of one registered HNSW index definition.
pub(crate) struct HnswEntrySnapshot {
  pub table_id: u64,
  pub index_id: u64,
  pub phys_table_id: i64,
  pub scope_id: Option<ScopeId>,
  pub col_id: ColId,
  pub metric: VectorMetric,
  pub index_name: String,
}

/// Argument type pair `(base_type, optional_array_element_type)` in routine signatures.
pub(crate) type SigArgTy = (SqlType, Option<SqlType>);

/// Canonical overload key `(schema, name, arg_ty_li)` for user routines.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FuncSigKey {
  /// Lower-case schema name (default `"public"`).
  pub schema: String,
  /// Lower-case routine name.
  pub name: String,
  /// Argument `(SqlType, element_type)` pairs.
  pub arg_ty_li: Vec<SigArgTy>,
}

impl FuncSigKey {
  /// Canonical string representation used for `func_src_map` and runtime dispatch.
  pub fn sig_text(&self) -> String {
    let mut out = String::with_capacity(self.schema.len() + self.name.len() + 16);
    out.push_str(&self.schema);
    out.push('.');
    out.push_str(&self.name);
    out.push('(');
    for (idx, (ty, elem)) in self.arg_ty_li.iter().enumerate() {
      if idx != 0 {
        out.push(',');
      }
      if *ty == SqlType::AnyArray
        && let Some(elem_ty) = elem
      {
        out.push_str(elem_ty.name());
        out.push_str("[]");
      } else {
        out.push_str(ty.name());
      }
    }
    out.push(')');
    out
  }
}

/// Maps `(SqlType, Option<elem>)` to the PostgreSQL `pg_type.oid`, preserving typed arrays.
pub(crate) fn type_pg_oid(ty: SqlType, elem: Option<SqlType>) -> u32 {
  if ty == SqlType::AnyArray {
    elem
      .and_then(OidMap::array_oid)
      .unwrap_or_else(|| OidMap::oid(ty))
      .0
  } else {
    OidMap::oid(ty).0
  }
}

/// One registered `LANGUAGE sql` routine.
#[derive(Debug, Clone)]
pub struct SqlRoutine {
  /// Lower-case schema name (default `"public"`).
  pub schema: String,
  /// Lower-case function name.
  pub name: String,
  /// Argument names used by named-parameter substitution.
  pub arg_name_li: Vec<String>,
  /// Declared argument types.
  pub arg_ty_li: Vec<SqlType>,
  /// Element types when an argument is `SqlType::AnyArray`.
  pub arg_elem_ty_li: Vec<Option<SqlType>>,
  /// Declared result type.
  pub ret_ty: SqlType,
  /// Element type when result is `SqlType::AnyArray`.
  pub ret_elem_ty: Option<SqlType>,
  /// Multi-column output schema for `RETURNS TABLE(...)`.
  pub out_col_li: Vec<(String, SqlType)>,
  /// Whether `RETURNS SETOF` or `RETURNS TABLE` was declared.
  pub returns_set: bool,
  /// PostgreSQL `STRICT` (`RETURNS NULL ON NULL INPUT`).
  pub strict: bool,
  /// Volatility marker (`'i'`, `'s'`, `'v'`).
  pub volatile: char,
  /// Raw SQL body from `CREATE FUNCTION ... AS ...`.
  pub body: String,
  /// Normalized SQL body using `$1..$N` positional parameters.
  pub exec_body: String,
  /// Original `CREATE FUNCTION` text.
  pub src: String,
}

impl SqlRoutine {
  /// Normalized overload signature key.
  pub fn sig_key(&self) -> FuncSigKey {
    let arg_ty_li = self
      .arg_ty_li
      .iter()
      .copied()
      .enumerate()
      .map(|(idx, ty)| (ty, self.arg_elem_ty_li.get(idx).copied().flatten()))
      .collect();
    FuncSigKey {
      schema: self.schema.clone(),
      name: self.name.clone(),
      arg_ty_li,
    }
  }

  /// Canonical signature string.
  pub fn sig_text(&self) -> String {
    self.sig_key().sig_text()
  }

  /// Unique runtime dispatch key stored in `PlanIr` and `PluginRegistry`.
  pub fn runtime_key(&self) -> String {
    format!("__sql_udf:{}", self.sig_text())
  }

  /// PostgreSQL `pg_type.oid` list for arguments, preserving typed arrays.
  pub fn pg_arg_oid_li(&self) -> Vec<u32> {
    self
      .arg_ty_li
      .iter()
      .copied()
      .enumerate()
      .map(|(idx, ty)| type_pg_oid(ty, self.arg_elem_ty_li.get(idx).copied().flatten()))
      .collect()
  }

  /// PostgreSQL `pg_type.oid` for return type, preserving typed arrays.
  pub fn pg_ret_oid(&self) -> u32 {
    type_pg_oid(self.ret_ty, self.ret_elem_ty)
  }

  /// Converts metadata into a [`PluginFuncDef`] for binder resolution.
  pub fn to_plugin_def(&self) -> PluginFuncDef {
    let vol = match self.volatile {
      'i' => PluginVolatility::Immutable,
      's' => PluginVolatility::Stable,
      _ => PluginVolatility::Volatile,
    };
    let mut def = if self.returns_set {
      PluginFuncDef::set_fn(
        self.runtime_key(),
        self.arg_ty_li.clone(),
        self.ret_ty,
        |_, _| Ok(Vec::new()),
      )
      .with_out_col_li(self.out_col_li.clone())
    } else {
      PluginFuncDef::scalar_fn(
        self.runtime_key(),
        self.arg_ty_li.clone(),
        self.ret_ty,
        |_, _| Ok(OwnedDatum::Null),
      )
    };
    def = def.with_strict(self.strict).with_volatility(vol);
    def
  }
}

type GinKey = (u64, u64);

/// `(tenant, database, object name)` key of one Tier-2 object.
type ScopeKey = (TenantId, DatabaseId, String);
/// Compiled PL/pgSQL routines keyed by routine name.
type FuncMap = HashMap<ScopeKey, CompiledFunction>;
/// Raw routine definitions keyed by canonical signature.
type FuncSrcMap = HashMap<ScopeKey, String>;
/// SQL-language routines keyed by `(tenant, database, signature)`.
type SqlFuncMap = HashMap<(TenantId, DatabaseId, FuncSigKey), SqlRoutine>;
/// Persisted `(schema, object)` locators keyed by routine signature.
type RoutineMetaMap = HashMap<ScopeKey, (SchemaId, u64)>;
/// Catalog object identifiers keyed by `(table_id, lower_name)`.
type ObjectIdMap = HashMap<(u64, String), u64>;
/// Declarative partition schemes keyed by parent table.
type PartMap = HashMap<ScopeKey, PartitionEntry>;

/// Arguments for firing statement-level triggers with an external [`PlSessionHost`].
pub(crate) struct StmtTriggerReq<'a> {
  pub table_id: u64,
  pub meta: &'a TableMeta,
  pub event: Event,
  pub timing: Timing,
  pub host: &'a mut PlSessionHost,
  pub capture: Option<&'a mut TransitionCapture>,
  pub spill: &'a mut HioSpill,
  pub engine: &'a EngineCtx,
  pub budget: TimeoutBudget,
  pub abort: &'a AbortToken,
}

/// Arguments for firing `BEFORE` row triggers.
pub(crate) struct BeforeRowReq<'a> {
  pub table_id: u64,
  pub meta: &'a TableMeta,
  pub event: Event,
  pub old: Option<&'a RowImage>,
  pub new: RowImage,
  pub target_col_li: &'a [ColId],
  pub host: &'a mut PlSessionHost,
  pub engine: &'a EngineCtx,
  pub budget: TimeoutBudget,
  pub abort: &'a AbortToken,
}

/// Arguments for firing `AFTER` row triggers.
pub(crate) struct AfterRowReq<'a> {
  pub table_id: u64,
  pub meta: &'a TableMeta,
  pub event: Event,
  pub old: Option<&'a RowImage>,
  pub new: Option<&'a RowImage>,
  pub target_col_li: &'a [ColId],
  pub host: &'a mut PlSessionHost,
  pub capture: Option<&'a mut TransitionCapture>,
  pub spill: &'a mut HioSpill,
  pub engine: &'a EngineCtx,
  pub budget: TimeoutBudget,
  pub abort: &'a AbortToken,
}

/// One statement-trigger phase invocation.
struct StatementFire<'a> {
  set: &'a TriggerSet,
  meta: &'a TableMeta,
  event: Event,
  timing: Timing,
  host: &'a mut PlSessionHost,
  capture: Option<&'a TransitionCapture>,
  spill: &'a mut HioSpill,
  abort: &'a AbortToken,
  budget: TimeoutBudget,
}

/// Root relation of one declarative partition scheme.
#[derive(Clone, Copy)]
pub struct PartitionRoot<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Parent relation name.
  pub table: &'a str,
  /// Logical id of the parent relation.
  pub root_table_id: u64,
  /// Physical id of the parent relation.
  pub root_phys_table_id: i64,
}

/// One child partition attached to a declarative scheme.
pub struct PartitionChild {
  /// Child relation name.
  pub name: String,
  /// Logical id of the child relation.
  pub table_id: u64,
  /// Physical id of the child relation.
  pub phys_table_id: i64,
  /// Partition bound of the child.
  pub bound: PartBound,
}

/// Pre-built KV HNSW index registration.
pub(crate) struct HnswBuiltReq {
  /// Owning table id.
  pub table_id: u64,
  /// Owning index id.
  pub index_id: u64,
  /// Indexed column.
  pub col_id: ColId,
  /// Distance metric.
  pub metric: VectorMetric,
  /// Index name.
  pub index_name: String,
  /// Built index instance.
  pub index: KvHnswIndex<KvBackend>,
}

/// One GIN index lookup.
pub struct GinSearchReq<'a> {
  /// Owning table id.
  pub table_id: u64,
  /// Indexed column.
  pub col_id: ColId,
  /// Optional text-search configuration required by the caller.
  pub cfg: Option<TsConfig>,
  /// Parsed text-search query.
  pub query: &'a TsQuery,
  /// Statement timeout budget.
  pub budget: TimeoutBudget,
}

/// Process-local Tier-2 state owned by one engine core.
#[derive(Default)]
pub struct Tier2State {
  /// Next session identifier handed to a new login.
  next_session: Cell<u64>,
  /// Listener sets and pending deliveries, keyed by session identifier.
  session_map: RefCell<HashMap<u64, SessionTier2>>,
  /// Compiled PL/pgSQL routines, keyed by `(tenant, database, lower-case name)`.
  func_map: RefCell<FuncMap>,
  /// Raw SQL definitions of compiled routines, keyed by
  /// `(tenant, database, canonical signature string)`.
  func_src_map: RefCell<FuncSrcMap>,
  /// Registered `LANGUAGE sql` routines, keyed by
  /// `(tenant, database, schema, name, arg_ty_li)`.
  sql_func_map: RefCell<SqlFuncMap>,
  /// Trigger descriptors of one table, keyed by logical table id.
  trigger_map: RefCell<HashMap<u64, Vec<TriggerMeta>>>,
  /// Object identifiers of persisted triggers, keyed by `(table_id, lower_name)`.
  trigger_id_map: RefCell<ObjectIdMap>,
  /// Row-security policies of one table.
  policy_map: RefCell<HashMap<u64, Vec<RlsPolicy>>>,
  /// Object identifiers of persisted policies, keyed by `(table_id, lower_name)`.
  policy_id_map: RefCell<ObjectIdMap>,
  /// Persisted `(schema_id, object_id)` of registered routines, keyed by
  /// `(tenant_id, db_id, sig_text)`.
  routine_meta_map: RefCell<RoutineMetaMap>,
  /// Declarative partition schemes keyed by
  /// `(tenant_id, db_id, lower-case parent table name)`.
  part_map: Rc<RefCell<PartMap>>,
  /// Sharded GIN indexes keyed by `(table_id, index_id)`.
  gin_map: Rc<RefCell<HashMap<GinKey, GinEntry>>>,
  /// KV-backed HNSW vector indexes keyed by `(table_id, index_id)`.
  hnsw_map: Rc<RefCell<HashMap<GinKey, HnswEntry>>>,
  /// Commit timestamp of the newest GIN mutation applied at commit.
  gin_applied_ts: Rc<Cell<u64>>,
  /// Commit boundaries whose GIN mutations are still being applied.
  gin_inflight_li: Rc<RefCell<Vec<GinInflight>>>,
  /// Set when an in-flight commit lost its timestamp to cancellation.
  gin_stale: Rc<Cell<bool>>,
  /// Next registration token handed to an in-flight commit.
  next_gin_inflight_token: Cell<u64>,
}

/// One `(tenant, database, channel)` listener key.
type ListenKey = (TenantId, DatabaseId, Box<str>);
/// Listener set of one session.
type ListenSet = HashSet<ListenKey>;

/// One commit whose GIN mutations are not applied yet.
struct GinInflight {
  /// Registration token owned by the commit guard.
  token: u64,
  /// Transaction start timestamp, a strict lower bound of the commit timestamp.
  start_ts: u64,
}

/// RAII registration of a commit whose GIN mutations are still being applied.
///
/// The registration is armed before the KV commit suspends and released only
/// after the staged mutations reach `gin_map`. A failed commit calls
/// [`Self::abort`]; dropping an unresolved registration means the commit task
/// was cancelled with an unknown outcome, so residual elision stays disabled
/// conservatively.
#[must_use = "the guard must outlive the KV commit window"]
pub(crate) struct GinInflightGuard {
  /// Applied watermark shared with [`Tier2State`].
  applied_ts: Rc<Cell<u64>>,
  /// In-flight list shared with [`Tier2State`].
  inflight_li: Rc<RefCell<Vec<GinInflight>>>,
  /// Stale marker shared with [`Tier2State`].
  stale: Rc<Cell<bool>>,
  /// Registration token to remove.
  token: u64,
  /// Whether the registration was explicitly resolved.
  resolved: bool,
}

impl GinInflightGuard {
  /// Removes the registration and advances the applied watermark.
  pub(crate) fn finish(mut self, commit_ts: u64) {
    self.remove();
    if commit_ts > self.applied_ts.get() {
      self.applied_ts.set(commit_ts);
    }
    self.resolved = true;
  }

  /// Removes the registration after `commit()` reports a failure.
  ///
  /// The caller discards the staged mutations, matching the rollback semantics
  /// a failed commit has always had.
  pub(crate) fn abort(mut self) {
    self.remove();
    self.resolved = true;
  }

  /// Removes this registration from the in-flight list.
  fn remove(&self) {
    let mut inflight_li = self.inflight_li.borrow_mut();
    if let Some(pos) = inflight_li
      .iter()
      .position(|entry| entry.token == self.token)
    {
      inflight_li.swap_remove(pos);
    }
  }
}

impl Drop for GinInflightGuard {
  fn drop(&mut self) {
    if !self.resolved {
      // The KV commit may have become durable before cancellation, so the
      // index can no longer be trusted for residual elision.
      self.stale.set(true);
      self.remove();
    }
  }
}

/// One staged GIN mutation applied after its SQL transaction commits.
pub(crate) enum GinOp {
  /// Index or replace the raw text of one indexed document.
  Upsert {
    /// Parent logical table identifier.
    table_id: u64,
    /// Row handle.
    handle: Handle,
    /// Indexed column values captured at statement time.
    text_li: Vec<(ColId, String)>,
  },
  /// Remove one document from every GIN index of a table.
  Delete {
    /// Parent logical table identifier.
    table_id: u64,
    /// Row handle.
    handle: Handle,
  },
}

/// Transaction-local GIN mutations discarded on rollback and applied on commit.
#[derive(Default)]
pub(crate) struct GinPending {
  /// Mutations in statement order.
  op_li: Vec<GinOp>,
  /// Savepoint name and operation length at creation.
  savepoint_li: Vec<(String, usize)>,
}

impl GinPending {
  /// Captures the indexed text of one row without touching the shared index.
  pub(crate) fn stage_upsert(
    &mut self,
    tier2: &Tier2State,
    table_id: u64,
    handle: &Handle,
    row: &[OwnedDatum],
    col_pos_li: &[(ColId, usize)],
  ) {
    let col_li = tier2.gin_col_id_li(table_id);
    if col_li.is_empty() {
      return;
    }
    let mut text_li = Vec::with_capacity(col_li.len());
    for (col_id, ord) in col_pos_li {
      if !col_li.contains(col_id) {
        continue;
      }
      if let Some(OwnedDatum::Text(text)) = row.get(*ord) {
        text_li.push((*col_id, text.to_string()));
      }
    }
    if !text_li.is_empty() {
      self.op_li.push(GinOp::Upsert {
        table_id,
        handle: handle.clone(),
        text_li,
      });
    }
  }

  /// Stages removal of one document handle from every GIN index of a table.
  pub(crate) fn stage_delete(&mut self, tier2: &Tier2State, table_id: u64, handle: &Handle) {
    if tier2.has_gin(table_id) {
      self.op_li.push(GinOp::Delete {
        table_id,
        handle: handle.clone(),
      });
    }
  }

  /// Records a savepoint at the current mutation length.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self
      .savepoint_li
      .push((String::from(name), self.op_li.len()));
  }

  /// Releases a savepoint and every nested savepoint, keeping their mutations.
  pub(crate) fn release(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      self.savepoint_li.truncate(idx);
    }
  }

  /// Discards mutations staged after the named savepoint.
  pub(crate) fn rollback_to(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      let (_, len) = self.savepoint_li[idx].clone();
      self.op_li.truncate(len);
      self.savepoint_li.truncate(idx + 1);
    }
  }

  /// Whether no mutation is staged.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.op_li.is_empty()
  }

  /// Drops every pending mutation without applying it.
  pub(crate) fn clear(&mut self) {
    self.op_li.clear();
    self.savepoint_li.clear();
  }

  /// Takes every pending mutation, leaving the buffer empty.
  pub(crate) fn take(&mut self) -> Vec<GinOp> {
    self.savepoint_li.clear();
    take(&mut self.op_li)
  }
}

/// Document-number context of one GIN write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GinWriteCtx {
  /// Tenant owning the document sequence.
  pub tenant_id: TenantId,
  /// Database owning the document sequence.
  pub db_id: DatabaseId,
  /// Wall-clock millisecond passed to the adaptive allocator.
  pub now_ms: u64,
  /// Statement budget bounding the sequence refill and index writes.
  pub budget: TimeoutBudget,
}

/// Adapts the core auto-increment cache to the GIN document sequence.
pub(crate) struct GinDocAllocator<'a>(&'a AutoIdCache);

impl<'a> GinDocAllocator<'a> {
  /// Binds the adapter to one per-core cache.
  #[inline]
  pub(crate) fn new(cache: &'a AutoIdCache) -> Self {
    Self(cache)
  }
}

impl GinDocAlloc for GinDocAllocator<'_> {
  async fn next_doc_id(
    &self,
    key: GinDocKey,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> GinResult<u64> {
    let AutoIdCache::TiKv(cache) = self.0;
    GinDocAlloc::next_doc_id(cache, key, now_ms, budget).await
  }
}

/// Registered KV HNSW vector index runtime entry.
struct HnswEntry {
  index: KvHnswIndex<KvBackend>,
  col_id: ColId,
  metric: VectorMetric,
  index_name: String,
}

/// Descriptor for registering a named Sharded GIN index.
pub(crate) struct GinSpec {
  /// Parent logical table identifier.
  pub table_id: u64,
  /// Index identifier.
  pub index_id: u64,
  /// Physical table identifier.
  pub phys_table_id: i64,
  /// Indexed column identifier.
  pub col_id: ColId,
  /// Tokenizer configuration.
  pub tokenizer: TsConfig,
  /// Whether the column value is raw text tokenized by `tokenizer`.
  pub expression: bool,
  /// Index name for `DROP INDEX`.
  pub index_name: String,
}

impl Tier2State {
  /// Clones lightweight handle sharing partition schemes and GIN indexes for replication workers.
  pub fn clone_repl_handle(&self) -> Self {
    Self {
      part_map: Rc::clone(&self.part_map),
      gin_map: Rc::clone(&self.gin_map),
      ..Self::default()
    }
  }
}

/// Notification state of one session.
struct SessionTier2 {
  /// Channels this session listens on, scoped by `(tenant, database)`.
  listen: ListenSet,
  /// Notifications delivered but not yet consumed: `(pid, channel, payload)`.
  pending: Vec<(u32, LocalHipStr<'static>, LocalHipStr<'static>)>,
  /// Event-driven wake handle observed by the session's notification waiter.
  wake: Rc<Notify>,
}

impl Default for SessionTier2 {
  fn default() -> Self {
    Self {
      listen: HashSet::default(),
      pending: Vec::new(),
      wake: Rc::new(Notify::new()),
    }
  }
}

impl Tier2State {
  /// Creates empty Tier-2 state.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Allocates a session identifier.
  pub fn new_session(&self) -> u64 {
    let id = self.next_session.get();
    self.next_session.set(id.saturating_add(1));
    self
      .session_map
      .borrow_mut()
      .insert(id, SessionTier2::default());
    id
  }

  /// Releases every Tier-2 resource of one session.
  ///
  /// Removing the entry drops its listener set and queued notifications, so a
  /// session that ends its connection leaves no fan-out state behind.
  pub fn drop_session(&self, session: u64) {
    self.session_map.borrow_mut().remove(&session);
  }

  /// Evicts every Tier-2 entry owned by one `(tenant, database)` pair.
  ///
  /// `DROP DATABASE` removes the stored rows first; this clears the compiled
  /// routine and partition caches so a recreated database with the same name
  /// never observes stale in-memory definitions.
  pub fn drop_db_state(&self, tenant_id: TenantId, db_id: DatabaseId) {
    self
      .func_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == tenant_id && *db == db_id));
    self
      .func_src_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == tenant_id && *db == db_id));
    self
      .sql_func_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == tenant_id && *db == db_id));
    self
      .routine_meta_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == tenant_id && *db == db_id));
    self
      .part_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == tenant_id && *db == db_id));
  }

  /// Number of live sessions with Tier-2 state.
  #[inline]
  pub fn session_cnt(&self) -> usize {
    self.session_map.borrow().len()
  }

  /// Subscribes one session to `channel`.
  ///
  /// # Errors
  ///
  /// Rejects an empty or overlong channel name.
  pub fn listen(
    &self,
    session: u64,
    tenant: TenantId,
    db: DatabaseId,
    channel: &str,
  ) -> Result<(), String> {
    Notification::validate_channel(channel).map_err(|err| err.to_string())?;
    let mut map = self.session_map.borrow_mut();
    let state = map.entry(session).or_default();
    state.listen.insert((tenant, db, channel.into()));
    Ok(())
  }

  /// Removes one subscription, or every subscription for `None`.
  ///
  /// # Errors
  ///
  /// Rejects an invalid channel name.
  pub fn unlisten(
    &self,
    session: u64,
    tenant: TenantId,
    db: DatabaseId,
    channel: Option<&str>,
  ) -> Result<(), String> {
    let mut map = self.session_map.borrow_mut();
    let state = map.entry(session).or_default();
    match channel {
      Some(channel) => {
        Notification::validate_channel(channel).map_err(|err| err.to_string())?;
        state.listen.remove(&(tenant, db, channel.into()));
      }
      None => state
        .listen
        .retain(|(listen_tenant, listen_db, _)| *listen_tenant != tenant || *listen_db != db),
    }
    Ok(())
  }

  /// Fans committed notifications of `(tenant, db)` out to matching listeners.
  ///
  /// A session listening on the same channel name in a different tenant or
  /// database never receives the row.
  pub fn deliver_from(
    &self,
    pid: u32,
    tenant: TenantId,
    db: DatabaseId,
    notification_li: &[Notification],
  ) {
    if notification_li.is_empty() {
      return;
    }
    let mut map = self.session_map.borrow_mut();
    for state in map.values_mut() {
      for notification in notification_li {
        if state
          .listen
          .iter()
          .any(|(listen_tenant, listen_db, listen_channel)| {
            *listen_tenant == tenant
              && *listen_db == db
              && listen_channel.as_ref() == notification.channel()
          })
        {
          state.pending.push((
            pid,
            LocalHipStr::from(notification.channel().to_owned()),
            LocalHipStr::from(notification.payload().to_owned()),
          ));
          state.wake.notify_one();
        }
      }
    }
  }

  /// Whether one session listens on at least one channel.
  pub fn is_listening(&self, session: u64) -> bool {
    self
      .session_map
      .borrow()
      .get(&session)
      .is_some_and(|state| !state.listen.is_empty())
  }

  /// Returns the event-driven wake handle of one session.
  pub fn wake_handle(&self, session: u64) -> Rc<Notify> {
    self
      .session_map
      .borrow()
      .get(&session)
      .map_or_else(|| Rc::new(Notify::new()), |state| Rc::clone(&state.wake))
  }

  /// Drains the notifications queued for one session.
  pub fn take_pending(
    &self,
    session: u64,
  ) -> Vec<(u32, LocalHipStr<'static>, LocalHipStr<'static>)> {
    let mut map = self.session_map.borrow_mut();
    map
      .get_mut(&session)
      .map(|state| take(&mut state.pending))
      .unwrap_or_default()
  }

  /// Compiles and registers one `CREATE FUNCTION` / `CREATE PROCEDURE`.
  ///
  /// `replace` mirrors `CREATE OR REPLACE`: an existing routine is overwritten
  /// instead of rejected.
  ///
  /// # Errors
  ///
  /// Returns the parse, compile or duplicate-name failure.
  pub fn register_function(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_function_inner(tenant_id, db_id, src, replace)
      .map(|(name, _)| name)
  }

  /// Compiles and registers one PL/pgSQL routine, returning its canonical `sig_text`.
  pub(crate) fn register_function_sig(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_function_inner(tenant_id, db_id, src, replace)
      .map(|(_, sig_text)| sig_text)
  }

  fn register_function_inner(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    replace: bool,
  ) -> Result<(String, String), String> {
    let compiled = anydb_plpgsql::compile_create(src).map_err(|err| err.to_string())?;
    let name = compiled.name.to_ascii_lowercase();
    let sig = pl_sig_key(&compiled);
    let sig_text = sig.sig_text();
    let mut map = self.func_map.borrow_mut();
    let mut sql_map = self.sql_func_map.borrow_mut();
    let sql_key = (tenant_id, db_id, sig.clone());
    let sql_collides = sql_map.contains_key(&sql_key);
    if !replace && (map.contains_key(&(tenant_id, db_id, name.clone())) || sql_collides) {
      return Err(format!("function \"{name}\" already exists"));
    }
    if sql_collides {
      sql_map.remove(&sql_key);
    }
    map.insert((tenant_id, db_id, name.clone()), compiled);
    self
      .func_src_map
      .borrow_mut()
      .insert((tenant_id, db_id, sig_text.clone()), src.to_owned());
    Ok((name, sig_text))
  }

  /// Registers one `LANGUAGE sql` routine.
  ///
  /// # Errors
  ///
  /// Returns the duplicate-signature failure when `replace` is false.
  pub fn register_sql_function(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    routine: SqlRoutine,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_sql_function_inner(tenant_id, db_id, routine, replace)
      .map(|(name, _)| name)
  }

  /// Registers one `LANGUAGE sql` routine and returns its canonical `sig_text`.
  pub(crate) fn register_sql_function_sig(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    routine: SqlRoutine,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_sql_function_inner(tenant_id, db_id, routine, replace)
      .map(|(_, sig_text)| sig_text)
  }

  fn register_sql_function_inner(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    routine: SqlRoutine,
    replace: bool,
  ) -> Result<(String, String), String> {
    let sig = routine.sig_key();
    let sig_text = sig.sig_text();
    let mut map = self.sql_func_map.borrow_mut();
    let mut pl_map = self.func_map.borrow_mut();
    let pl_key = pl_map
      .iter()
      .find(|((tid, db, _), func)| *tid == tenant_id && *db == db_id && pl_sig_key(func) == sig)
      .map(|(key, _)| key.clone());
    if !replace && (map.contains_key(&(tenant_id, db_id, sig.clone())) || pl_key.is_some()) {
      return Err(format!(
        "function \"{}\" already exists with same argument types",
        routine.name
      ));
    }
    if let Some(key) = pl_key {
      pl_map.remove(&key);
      self
        .func_src_map
        .borrow_mut()
        .remove(&(tenant_id, db_id, sig_text.clone()));
    }
    let name = routine.name.clone();
    self
      .func_src_map
      .borrow_mut()
      .insert((tenant_id, db_id, sig_text.clone()), routine.src.clone());
    map.insert((tenant_id, db_id, sig), routine);
    Ok((name, sig_text))
  }

  /// Returns a registered `LANGUAGE sql` routine matching `name` (preferring `public`).
  pub fn sql_function(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SqlRoutine> {
    let lower = name.to_ascii_lowercase();
    let map = self.sql_func_map.borrow();
    map
      .iter()
      .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
      .map(|(_, routine)| routine)
      .find(|r| r.name == lower && r.schema == "public")
      .or_else(|| {
        map
          .iter()
          .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
          .map(|(_, routine)| routine)
          .find(|r| r.name == lower)
      })
      .cloned()
  }

  /// Whether a `LANGUAGE sql` routine with `name` is registered in one database.
  pub fn has_sql_function(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    self
      .sql_func_map
      .borrow()
      .iter()
      .any(|((tid, db, _), routine)| *tid == tenant_id && *db == db_id && routine.name == lower)
  }

  /// Every `LANGUAGE sql` routine registered in one database.
  pub fn sql_function_li(&self, tenant_id: TenantId, db_id: DatabaseId) -> Vec<SqlRoutine> {
    self
      .sql_func_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
      .map(|(_, routine)| routine.clone())
      .collect()
  }

  /// Every PL/pgSQL routine registered in one database.
  pub fn pl_function_li(&self, tenant_id: TenantId, db_id: DatabaseId) -> Vec<CompiledFunction> {
    self
      .func_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
      .map(|(_, func)| func.clone())
      .collect()
  }

  /// Removes matching routines and returns their canonical `sig_text` values.
  pub fn drop_function_sig(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: Option<&[SigArgTy]>,
  ) -> Result<bool, String> {
    Ok(
      !self
        .drop_function_sig_li(tenant_id, db_id, schema, name, arg_ty_li)?
        .is_empty(),
    )
  }

  /// Lists every `sig_text` matching optional `schema`, `name`, and `arg_ty_li`
  /// without mutating the registry.
  pub(crate) fn matching_function_sig_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: Option<&[SigArgTy]>,
  ) -> Result<Vec<String>, String> {
    let lower_name = name.to_ascii_lowercase();
    let lower_schema = schema.map(str::to_ascii_lowercase);
    let mut out_li: Vec<String> = self
      .sql_func_map
      .borrow()
      .iter()
      .filter(|((tid, db, key), _)| {
        *tid == tenant_id
          && *db == db_id
          && key.name == lower_name
          && lower_schema.as_deref().is_none_or(|s| key.schema == s)
          && arg_ty_li.is_none_or(|args| sig_args_match(&key.arg_ty_li, args))
      })
      .map(|((_, _, key), _)| key.sig_text())
      .collect();
    for ((tid, db, _), func) in self.func_map.borrow().iter() {
      if *tid != tenant_id || *db != db_id {
        continue;
      }
      let sig = pl_sig_key(func);
      if sig.name == lower_name
        && lower_schema.as_deref().is_none_or(|s| sig.schema == s)
        && arg_ty_li.is_none_or(|args| sig_args_match(&sig.arg_ty_li, args))
      {
        out_li.push(sig.sig_text());
      }
    }
    if arg_ty_li.is_none() && out_li.len() > 1 {
      return Err(format!("function name \"{name}\" is not unique"));
    }
    Ok(out_li)
  }

  /// Removes routines matching optional `schema`, `name`, and `arg_ty_li`,
  /// returning every removed `sig_text`.
  pub(crate) fn drop_function_sig_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: Option<&[SigArgTy]>,
  ) -> Result<Vec<String>, String> {
    let lower_name = name.to_ascii_lowercase();
    let lower_schema = schema.map(str::to_ascii_lowercase);
    let mut sql_map = self.sql_func_map.borrow_mut();
    let mut pl_map = self.func_map.borrow_mut();

    let sql_match_li: Vec<(TenantId, DatabaseId, FuncSigKey)> = sql_map
      .keys()
      .filter(|(tid, db, key)| {
        *tid == tenant_id
          && *db == db_id
          && key.name == lower_name
          && lower_schema.as_deref().is_none_or(|s| key.schema == s)
          && arg_ty_li.is_none_or(|args| sig_args_match(&key.arg_ty_li, args))
      })
      .cloned()
      .collect();
    let pl_match_li: Vec<(ScopeKey, FuncSigKey)> = pl_map
      .iter()
      .filter_map(|(k, func)| {
        if k.0 != tenant_id || k.1 != db_id {
          return None;
        }
        let sig = pl_sig_key(func);
        let match_ok = sig.name == lower_name
          && lower_schema.as_deref().is_none_or(|s| sig.schema == s)
          && arg_ty_li.is_none_or(|args| sig_args_match(&sig.arg_ty_li, args));
        match_ok.then(|| (k.clone(), sig))
      })
      .collect();

    let total = sql_match_li.len() + pl_match_li.len();
    if total == 0 {
      return Ok(Vec::new());
    }
    if arg_ty_li.is_none() && total > 1 {
      return Err(format!("function name \"{name}\" is not unique"));
    }
    let mut removed = Vec::with_capacity(total);
    let mut src_map = self.func_src_map.borrow_mut();
    for (tid, db, key) in sql_match_li {
      let sig_text = key.sig_text();
      src_map.remove(&(tid, db, sig_text.clone()));
      sql_map.remove(&(tid, db, key));
      removed.push(sig_text);
    }
    for ((tid, db, pl_key), sig) in pl_match_li {
      let sig_text = sig.sig_text();
      src_map.remove(&(tid, db, sig_text.clone()));
      pl_map.remove(&(tid, db, pl_key));
      removed.push(sig_text);
    }
    Ok(removed)
  }

  /// Records `(schema_id, object_id)` of one persisted routine signature.
  pub(crate) fn record_routine_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig_text: &str,
    schema_id: SchemaId,
    object_id: u64,
  ) {
    self.routine_meta_map.borrow_mut().insert(
      (tenant_id, db_id, sig_text.to_owned()),
      (schema_id, object_id),
    );
  }

  /// Returns `(schema_id, object_id)` of one persisted routine signature.
  pub(crate) fn routine_meta_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    self
      .routine_meta_map
      .borrow()
      .get(&(tenant_id, db_id, sig_text.to_owned()))
      .copied()
  }

  /// Removes and returns `(schema_id, object_id)` of one routine signature.
  pub(crate) fn take_routine_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    self
      .routine_meta_map
      .borrow_mut()
      .remove(&(tenant_id, db_id, sig_text.to_owned()))
  }

  /// Lists `(sig_text, schema_id, object_id)` of every routine in one schema
  /// without mutating the registry.
  pub(crate) fn routine_meta_li_for_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, SchemaId, u64)> {
    self
      .routine_meta_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), (sid, _))| *tid == tenant_id && *db == db_id && *sid == schema_id)
      .map(|((_, _, sig), (sid, oid))| (sig.clone(), *sid, *oid))
      .collect()
  }

  /// Removes all routine entries belonging to `schema_id` after `DROP SCHEMA`.
  pub(crate) fn drop_schema_routine_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) {
    let sig_li: Vec<String> = self
      .routine_meta_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), (sid, _))| *tid == tenant_id && *db == db_id && *sid == schema_id)
      .map(|((_, _, sig), _)| sig.clone())
      .collect();
    let mut meta_map = self.routine_meta_map.borrow_mut();
    let mut src_map = self.func_src_map.borrow_mut();
    let mut sql_map = self.sql_func_map.borrow_mut();
    let mut pl_map = self.func_map.borrow_mut();
    for sig in sig_li {
      meta_map.remove(&(tenant_id, db_id, sig.clone()));
      src_map.remove(&(tenant_id, db_id, sig.clone()));
      sql_map.retain(|(tid, db, k), _| *tid != tenant_id || *db != db_id || k.sig_text() != sig);
      pl_map.retain(|(tid, db, _), f| {
        *tid != tenant_id || *db != db_id || pl_sig_key(f).sig_text() != sig
      });
    }
  }

  /// Removes one registered routine by name.
  pub fn drop_function(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    self
      .drop_function_sig(tenant_id, db_id, None, name, None)
      .unwrap_or(false)
  }

  /// Whether a PL/pgSQL routine with `name` is registered in one database.
  pub(crate) fn has_function(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    self
      .func_map
      .borrow()
      .contains_key(&(tenant_id, db_id, name.to_ascii_lowercase()))
  }

  /// Compiles one PL/pgSQL routine and returns its canonical signature without
  /// registering it, so callers can persist before mutating the registry.
  pub(crate) fn function_sig_key(&self, src: &str) -> Result<(String, FuncSigKey), String> {
    let compiled = anydb_plpgsql::compile_create(src).map_err(|err| err.to_string())?;
    let sig = pl_sig_key(&compiled);
    Ok((sig.sig_text(), sig))
  }

  /// Whether any SQL or PL/pgSQL routine already uses `sig` in one database.
  pub(crate) fn routine_sig_exists(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig: &FuncSigKey,
  ) -> bool {
    if self
      .sql_func_map
      .borrow()
      .contains_key(&(tenant_id, db_id, sig.clone()))
    {
      return true;
    }
    self
      .func_map
      .borrow()
      .iter()
      .any(|((tid, db, _), func)| *tid == tenant_id && *db == db_id && pl_sig_key(func) == *sig)
  }

  /// Registers one stored routine, defaulting an unqualified name to
  /// `default_schema`, returning its canonical `sig_text`.
  ///
  /// SQL routines are parsed with `default_schema` directly. PL/pgSQL dispatch
  /// is keyed by the compiled name, so the source is registered unchanged and
  /// the caller records the schema it was created in through the routine
  /// metadata map.
  pub(crate) fn register_source_sig_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    default_schema: &str,
    replace: bool,
  ) -> Result<String, String> {
    if let Some(routine) = sql_routine_from_source_in(src, default_schema) {
      return self.register_sql_function_sig(tenant_id, db_id, routine, replace);
    }
    self.register_function_sig(tenant_id, db_id, src, replace)
  }

  /// Invokes one registered routine using an explicit session SQL host.
  pub(crate) fn invoke_function_with_host(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    arg_li: &[OwnedDatum],
    host: &mut PlSessionHost,
  ) -> Option<Result<CallResult, Tier2Error>> {
    let func = self
      .func_map
      .borrow()
      .get(&(tenant_id, db_id, name.to_ascii_lowercase()))
      .cloned()?;
    Some(invoke(&func, host, arg_li, CallCfg::nested()).map_err(Tier2Error::from_pl))
  }

  /// Invokes one registered routine; `None` when the name is unknown.
  pub fn invoke_function(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    arg_li: &[OwnedDatum],
  ) -> Option<Result<CallResult, String>> {
    let mut host = PlSessionHost::empty();
    self
      .invoke_function_with_host(tenant_id, db_id, name, arg_li, &mut host)
      .map(|res| res.map_err(|err| err.to_string()))
  }

  /// Compiles and runs one `DO` block with a session SQL host, returning its notices.
  pub(crate) fn run_do_with_host(
    &self,
    src: &str,
    host: &mut PlSessionHost,
  ) -> Result<NoticeList, Tier2Error> {
    let func = compile_do_block(src).map_err(|err| Tier2Error::message(err.to_string()))?;
    invoke(&func, host, &[], CallCfg::default()).map_err(Tier2Error::from_pl)?;
    Ok(take(&mut host.notice_li))
  }

  /// Compiles and runs one `DO` block, returning its notices.
  ///
  /// # Errors
  ///
  /// Returns the parse, compile or execution failure.
  pub fn run_do(&self, src: &str) -> Result<NoticeList, String> {
    let mut host = PlSessionHost::empty();
    self
      .run_do_with_host(src, &mut host)
      .map_err(|err| err.to_string())
  }

  /// Registers one trigger, replacing a same-named descriptor.
  ///
  /// # Errors
  ///
  /// Returns the descriptor validation failure.
  pub fn register_trigger(&self, table_id: u64, meta: TriggerMeta) -> Result<(), String> {
    meta.validate().map_err(|err| err.to_string())?;
    let mut map = self.trigger_map.borrow_mut();
    let entry = map.entry(table_id).or_default();
    entry.retain(|item| item.name != meta.name);
    entry.push(meta);
    Ok(())
  }

  /// Removes one trigger definition.
  pub fn drop_trigger(&self, table_id: u64, name: &str) -> bool {
    let mut map = self.trigger_map.borrow_mut();
    let Some(entry) = map.get_mut(&table_id) else {
      return false;
    };
    let before = entry.len();
    entry.retain(|item| item.name.as_str() != name);
    before != entry.len()
  }

  /// Drops every in-memory trigger definition owned by `table_id`.
  pub fn drop_table_trigger(&self, table_id: u64) {
    self.trigger_map.borrow_mut().remove(&table_id);
  }

  /// Whether one table has any trigger.
  pub fn has_trigger(&self, table_id: u64) -> bool {
    self
      .trigger_map
      .borrow()
      .get(&table_id)
      .is_some_and(|entry| !entry.is_empty())
  }

  /// Fires one statement-trigger phase once against `host`.
  async fn fire_statement_once(&self, fire: StatementFire<'_>) -> Result<u64, Tier2Error> {
    let StatementFire {
      set,
      meta,
      event,
      timing,
      host,
      capture,
      spill,
      abort,
      budget,
    } = fire;
    let mut trig_host = TriggerHostImpl {
      func_li: &self.func_map,
      host,
      part_map: &self.part_map,
      meta,
      fired: 0,
      abort: Some(abort.clone()),
      budget,
    };
    let stack = StackGuard::new(DEFAULT_MAX_STACK_DEPTH);
    let mut runner = TriggerRunner::<_, _, PgDialect>::new(
      meta,
      set,
      &mut trig_host,
      spill,
      &stack,
      ReplRole::Origin,
    )
    .with_abort(abort.clone());
    runner
      .fire_statement(timing, event, &[], capture)
      .await
      .map_err(trigger_host_error)?;
    Ok(trig_host.fired)
  }

  /// Fires statement triggers of `event` and `timing` against `host`.
  pub(crate) async fn fire_statement_with_host(
    &self,
    req: StmtTriggerReq<'_>,
  ) -> Result<u64, String> {
    let StmtTriggerReq {
      table_id,
      meta,
      event,
      timing,
      host,
      capture,
      spill,
      engine,
      budget,
      abort,
    } = req;
    let trigger_li = self
      .trigger_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default();
    if trigger_li.is_empty() {
      return Ok(0);
    }
    let set = TriggerSet::new(trigger_li).map_err(|err| err.to_string())?;
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&engine.sequence));
    let outcome = loop {
      let notice_cnt = host.notice_li.len();
      host.push_savepoint().map_err(|err| err.to_string())?;
      // The savepoint discards the whole phase, so rerunning every trigger in
      // it cannot duplicate an earlier trigger's staged writes.
      let attempt = self
        .fire_statement_once(StatementFire {
          set: &set,
          meta,
          event,
          timing,
          host,
          capture: capture.as_deref(),
          spill: &mut *spill,
          abort,
          budget,
        })
        .await;
      match attempt {
        Ok(fired) => {
          host.release_savepoint().map_err(|err| err.to_string())?;
          break Ok(fired);
        }
        Err(err) => {
          host
            .rollback_savepoint()
            .map_err(|rollback| rollback.to_string())?;
          host.notice_li.truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            break Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending(budget).await {
            break Err(Tier2Error::message(refill.to_string()));
          }
          engine.sequence.borrow_mut().reset_eval_cursor();
        }
      }
    };
    outcome.map_err(|err| err.to_string())
  }

  /// Fires `BEFORE INSERT` / `BEFORE UPDATE` row triggers and returns the [`RowAction`].
  pub(crate) async fn fire_before_row(&self, req: BeforeRowReq<'_>) -> Result<RowAction, String> {
    let BeforeRowReq {
      table_id,
      meta,
      event,
      old,
      new,
      target_col_li,
      host,
      engine,
      budget,
      abort,
    } = req;
    let trigger_li = self
      .trigger_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default();
    let has_trigger = !trigger_li.is_empty();
    let set = TriggerSet::new(trigger_li).map_err(|err| err.to_string())?;
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&engine.sequence));
    let outcome = loop {
      let notice_cnt = host.notice_li.len();
      host.push_savepoint().map_err(|err| err.to_string())?;
      let attempt = if !has_trigger {
        let mut img = new.clone();
        recompute_generated_with_host(meta, &mut img, host)
          .map(|()| RowAction::proceed(img, target_col_li.to_vec(), Vec::new(), None))
      } else {
        let mut trig_host = TriggerHostImpl {
          func_li: &self.func_map,
          host,
          part_map: &self.part_map,
          meta,
          fired: 0,
          abort: Some(abort.clone()),
          budget,
        };
        let mut spill = HioSpill::default();
        let stack = StackGuard::new(DEFAULT_MAX_STACK_DEPTH);
        let mut runner = TriggerRunner::<_, _, PgDialect>::new(
          meta,
          &set,
          &mut trig_host,
          &mut spill,
          &stack,
          ReplRole::Origin,
        )
        .with_abort(abort.clone());
        runner
          .before_row(event, old, new.clone(), target_col_li)
          .await
          .map_err(trigger_host_error)
      };
      match attempt {
        Ok(action) => {
          host.release_savepoint().map_err(|err| err.to_string())?;
          break Ok(action);
        }
        Err(err) => {
          host
            .rollback_savepoint()
            .map_err(|rollback| rollback.to_string())?;
          host.notice_li.truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            break Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending(budget).await {
            break Err(Tier2Error::message(refill.to_string()));
          }
          engine.sequence.borrow_mut().reset_eval_cursor();
        }
      }
    };
    outcome.map_err(|err| err.to_string())
  }

  /// Fires `AFTER` row triggers for an affected tuple.
  pub(crate) async fn fire_after_row(&self, req: AfterRowReq<'_>) -> Result<(), String> {
    let AfterRowReq {
      table_id,
      meta,
      event,
      old,
      new,
      target_col_li,
      host,
      capture,
      spill,
      engine,
      budget,
      abort,
    } = req;
    let trigger_li = self
      .trigger_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default();
    if trigger_li.is_empty() {
      return Ok(());
    }
    let set = TriggerSet::new(trigger_li).map_err(|err| err.to_string())?;
    let _eval_guard = SequenceEvalGuard::new(Rc::clone(&engine.sequence));
    let outcome = loop {
      let notice_cnt = host.notice_li.len();
      host.push_savepoint().map_err(|err| err.to_string())?;
      let attempt = {
        let mut trig_host = TriggerHostImpl {
          func_li: &self.func_map,
          host,
          part_map: &self.part_map,
          meta,
          fired: 0,
          abort: Some(abort.clone()),
          budget,
        };
        let stack = StackGuard::new(DEFAULT_MAX_STACK_DEPTH);
        let mut runner = TriggerRunner::<_, _, PgDialect>::new(
          meta,
          &set,
          &mut trig_host,
          &mut *spill,
          &stack,
          ReplRole::Origin,
        )
        .with_abort(abort.clone());
        runner
          .after_row(event, old, new, target_col_li, capture.as_deref())
          .await
          .map_err(trigger_host_error)
      };
      match attempt {
        Ok(()) => {
          host.release_savepoint().map_err(|err| err.to_string())?;
          break Ok(());
        }
        Err(err) => {
          host
            .rollback_savepoint()
            .map_err(|rollback| rollback.to_string())?;
          host.notice_li.truncate(notice_cnt);
          if !matches!(err, Tier2Error::SequenceRefill) {
            break Err(err);
          }
          if let Err(refill) = engine.refill_sequence_pending(budget).await {
            break Err(Tier2Error::message(refill.to_string()));
          }
          engine.sequence.borrow_mut().reset_eval_cursor();
        }
      }
    };
    outcome.map_err(|err| err.to_string())
  }

  /// Captures one affected row's `OLD`/`NEW` image into `capture` for transition tables.
  ///
  /// `spill` is owned by the statement so sealed segments stay readable when
  /// the statement trigger later replays the transition tables.
  pub(crate) async fn capture_transition_row(
    capture: &mut TransitionCapture,
    spill: &mut HioSpill,
    old: Option<RowImage>,
    new: Option<RowImage>,
  ) -> Result<(), String> {
    if let Some(row) = old {
      capture
        .push_old(spill, row)
        .await
        .map_err(|err| err.to_string())?;
    }
    if let Some(row) = new {
      capture
        .push_new(spill, row)
        .await
        .map_err(|err| err.to_string())?;
    }
    Ok(())
  }

  /// Fires the statement triggers of one event and timing.
  ///
  /// The caller passes [`Timing::Before`] before executing the DML and
  /// [`Timing::After`] only after it succeeded, so each phase fires once.
  ///
  /// # Errors
  ///
  /// Returns the trigger-engine failure or a function-body failure.
  pub async fn fire_statement(
    &self,
    table_id: u64,
    meta: &TableMeta,
    event: Event,
    timing: Timing,
  ) -> Result<u64, String> {
    let trigger_li = self
      .trigger_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default();
    if trigger_li.is_empty() {
      return Ok(0);
    }
    let set = TriggerSet::new(trigger_li).map_err(|err| err.to_string())?;
    let mut host = PlSessionHost::empty();
    let mut spill = HioSpill::default();
    let abort = AbortSource::new().token();
    self
      .fire_statement_once(StatementFire {
        set: &set,
        meta,
        event,
        timing,
        host: &mut host,
        capture: None,
        spill: &mut spill,
        abort: &abort,
        budget: TimeoutBudget::empty(),
      })
      .await
      .map_err(|err| err.to_string())
  }

  /// Stores one row-security policy, replacing any previous entry with the same `id`.
  pub fn store_policy(&self, table_id: u64, policy: RlsPolicy) {
    let mut map = self.policy_map.borrow_mut();
    let entry = map.entry(table_id).or_default();
    entry.retain(|existing| existing.id != policy.id);
    entry.push(policy);
  }

  /// Looks up the persisted policy id for `(table_id, name)`.
  pub(crate) fn policy_id_of(&self, table_id: u64, name: &str) -> Option<u64> {
    self
      .policy_id_map
      .borrow()
      .get(&(table_id, name.to_ascii_lowercase()))
      .copied()
  }

  /// Records the persisted policy id for `(table_id, name)`.
  pub(crate) fn record_policy_id(&self, table_id: u64, name: &str, policy_id: u64) {
    self
      .policy_id_map
      .borrow_mut()
      .insert((table_id, name.to_ascii_lowercase()), policy_id);
  }

  /// Removes and returns the persisted policy id for `(table_id, name)`.
  pub(crate) fn take_policy_id(&self, table_id: u64, name: &str) -> Option<u64> {
    self
      .policy_id_map
      .borrow_mut()
      .remove(&(table_id, name.to_ascii_lowercase()))
  }

  /// Lists every persisted policy id owned by `table_id` without mutating state.
  pub(crate) fn policy_id_li_for_table(&self, table_id: u64) -> Vec<u64> {
    self
      .policy_id_map
      .borrow()
      .iter()
      .filter(|((tid, _), _)| *tid == table_id)
      .map(|(_, pid)| *pid)
      .collect()
  }

  /// Removes and returns every persisted policy id owned by `table_id`.
  pub(crate) fn take_table_policy_id_li(&self, table_id: u64) -> Vec<u64> {
    let mut id_li = Vec::new();
    let mut map = self.policy_id_map.borrow_mut();
    map.retain(|(tid, _), pid| {
      if *tid == table_id {
        id_li.push(*pid);
        false
      } else {
        true
      }
    });
    id_li
  }

  /// Returns every `(policy_id, RlsPolicy)` currently stored for `table_id`.
  pub(crate) fn policy_li_for_table(&self, table_id: u64) -> Vec<RlsPolicy> {
    self
      .policy_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default()
  }

  /// Looks up the persisted trigger id for `(table_id, name)`.
  pub(crate) fn trigger_id_of(&self, table_id: u64, name: &str) -> Option<u64> {
    self
      .trigger_id_map
      .borrow()
      .get(&(table_id, name.to_ascii_lowercase()))
      .copied()
  }

  /// Records the persisted trigger id for `(table_id, name)`.
  pub(crate) fn record_trigger_id(&self, table_id: u64, name: &str, trigger_id: u64) {
    self
      .trigger_id_map
      .borrow_mut()
      .insert((table_id, name.to_ascii_lowercase()), trigger_id);
  }

  /// Removes and returns the persisted trigger id for `(table_id, name)`.
  pub(crate) fn take_trigger_id(&self, table_id: u64, name: &str) -> Option<u64> {
    self
      .trigger_id_map
      .borrow_mut()
      .remove(&(table_id, name.to_ascii_lowercase()))
  }

  /// Lists every persisted trigger id owned by `table_id` without mutating state.
  pub(crate) fn trigger_id_li_for_table(&self, table_id: u64) -> Vec<u64> {
    self
      .trigger_id_map
      .borrow()
      .iter()
      .filter(|((tid, _), _)| *tid == table_id)
      .map(|(_, id)| *id)
      .collect()
  }

  /// Removes and returns every persisted trigger id owned by `table_id`.
  pub(crate) fn take_table_trigger_id_li(&self, table_id: u64) -> Vec<u64> {
    let mut id_li = Vec::new();
    let mut map = self.trigger_id_map.borrow_mut();
    map.retain(|(tid, _), id| {
      if *tid == table_id {
        id_li.push(*id);
        false
      } else {
        true
      }
    });
    id_li
  }

  /// Returns every `(trigger_id, TriggerMeta)` currently stored for `table_id`.
  pub(crate) fn trigger_li_for_table(&self, table_id: u64) -> Vec<(u64, TriggerMeta)> {
    let trig_li = self
      .trigger_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default();
    let id_map = self.trigger_id_map.borrow();
    trig_li
      .into_iter()
      .filter_map(|meta| {
        id_map
          .get(&(table_id, meta.name.as_str().to_ascii_lowercase()))
          .map(|id| (*id, meta))
      })
      .collect()
  }

  /// Compiles the policies of one table and returns the visible plan.
  ///
  /// # Errors
  ///
  /// Returns the policy-combination failure.
  pub fn rls_plan(&self, table_id: u64, role_id: RoleId, cmd: RlsCmd) -> Result<RlsPlan, String> {
    let map = self.policy_map.borrow();
    let policy_li = map.get(&table_id).map(Vec::as_slice).unwrap_or(&[]);
    let req = RlsRequest::new(table_id, role_id, cmd, policy_li);
    RlsPlanner::compile(&req).map_err(|err| err.to_string())
  }

  /// Evaluates the policies of one table against a predicate assignment.
  ///
  /// # Errors
  ///
  /// Returns the compile or evaluation failure.
  pub fn rls_visible(
    &self,
    table_id: u64,
    role_id: RoleId,
    cmd: RlsCmd,
    pred_li: &[(&str, bool)],
  ) -> Result<bool, String> {
    let plan = self.rls_plan(table_id, role_id, cmd)?;
    let mut row = RlsRow::new();
    for (name, value) in pred_li {
      row.set(*name, *value);
    }
    plan.visible(&row).map_err(|err| err.to_string())
  }

  /// Removes all RLS policies on `table_id` (or one matching policy identifier).
  pub fn drop_policy(&self, table_id: u64, id: Option<u64>) {
    let mut map = self.policy_map.borrow_mut();
    match id {
      None => {
        map.remove(&table_id);
      }
      Some(policy_id) => {
        if let Some(entry) = map.get_mut(&table_id) {
          entry.retain(|p| p.id != policy_id);
        }
      }
    }
  }

  /// Registers a declarative `RANGE`, `LIST`, or `HASH` partition scheme for `table`.
  pub fn create_partition_scheme(
    &self,
    root: PartitionRoot<'_>,
    key_col_li: Vec<ColId>,
    strategy: PartitionStrategy,
  ) -> Result<(), String> {
    let PartitionRoot {
      tenant_id,
      db_id,
      table,
      root_table_id,
      root_phys_table_id,
    } = root;
    let cfg = SchemeCfg::new(
      table,
      root_table_id,
      root_phys_table_id,
      key_col_li.clone(),
      strategy,
    )
    .with_owner(tenant_id.get(), db_id.get());
    let scheme = PartitionScheme::new(cfg, Vec::new()).map_err(|err| err.to_string())?;
    self.part_map.borrow_mut().insert(
      part_key(tenant_id, db_id, table),
      PartitionEntry {
        dir: PartitionDirectory::new(scheme),
        tenant_id: tenant_id.get(),
        db_id: db_id.get(),
        root_table_id,
        root_phys_table_id,
        key_col_li,
        strategy,
        child_li: Vec::new(),
      },
    );
    Ok(())
  }

  /// Attaches one child partition (`CREATE TABLE child PARTITION OF parent ...`).
  pub fn attach_partition(
    &self,
    root: PartitionRoot<'_>,
    child: PartitionChild,
  ) -> Result<(), String> {
    let PartitionRoot {
      tenant_id,
      db_id,
      table: parent,
      ..
    } = root;
    let PartitionChild {
      name: child_name,
      table_id: child_table_id,
      phys_table_id: child_phys_table_id,
      bound,
    } = child;
    let mut map = self.part_map.borrow_mut();
    let entry = map
      .get_mut(&part_key(tenant_id, db_id, parent))
      .ok_or_else(|| format!("table \"{parent}\" is not partitioned"))?;
    let meta = PartitionMeta::new(child_name.clone(), child_table_id, child_phys_table_id)
      .with_tier_policy(TierPolicy::HOT_ONLY);
    entry
      .child_li
      .retain(|(n, ..)| !n.eq_ignore_ascii_case(&child_name));
    entry.child_li.push((child_name, meta, bound));
    rebuild_partition_dir(parent, entry)
  }

  /// Detaches a dropped child partition from any parent scheme referencing it.
  pub fn detach_partition_child(&self, tenant_id: TenantId, db_id: DatabaseId, child_name: &str) {
    let _ = self.detach_partition_child_parent(tenant_id, db_id, child_name);
  }

  /// Detaches a dropped child partition and returns the parent's `root_table_id`
  /// when a parent scheme changed.
  pub(crate) fn detach_partition_child_parent(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    child_name: &str,
  ) -> Option<u64> {
    let mut map = self.part_map.borrow_mut();
    let lower = child_name.to_ascii_lowercase();
    let mut touched = Vec::new();
    let mut parent_id = None;
    for ((tid, db, parent), entry) in map.iter_mut() {
      if *tid != tenant_id || *db != db_id {
        continue;
      }
      let before = entry.child_li.len();
      entry
        .child_li
        .retain(|(name, ..)| !name.eq_ignore_ascii_case(child_name));
      if entry.child_li.len() != before {
        parent_id = Some(entry.root_table_id);
        touched.push(parent.clone());
      }
    }
    for parent in touched {
      if let Some(entry) = map.get_mut(&(tenant_id, db_id, parent.clone())) {
        let _ = rebuild_partition_dir(&parent, entry);
      }
    }
    let _ = map.remove(&(tenant_id, db_id, lower));
    parent_id
  }

  /// Updates partition scheme names after `ALTER TABLE ... RENAME TO`.
  pub(crate) fn rename_partition_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    old_name: &str,
    new_name: &str,
  ) {
    let mut map = self.part_map.borrow_mut();
    let old_key = part_key(tenant_id, db_id, old_name);
    let new_key = part_key(tenant_id, db_id, new_name);
    if let Some(entry) = map.remove(&old_key) {
      map.insert(new_key, entry);
    }
    let mut touched = Vec::new();
    for ((tid, db, parent), entry) in map.iter_mut() {
      if *tid != tenant_id || *db != db_id {
        continue;
      }
      let mut changed = false;
      for (cname, meta, _) in &mut entry.child_li {
        if cname.eq_ignore_ascii_case(old_name) {
          *cname = new_name.to_owned();
          meta.name = LocalHipStr::from(new_name);
          changed = true;
        }
      }
      if changed {
        touched.push(parent.clone());
      }
    }
    for parent in touched {
      if let Some(entry) = map.get_mut(&(tenant_id, db_id, parent.clone())) {
        let _ = rebuild_partition_dir(&parent, entry);
      }
    }
  }

  /// Clones the routing directory of one registered partition scheme.
  pub(crate) fn partition_directory(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
  ) -> Option<PartitionDirectory> {
    self
      .part_map
      .borrow()
      .get(&part_key(tenant_id, db_id, parent))
      .map(|entry| entry.dir.clone())
  }

  /// Publishes a durable scheme epoch without changing the routing children.
  ///
  /// A multi-step transition (`begin_detach` then `poll_detach`) commits twice;
  /// the second CAS must observe the epoch the first commit published.
  pub(crate) fn set_partition_schema_epoch(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
    schema_epoch: u64,
  ) {
    let mut map = self.part_map.borrow_mut();
    let Some(entry) = map.get_mut(&part_key(tenant_id, db_id, parent)) else {
      return;
    };
    let part_li: Vec<Partition> = entry
      .child_li
      .iter()
      .map(|(_, meta, bound)| Partition::new(meta.clone(), bound.clone()))
      .collect();
    let cfg = SchemeCfg::new(
      parent,
      entry.root_table_id,
      entry.root_phys_table_id,
      entry.key_col_li.clone(),
      entry.strategy,
    )
    .with_owner(entry.tenant_id, entry.db_id);
    if let Ok(mut scheme) = PartitionScheme::new(cfg, part_li) {
      scheme.schema_epoch = schema_epoch;
      entry.dir = PartitionDirectory::new(scheme);
    }
  }

  /// Stores one routing transition and mirrors its children into the snapshot.
  pub(crate) fn store_partition_directory(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
    dir: PartitionDirectory,
  ) {
    let mut map = self.part_map.borrow_mut();
    if let Some(entry) = map.get_mut(&part_key(tenant_id, db_id, parent)) {
      entry.child_li = dir
        .root()
        .part_li()
        .iter()
        .map(|part| {
          (
            part.meta.name.to_string(),
            part.meta.clone(),
            part.bound.clone(),
          )
        })
        .collect();
      entry.dir = dir;
    }
  }

  /// Exports the partition scheme snapshot owned by `root_table_id`, if any.
  pub(crate) fn part_snapshot_for_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    root_table_id: u64,
  ) -> Option<PartEntrySnapshot> {
    self
      .part_map
      .borrow()
      .iter()
      .find(|((tid, db, _), entry)| {
        *tid == tenant_id && *db == db_id && entry.root_table_id == root_table_id
      })
      .map(|((_, _, parent), entry)| PartEntrySnapshot {
        parent: parent.clone(),
        root_table_id: entry.root_table_id,
        root_phys_table_id: entry.root_phys_table_id,
        key_col_li: entry.key_col_li.clone(),
        strategy: entry.strategy,
        schema_epoch: entry.dir.root().schema_epoch,
        child_li: entry.child_li.clone(),
      })
  }

  /// Builds a hash partition directory for `table`.
  ///
  /// # Errors
  ///
  /// Returns the scheme-construction failure.
  pub fn create_hash_partition(
    &self,
    root: PartitionRoot<'_>,
    part_cnt: u32,
  ) -> Result<(), String> {
    let modulus = part_cnt.max(1);
    let PartitionRoot {
      root_table_id,
      root_phys_table_id,
      table,
      ..
    } = root;
    self.create_partition_scheme(
      root,
      vec![ColId::new(1)],
      PartitionStrategy::Hash { modulus },
    )?;
    for remainder in 0..modulus {
      self.attach_partition(
        root,
        PartitionChild {
          name: format!("{table}_p{remainder}"),
          table_id: root_table_id + u64::from(remainder) + 1,
          phys_table_id: root_phys_table_id + i64::from(remainder) + 1,
          bound: PartBound::Hash { modulus, remainder },
        },
      )?;
    }
    Ok(())
  }

  /// Routes a partition key tuple to its child partition route, if `table` is partitioned.
  pub fn route_partition_row(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table: &str,
    key_li: &[Vec<PartValue>],
  ) -> Option<Result<PartitionRoute, String>> {
    let map = self.part_map.borrow();
    let entry = map.get(&part_key(tenant_id, db_id, table))?;
    let routed = entry.dir.route(key_li).map_err(|err| err.to_string());
    Some(routed.map(|part| PartitionRoute {
      child_name: String::from(part.name.as_str()),
      table_id: part.table_id,
      phys_table_id: part.phys_table_id,
    }))
  }

  /// Routes one integer key to its physical partition.
  ///
  /// # Errors
  ///
  /// Returns the routing failure, or `None` when the table is not partitioned.
  pub fn partition_for(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table: &str,
    key: i64,
  ) -> Option<Result<i64, String>> {
    self
      .route_partition_row(tenant_id, db_id, table, &[vec![PartValue::Int(key)]])
      .map(|res| res.map(|route| route.phys_table_id))
  }

  /// Whether `table` has a registered declarative partition scheme.
  pub fn is_partitioned(&self, tenant_id: TenantId, db_id: DatabaseId, table: &str) -> bool {
    self
      .part_map
      .borrow()
      .contains_key(&part_key(tenant_id, db_id, table))
  }

  /// Partition key columns for a partitioned parent table.
  pub fn partition_key_col_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table: &str,
  ) -> Option<Vec<ColId>> {
    self
      .part_map
      .borrow()
      .get(&part_key(tenant_id, db_id, table))
      .map(|e| e.key_col_li.clone())
  }

  /// Lists every attached child partition of `parent`.
  pub fn partition_child_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
  ) -> Vec<PartitionRoute> {
    let map = self.part_map.borrow();
    let Some(entry) = map.get(&part_key(tenant_id, db_id, parent)) else {
      return Vec::new();
    };
    entry
      .child_li
      .iter()
      .map(|(name, meta, _)| PartitionRoute {
        child_name: name.clone(),
        table_id: meta.table_id,
        phys_table_id: meta.phys_table_id,
      })
      .collect()
  }

  /// Removes a partitioned scheme and all nested child partition schemes, returning dropped child names.
  pub fn drop_partition_scheme(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
  ) -> Vec<String> {
    let mut map = self.part_map.borrow_mut();
    let mut dropped = Vec::new();
    let mut queue = vec![part_key(tenant_id, db_id, parent)];
    while let Some(key) = queue.pop() {
      if let Some(entry) = map.remove(&key) {
        for (child_name, ..) in entry.child_li {
          let lower = child_name.to_ascii_lowercase();
          dropped.push(child_name);
          queue.push((tenant_id, db_id, lower));
        }
      }
    }
    dropped
  }

  /// Resolves the partitioned parent name for an attached child partition table.
  pub fn parent_of_child(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    child: &str,
  ) -> Option<String> {
    let map = self.part_map.borrow();
    for ((tid, db, parent), entry) in map.iter() {
      if *tid != tenant_id || *db != db_id {
        continue;
      }
      if entry
        .child_li
        .iter()
        .any(|(name, ..)| name.eq_ignore_ascii_case(child))
      {
        return Some(parent.clone());
      }
    }
    None
  }

  /// Registers a Sharded GIN index for `(table_id, index_id, col_id)`.
  pub fn register_gin(
    &self,
    table_id: u64,
    index_id: u64,
    phys_table_id: i64,
    col_id: ColId,
    tokenizer: TsConfig,
  ) -> Result<(), String> {
    self.register_gin_named(GinSpec {
      table_id,
      index_id,
      phys_table_id,
      col_id,
      tokenizer,
      expression: true,
      index_name: String::new(),
    })
  }

  /// Registers a named Sharded GIN index from [`GinSpec`].
  pub(crate) fn register_gin_named(&self, spec: GinSpec) -> Result<(), String> {
    let cfg = GinConfig::new(spec.phys_table_id, IndexId::new(spec.index_id), None)
      .with_tokenizer(spec.tokenizer);
    let gin = Rc::new(ShardedGin::new(cfg).map_err(|err| err.to_string())?);
    self.gin_map.borrow_mut().insert(
      (spec.table_id, spec.index_id),
      GinEntry {
        gin,
        col_id: spec.col_id,
        phys_table_id: spec.phys_table_id,
        tokenizer: spec.tokenizer,
        expression: spec.expression,
        index_name: spec.index_name,
      },
    );
    Ok(())
  }

  /// Removes any GIN index matching `name` whose table belongs to the caller.
  ///
  /// `belongs_to_db` filters by logical table id so a `DROP INDEX` in one
  /// database can never evict a same-named index owned by another database.
  pub(crate) fn drop_gin_by_name(
    &self,
    name: &str,
    belongs_to_db: impl Fn(u64) -> bool,
  ) -> Option<u64> {
    if name.is_empty() {
      return None;
    }
    let mut map = self.gin_map.borrow_mut();
    let mut removed_table = None;
    map.retain(|(table_id, _), entry| {
      if belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name) {
        removed_table = Some(*table_id);
        false
      } else {
        true
      }
    });
    removed_table
  }

  /// Returns the owning table of a GIN index matching `name`.
  pub(crate) fn gin_table_of_name(
    &self,
    name: &str,
    belongs_to_db: impl Fn(u64) -> bool,
  ) -> Option<u64> {
    self
      .gin_map
      .borrow()
      .iter()
      .find(|((table_id, _), entry)| {
        belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name)
      })
      .map(|((table_id, _), _)| *table_id)
  }

  /// Returns the owning table of an HNSW index matching `name`.
  pub(crate) fn hnsw_table_of_name(
    &self,
    name: &str,
    belongs_to_db: impl Fn(u64) -> bool,
  ) -> Option<u64> {
    self
      .hnsw_map
      .borrow()
      .iter()
      .find(|((table_id, _), entry)| {
        belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name)
      })
      .map(|((table_id, _), _)| *table_id)
  }

  /// Exports every GIN index snapshot owned by `table_id`.
  pub(crate) fn gin_snapshot_li_for_table(&self, table_id: u64) -> Vec<GinEntrySnapshot> {
    self
      .gin_map
      .borrow()
      .iter()
      .filter(|&((tid, _index_id), _entry)| *tid == table_id)
      .map(|((tid, index_id), entry)| GinEntrySnapshot {
        table_id: *tid,
        index_id: *index_id,
        phys_table_id: entry.phys_table_id,
        col_id: entry.col_id,
        tokenizer: entry.tokenizer,
        index_name: entry.index_name.clone(),
      })
      .collect()
  }

  /// Registers a pre-built KV HNSW index instance on `(table_id, index_id)`.
  pub(crate) fn register_hnsw_built(&self, req: HnswBuiltReq) {
    self.hnsw_map.borrow_mut().insert(
      (req.table_id, req.index_id),
      HnswEntry {
        index: req.index,
        col_id: req.col_id,
        metric: req.metric,
        index_name: req.index_name,
      },
    );
  }

  /// Exports every HNSW index snapshot owned by `table_id`.
  pub(crate) fn hnsw_snapshot_li_for_table(&self, table_id: u64) -> Vec<HnswEntrySnapshot> {
    self
      .hnsw_map
      .borrow()
      .iter()
      .filter(|&((tid, _index_id), _entry)| *tid == table_id)
      .map(|((tid, index_id), entry)| HnswEntrySnapshot {
        table_id: *tid,
        index_id: *index_id,
        phys_table_id: entry.index.spec().phys_table_id,
        scope_id: entry.index.spec().scope_id,
        col_id: entry.col_id,
        metric: entry.metric,
        index_name: entry.index_name.clone(),
      })
      .collect()
  }

  /// Whether `table_id` owns any registered HNSW index.
  pub fn has_hnsw(&self, table_id: u64) -> bool {
    self.hnsw_map.borrow().keys().any(|(t, _)| *t == table_id)
  }

  /// Removes any HNSW index matching `name` whose table belongs to the caller.
  pub(crate) fn drop_hnsw_by_name(&self, name: &str, belongs_to_db: impl Fn(u64) -> bool) -> bool {
    if name.is_empty() {
      return false;
    }
    let mut map = self.hnsw_map.borrow_mut();
    let before = map.len();
    map.retain(|(table_id, _), entry| {
      !(belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name))
    });
    map.len() != before
  }

  /// Drops every HNSW index owned by `table_id`.
  pub fn drop_table_hnsw(&self, table_id: u64) {
    self
      .hnsw_map
      .borrow_mut()
      .retain(|(t, _), _| *t != table_id);
  }

  /// Returns registered `(col_id, delta_len)` pairs for HNSW indexes on `table_id`.
  pub fn hnsw_info_li(&self, table_id: u64) -> Vec<(ColId, usize)> {
    self
      .hnsw_map
      .borrow()
      .iter()
      .filter(|((t, _), _)| *t == table_id)
      .map(|(_, entry)| (entry.col_id, entry.index.delta_len()))
      .collect()
  }

  /// Restores persisted Tier-2 metadata after object-level catalog reload.
  ///
  /// `resolve_schema` maps a persisted `(tenant_id, db_id, schema_id)` back to
  /// its schema name so every routine is registered in the schema it was
  /// created in. `expression_of` classifies a GIN key as raw text (expression
  /// index or plain text column); the flag is derived from the catalog, not
  /// persisted.
  pub(crate) fn restore_catalog_state(
    &self,
    state: LoadedCatalog,
    resolve_schema: impl Fn(TenantId, DatabaseId, SchemaId) -> String,
    expression_of: impl Fn(u64, ColId) -> bool,
    build_hnsw: impl Fn(HnswEntrySnapshot) -> Option<KvHnswIndex<KvBackend>>,
  ) {
    let LoadedCatalog {
      routine_li,
      trigger_li,
      policy_li,
      part_li,
      gin_li,
      hnsw_li,
      ..
    } = state;
    self.func_map.borrow_mut().clear();
    self.sql_func_map.borrow_mut().clear();
    self.func_src_map.borrow_mut().clear();
    self.routine_meta_map.borrow_mut().clear();
    for (tenant_id, db_id, schema_id, object_id, src) in routine_li {
      let schema_name = resolve_schema(tenant_id, db_id, schema_id);
      if let Ok(sig_text) = self.register_source_sig_in(tenant_id, db_id, &src, &schema_name, true)
      {
        self.record_routine_meta(tenant_id, db_id, &sig_text, schema_id, object_id);
      }
    }

    let mut trig_map = self.trigger_map.borrow_mut();
    let mut trig_id_map = self.trigger_id_map.borrow_mut();
    trig_map.clear();
    trig_id_map.clear();
    for item in trigger_li {
      let lower = item.meta.name.as_str().to_ascii_lowercase();
      trig_id_map.insert((item.table_id, lower), item.object_id);
      let entry = trig_map.entry(item.table_id).or_default();
      entry.retain(|prev| prev.name != item.meta.name);
      entry.push(item.meta);
    }
    drop(trig_id_map);
    drop(trig_map);

    let mut pol_map = self.policy_map.borrow_mut();
    let mut pol_id_map = self.policy_id_map.borrow_mut();
    pol_map.clear();
    pol_id_map.clear();
    for item in policy_li {
      pol_id_map.insert((item.table_id, item.lower_name), item.object_id);
      let entry = pol_map.entry(item.table_id).or_default();
      entry.retain(|prev| prev.id != item.rls_policy.id);
      entry.push(item.rls_policy);
    }
    drop(pol_id_map);
    drop(pol_map);

    self.part_map.borrow_mut().clear();
    for (tenant_id, db_id, part) in part_li {
      let root = PartitionRoot {
        tenant_id,
        db_id,
        table: &part.parent,
        root_table_id: part.root_table_id,
        root_phys_table_id: part.root_phys_table_id,
      };
      if self
        .create_partition_scheme(root, part.key_col_li, part.strategy)
        .is_ok()
      {
        for (child_name, meta, bound) in part.child_li {
          let _ = self.attach_partition(
            root,
            PartitionChild {
              name: child_name,
              table_id: meta.table_id,
              phys_table_id: meta.phys_table_id,
              bound,
            },
          );
        }
      }
    }

    self.gin_map.borrow_mut().clear();
    for gin in gin_li {
      let expression = expression_of(gin.table_id, gin.col_id);
      let _ = self.register_gin_named(GinSpec {
        table_id: gin.table_id,
        index_id: gin.index_id,
        phys_table_id: gin.phys_table_id,
        col_id: gin.col_id,
        tokenizer: gin.tokenizer,
        expression,
        index_name: gin.index_name,
      });
    }

    self.hnsw_map.borrow_mut().clear();
    for hnsw in hnsw_li {
      let table_id = hnsw.table_id;
      let index_id = hnsw.index_id;
      let col_id = hnsw.col_id;
      let metric = hnsw.metric;
      let index_name = hnsw.index_name.clone();
      if let Some(index) = build_hnsw(hnsw) {
        self.register_hnsw_built(HnswBuiltReq {
          table_id,
          index_id,
          col_id,
          metric,
          index_name,
          index,
        });
      }
    }
  }

  /// Drops every GIN index owned by `table_id`.
  pub fn drop_table_gin(&self, table_id: u64) {
    self.gin_map.borrow_mut().retain(|(t, _), _| *t != table_id);
  }

  /// Whether `table_id` owns any registered GIN index.
  pub fn has_gin(&self, table_id: u64) -> bool {
    self.gin_map.borrow().keys().any(|(t, _)| *t == table_id)
  }

  /// Unique indexed columns of every GIN index on `table_id`.
  pub(crate) fn gin_col_id_li(&self, table_id: u64) -> Vec<ColId> {
    let map = self.gin_map.borrow();
    let mut col_li = Vec::new();
    for ((t, _), entry) in map.iter() {
      if *t == table_id && !col_li.contains(&entry.col_id) {
        col_li.push(entry.col_id);
      }
    }
    col_li
  }

  /// Registers the commit of `start_ts` before its KV commit suspends.
  ///
  /// The returned guard owns the registration until the staged GIN mutations
  /// are applied, so the window spans the real `commit().await` suspension.
  #[inline]
  pub(crate) fn gin_inflight_begin(&self, start_ts: u64) -> GinInflightGuard {
    let token = self.next_gin_inflight_token.get().wrapping_add(1);
    self.next_gin_inflight_token.set(token);
    self
      .gin_inflight_li
      .borrow_mut()
      .push(GinInflight { token, start_ts });
    GinInflightGuard {
      applied_ts: Rc::clone(&self.gin_applied_ts),
      inflight_li: Rc::clone(&self.gin_inflight_li),
      stale: Rc::clone(&self.gin_stale),
      token,
      resolved: false,
    }
  }

  /// Whether a commit started at or before `txn_start_ts` is still applying.
  #[inline]
  pub(crate) fn gin_inflight_conflict(&self, txn_start_ts: u64) -> bool {
    self
      .gin_inflight_li
      .borrow()
      .iter()
      .any(|entry| entry.start_ts <= txn_start_ts)
  }

  /// Whether a snapshot at `txn_start_ts` can trust the GIN index exactly.
  ///
  /// The index stores only the newest applied version of each document, so a
  /// snapshot older than the applied watermark cannot elide residuals. A commit
  /// that started at or before the snapshot may be durable while its GIN
  /// mutations are still pending, so its rows may be missing from the index.
  /// A cancelled commit with an unknown outcome disables elision entirely.
  #[inline]
  pub fn gin_snapshot_ready(&self, txn_start_ts: u64) -> bool {
    !self.gin_stale.get()
      && txn_start_ts >= self.gin_applied_ts.get()
      && !self.gin_inflight_conflict(txn_start_ts)
  }

  /// Builds the upsert operation of one captured row.
  pub(crate) fn gin_op_upsert(
    &self,
    table_id: u64,
    handle: &Handle,
    row: &[OwnedDatum],
    col_pos_li: &[(ColId, usize)],
  ) -> Option<GinOp> {
    let col_li = self.gin_col_id_li(table_id);
    if col_li.is_empty() {
      return None;
    }
    let mut text_li = Vec::with_capacity(col_li.len());
    for (col_id, ord) in col_pos_li {
      if !col_li.contains(col_id) {
        continue;
      }
      if let Some(OwnedDatum::Text(text)) = row.get(*ord) {
        text_li.push((*col_id, text.to_string()));
      }
    }
    (!text_li.is_empty()).then(|| GinOp::Upsert {
      table_id,
      handle: handle.clone(),
      text_li,
    })
  }

  /// Builds the delete operation of one handle.
  pub(crate) fn gin_op_delete(&self, table_id: u64, handle: &Handle) -> Option<GinOp> {
    self.has_gin(table_id).then(|| GinOp::Delete {
      table_id,
      handle: handle.clone(),
    })
  }

  /// Applies transaction-local GIN mutations in statement order.
  pub(crate) async fn gin_apply_op_li(
    &self,
    store: &mut impl GinStore,
    alloc: &impl GinDocAlloc,
    ctx: GinWriteCtx,
    op_li: Vec<GinOp>,
  ) -> Result<(), String> {
    let write = GinWriteKey::new(
      GinDocKey::new(ctx.tenant_id, ctx.db_id),
      ctx.now_ms,
      ctx.budget,
    );
    for op in op_li {
      match op {
        GinOp::Upsert {
          table_id,
          handle,
          text_li,
        } => {
          // Clone the cheap index handles before awaiting so no `RefCell`
          // borrow is held across a store round trip.
          let entry_li: Vec<GinTextEntry> = {
            let map = self.gin_map.borrow();
            map
              .iter()
              .filter(|((table, _), _)| *table == table_id)
              .filter_map(|(_, entry)| {
                let (_, text) = text_li.iter().find(|(cid, _)| *cid == entry.col_id)?;
                Some(GinTextEntry {
                  gin: Rc::clone(&entry.gin),
                  tokenizer: entry.tokenizer,
                  expression: entry.expression,
                  text: text.clone(),
                })
              })
              .collect()
          };
          for entry in entry_li {
            // Expression indexes always tokenize raw text: a leading quote is
            // part of the document, not a serialized vector marker.
            let vector = if entry.expression {
              TsVector::from_text(&entry.text, entry.tokenizer)
            } else {
              parse_or_tokenize_vector(&entry.text, entry.tokenizer)
            };
            entry
              .gin
              .insert(store, alloc, write, &handle, &vector)
              .await
              .map_err(|err| err.to_string())?;
          }
        }
        GinOp::Delete { table_id, handle } => {
          let gin_li: Vec<Rc<ShardedGin>> = {
            let map = self.gin_map.borrow();
            map
              .iter()
              .filter(|((table, _), _)| *table == table_id)
              .map(|(_, entry)| Rc::clone(&entry.gin))
              .collect()
          };
          for gin in gin_li {
            gin
              .delete(store, &handle, ctx.budget)
              .await
              .map_err(|err| err.to_string())?;
          }
        }
      }
    }
    Ok(())
  }

  /// Searches the GIN index attached to `(table_id, col_id)`.
  pub async fn gin_search(
    &self,
    store: &mut impl GinStore,
    table_id: u64,
    col_id: ColId,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Option<Result<Vec<Handle>, String>> {
    self
      .gin_search_cfg(
        store,
        GinSearchReq {
          table_id,
          col_id,
          cfg: None,
          query,
          budget,
        },
      )
      .await
  }

  /// Searches the GIN index attached to `(table_id, col_id)` matching optional `req_cfg`.
  pub async fn gin_search_cfg(
    &self,
    store: &mut impl GinStore,
    req: GinSearchReq<'_>,
  ) -> Option<Result<Vec<Handle>, String>> {
    let GinSearchReq {
      table_id,
      col_id,
      cfg: req_cfg,
      query,
      budget,
    } = req;
    let gin = {
      let map = self.gin_map.borrow();
      map
        .iter()
        .find(|((table, _), entry)| {
          *table == table_id
            && entry.col_id == col_id
            && req_cfg.is_none_or(|cfg| entry.gin.config().covers_vector_cfg(cfg))
        })
        .map(|(_, entry)| Rc::clone(&entry.gin))
    };
    let gin = gin?;
    Some(
      gin
        .search_handle_li(store, query, budget)
        .await
        .map_err(|err| err.to_string()),
    )
  }

  /// Number of triggers registered on one table.
  pub fn trigger_cnt(&self, table_id: u64) -> usize {
    self.trigger_map.borrow().get(&table_id).map_or(0, Vec::len)
  }

  /// Every registered trigger paired with its logical table id, in stable order.
  pub fn trigger_snapshot_li(&self) -> Vec<(u64, TriggerMeta)> {
    let mut out_li = Vec::new();
    for (table_id, entry) in self.trigger_map.borrow().iter() {
      for trigger in entry {
        out_li.push((*table_id, trigger.clone()));
      }
    }
    out_li.sort_by(|left, right| {
      left
        .0
        .cmp(&right.0)
        .then_with(|| left.1.name.as_str().cmp(right.1.name.as_str()))
    });
    out_li
  }
}

/// Evaluates `to_tsvector(...) @@ <query_fn>(...)` in a simple query.
///
/// Returns `None` when the statement is not a text-search predicate.
#[must_use]
pub fn eval_ts_query(sql: &str) -> Option<Result<bool, String>> {
  let (left, right) = sql.split_once("@@")?;
  let vector = ts_vector_arg(left)?;
  Some(ts_query_arg(right)?.map(|query| query.matches(&vector)))
}

/// Parses the argument of `to_tsvector([cfg,] 'text')`.
fn ts_vector_arg(text: &str) -> Option<TsVector> {
  let (cfg, body) = ts_call_arg(text, "to_tsvector")?;
  Some(TsVector::from_text(&body, cfg))
}

/// Parses `to_tsquery` / `plainto_tsquery` / `phraseto_tsquery` / `websearch_to_tsquery`.
fn ts_query_arg(text: &str) -> Option<Result<TsQuery, String>> {
  if let Some((cfg, body)) = ts_call_arg(text, "websearch_to_tsquery") {
    return Some(Ok(websearch_to_tsquery(&body, cfg)));
  }
  if let Some((cfg, body)) = ts_call_arg(text, "phraseto_tsquery") {
    return Some(Ok(phraseto_tsquery(&body, cfg)));
  }
  if let Some((cfg, body)) = ts_call_arg(text, "plainto_tsquery") {
    return Some(Ok(plainto_tsquery(&body, cfg)));
  }
  if let Some((cfg, body)) = ts_call_arg(text, "to_tsquery") {
    return Some(to_tsquery(&body, cfg).map_err(|err| err.to_string()));
  }
  None
}

/// Extracts an optional configuration and a quoted literal from a call.
///
/// Arguments are split on top-level commas only: a comma inside a string
/// literal (`'hello, world'`) or a nested call belongs to the same argument.
fn ts_call_arg(text: &str, name: &str) -> Option<(TsConfig, String)> {
  let lower = text.to_ascii_lowercase();
  let start = lower.find(name)? + name.len();
  let open = text[start..].find('(')? + start;
  let close = text[open..].rfind(')')? + open;
  let raw = &text[open + 1..close];
  let mut literal_li = split_top_level(raw, ',')
    .into_iter()
    .map(str::trim)
    .filter(|part| !part.is_empty())
    .map(unquote_text);
  let first = literal_li.next()?;
  let (cfg, body) = match literal_li.next() {
    Some(body) => (TsConfig::from_name(pg_config_name(&first))?, body),
    None => (TsConfig::Auto, first),
  };
  Some((cfg, body))
}

/// Removes one pair of SQL single quotes.
fn unquote_text(text: &str) -> String {
  let text = text.trim();
  text
    .strip_prefix('\'')
    .and_then(|rest| rest.strip_suffix('\''))
    .unwrap_or(text)
    .replace("''", "'")
}

/// Evaluates generated columns on `row` through `host`.
pub(crate) fn recompute_generated_with_host(
  meta: &TableMeta,
  row: &mut RowImage,
  host: &mut PlSessionHost,
) -> Result<(), Tier2Error> {
  for (idx, col) in meta.column_li.iter().enumerate() {
    if col.dropped || col.attgenerated == GeneratedKind::None {
      continue;
    }
    let Some(OwnedDatum::Text(expr_sql)) = &col.default_val else {
      continue;
    };
    let val = host
      .eval_row_expr(meta, expr_sql.as_str(), None, Some(row))
      .map_err(Tier2Error::from_pl)?;
    // The expression result must match the declared column type before the
    // row is encoded; otherwise a wider literal produces an undecodable cell.
    let val =
      coerce_for_column(col, val).map_err(|err| Tier2Error::message(err.message.to_string()))?;
    if let Some(slot) = row.val_li.get_mut(idx) {
      *slot = val;
    }
  }
  Ok(())
}

/// Converts a scalar datum into a partition routing key value when supported.
pub fn datum_to_part_value(datum: &OwnedDatum) -> Option<PartValue> {
  match datum {
    OwnedDatum::Int2(v) => Some(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int4(v) => Some(PartValue::Int(i64::from(*v))),
    OwnedDatum::Int8(v) => Some(PartValue::Int(*v)),
    OwnedDatum::Text(s) => Some(PartValue::Text(s.clone())),
    OwnedDatum::Bool(b) => Some(PartValue::Int(i64::from(*b))),
    _ => None,
  }
}

thread_local! {
  /// Monotonic tag separating spill files of instances on one core.
  static SPILL_TAG: Cell<u64> = const { Cell::new(1) };
}

/// Allocates one instance tag unique on this core.
fn next_spill_tag() -> u64 {
  SPILL_TAG.with(|tag| {
    let next = tag.get() & u64::from(u32::MAX);
    tag.set(next.saturating_add(1));
    next
  })
}

/// One sealed transition segment stored in RAM or on disk.
enum SpillLoc {
  /// Segment kept below the transition buffer's `work_mem`.
  Memory(Vec<u8>),
  /// Segment written under the spill root.
  Disk(PathBuf),
}

/// Disk-backed transition spill used by statement triggers.
///
/// `TransitionBuffer` keeps rows in RAM until its `work_mem` is reached and
/// only then seals a segment, so every segment handed to this device is already
/// above the budget. A segment goes to a real file under the spill root when an
/// `hio` runtime is active; outside a runtime, or without a spill root, it
/// stays in memory. A handle carries the writer's instance tag and its local
/// sequence, so a reader on the same core derives the file name even when the
/// capture writer and the trigger reader are distinct instances.
pub struct HioSpill {
  /// Root directory of spill files; `None` keeps every segment in RAM.
  dir: Option<PathBuf>,
  /// Instance tag embedded in every handle.
  tag: u64,
  /// Next local segment index.
  next: u64,
  /// Segments written by this instance.
  page_map: HashMap<u64, SpillLoc>,
}

impl Default for HioSpill {
  fn default() -> Self {
    Self::new(default_spill_dir())
  }
}

impl HioSpill {
  /// Creates a spill device rooted at `dir`; `None` keeps segments in RAM.
  ///
  /// A driver that cannot reach the file system (the deterministic mock
  /// runtime and a caller outside any runtime) also falls back to RAM instead
  /// of panicking inside `hio::fs`.
  pub fn new(dir: Option<PathBuf>) -> Self {
    Self {
      dir: dir.filter(|_| hio::try_current_driver().is_some()),
      tag: next_spill_tag(),
      next: 0,
      page_map: HashMap::default(),
    }
  }

  /// Number of segments written by this instance.
  pub fn segment_cnt(&self) -> usize {
    self.page_map.len()
  }

  /// Allocates the next handle of this instance.
  fn next_handle(&mut self) -> u64 {
    let local = self.next & u64::from(u32::MAX);
    self.next = self.next.saturating_add(1);
    (self.tag << 32) | local
  }

  /// File holding one sealed segment, when a spill root is configured.
  fn path_of(&self, handle: u64) -> Option<PathBuf> {
    let dir = self.dir.as_ref()?;
    let tag = handle >> 32;
    let local = handle & u64::from(u32::MAX);
    Some(dir.join(format!(
      "transition-{}-{:?}-{tag}-{local}.spill",
      process::id(),
      thread::current().id()
    )))
  }
}

impl TransitionSpill for HioSpill {
  type Error = Tier2Error;

  async fn write(&mut self, raw: Vec<u8>) -> Result<SpillHandle, Self::Error> {
    let handle = self.next_handle();
    match self.path_of(handle) {
      Some(path) => {
        if let Some(dir) = path.parent() {
          hio_fs::create_dir_all(dir)
            .await
            .map_err(|err| Tier2Error::message(err.to_string()))?;
        }
        hio_fs::write(&path, &raw)
          .await
          .map_err(|err| Tier2Error::message(err.to_string()))?;
        self.page_map.insert(handle, SpillLoc::Disk(path));
      }
      None => {
        self.page_map.insert(handle, SpillLoc::Memory(raw));
      }
    }
    Ok(SpillHandle(handle))
  }

  async fn read(&self, handle: SpillHandle) -> Result<Vec<u8>, Self::Error> {
    if let Some(path) = self.path_of(handle.0) {
      return hio_fs::read(path)
        .await
        .map_err(|err| Tier2Error::message(err.to_string()));
    }
    match self.page_map.get(&handle.0) {
      Some(SpillLoc::Memory(raw)) => Ok(raw.clone()),
      Some(SpillLoc::Disk(path)) => hio_fs::read(path)
        .await
        .map_err(|err| Tier2Error::message(err.to_string())),
      None => Err(Tier2Error::message("unknown transition spill segment")),
    }
  }

  async fn discard(&mut self, handle: SpillHandle) -> Result<(), Self::Error> {
    if let Some(path) = self.path_of(handle.0) {
      // Cleanup is best-effort: the original trigger failure is more useful
      // than a removal error.
      let _ = hio_fs::remove_file(path).await;
    }
    self.page_map.remove(&handle.0);
    Ok(())
  }
}

impl Drop for HioSpill {
  fn drop(&mut self) {
    for loc in self.page_map.values() {
      if let SpillLoc::Disk(path) = loc {
        // The async removal may not have run for an aborted statement; a
        // synchronous best-effort sweep keeps the spill root clean.
        let _ = std_fs::remove_file(path);
      }
    }
  }
}

/// Spill root of this process, or `None` outside an `hio` runtime.
fn default_spill_dir() -> Option<PathBuf> {
  let _ = hio::try_current_driver()?;
  Some(env::temp_dir().join("anydb-spill"))
}

/// Extracts the host failure from one trigger-runner failure.
fn trigger_host_error(err: TriggerError<Tier2Error>) -> Tier2Error {
  match err {
    TriggerError::Host(err) => err,
    TriggerError::Engine(err) => Tier2Error::message(err.to_string()),
  }
}

/// Host bridging trigger dispatch to compiled PL/pgSQL functions and SQL execution.
struct TriggerHostImpl<'a> {
  /// Registered routines, scoped by tenant and database.
  func_li: &'a RefCell<FuncMap>,
  /// Transactional SQL host.
  host: &'a mut PlSessionHost,
  /// Declarative partition registry.
  part_map: &'a RefCell<PartMap>,
  /// Target relation metadata.
  meta: &'a TableMeta,
  /// Number of trigger functions invoked.
  fired: u64,
  /// Cooperative cancellation token of the statement.
  abort: Option<AbortToken>,
  /// Deadline budget of the statement.
  budget: TimeoutBudget,
}

impl TriggerHostImpl<'_> {
  fn invoke_row_inner(
    &mut self,
    trigger: &TriggerMeta,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> Result<Option<RowImage>, Tier2Error> {
    let func_name = trigger.function.as_str().to_ascii_lowercase();
    let func = {
      let func_li = self.func_li.borrow();
      func_li
        .get(&(self.meta.tenant_id, self.meta.db_id, func_name))
        .cloned()
        .ok_or_else(|| {
          Tier2Error::message(format!(
            "trigger function \"{}\" does not exist",
            trigger.function
          ))
        })?
    };
    let cfg = CallCfg {
      top_level: false,
      explicit_txn: false,
      trigger: true,
    };
    if func.ret == RetKind::Trigger {
      let old_rec = old.map(|img| row_image_to_record(self.meta, img));
      let new_rec = new.map(|img| row_image_to_record(self.meta, img));
      let result =
        invoke_trigger(&func, self.host, old_rec, new_rec, cfg).map_err(Tier2Error::from_pl)?;
      self.fired = self.fired.saturating_add(1);
      return Ok(
        result
          .record
          .map(|rec| record_to_row_image(self.meta, new.or(old), rec)),
      );
    }
    let result = invoke(&func, self.host, &[], cfg).map_err(Tier2Error::from_pl)?;
    self.fired = self.fired.saturating_add(1);
    let suppressed = matches!(
      (func.ret, &result.scalar),
      (_, Some(OwnedDatum::Bool(false) | OwnedDatum::Int4(0)))
        | (RetKind::Scalar, Some(OwnedDatum::Null))
    );
    if suppressed {
      return Ok(None);
    }
    Ok(new.cloned())
  }
}

impl TriggerHost for TriggerHostImpl<'_> {
  type Error = Tier2Error;

  async fn checkpoint(&mut self) -> Result<(), Self::Error> {
    if self.abort.as_ref().is_some_and(AbortToken::is_aborted) {
      return Err(Tier2Error::message(
        "canceling statement due to user request",
      ));
    }
    if let Some(kind) = self.budget.expired_kind(Instant::now()) {
      return Err(Tier2Error::message(kind.message()));
    }
    Ok(())
  }

  async fn eval_when(
    &mut self,
    expr: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> Result<bool, Self::Error> {
    let val = self
      .host
      .eval_row_expr(self.meta, expr, old, new)
      .map_err(Tier2Error::from_pl)?;
    Ok(matches!(val, OwnedDatum::Bool(true)))
  }

  async fn invoke_row<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    trigger: &TriggerMeta,
    _event: Event,
    row: RowView<'_>,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<Option<RowImage>, Self::Error> {
    let mounted = mount_transition_li(self.host, self.meta, transition).await?;
    let res = self.invoke_row_inner(trigger, row.old, row.new);
    unmount_transition_li(self.host, &mounted);
    res
  }

  async fn invoke_statement<S: TransitionSpill>(
    &mut self,
    _meta: &TableMeta,
    trigger: &TriggerMeta,
    _event: Event,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> Result<(), Self::Error> {
    let func_name = trigger.function.as_str().to_ascii_lowercase();
    let func = {
      let func_li = self.func_li.borrow();
      func_li
        .get(&(self.meta.tenant_id, self.meta.db_id, func_name))
        .cloned()
        .ok_or_else(|| {
          Tier2Error::message(format!(
            "trigger function \"{}\" does not exist",
            trigger.function
          ))
        })?
    };
    let cfg = CallCfg {
      top_level: false,
      explicit_txn: false,
      trigger: true,
    };
    let mounted = mount_transition_li(self.host, self.meta, transition).await?;
    let res = if func.ret == RetKind::Trigger {
      invoke_trigger(&func, self.host, None, None, cfg)
    } else {
      invoke(&func, self.host, &[], cfg)
    };
    unmount_transition_li(self.host, &mounted);
    res.map_err(Tier2Error::from_pl)?;
    self.fired = self.fired.saturating_add(1);
    Ok(())
  }

  async fn recompute_generated(
    &mut self,
    meta: &TableMeta,
    row: &mut RowImage,
  ) -> Result<(), Self::Error> {
    recompute_generated_with_host(meta, row, self.host)
  }

  async fn check_expr(&mut self, expr_raw: &[u8], row: &RowImage) -> Result<bool, Self::Error> {
    let Ok(expr_sql) = from_utf8(expr_raw) else {
      return Ok(true);
    };
    let val = self
      .host
      .eval_row_expr(self.meta, expr_sql, None, Some(row))
      .map_err(Tier2Error::from_pl)?;
    Ok(!matches!(val, OwnedDatum::Bool(false)))
  }

  async fn index_entry(
    &mut self,
    _index: &IndexMeta,
    _row: &RowImage,
  ) -> Result<Option<IndexEntry>, Self::Error> {
    Ok(None)
  }

  async fn route_partition(
    &mut self,
    meta: &TableMeta,
    row: &RowImage,
  ) -> Result<Option<TableId>, Self::Error> {
    let part_map = self.part_map.borrow();
    let Some(entry) = part_map.get(&part_key(meta.tenant_id, meta.db_id, meta.name.as_str()))
    else {
      return Ok(None);
    };
    let mut key_tuple = Vec::with_capacity(entry.key_col_li.len());
    for cid in &entry.key_col_li {
      let Some(datum) = row.get(meta, *cid) else {
        return Ok(None);
      };
      let Some(pv) = datum_to_part_value(datum) else {
        return Ok(None);
      };
      key_tuple.push(pv);
    }
    let part = entry
      .dir
      .route(&[key_tuple])
      .map_err(|err| Tier2Error::message(err.to_string()))?;
    Ok(Some(TableId::new(part.table_id)))
  }
}

/// Builds the scoped partition-map key for one database object.
fn part_key(tenant_id: TenantId, db_id: DatabaseId, table: &str) -> (TenantId, DatabaseId, String) {
  (tenant_id, db_id, table.to_ascii_lowercase())
}

fn rebuild_partition_dir(parent: &str, entry: &mut PartitionEntry) -> Result<(), String> {
  let part_li: Vec<Partition> = entry
    .child_li
    .iter()
    .map(|(_, m, b)| Partition::new(m.clone(), b.clone()))
    .collect();
  let cfg = SchemeCfg::new(
    parent,
    entry.root_table_id,
    entry.root_phys_table_id,
    entry.key_col_li.clone(),
    entry.strategy,
  )
  .with_owner(entry.tenant_id, entry.db_id);
  let scheme = PartitionScheme::new(cfg, part_li).map_err(|err| err.to_string())?;
  entry.dir = PartitionDirectory::new(scheme);
  Ok(())
}

async fn mount_transition_li<S: TransitionSpill>(
  host: &mut PlSessionHost,
  meta: &TableMeta,
  transition: Option<&TransitionTable<'_, S>>,
) -> Result<Vec<String>, Tier2Error> {
  let mut mounted = Vec::new();
  let Some(tbl) = transition else {
    return Ok(mounted);
  };
  if let Some(alias) = tbl.old_alias().map(str::to_owned)
    && let Some(mut iter) = tbl.old_row_iter()
  {
    let mut row_li = Vec::new();
    while let Some(item) = iter.next_row().await {
      let img = item.map_err(|err| Tier2Error::message(err.to_string()))?;
      row_li.push(img.into_owned().val_li);
    }
    host.mount_transition_table(&alias, meta, row_li);
    mounted.push(alias);
  }
  if let Some(alias) = tbl.new_alias().map(str::to_owned)
    && let Some(mut iter) = tbl.new_row_iter()
  {
    let mut row_li = Vec::new();
    while let Some(item) = iter.next_row().await {
      let img = item.map_err(|err| Tier2Error::message(err.to_string()))?;
      row_li.push(img.into_owned().val_li);
    }
    host.mount_transition_table(&alias, meta, row_li);
    mounted.push(alias);
  }
  Ok(mounted)
}

fn unmount_transition_li(host: &mut PlSessionHost, mounted: &[String]) {
  for alias in mounted {
    host.unmount_transition_table(alias);
  }
}

fn row_image_to_record(meta: &TableMeta, img: &RowImage) -> Record {
  let mut col_li = Vec::new();
  let mut val_li = Vec::new();
  for (ord, col) in meta.column_li.iter().enumerate() {
    if col.dropped {
      continue;
    }
    col_li.push(col.name.as_str().to_ascii_lowercase());
    val_li.push(img.val_li.get(ord).cloned().unwrap_or(OwnedDatum::Null));
  }
  Record {
    col_li: Rc::new(col_li),
    val_li,
  }
}

fn record_to_row_image(meta: &TableMeta, base: Option<&RowImage>, rec: Record) -> RowImage {
  let mut val_li = base
    .map(|img| img.val_li.clone())
    .unwrap_or_else(|| vec![OwnedDatum::Null; meta.column_li.len()]);
  if val_li.len() < meta.column_li.len() {
    val_li.resize(meta.column_li.len(), OwnedDatum::Null);
  }
  let live_ord_li = meta
    .column_li
    .iter()
    .enumerate()
    .filter(|(_, col)| !col.dropped)
    .map(|(ord, _)| ord);
  for (ord, val) in live_ord_li.zip(rec.val_li) {
    val_li[ord] = val;
  }
  RowImage::new(val_li)
}

/// Trigger constructor with optional `WHEN` expression and transition aliases.
pub(crate) struct TriggerSpec<'a> {
  pub name: &'a str,
  pub timing: Timing,
  pub level: Level,
  pub event_li: &'a [Event],
  pub function: &'a str,
  pub when_expr: Option<String>,
  pub old_table: Option<String>,
  pub new_table: Option<String>,
}

/// Validates and builds a [`TriggerMeta`] from [`TriggerSpec`].
pub(crate) fn build_trigger_spec(spec: TriggerSpec<'_>) -> Result<TriggerMeta, String> {
  let mut event_set = EventSet::EMPTY;
  for event in spec.event_li {
    event_set = event_set.union(EventSet::single(*event));
  }
  let meta = TriggerMeta {
    name: LocalHipStr::from(spec.name),
    timing: spec.timing,
    level: spec.level,
    event_set,
    update_col_li: Vec::new(),
    when_expr: spec.when_expr.map(|expr| LocalHipStr::from(expr.as_str())),
    function: LocalHipStr::from(spec.function),
    arg_li: Vec::new(),
    enable: Enable::Origin,
    transition: TransitionName {
      old: spec.old_table.map(|name| LocalHipStr::from(name.as_str())),
      new: spec.new_table.map(|name| LocalHipStr::from(name.as_str())),
    },
  };
  meta
    .validate()
    .map_err(|err: EngineError| err.to_string())?;
  Ok(meta)
}

/// Trigger constructor used by `CREATE TRIGGER`.
///
/// # Errors
///
/// Returns the descriptor validation failure.
pub fn build_trigger(
  name: &str,
  timing: Timing,
  level: Level,
  event_li: &[Event],
  function: &str,
) -> Result<TriggerMeta, String> {
  build_trigger_spec(TriggerSpec {
    name,
    timing,
    level,
    event_li,
    function,
    when_expr: None,
    old_table: None,
    new_table: None,
  })
}

/// Type alias kept for call sites that map a trigger failure to a string.
pub type TriggerResult<T> = Result<T, TriggerError<Tier2Error>>;

/// Parses one `CREATE FUNCTION ... LANGUAGE sql` statement using `default_schema`
/// when the function name is unqualified.
pub(crate) fn sql_routine_from_source_in(src: &str, default_schema: &str) -> Option<SqlRoutine> {
  let parsed = parse_pg(src).ok()?;
  let stmt_id = *parsed.stmt_li.first()?;
  let Stmt::Create(create) = parsed.stmt(stmt_id) else {
    return None;
  };
  let CreateObject::Function(def) = &create.object else {
    return None;
  };
  sql_routine_from_def(&parsed.arena, def, src, default_schema)
}

fn sql_routine_from_def(
  arena: &AstArena<'_>,
  def: &FunctionDef,
  src: &str,
  default_schema: &str,
) -> Option<SqlRoutine> {
  let language = node_list_name(arena, def.language)?;
  if !language.eq_ignore_ascii_case("sql") {
    return None;
  }
  let (schema_opt, name) = node_list_schema_name(arena, def.name)?;
  let schema = schema_opt.unwrap_or_else(|| default_schema.to_ascii_lowercase());
  let mut arg_name_li = Vec::new();
  let mut arg_ty_li = Vec::new();
  let mut arg_elem_ty_li = Vec::new();
  for &arg_id in arena.list_slice(def.arg_li) {
    let Node::FuncArg(arg) = arena.node(arg_id) else {
      continue;
    };
    if arg
      .mode
      .as_ref()
      .is_some_and(|mode| mode.name.as_str().eq_ignore_ascii_case("out"))
    {
      continue;
    }
    arg_name_li.push(
      arg
        .name
        .as_ref()
        .map(|ident| ident.name.as_str().to_ascii_lowercase())
        .unwrap_or_default(),
    );
    let (ty, elem) = type_and_elem_of_node(arena, arg.type_name, src);
    arg_ty_li.push(ty);
    arg_elem_ty_li.push(elem);
  }
  let (ret_ty, ret_elem_ty) = def.return_type.map_or((SqlType::Text, None), |id| {
    type_and_elem_of_node(arena, id, src)
  });
  let out_col_li = if def.returns_set && def.return_type.is_none() {
    parse_returns_table_cols(src)
  } else {
    Vec::new()
  };
  let expr_id = def.body?;
  let body = match arena.expr(expr_id) {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => value.as_str().to_owned(),
    expr => expr.span().slice(src).trim().to_owned(),
  };
  let mut exec_body = if starts_with_statement_keyword(&body) {
    normalize_sql_func_params(&body, &name, &arg_name_li)
  } else {
    format!(
      "SELECT {}",
      normalize_sql_func_params(&body, &name, &arg_name_li)
    )
  };
  // A set-returning body written as `SELECT srf(...)` becomes the equivalent
  // `SELECT * FROM srf(...)`, while plain `SELECT 1` without `FROM` stays intact.
  if def.returns_set
    && exec_body
      .get(..7)
      .is_some_and(|head| head.eq_ignore_ascii_case("select "))
    && is_fromless_srf_select(&exec_body)
  {
    let projection = exec_body[7..].trim();
    if !projection.is_empty() {
      exec_body = format!("SELECT * FROM {projection}");
    }
  }
  let volatile = match def.volatility {
    0 => 'i',
    1 => 's',
    _ => 'v',
  };
  Some(SqlRoutine {
    schema,
    name,
    arg_name_li,
    arg_ty_li,
    arg_elem_ty_li,
    ret_ty,
    ret_elem_ty,
    out_col_li,
    returns_set: def.returns_set,
    strict: def.strict,
    volatile,
    body,
    exec_body,
    src: src.to_owned(),
  })
}

pub(crate) fn pl_sig_key(func: &CompiledFunction) -> FuncSigKey {
  let lower = func.name.to_ascii_lowercase();
  let (schema, name) = match lower.split_once('.') {
    Some((s, n)) => (s.to_owned(), n.to_owned()),
    None => (String::from("public"), lower),
  };
  let arg_ty_li = func
    .param_li
    .iter()
    .filter(|p| p.mode.is_input())
    .map(|p| resolve_type_and_elem(&p.type_name))
    .collect();
  FuncSigKey {
    schema,
    name,
    arg_ty_li,
  }
}

fn sig_args_match(
  stored: &[(SqlType, Option<SqlType>)],
  target: &[(SqlType, Option<SqlType>)],
) -> bool {
  stored.len() == target.len()
    && stored
      .iter()
      .zip(target)
      .all(|((s_ty, s_elem), (t_ty, t_elem))| {
        s_ty == t_ty && (s_elem == t_elem || s_elem.is_none() || t_elem.is_none())
      })
}

fn is_fromless_srf_select(sql: &str) -> bool {
  let Ok(parsed) = parse_pg(sql) else {
    return false;
  };
  let Some(&stmt_id) = parsed.stmt_li.first() else {
    return false;
  };
  let Stmt::Select(select) = parsed.stmt(stmt_id) else {
    return false;
  };
  let Node::SetExpr(SetExpr::Select(core)) = parsed.arena.node(select.body) else {
    return false;
  };
  if !core.from_li.is_empty() {
    return false;
  }
  let target_li = parsed.arena.list_slice(core.target_li);
  if target_li.len() != 1 {
    return false;
  }
  let Node::Target(target) = parsed.arena.node(target_li[0]) else {
    return false;
  };
  let Expr::Func { name, .. } = parsed.arena.expr(target.expr) else {
    return false;
  };
  let Some(fn_name) = node_list_name(&parsed.arena, *name) else {
    return false;
  };
  let lower = fn_name.to_ascii_lowercase();
  FuncId::from_name(&lower).is_none() && !anydb_pg_binder::is_sys_func_name(&lower)
}

fn parse_returns_table_cols(src: &str) -> Vec<(String, SqlType)> {
  let lower = src.to_ascii_lowercase();
  let Some(pos) = lower.find("returns table") else {
    return Vec::new();
  };
  let tail = &src[pos + 13..];
  let Some(open) = tail.find('(') else {
    return Vec::new();
  };
  let mut depth = 0_u32;
  let mut close = None;
  for (idx, b) in tail.as_bytes().iter().enumerate().skip(open) {
    match b {
      b'(' => depth += 1,
      b')' => {
        depth -= 1;
        if depth == 0 {
          close = Some(idx);
          break;
        }
      }
      _ => {}
    }
  }
  let Some(close) = close else {
    return Vec::new();
  };
  let inner = &tail[open + 1..close];
  split_top_level(inner, ',')
    .into_iter()
    .filter_map(|part| {
      let mut token_li = part.split_whitespace();
      let col = token_li.next()?.trim_matches('"').to_ascii_lowercase();
      let ty_text: String = token_li.collect::<Vec<_>>().join(" ");
      if col.is_empty() || ty_text.is_empty() {
        return None;
      }
      let (ty, _) = resolve_type_and_elem(&ty_text);
      Some((col, ty))
    })
    .collect()
}

/// Replaces unbound named parameters in `body` with `$1..$N`, skipping literals,
/// comments, `AS alias`, implicit column aliases, unrelated `qual.col`, `::type`,
/// and function calls, while resolving `func_name.param` qualified parameter names.
pub(crate) fn normalize_sql_func_params(
  body: &str,
  func_name: &str,
  arg_name_li: &[String],
) -> String {
  if arg_name_li.is_empty() || arg_name_li.iter().all(String::is_empty) {
    return body.to_owned();
  }
  let bytes = body.as_bytes();
  let mut out = String::with_capacity(body.len());
  let mut idx = 0_usize;
  let mut prev_was_as = false;
  let mut prev_non_ws = 0_u8;
  let mut prev_prev_non_ws = 0_u8;
  let mut prev_expr_ended = false;
  let mut last_ident: Option<(&str, usize, bool)> = None;

  while idx < bytes.len() {
    let b = bytes[idx];
    if b == b'-' && bytes.get(idx + 1) == Some(&b'-') {
      let end = body[idx..].find('\n').map_or(bytes.len(), |off| idx + off);
      out.push_str(&body[idx..end]);
      idx = end;
      continue;
    }
    if b == b'/' && bytes.get(idx + 1) == Some(&b'*') {
      let mut cursor = idx + 2;
      let mut depth = 1_u32;
      while cursor < bytes.len() && depth > 0 {
        if bytes[cursor] == b'/' && bytes.get(cursor + 1) == Some(&b'*') {
          depth = depth.saturating_add(1);
          cursor += 2;
        } else if bytes[cursor] == b'*' && bytes.get(cursor + 1) == Some(&b'/') {
          depth -= 1;
          cursor += 2;
        } else {
          cursor += 1;
        }
      }
      out.push_str(&body[idx..cursor]);
      idx = cursor;
      continue;
    }
    if (b == b'e' || b == b'E')
      && bytes.get(idx + 1) == Some(&b'\'')
      && (idx == 0 || !is_ident_part(bytes[idx - 1]))
    {
      let end = escape_single_quoted_end(body, idx + 2);
      out.push_str(&body[idx..end]);
      idx = end;
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'\'';
      prev_expr_ended = true;
      last_ident = None;
      continue;
    }
    if b == b'\'' {
      let end = quoted_end(bytes, idx, b'\'');
      out.push_str(&body[idx..end]);
      idx = end;
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'\'';
      prev_expr_ended = true;
      last_ident = None;
      continue;
    }
    if b == b'"' {
      let end = quoted_end(bytes, idx, b'"');
      out.push_str(&body[idx..end]);
      idx = end;
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'"';
      prev_expr_ended = true;
      last_ident = None;
      continue;
    }
    if b == b'$' {
      let mut cursor = idx + 1;
      while bytes.get(cursor).is_some_and(u8::is_ascii_digit) {
        cursor += 1;
      }
      if cursor > idx + 1 {
        out.push_str(&body[idx..cursor]);
        idx = cursor;
        prev_was_as = false;
        prev_prev_non_ws = prev_non_ws;
        prev_non_ws = b'0';
        prev_expr_ended = true;
        last_ident = None;
        continue;
      }
      if let Some(tag_len) = parse_dollar_tag(&body[idx..]) {
        let tag = &bytes[idx..idx + tag_len];
        let mut cursor = idx + tag_len;
        while cursor + tag.len() <= bytes.len() {
          if &bytes[cursor..cursor + tag.len()] == tag {
            cursor += tag.len();
            break;
          }
          cursor += 1;
        }
        if cursor > bytes.len() {
          cursor = bytes.len();
        }
        out.push_str(&body[idx..cursor]);
        idx = cursor;
        prev_was_as = false;
        prev_prev_non_ws = prev_non_ws;
        prev_non_ws = b'$';
        prev_expr_ended = true;
        last_ident = None;
        continue;
      }
      out.push('$');
      idx += 1;
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'$';
      prev_expr_ended = false;
      last_ident = None;
      continue;
    }
    if is_ident_start(b) {
      let mut cursor = idx + 1;
      while bytes.get(cursor).is_some_and(|byte| is_ident_part(*byte)) {
        cursor += 1;
      }
      let word = &body[idx..cursor];
      let is_qualified = prev_non_ws == b'.';
      let is_type_cast = prev_prev_non_ws == b':' && prev_non_ws == b':';
      let is_call = next_non_ws_byte(bytes, cursor) == Some(b'(');
      let is_implicit_alias =
        !is_qualified && prev_expr_ended && is_alias_terminator(bytes, cursor);
      let is_fn_qualified_param = is_qualified
        && !func_name.is_empty()
        && last_ident.is_some_and(|(qual, _, qual_is_qual)| {
          !qual_is_qual && qual.eq_ignore_ascii_case(func_name)
        });
      if ((!is_qualified && !is_implicit_alias) || is_fn_qualified_param)
        && !is_type_cast
        && !prev_was_as
        && !is_call
        && let Some(pos) = arg_name_li
          .iter()
          .position(|name| !name.is_empty() && name.eq_ignore_ascii_case(word))
      {
        if is_fn_qualified_param && let Some((_, qual_start, _)) = last_ident {
          out.truncate(qual_start);
        }
        out.push('$');
        out.push_str(ItoaBuffer::new().format(pos + 1));
        prev_was_as = false;
        prev_expr_ended = true;
        last_ident = None;
      } else {
        let out_start = out.len();
        out.push_str(word);
        prev_was_as = !is_qualified && !is_type_cast && word.eq_ignore_ascii_case("as");
        prev_expr_ended = !is_type_cast && !is_expr_intro_kw(word);
        last_ident = (!is_type_cast).then_some((word, out_start, is_qualified));
      }
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b'a';
      idx = cursor;
      continue;
    }
    let ch = body[idx..].chars().next().unwrap_or('\0');
    out.push(ch);
    if !ch.is_ascii_whitespace() {
      prev_was_as = false;
      prev_prev_non_ws = prev_non_ws;
      prev_non_ws = b;
      prev_expr_ended = matches!(b, b')' | b']') || b.is_ascii_digit();
      if b != b'.' {
        last_ident = None;
      }
    }
    idx += ch.len_utf8();
  }
  out
}

fn is_expr_intro_kw(word: &str) -> bool {
  word.eq_ignore_ascii_case("select")
    || word.eq_ignore_ascii_case("distinct")
    || word.eq_ignore_ascii_case("all")
    || word.eq_ignore_ascii_case("from")
    || word.eq_ignore_ascii_case("where")
    || word.eq_ignore_ascii_case("and")
    || word.eq_ignore_ascii_case("or")
    || word.eq_ignore_ascii_case("not")
    || word.eq_ignore_ascii_case("on")
    || word.eq_ignore_ascii_case("using")
    || word.eq_ignore_ascii_case("by")
    || word.eq_ignore_ascii_case("having")
    || word.eq_ignore_ascii_case("then")
    || word.eq_ignore_ascii_case("else")
    || word.eq_ignore_ascii_case("when")
    || word.eq_ignore_ascii_case("case")
    || word.eq_ignore_ascii_case("return")
    || word.eq_ignore_ascii_case("returning")
    || word.eq_ignore_ascii_case("set")
    || word.eq_ignore_ascii_case("values")
    || word.eq_ignore_ascii_case("in")
    || word.eq_ignore_ascii_case("between")
    || word.eq_ignore_ascii_case("like")
    || word.eq_ignore_ascii_case("ilike")
    || word.eq_ignore_ascii_case("similar")
    || word.eq_ignore_ascii_case("to")
    || word.eq_ignore_ascii_case("escape")
    || word.eq_ignore_ascii_case("is")
    || word.eq_ignore_ascii_case("of")
    || word.eq_ignore_ascii_case("zone")
    || word.eq_ignore_ascii_case("placing")
    || word.eq_ignore_ascii_case("for")
    || word.eq_ignore_ascii_case("over")
    || word.eq_ignore_ascii_case("as")
    || word.eq_ignore_ascii_case("nulls")
    || word.eq_ignore_ascii_case("any")
    || word.eq_ignore_ascii_case("some")
    || word.eq_ignore_ascii_case("exists")
    || word.eq_ignore_ascii_case("within")
    || word.eq_ignore_ascii_case("into")
    || word.eq_ignore_ascii_case("limit")
    || word.eq_ignore_ascii_case("offset")
    || word.eq_ignore_ascii_case("fetch")
    || word.eq_ignore_ascii_case("filter")
    || word.eq_ignore_ascii_case("union")
    || word.eq_ignore_ascii_case("intersect")
    || word.eq_ignore_ascii_case("except")
    || word.eq_ignore_ascii_case("join")
    || word.eq_ignore_ascii_case("outer")
    || word.eq_ignore_ascii_case("inner")
    || word.eq_ignore_ascii_case("left")
    || word.eq_ignore_ascii_case("right")
    || word.eq_ignore_ascii_case("full")
    || word.eq_ignore_ascii_case("cross")
    || word.eq_ignore_ascii_case("natural")
    || word.eq_ignore_ascii_case("default")
}

fn is_alias_terminator(bytes: &[u8], mut idx: usize) -> bool {
  while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
    idx += 1;
  }
  let Some(&b) = bytes.get(idx) else {
    return true;
  };
  if matches!(b, b',' | b';' | b')') {
    return true;
  }
  if !is_ident_start(b) {
    return false;
  }
  let start = idx;
  idx += 1;
  while idx < bytes.len() && is_ident_part(bytes[idx]) {
    idx += 1;
  }
  let Ok(word) = from_utf8(&bytes[start..idx]) else {
    return false;
  };
  word.eq_ignore_ascii_case("from")
    || word.eq_ignore_ascii_case("where")
    || word.eq_ignore_ascii_case("group")
    || word.eq_ignore_ascii_case("having")
    || word.eq_ignore_ascii_case("order")
    || word.eq_ignore_ascii_case("limit")
    || word.eq_ignore_ascii_case("offset")
    || word.eq_ignore_ascii_case("union")
    || word.eq_ignore_ascii_case("intersect")
    || word.eq_ignore_ascii_case("except")
    || word.eq_ignore_ascii_case("window")
    || word.eq_ignore_ascii_case("fetch")
    || word.eq_ignore_ascii_case("for")
    || word.eq_ignore_ascii_case("into")
    || word.eq_ignore_ascii_case("as")
}

fn next_non_ws_byte(bytes: &[u8], mut idx: usize) -> Option<u8> {
  while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
    idx += 1;
  }
  bytes.get(idx).copied()
}

fn is_ident_start(byte: u8) -> bool {
  byte.is_ascii_alphabetic() || byte == b'_'
}

fn is_ident_part(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$'
}

fn quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
  let mut idx = start + 1;
  while idx < bytes.len() {
    if bytes[idx] == quote {
      if bytes.get(idx + 1) == Some(&quote) {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  bytes.len()
}

fn escape_single_quoted_end(text: &str, mut idx: usize) -> usize {
  let bytes = text.as_bytes();
  while idx < bytes.len() {
    if bytes[idx] == b'\\' {
      idx += 1;
      if idx < bytes.len() {
        let ch = text[idx..].chars().next().unwrap_or('\0');
        idx += ch.len_utf8();
      }
      continue;
    }
    if bytes[idx] == b'\'' {
      if bytes.get(idx + 1) == Some(&b'\'') {
        idx += 2;
        continue;
      }
      return idx + 1;
    }
    idx += 1;
  }
  bytes.len()
}

fn node_list_schema_name(
  arena: &AstArena<'_>,
  node_li: anydb_parser::NodeList,
) -> Option<(Option<String>, String)> {
  let mut part_out = Vec::new();
  for &id in arena.list_slice(node_li) {
    match arena.node(id) {
      Node::Ident(ident) => part_out.push(ident.name.as_str().to_ascii_lowercase()),
      Node::Name { part_li, .. } => {
        for &part in arena.list_slice(*part_li) {
          if let Node::Ident(ident) = arena.node(part) {
            part_out.push(ident.name.as_str().to_ascii_lowercase());
          }
        }
      }
      _ => {}
    }
  }
  let name = part_out.pop()?;
  let schema = part_out.pop();
  Some((schema, name))
}

fn node_list_name(arena: &AstArena<'_>, node_li: anydb_parser::NodeList) -> Option<String> {
  let mut name = None;
  for &id in arena.list_slice(node_li) {
    match arena.node(id) {
      Node::Ident(ident) => name = Some(ident.name.as_str().to_owned()),
      Node::Name { part_li, .. } => {
        for &part in arena.list_slice(*part_li) {
          if let Node::Ident(ident) = arena.node(part) {
            name = Some(ident.name.as_str().to_owned());
          }
        }
      }
      Node::Expr(Expr::Literal {
        lit: Literal::String { value, .. },
        ..
      }) => name = Some(value.as_str().to_owned()),
      _ => {}
    }
  }
  name
}

fn type_and_elem_of_node(
  arena: &AstArena<'_>,
  id: anydb_parser::NodeId,
  src: &str,
) -> (SqlType, Option<SqlType>) {
  let Node::Type(type_name) = arena.node(id) else {
    return (SqlType::Text, None);
  };
  let base = type_name
    .builtin
    .unwrap_or_else(|| resolve_type_and_elem(type_name.span.slice(src)).0);
  if type_name.array_dim > 0 {
    return (SqlType::AnyArray, Some(base));
  }
  (base, None)
}

fn starts_with_statement_keyword(text: &str) -> bool {
  let head = text
    .trim_start()
    .split(|ch: char| !ch.is_ascii_alphabetic())
    .next()
    .unwrap_or_default();
  [
    "select", "with", "values", "insert", "update", "delete", "merge",
  ]
  .iter()
  .any(|keyword| head.eq_ignore_ascii_case(keyword))
}

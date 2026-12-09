//! Per-core engine wiring: catalog, auto-increment cache and executor state.

mod acl;
mod catalog_view;
mod directory;
mod directory_db;
mod id;
mod invalidation;
mod lazy;
mod persist;
mod runtime;
mod subscription;
mod table;
mod tenant;
mod util;
mod wake;

use core::cell::{Cell, RefCell};
use std::{
  collections::BTreeMap,
  rc::{Rc, Weak},
  time::Instant,
};

pub(crate) use acl::{
  DefaultAclKey, DefaultAclPayload, LoadedAclState, PRIV_ALL_TABLE, PRIV_DELETE, PRIV_INSERT,
  PRIV_REFERENCES, PRIV_SELECT, PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_UPDATE, PUBLIC_ROLE_ID,
  PgAclState, RoleDefaultPayload, TableAclPayload,
};
use anydb_autoid::{
  AutoIdErr, AutoIdKey, AutoIdKind, BoundedAutoIdCache, SysIdAllocator, TiKvAutoIdStore,
};
use anydb_base::{
  AuthCredential, ColId, DatabaseId, EngineKind, IndexId, KeyspaceSlot, LeaseOwnerId, NodeId,
  RoleId, RoleScope, RootScope, SchemaId, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
  TimeoutCeiling, UsageSlice, now_ms,
};
use anydb_catalog::{
  AdvisoryLockManager, CancelReason, Catalog, CatalogInvalidation, ColumnMeta, ConstraintMeta,
  DatabaseMeta, EnumTypeMeta, FIRST_USER_OID, IndexMeta, MetaKind, ReplicaIdentity, SchemaFence,
  SchemaValidator, TableExtList, TableMeta, TenantPolicy,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, GcQueue, GcTask};
use anydb_exec::{AutoIdCache, ExecContext, NoSysViewProvider};
use anydb_expr::{CastContext, can_cast};
use anydb_grpc::{GrpcCompression as WireCompression, GrpcCompressionCfg as WireCompressionCfg};
use anydb_index::{KvHnsw, KvHnswIndex};
#[cfg(feature = "mock")]
use anydb_kv::TsoBatcher;
use anydb_kv::{
  CoprClient, KeyspaceCodec, KvBackend, KvResult, LocalRegionCache, PdClient, TiKvClient,
  TiKvTransport, connect_transport, resolve_keyspace,
};
#[cfg(feature = "mock")]
use anydb_kv::{MockCluster, MockTiKvClient};
use anydb_pg_server::{is_local_pid, pid_core};
use anydb_plan::{
  CatalogView, ForeignKey, SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta, resolve_role_member,
};
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_spi::{PluginFuncDef, PluginOpDef, PluginRegistry, PluginSet, PluginTypeDef};
use anydb_sql_dialect::PgDialect;
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use anydb_sysview::{
  AdvisoryRemote, BackendSignal, Error as AnydbSysviewError, PublicationMeta, PublicationTableMeta,
  ReplicationSlotMeta, SequenceRefillHook, SequenceState, SetvalRequest, SubscriptionMeta,
  TriggerMeta,
};
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, RoleMember, TenantInvalidation, TenantMeta, TenantRole,
  TiKvTenantStore,
};
use anydb_trigger::{Event, Level, Timing};
use anydb_usage::{TiKvUsageStore, UsageSink};
pub(crate) use catalog_view::EmbedCatalog;
use hio::chan::{MAsyncTx, mpmc};
use hio_sync::{AbortSource, AbortToken};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, hash64};
pub use invalidation::RuntimeInvalidation;
pub use util::seed_id;
#[cfg(feature = "mock")]
pub(crate) use util::{mock_backend, resolve_mock_keyspace};
pub(crate) use util::{overload_match_score, seed_oid, unique_node_id};
pub(crate) use wake::LocalLockWake;

use crate::{
  auth::{EmbedTenantPlane, TenantSnapshot},
  catalog_store::{self, LoadedDb},
  cluster::{ClusterViewState, SessionActivity},
  config::{AnyDbConfig, GrpcCompression},
  error::{Error, Result},
  metric::RuntimeMetric,
  plugin_host::EmbedPluginHost,
  repl::EmbedReplBackend,
  sql::EmbedTable,
  tier2::{GinEntrySnapshot, HnswEntrySnapshot, PartEntrySnapshot, SqlRoutine, Tier2State},
};

/// Lease lifetime granted to one advisory-lock holder, in milliseconds.
pub(crate) const ADVISORY_LOCK_TTL_MS: u64 = 60_000;

/// Lifetime of one locally verified descriptor proof, in milliseconds.
///
/// The proof only skips the commit-time catalog read; it never weakens the
/// durable fence, which a live lease still rechecks on expiry.
pub(crate) const SCHEMA_VALIDATOR_TTL_MS: u64 = 200;

/// Logical identifier of the default `public` schema.
pub const PUBLIC_SCHEMA_ID: u64 = 1;
/// Default schema identifier used by embedded DDL.
pub const DEFAULT_SCHEMA_ID: SchemaId = SchemaId::new(1);

/// Registered view or materialized view inside one database.
#[derive(Debug, Clone)]
pub struct ViewEntry {
  /// Planner-facing view metadata.
  pub meta: ViewMeta,
  /// Defining `SELECT` query SQL.
  pub query_sql: String,
  /// Whether this entry is a `MATERIALIZED VIEW`.
  pub materialized: bool,
  /// Backing physical table identifier when materialized.
  pub backing_table: Option<TableId>,
}

/// Sequence state registered in one database.
#[derive(Debug, Clone)]
pub struct SequenceEntry {
  /// Planner-facing sequence metadata.
  pub meta: SequenceMeta,
  /// Last allocated value (`nextval`).
  pub current_val: i64,
  /// Increment step.
  pub increment_by: i64,
  /// Minimum inclusive value.
  pub min_value: i64,
  /// Maximum inclusive value.
  pub max_value: i64,
  /// Whether `nextval` has already advanced once.
  pub called: bool,
}

/// Logical replication publication registered in one database.
#[derive(Debug, Clone)]
pub struct PublicationEntry {
  /// Persisted PostgreSQL object identifier (`SYS_META_PUB`).
  pub pg_oid: u32,
  /// Publication name.
  pub name: String,
  /// Whether `FOR ALL TABLES` was specified.
  pub all_table: bool,
  /// Explicit table names when not `FOR ALL TABLES`.
  pub table_name_li: Vec<String>,
}

/// Logical replication subscription registered in one database.
#[derive(Debug, Clone)]
pub struct SubscriptionEntry {
  /// Persisted PostgreSQL object identifier (`SYS_META_SUB`).
  pub pg_oid: u32,
  /// Subscription name.
  pub name: String,
  /// Connection string supplied to `CREATE SUBSCRIPTION`.
  pub conninfo: String,
  /// Subscribed publication names.
  pub pub_li: Vec<String>,
  /// Whether replication is enabled.
  pub enabled: bool,
  /// Whether `binary = true` was requested.
  pub binary: bool,
  /// Whether initial `COPY` (`copy_data = true`) was requested.
  pub copy_data: bool,
  /// Whether slot creation (`create_slot = true`) was requested.
  pub create_slot: bool,
  /// Logical replication slot name on the remote publisher.
  pub slot_name: String,
}

/// Four-level key of one schema-qualified directory object.
type SchemaObjectKey = (TenantId, DatabaseId, SchemaId, LocalHipStr<'static>);
/// Three-level key indexing one table identifier.
type TableIdKey = (TenantId, DatabaseId, TableId);
/// Schema plus unqualified name of one table.
type TableName = (SchemaId, LocalHipStr<'static>);

/// Persisted specification signature of a sequence used to detect remote
/// `ALTER SEQUENCE` / `setval` changes across `reload_catalog` without
/// invalidating unchanged cached `AutoIdCache` windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SequenceSpecSig {
  pub pg_oid: u32,
  pub start: i64,
  pub current_val: i64,
  pub increment_by: i64,
  pub min_value: i64,
  pub max_value: i64,
  pub called: bool,
}

impl SequenceSpecSig {
  pub(crate) fn from_entry(entry: &SequenceEntry) -> Self {
    Self {
      pg_oid: entry.meta.pg_oid,
      start: entry.meta.start,
      current_val: entry.current_val,
      increment_by: entry.increment_by,
      min_value: entry.min_value,
      max_value: entry.max_value,
      called: entry.called,
    }
  }
}

/// Lazily populated per-database catalog view of one core.
///
/// The catalog keys tenants and databases by id, while a login names them. This
/// view holds only the databases a session actually touched; every entry is
/// loaded on demand from [`catalog_store::load_database`] and evicted with a
/// scope-local invalidation, so one tenant never pays for a peer's metadata.
#[derive(Debug, Default)]
pub struct TenantCatalog {
  tenant_by_name: HashMap<LocalHipStr<'static>, TenantId>,
  tenant_name: HashMap<TenantId, LocalHipStr<'static>>,
  db_by_name: HashMap<(TenantId, LocalHipStr<'static>), DatabaseId>,
  db_name: HashMap<(TenantId, DatabaseId), LocalHipStr<'static>>,
  db_meta: HashMap<(TenantId, DatabaseId), DatabaseMeta>,
  schema_map: HashMap<(TenantId, DatabaseId, SchemaId), SchemaMeta>,
  schema_by_name: HashMap<(TenantId, DatabaseId, LocalHipStr<'static>), SchemaId>,
  table_by_name: HashMap<SchemaObjectKey, EmbedTable>,
  table_id_index: HashMap<TableIdKey, TableName>,
  view_map: HashMap<SchemaObjectKey, ViewEntry>,
  sequence_map: HashMap<SchemaObjectKey, SequenceEntry>,
  persisted_seq_map: HashMap<SchemaObjectKey, SequenceSpecSig>,
  enum_map: HashMap<SchemaObjectKey, EnumTypeMeta>,
  publication_map: HashMap<(TenantId, DatabaseId, LocalHipStr<'static>), PublicationEntry>,
  subscription_map: HashMap<(TenantId, DatabaseId, LocalHipStr<'static>), SubscriptionEntry>,
  /// Tenants whose complete database list has been loaded into this view.
  ///
  /// A single lazy `ensure_db_loaded` inserts one database row without proving
  /// that the tenant's whole list is resident, so the marker is the only sound
  /// signal for [`EngineCtx::ensure_tenant_dbs_loaded`].
  tenant_dbs_loaded: HashSet<TenantId>,
}

/// Catalog descriptor of one embedded `CREATE TABLE`.
pub struct CreateTableSpec {
  /// Target schema.
  pub schema_id: SchemaId,
  /// Relation name.
  pub name: String,
  /// Column descriptors.
  pub column_li: Vec<ColumnMeta>,
  /// Constraint descriptors.
  pub constraint_li: Vec<ConstraintMeta>,
  /// Secondary indexes.
  pub index_li: Vec<IndexMeta>,
  /// Owning role written into the catalog row.
  pub owner: RoleId,
  /// Whether this is a session-private temporary table.
  pub temporary: bool,
  /// Whether the table is unlogged.
  pub unlogged: bool,
}

/// Fully-qualified name of one relation inside a tenant database.
#[derive(Clone, Copy)]
pub(crate) struct TableRef<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Relation name.
  pub name: &'a str,
}

/// Optional embedded extensions of one table descriptor.
pub struct TableExt<'a> {
  /// Identity column, when the table declares one.
  pub identity_col: Option<ColId>,
  /// Foreign-key constraints.
  pub fk_li: &'a [ForeignKey],
}

/// Login role fields of one `CREATE ROLE`.
pub struct CreateRoleSpec<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Database the role may connect to, when the catalog grants one up front.
  pub allowed_db_id: Option<DatabaseId>,
  /// Role name.
  pub name: &'a str,
  /// Privilege scope.
  pub scope: RoleScope,
  /// Whether the role may log in.
  pub can_login: bool,
  /// `rolcreatedb` equivalent.
  pub can_create_db: bool,
  /// `rolcreaterole` equivalent.
  pub can_create_role: bool,
  /// `rolbypassrls` equivalent.
  pub bypass_rls: bool,
  /// `rolreplication` equivalent.
  pub can_replicate: bool,
  /// SCRAM verifier, when the role can log in.
  pub scram_verifier: Option<Vec<u8>>,
}

/// Builds the shared distributed identity of one serial column.
///
/// Embedded tables carry 56-bit seeded logical ids, which cannot share the
/// 31-bit table domain of a column key. Their physical table id is unique per
/// storage table, so it is the stable key component in that case.
pub(crate) fn auto_id_key_for_column(
  table: &TableMeta,
  col: ColId,
) -> Result<(AutoIdKey, AutoIdKind)> {
  let kind = table
    .column(col)
    .map_or(AutoIdKind::Int8, |meta| match meta.pg_type {
      SqlType::Int4 => AutoIdKind::Int4,
      _ => AutoIdKind::Int8,
    });
  let logical_id = table.table_id.get();
  let table_key = if logical_id <= AutoIdKey::MAX_COLUMN_TABLE_ID {
    logical_id
  } else {
    u64::try_from(table.phys_table_id)
      .map_err(|_| Error::Session(String::from("physical table id must be positive")))?
  };
  let key = AutoIdKey::column(
    table.tenant_id.get(),
    table.db_id.get(),
    table_key,
    col.get(),
  )?;
  Ok((key, kind))
}

/// Balances [`SequenceState::begin_eval`] and [`SequenceState::finish_eval`]
/// around one retryable routine, including early error returns.
///
/// While the guard is alive, values already handed out by `nextval` enter the
/// replay buffer, so rerunning the routine after a cooperative refill observes
/// the same values instead of consuming fresh ones.
pub(crate) struct SequenceEvalGuard {
  sequence: Rc<RefCell<SequenceState>>,
}

impl SequenceEvalGuard {
  /// Marks the start of one retryable routine evaluation.
  pub(crate) fn new(sequence: Rc<RefCell<SequenceState>>) -> Self {
    sequence.borrow_mut().begin_eval();
    Self { sequence }
  }
}

impl Drop for SequenceEvalGuard {
  fn drop(&mut self) {
    self.sequence.borrow_mut().finish_eval();
  }
}

/// Shared handles used to allocate one sequence value.
///
/// The struct owns only `Rc` clones so a system-function host can reserve a
/// value from an async callback without borrowing the whole engine.
#[derive(Clone)]
pub(crate) struct SequenceRuntime {
  auto_id: Rc<AutoIdCache>,
  catalog: Rc<Catalog<KvBackend>>,
  dir: Rc<RefCell<TenantCatalog>>,
  sequence: Rc<RefCell<SequenceState>>,
}

impl SequenceRuntime {
  /// Builds a runtime over the sequence and catalog handles of one engine core.
  fn new(
    auto_id: Rc<AutoIdCache>,
    catalog: Rc<Catalog<KvBackend>>,
    dir: Rc<RefCell<TenantCatalog>>,
    sequence: Rc<RefCell<SequenceState>>,
  ) -> Self {
    Self {
      auto_id,
      catalog,
      dir,
      sequence,
    }
  }

  /// Resolves the distributed key of one sequence.
  ///
  /// A sequence owned by a `SERIAL`/identity column shares the DML column key,
  /// so explicit `nextval` and implicit allocation never collide. A standalone
  /// sequence uses `(table_id = 0, col_id = pg_oid)`.
  fn auto_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    pg_oid: u32,
  ) -> Result<(AutoIdKey, AutoIdKind)> {
    let owner = {
      let dir = self.dir.borrow();
      dir.table_li(tenant_id, db_id).find_map(|(_, embed)| {
        if embed.meta.schema_id != schema_id {
          return None;
        }
        let col_id = embed.identity_col?;
        let col = embed.meta.column(col_id)?;
        let expected = format!("{}_{}_seq", embed.meta.name.as_str(), col.name.as_str());
        expected
          .eq_ignore_ascii_case(name)
          .then(|| (embed.meta.clone(), col_id))
      })
    };
    match owner {
      Some((table, col_id)) => auto_id_key_for_column(&table, col_id),
      None => Ok((
        AutoIdKey::column(tenant_id.get(), db_id.get(), 0, pg_oid)?,
        AutoIdKind::Int8,
      )),
    }
  }

  /// Reserves the next value of one sequence from the distributed allocator.
  async fn alloc_nextval(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let entry = self
      .dir
      .borrow()
      .sequence_in(tenant_id, db_id, schema_id, name)
      .cloned()
      .ok_or_else(|| Error::Session(format!("sequence \"{name}\" does not exist")))?;
    if entry.increment_by <= 0 {
      return Err(Error::Session(format!(
        "sequence \"{name}\" requires a positive increment"
      )));
    }
    let (key, kind) = self.auto_key(tenant_id, db_id, schema_id, name, entry.meta.pg_oid)?;
    let count = u64::try_from(entry.increment_by)
      .map_err(|_| Error::Session(String::from("sequence increment is too large")))?;
    // The wall clock only paces cache refills; the CAS allocator orders values.
    let range = self
      .auto_id
      .alloc_batch_budget(key, kind, count, now_ms(), budget)
      .await
      .map_err(|err| Error::Session(err.to_string()))?;
    let value = *range.start();
    if value < entry.min_value || value > entry.max_value {
      return Err(Error::Session(format!(
        "sequence \"{name}\" exceeded its bounds"
      )));
    }
    if let Some(slot) = self
      .dir
      .borrow_mut()
      .sequence_mut_in(tenant_id, db_id, schema_id, name)
    {
      slot.current_val = value;
      slot.called = true;
    }
    self
      .sequence
      .borrow_mut()
      .setval_local(tenant_id, db_id, schema_id, name, value);
    Ok(value)
  }

  /// Persists and rebases a sequence watermark for `setval` or `RESTART IDENTITY`.
  pub(crate) async fn apply_setval(
    &self,
    req: &SetvalRequest,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let mut entry = self
      .dir
      .borrow()
      .sequence_in(req.tenant_id, req.db_id, req.schema_id, &req.name)
      .cloned()
      .ok_or_else(|| Error::Session(format!("sequence \"{}\" does not exist", req.name)))?;
    if req.value < entry.min_value || req.value > entry.max_value {
      return Err(Error::Session(format!(
        "setval: value {} is out of bounds for sequence \"{}\" ({}..{})",
        req.value, req.name, entry.min_value, entry.max_value
      )));
    }
    entry.current_val = req.value;
    entry.called = req.is_called;
    catalog_store::persist_sequence_row(&self.catalog, req.tenant_id, req.db_id, &entry, budget)
      .await?;
    self
      .dir
      .borrow_mut()
      .insert_sequence(req.tenant_id, req.db_id, entry.clone());
    let (key, kind) = self.auto_key(
      req.tenant_id,
      req.db_id,
      req.schema_id,
      &req.name,
      entry.meta.pg_oid,
    )?;
    let watermark = if req.is_called {
      req.value
    } else {
      req.value.saturating_sub(entry.increment_by)
    };
    self
      .auto_id
      .force_rebase_budget(key, kind, watermark, budget)
      .await
      .map_err(|err| Error::Session(err.to_string()))?;
    self.sequence.borrow_mut().push_setval_done(req.clone());
    Ok(())
  }

  /// Reserves every value requested since the last refill round.
  async fn refill_pending(&self, budget: TimeoutBudget) -> Result<()> {
    let setval_li = self.sequence.borrow_mut().take_setval_li();
    for req in setval_li {
      self.apply_setval(&req, budget).await?;
    }
    let request_li = self.sequence.borrow_mut().take_request_li();
    for request in request_li {
      let value = self
        .alloc_nextval(
          request.tenant_id,
          request.db_id,
          request.schema_id,
          &request.name,
          budget,
        )
        .await?;
      self.sequence.borrow_mut().push_allocated(
        request.tenant_id,
        request.db_id,
        request.schema_id,
        &request.name,
        value,
      );
    }
    Ok(())
  }
}

/// One core's engine handles.
type UsageBucketMap = BTreeMap<(u64, u64), UsageSlice>;
/// Cached login snapshot of one tenant.
type TenantSnapshotMap = HashMap<TenantId, Rc<TenantSnapshot>>;
/// Local DDL invalidation producer forwarded to the Infra core.
type InvalidationTx = MAsyncTx<mpmc::Ring<CatalogInvalidation>>;
/// Lazy load state of every database a session touched.
type DbStateMap = HashMap<(TenantId, DatabaseId), DbState>;
type SubAbortMap = HashMap<(TenantId, DatabaseId, LocalHipStr<'static>), (u64, AbortSource)>;
type LocalAbortHook = RefCell<Option<Rc<dyn Fn(u32)>>>;

/// Lazy load state and invalidation epoch of one `(tenant_id, db_id)`.
#[derive(Debug, Clone, Copy, Default)]
struct DbState {
  /// Monotonic epoch bumped by every scoped invalidation.
  epoch: u64,
  /// Whether the database objects are resident in the tenant catalog.
  loaded: bool,
}

/// One local backend registered for cross-node cancellation.
pub(crate) struct CancelReg {
  /// Abort source observed by the owning session.
  pub source: Rc<AbortSource>,
  /// Secret a `CancelAuth::WireSecret` signal must reproduce, if any.
  pub wire_secret: Option<Vec<u8>>,
}
pub struct EngineCtx {
  /// Node identifier stamped into usage messages.
  pub node_id: u32,
  /// Worker core index of this engine inside its compute node.
  ///
  /// Sibling cores share `node_id` but differ here, so a cluster listener can
  /// suppress only the echo of its own core while still delivering a notice
  /// published on another core of the same node.
  pub core_id: Cell<usize>,
  /// Catalog bound to this core's TiKV client.
  pub catalog: Rc<Catalog<KvBackend>>,
  /// Per-core auto-increment windows.
  pub auto_id: Rc<AutoIdCache>,
  /// Cluster-global identifier allocator over `SYS_AUTOID`.
  pub sys_id: Rc<SysIdAllocator<TiKvAutoIdStore<KvBackend>>>,
  /// Executor state shared by statements of this core.
  pub exec: ExecContext<PgDialect, NoSysViewProvider>,
  /// Lazily loaded per-database catalog view of this core.
  pub dir: Rc<RefCell<TenantCatalog>>,
  /// Per-core PostgreSQL table ACL, default-privilege, and default-role table.
  pub acl: RefCell<PgAclState>,
  /// Cluster handle used to open more clients on this thread.
  ///
  /// A real-cluster engine keeps an unused empty mock handle so the embedded
  /// replication backend and mock helpers stay callable; storage itself goes
  /// through [`Self::real_client`].
  #[cfg(feature = "mock")]
  pub cluster: MockCluster,
  /// Real TiKV client when the engine targets a cluster.
  pub real_client: Option<TiKvClient>,
  /// Shared per-core transport behind every real TiKV client.
  pub real_transport: Option<TiKvTransport>,
  /// Shared per-core coprocessor client (populated when targeting real TiKV).
  pub copr_client: Option<Rc<CoprClient<KvBackend>>>,
  /// Real PD client when the engine targets a cluster.
  pub real_pd: Option<Rc<PdClient>>,
  /// Resolved keyspace.
  pub keyspace: KeyspaceCodec,
  /// Creation-time template for `CREATE TENANT`.
  pub default_tenant_timeout: TimeoutCeiling,
  /// Allocate a conflict identity only after the arbiter probe.
  pub on_conflict_defer_autoid: bool,
  /// Whether READ COMMITTED checks the commit timestamp of each read.
  pub enable_rc_check_ts: bool,
  /// Per-core region routing cache.
  pub region_cache: LocalRegionCache,
  /// Timestamp source of this core, mock or transport-backed.
  pub tso: EmbedTso,
  /// Table stores opened by DDL and DML of this core.
  pub table_store: RefCell<HashMap<TableId, TableStore>>,
  /// Zero-RPC, lease-backed descriptor version proof of this node.
  pub(crate) schema_validator: Option<Rc<SchemaValidator>>,
  /// Worker counters exposed by `/metrics`.
  pub metric: Rc<RuntimeMetric>,
  /// Worker sink forwarding usage slices to the Infra core.
  pub usage_sink: RefCell<Option<UsageSink>>,
  /// Local DDL invalidations forwarded to the Infra core for cross-worker fan-out.
  inv_tx: RefCell<Option<InvalidationTx>>,
  /// Per-database lazy load state and invalidation epochs.
  db_state: RefCell<DbStateMap>,
  /// Per-tenant role, membership and database snapshot used by login.
  pub(crate) tenant_cache: RefCell<TenantSnapshotMap>,
  /// Pending dropped table ranges queued for GC safe-point drain.
  gc_queue: RefCell<GcQueue>,
  /// Shared online DDL executor of this core, created on first use.
  ddl_exec: RefCell<Option<Rc<DdlExecutor<KvBackend>>>>,
  /// Compacted usage totals indexed by `(tenant_id, db_id)`.
  usage_committed: RefCell<UsageBucketMap>,
  /// PL/pgSQL, trigger, partition, row-security and `NOTIFY` state of this core.
  pub tier2: Tier2State,
  /// Per-core advisory-lease manager for sessions of this core.
  ///
  /// The durable authority is `SYS_ADVISORY_LOCK` arbitrated through TiKV CAS;
  /// this handle only tracks the leases those sessions currently hold.
  pub advisory: Rc<AdvisoryLockManager<KvBackend>>,
  /// Local release signal woken by every advisory unlock of this process.
  pub(crate) lock_wake: Rc<LocalLockWake>,
  /// Cached cluster activity and replication rows.
  pub cluster_view: RefCell<ClusterViewState>,
  /// Backend signals staged for the asynchronous catalog writer.
  pub signal_li: Rc<RefCell<Vec<BackendSignal>>>,
  /// Local backend activity exposed by `pg_stat_activity`.
  pub activity_map: RefCell<HashMap<u32, SessionActivity>>,
  /// Local backends that a cross-node cancel signal can abort, together with
  /// the wire cancel secret a remote node must present.
  pub(crate) cancel_map: RefCell<HashMap<u32, CancelReg>>,
  /// Reason of the latest cancel signal delivered to each local backend.
  pub(crate) cancel_reason_map: RefCell<HashMap<u32, CancelReason>>,
  /// Wire-level abort callback notifying the host server's cancel registry.
  pub(crate) local_abort_hook: LocalAbortHook,
  /// Core count of the cancel hub that allocated this node's wire pids.
  ///
  /// Zero means sessions use the embedded pid layout instead of a server
  /// allocator, so node ownership is decoded from the high bits.
  pid_route_core_cnt: Cell<usize>,
  /// Per-core replay buffer shared by every session of this core.
  ///
  /// Values are reserved from the cluster-global `SYS_AUTOID` allocator; the
  /// buffer only replays values already reserved by a retryable evaluation and
  /// never mints an authoritative sequence value on its own.
  pub sequence: Rc<RefCell<SequenceState>>,
  /// Active background inbound subscription abort handles keyed by `(tenant, db, name)`.
  pub(crate) sub_abort: Rc<RefCell<SubAbortMap>>,
  /// Monotonic id generator for inbound subscription worker registrations.
  next_sub_id: Cell<u64>,
  /// Per-core PostgreSQL extension function, operator, type, and GUC registry.
  pub plugin_reg: Rc<RefCell<PluginRegistry>>,
  /// Per-core plugin lifecycle and optional native C-ABI host.
  pub(crate) plugin_host: Rc<EmbedPluginHost>,
  /// Weak handles of every tenant plane registered on this core.
  tenant_plane_li: RefCell<Vec<Weak<EmbedTenantPlane>>>,
}

/// Whether the lease map still holds a verification younger than the lease.
impl EngineCtx {
  /// Whether the node-local lease proof accepts `fence` at `now`.
  ///
  /// The validator is zero-RPC: a live lease whose applied version equals the
  /// planned descriptor version skips the commit-time catalog read entirely.
  pub fn is_schema_fence_fresh(&self, fence: &SchemaFence, _now: Instant) -> bool {
    self
      .schema_validator
      .as_ref()
      .is_some_and(|validator| validator.check(fence, now_ms()).is_ok())
  }

  /// Records one successful commit-time verification of `fence`.
  ///
  /// The proof is a short-lived node lease carrying the verified version, so a
  /// later commit can reuse it until the TTL elapses or an invalidation raises
  /// the applied floor.
  pub fn record_schema_fence_verified(&self, fence: &SchemaFence, _now: Instant) {
    let Some(validator) = &self.schema_validator else {
      return;
    };
    let now = now_ms();
    let lease = anydb_catalog::NodeLease {
      node_id: validator.node_id(),
      owner_id: LeaseOwnerId::new(self.node_owner_raw()),
      expire_ts_ms: now.saturating_add(SCHEMA_VALIDATOR_TTL_MS),
      applied_schema_ver: fence.version,
      oldest_active_start_ts: 0,
    };
    if validator.observe_lease(&lease, now) {
      validator.apply_ver(fence.version);
    }
  }

  /// Whether the node-local schema proof lease is still live.
  #[doc(hidden)]
  pub fn schema_validator_live(&self) -> bool {
    self
      .schema_validator
      .as_ref()
      .is_some_and(|validator| validator.lease_live(now_ms()))
  }

  /// Attaches the current node-local fence proof to a transaction.
  pub(crate) fn attach_schema_validator(&self, txn: &mut SqlTxn) {
    if let Some(validator) = &self.schema_validator {
      txn.attach_schema_validator(Rc::clone(validator));
    }
  }
}

fn init_plugin_set() -> (Rc<RefCell<PluginRegistry>>, Rc<EmbedPluginHost>) {
  let set = builtin_plugin_set();
  let mut reg = PluginRegistry::new();
  let host = EmbedPluginHost::new();
  host.configure_from_set(&set);
  let _ = set.populate(&mut reg);
  (Rc::new(RefCell::new(reg)), Rc::new(host))
}

/// Timestamp source of one embedded engine.
#[derive(Clone)]
pub enum EmbedTso {
  /// Deterministic mock cluster behind its own micro-batcher.
  #[cfg(feature = "mock")]
  Mock(TsoBatcher<MockCluster>),
  /// Shared real transport and its single TSO micro-batcher.
  Real(TiKvTransport),
}

impl EmbedTso {
  /// Allocates one timestamp from the active source.
  pub async fn tso(&self) -> KvResult<u64> {
    match self {
      #[cfg(feature = "mock")]
      Self::Mock(batcher) => batcher.tso().await,
      Self::Real(transport) => transport.tso().await,
    }
  }
}

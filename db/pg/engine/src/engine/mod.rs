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
mod sequence;
mod subscription;
mod table;
mod tenant;
mod util;

use core::cell::{Cell, RefCell};
use std::{
  collections::BTreeMap,
  rc::{Rc, Weak},
  time::Instant,
};

pub(crate) use acl::{
  DefaultAclKey, DefaultAclPayload, LoadedAclState, PRIV_ALL_TABLE, PRIV_DELETE, PRIV_INSERT,
  PRIV_REFERENCES, PRIV_SELECT, PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_UPDATE, PUBLIC_ROLE_ID,
  PgAclState, RoleDefaultPayload, TableAclGrant, TableAclPayload,
};
use anydb_autoid::{
  AutoIdErr, AutoIdKey, AutoIdKind, BoundedAutoIdCache, SysIdAllocator, TiKvAutoIdStore,
};
use anydb_base::{
  AuthCredential, ColId, DatabaseId, EngineKind, IndexId, KeyspaceSlot, LeaseOwnerId, NodeId,
  RoleId, RoleScope, RootScope, SchemaId, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
  TimeoutCeiling, Tso, UsageSlice, now_ms,
};
use anydb_catalog::{
  AdvisoryLockManager, CancelReason, Catalog, CatalogInvalidation, ColumnMeta, ConstraintMeta,
  DatabaseMeta, EnumTypeMeta, FIRST_USER_OID, IndexMeta, MeshLockWake, MetaKind, ReplicaIdentity,
  SchemaFence, SchemaValidator, TableExtList, TableMeta, TenantPolicy,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, GcQueue, GcTask};
use anydb_exec::AutoIdCache;
use anydb_expr::{CastContext, can_cast};
use anydb_index::{KvHnsw, KvHnswIndex};
use anydb_kv::{
  CoprClient, KeyspaceCodec, KvClient, KvResult, LocalRegionCache, PdClient, TiKvClient,
  TiKvTransport, connect_transport, resolve_keyspace,
};
use anydb_net::{PID_CORE_MAX, pid_core};
use anydb_plan::{
  CatalogView, ForeignKey, SchemaMeta, SequenceMeta, TableSnapshot, ViewMeta, resolve_role_member,
};
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_spi::{PluginFuncDef, PluginOpDef, PluginRegistry, PluginSet, PluginTypeDef};
use anydb_runtime::{AnyDbConfig, Error, Result, RuntimeMetric};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use anydb_sysview::{
  BackendSignal, PublicationMeta, PublicationTableMeta, ReplicationSlotMeta, SequenceState,
  SetvalRequest, SubscriptionMeta, TriggerMeta,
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
pub(crate) use util::{overload_match_score, seed_oid};

use crate::{
  auth::{EmbedTenantPlane, TenantSnapshot},
  catalog_store::{self, LoadedDb},
  cluster::{ClusterViewState, LocalAbortHook, PeerDbHook, SessionActivity},
  plugin_host::EmbedPluginHost,
  repl::EmbedReplBackend,
  sql::EmbedTable,
  tier2::{PartEntrySnapshot, SqlRoutine, Tier2State},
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
  /// Whether the materialized view has been populated.
  pub populated: bool,
  /// Durable monotonic refresh epoch.
  pub refresh_epoch: u64,
  /// Exclusive per-view refresh fence token while a concurrent refresh runs.
  pub refresh_fence: Option<u64>,
}

/// Sequence state registered in one database.
#[derive(Debug, Clone)]
pub struct SequenceEntry {
  /// Planner-facing sequence metadata.
  pub meta: SequenceMeta,
  /// Owning `(table_id, col_id)` of a `SERIAL`/identity sequence.
  ///
  /// Persisted at creation so `nextval`/`setval` resolve the shared DML column
  /// key without scanning tables or reconstructing the sequence name.
  pub owned_by: Option<(TableId, ColId)>,
  /// Whether this sequence is the allocator of a `SERIAL`/identity column
  /// created together with its table.
  ///
  /// Only such a sequence shares the durable column watermark. An independent
  /// sequence attached later through `ALTER SEQUENCE ... OWNED BY` records
  /// [`Self::owned_by`] for dependency cascades alone and keeps its own
  /// `(0, pg_oid)` allocation key, so it never rewinds the owning column.
  pub binds_column_auto_id: bool,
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

/// One incremental privilege update of a single role on one table.
///
/// The catalog applies it to the latest committed bitmap, so concurrent
/// `GRANT`/`REVOKE` statements compose instead of overwriting each other.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TableAclDelta {
  /// Updated grantee.
  pub role_id: RoleId,
  /// Privilege bits to add.
  pub grant_bits: u16,
  /// Privilege bits to remove.
  pub revoke_bits: u16,
}

/// One write of a table's single ACL record.
#[derive(Debug)]
pub(crate) enum TableAclUpdate {
  /// Whole-record replacement used by table creation and database cloning.
  Full(Vec<TableAclGrant>),
  /// Per-role bit merges applied against the latest stored bitmap.
  DeltaList(Vec<TableAclDelta>),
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

/// Allocation policy signature of a sequence.
///
/// Comparing these fields of the resident entry with a freshly loaded one
/// detects remote `ALTER SEQUENCE` and `setval` changes without a parallel
/// signature cache. The local allocation cursor is deliberately excluded: it
/// advances without being persisted, so comparing it would drop healthy
/// `AutoIdCache` windows after every local `nextval`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SequenceSpecSig {
  pub pg_oid: u32,
  pub start: i64,
  pub increment_by: i64,
  pub min_value: i64,
  pub max_value: i64,
}

impl SequenceSpecSig {
  pub(crate) fn from_entry(entry: &SequenceEntry) -> Self {
    Self {
      pg_oid: entry.meta.pg_oid.get(),
      start: entry.meta.start,
      increment_by: entry.increment_by,
      min_value: entry.min_value,
      max_value: entry.max_value,
    }
  }
}

/// Lazily populated per-database catalog view of one core.
///
/// The catalog keys tenants and databases by id, while a login names them. This
/// view holds only the databases a session actually touched; every entry is
/// loaded on demand from [`catalog_store::load_database`]. A scope-local
/// invalidation only marks the scope stale, so the resident rows stay readable
/// until the next entry point replaces them atomically.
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

pub(crate) use sequence::{SequenceEvalGuard, SequenceRuntime};

/// One core's engine handles.
type UsageBucketMap = BTreeMap<(u64, u64), UsageSlice>;
/// Cached login snapshot of one tenant.
type TenantSnapshotMap = HashMap<TenantId, Rc<TenantSnapshot>>;
/// Local DDL invalidation producer forwarded to the Infra core.
type InvalidationTx = MAsyncTx<mpmc::Ring<CatalogInvalidation>>;
/// Lazy load state of every database a session touched.
type DbStateMap = HashMap<(TenantId, DatabaseId), DbState>;
type SubAbortMap = HashMap<(TenantId, DatabaseId, LocalHipStr<'static>), (u64, AbortSource)>;

/// Lazy load state and invalidation epochs of one `(tenant_id, db_id)`.
#[derive(Debug, Clone, Copy, Default)]
struct DbState {
  /// Monotonic epoch bumped by every scoped invalidation.
  epoch: u64,
  /// Monotonic generation bumped by every invalidation of this database.
  ///
  /// A loader captures the generation before its storage read and only marks
  /// the scope loaded when the generation is unchanged, so an invalidation
  /// arriving across the read is never lost.
  inv_gen: u64,
  /// Generation whose snapshot was last written to the resident view.
  ///
  /// A load that finishes after a newer generation already applied is skipped
  /// instead of rolling the resident view back to its older snapshot.
  applied_inv_gen: Option<u64>,
  /// Generation at which `evict_db_scope_at` evicted this scope.
  evicted_inv_gen: Option<u64>,
  /// Highest storage TSO that observed this database existing in TiKV.
  exist_ts: Tso,
  /// Highest `DatabaseDropped` commit TSO applied to this scope.
  dropped_ts: Tso,
  /// Whether the resident objects match the latest committed catalog.
  loaded: bool,
}

/// One local backend registered for cross-node cancellation.
pub(crate) struct CancelReg {
  /// Abort source observed by the owning session.
  pub source: Rc<AbortSource>,
}
pub struct EngineCtx<B: KvClient = TiKvClient> {
  /// Compute-node identifier inside `1..=PID_NODE_MASK`, stamped into usage
  /// messages and wire pids.
  pub node_id: NodeId,
  /// Worker core index of this engine inside its compute node.
  ///
  /// Sibling cores share `node_id` but differ here, so a cluster listener can
  /// suppress only the echo of its own core while still delivering a notice
  /// published on another core of the same node.
  pub core_id: Cell<usize>,
  /// Catalog bound to this core's TiKV client.
  pub catalog: Rc<Catalog<B>>,
  /// Per-core auto-increment windows.
  pub auto_id: Rc<AutoIdCache<B>>,
  /// Cluster-global identifier allocator over `SYS_AUTOID`.
  pub sys_id: Rc<SysIdAllocator<TiKvAutoIdStore<B>>>,
  /// Per-operator memory budget in bytes.
  pub work_mem: usize,
  /// Lazily loaded per-database catalog view of this core.
  pub dir: Rc<RefCell<TenantCatalog>>,
  /// Per-core PostgreSQL table ACL, default-privilege, and default-role table.
  pub acl: RefCell<PgAclState>,
  /// Active storage backend of this core.
  ///
  /// The handle is a static generic, so an injected client keeps monomorphised
  /// storage calls and no storage enum dispatch.
  pub backend: B,
  /// Shared per-core transport behind every real TiKV client.
  pub real_transport: Option<TiKvTransport>,
  /// Shared per-core coprocessor client (populated when targeting real TiKV).
  pub copr_client: Option<Rc<CoprClient<B>>>,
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
  /// Timestamp source of this core, backed by its static client.
  pub tso: EmbedTso<B>,
  /// Table stores opened by DDL and DML of this core.
  pub table_store: RefCell<HashMap<TableId, TableStore>>,
  /// Zero-RPC, lease-backed descriptor version proof of this node.
  pub(crate) schema_validator: Rc<SchemaValidator>,
  /// Worker counters exposed by `/metrics`.
  pub metric: Rc<RuntimeMetric>,
  /// Worker sink forwarding usage slices to the Infra core.
  pub usage_sink: RefCell<Option<UsageSink>>,
  /// Local DDL invalidations forwarded to the Infra core for cross-worker fan-out.
  inv_tx: RefCell<Option<InvalidationTx>>,
  /// Whether the last targeted forward dropped because the ring was full.
  ///
  /// The next forward then publishes a full invalidation first, so a saturated
  /// ring can never silently leave a sibling core with a stale descriptor.
  inv_overflow: Cell<bool>,
  /// Last wall-clock millisecond when the node lease was published.
  pub(crate) last_node_lease_ms: Cell<u64>,
  /// Applied catalog epoch carried by the last published node lease.
  pub(crate) last_node_lease_ver: Cell<u64>,
  /// Per-database lazy load state and invalidation epochs.
  db_state: RefCell<DbStateMap>,
  /// Per-tenant role, membership and database snapshot used by login.
  pub(crate) tenant_cache: RefCell<TenantSnapshotMap>,
  /// Pending dropped table ranges queued for GC safe-point drain.
  gc_queue: RefCell<GcQueue>,
  /// Shared online DDL executor of this core, created on first use.
  ddl_exec: RefCell<Option<Rc<DdlExecutor<B>>>>,
  /// Compacted usage totals indexed by `(tenant_id, db_id)`.
  usage_committed: RefCell<UsageBucketMap>,
  /// PL/pgSQL, trigger, partition, row-security and `NOTIFY` state of this core.
  pub tier2: Tier2State<B>,
  /// Per-core advisory-lease manager for sessions of this core.
  ///
  /// The durable authority is `SYS_ADVISORY_LOCK` arbitrated through TiKV CAS;
  /// this handle only tracks the leases those sessions currently hold.
  pub advisory: Rc<AdvisoryLockManager<B>>,
  /// Local release signal woken by every advisory unlock of this process.
  pub(crate) lock_wake: Rc<MeshLockWake>,
  /// Cached cluster activity and replication rows.
  pub cluster_view: RefCell<ClusterViewState>,
  /// Backend signals staged for the asynchronous catalog writer.
  pub signal_li: Rc<RefCell<Vec<BackendSignal>>>,
  /// Local backend activity exposed by `pg_stat_activity`.
  pub activity_map: RefCell<HashMap<u32, SessionActivity>>,
  /// Local backends a cross-node cancel signal can abort.
  ///
  /// Secret verification lives in the protocol server's cancel registry, so an
  /// engine entry only carries the abort source of its session.
  pub(crate) cancel_map: RefCell<HashMap<u32, CancelReg>>,
  /// Reason of the latest cancel signal delivered to each local backend.
  pub(crate) cancel_reason_map: RefCell<HashMap<u32, CancelReason>>,
  /// Wire-level abort state of every worker core bound to this engine.
  ///
  /// Entries are keyed by worker core, so a sibling worker registering its
  /// listener state never replaces another worker's registration.
  pub(crate) local_abort_hook: RefCell<HashMap<usize, LocalAbortHook>>,
  /// Multi-core broadcast bus of this node.
  pub(crate) peer_db_hook: RefCell<Option<PeerDbHook>>,
  /// Per-core replay buffer shared by every session of this core.
  ///
  /// Values are reserved from the cluster-global `SYS_AUTOID` allocator; the
  /// buffer only replays values already reserved by a retryable evaluation and
  /// never mints an authoritative sequence value on its own.
  pub sequence: Rc<RefCell<SequenceState>>,
  /// GC control-plane source of this core, installed by the concrete boot path.
  ///
  /// A purely injected backend leaves it unset and owns its GC control plane.
  pub(crate) gc: Option<Rc<PdClient>>,
  /// Active background inbound subscription abort handles keyed by `(tenant, db, name)`.
  pub(crate) sub_abort: Rc<RefCell<SubAbortMap>>,
  /// Monotonic id generator for inbound subscription worker registrations.
  next_sub_id: Cell<u64>,
  /// Per-core PostgreSQL extension function, operator, type, and GUC registry.
  pub plugin_reg: Rc<RefCell<PluginRegistry>>,
  /// Per-core plugin lifecycle and optional native C-ABI host.
  pub(crate) plugin_host: Rc<EmbedPluginHost>,
  /// Weak handles of every tenant plane registered on this core.
  tenant_plane_li: RefCell<Vec<Weak<EmbedTenantPlane<B>>>>,
}

/// Wire (32-bit) view of a validated compute node identity.
///
/// Construction restricts every node id to `1..=PID_NODE_MASK`, so the wire
/// pid, usage and lease layouts never observe a truncated high field.
#[inline]
pub(crate) const fn node_id_wire(node_id: NodeId) -> u32 {
  node_id.get() as u32
}

/// Whether the lease map still holds a verification younger than the lease.
impl<B: KvClient> EngineCtx<B> {
  /// Whether the node-local lease proof accepts `fence` at `now`.
  ///
  /// The validator is zero-RPC: a live lease whose applied version equals the
  /// planned descriptor version skips the commit-time catalog read entirely.
  pub fn is_schema_fence_fresh(&self, fence: &SchemaFence, _now: Instant) -> bool {
    self.schema_validator.check(fence, now_ms()).is_ok()
  }

  /// Records one successful commit-time verification of `fence`.
  ///
  /// The proof is a short-lived node lease carrying the verified version, so a
  /// later commit can reuse it until the TTL elapses or an invalidation raises
  /// the applied floor.
  pub fn record_schema_fence_verified(&self, fence: &SchemaFence, _now: Instant) {
    let now = now_ms();
    // A rejected proof record only costs the next commit one catalog read, so a
    // rejection is reported instead of silently disabling the zero-RPC path.
    if !self.schema_validator.record_table_verified(
      LeaseOwnerId::new(self.node_owner_raw()),
      fence,
      now,
      now.saturating_add(SCHEMA_VALIDATOR_TTL_MS),
    ) {
      log::debug!("anydb: schema proof record was rejected");
    }
  }

  /// Whether the node-local schema proof lease is still live.
  #[doc(hidden)]
  pub fn schema_validator_live(&self) -> bool {
    self.schema_validator.lease_live(now_ms())
  }

  /// Attaches the current node-local fence proof to a transaction.
  pub(crate) fn attach_schema_validator(&self, txn: &mut SqlTxn<B>) {
    txn.attach_schema_validator(Rc::clone(&self.schema_validator));
  }
}

/// Registry and lifecycle host of the builtin plugin set.
type PluginPair = (Rc<RefCell<PluginRegistry>>, Rc<EmbedPluginHost>);

/// Builds the builtin plugin registry and host of one core.
///
/// # Errors
///
/// Returns a configuration failure when an auto-installed plugin cannot be
/// registered; a silently empty registry would hide the broken builtin set.
fn init_plugin_set() -> Result<PluginPair> {
  let set = builtin_plugin_set();
  let mut reg = PluginRegistry::new();
  let host = EmbedPluginHost::new();
  host.configure_from_set(&set);
  set
    .populate(&mut reg)
    .map_err(|err| Error::Config(err.message.to_string()))?;
  Ok((Rc::new(RefCell::new(reg)), Rc::new(host)))
}

/// Timestamp source of one embedded engine.
///
/// The client owns the single micro-batcher of its transport, so every backend
/// allocates timestamps through the same static `KvClient::tso` seam.
#[derive(Clone)]
pub struct EmbedTso<B: KvClient = TiKvClient>(B);

impl<B: KvClient> EmbedTso<B> {
  /// Wraps one backend as this core's timestamp source.
  #[must_use]
  pub const fn new(client: B) -> Self {
    Self(client)
  }

  /// Allocates one timestamp from the active source.
  ///
  /// # Errors
  ///
  /// Forwards the transport or simulator allocation failure.
  pub async fn tso(&self) -> KvResult<u64> {
    self.0.tso().await
  }
}

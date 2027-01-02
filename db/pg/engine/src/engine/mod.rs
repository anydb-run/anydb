//! Per-core engine wiring: catalog, auto-increment cache and executor state.

mod acl;
mod acl_types;
pub(crate) mod auth;
mod auth_lookup;
mod catalog_snap_build;
mod catalog_view;
mod control_gate;
pub(crate) mod core_state;
#[cfg(feature = "cron")]
pub(crate) mod cron;
mod database;
mod directory;
mod directory_db;
pub(crate) mod dns;
mod id;
mod invalidation;
mod lazy;
pub(crate) mod mail;
mod org;
mod org_cache;
mod org_interest;
mod org_role;
mod persist;
mod plane;
mod probe;
mod provision;
mod runtime;
pub(crate) mod s3;
mod sequence;
pub(crate) mod session_replay;
mod storage_usage;
mod sub_sync;
mod subscription;
mod table;
pub(crate) mod tls_cert;
pub(crate) mod trigger;
mod tso;
mod util;

use core::cell::{Cell, RefCell};
use std::{
  collections::BTreeMap,
  path::{Path, PathBuf},
  rc::Rc,
  time::Instant,
};

pub(crate) use acl::PgAclState;
pub(crate) use acl_types::{
  ColAclPayload, DefaultAclKey, DefaultAclPayload, LoadedAclState, ObjAclKind, ObjAclPayload,
  ObjAclTarget, ObjOwnerPayload, PRIV_ALL_TABLE, PRIV_COLUMN_ALL, PRIV_DB_ALL, PRIV_DB_CONNECT,
  PRIV_DB_CREATE, PRIV_DB_TEMP, PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES, PRIV_SCHEMA_ALL,
  PRIV_SCHEMA_CREATE, PRIV_SCHEMA_USAGE, PRIV_SELECT, PRIV_SEQ_ALL, PRIV_SEQ_SELECT,
  PRIV_SEQ_UPDATE, PRIV_SEQ_USAGE, PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_TYPE_ALL, PRIV_TYPE_USAGE,
  PRIV_UPDATE, PUBLIC_ROLE_ID, RoleDefaultPayload, RoleSetting, TableAclGrant, TableAclPayload,
};
use anydb_autoid::{
  AutoIdErr, AutoIdKey, AutoIdKind, BoundedAutoIdCache, KvAutoIdStore, SysIdAllocator,
};
use anydb_base::{
  ColId, DatabaseId, IndexId, LeaseOwnerId, NodeId, RawUsageDelta, SchemaId, TableId, TierPolicy,
  TimeoutBudget, TimeoutCeiling, Tso, now_ms,
};
pub(crate) use anydb_base::{OrgId, RoleId};
use anydb_catalog::{
  AdvisoryLockManager, CancelReason, Catalog, CatalogInvalidation, ColumnMeta, ConstraintMeta,
  DatabaseMeta, EnumTypeMeta, Error as CatalogError, FIRST_USER_OID, IndexMeta, MeshLockWake,
  MetaKind, OrgPolicy, RenameDatabaseReq, ReplicaIdentity, SchemaFence, SchemaValidator,
  TableExtList, TableMeta,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, GcQueue, GcTask, SafePointSet};
use anydb_exec::{AutoIdCache, parallel::ParallelClient};
use anydb_expr::{CastContext, can_cast};
use anydb_index::{KvHnsw, KvHnswIndex};
use anydb_net::{PID_CORE_MAX, pid_core};
use anydb_pg_sysview::{
  BackendSignal, PublicationMeta, ReplicationSlotMeta, SequenceState, SetvalRequest,
  SubscriptionMeta, TriggerMeta,
};
use anydb_plan::{
  CatalogView, ForeignKey, SchemaMeta, SequenceMeta, SharedPlanCache, TableSnapshot, ViewMeta,
  resolve_role_member,
};
use anydb_plugin_core::{PluginRegistry, PluginSet};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{PluginOpDef, PluginTypeDef};
use anydb_spi_rel::TableSchema;
use anydb_spi_tenant::{CapMask, TenantPlaneSpi};
use anydb_spi_type::{KeyspaceCodec, KeyspaceId, KeyspaceSlot, SqlType};
use anydb_store::{KvRelEngine, SqlTxn, SqlTxnCfg, TableStore};
use anydb_usage::UsageSink;
pub(crate) use auth_lookup::{
  DbLookupKey, OrgSnapshot, StartupRoleReject, role_can_access_db, role_member_pair_li,
  startup_role_diag, validate_startup_role,
};
pub use auth_lookup::{PgRoleMember, PgRoleRecord};
pub(crate) use catalog_view::{CatalogSnapKey, EmbedCatalog, SysViewSnapKey};
use core_state::CoreState;
pub(crate) use directory::{DdlTouchGuard, DdlTouchSnapshot};
use hio_chan::{MAsyncTx, mpmc};
use hio_sync::{AbortSource, AbortToken, Notify};
use hipstr::LocalHipStr;
pub(crate) use id::{NodeCoreSlot, PgDdlExecutor};
use ihash::{HashMap, HashSet, hash64};
pub use invalidation::{RuntimeInvalidation, UserRevoke};
pub(crate) use org_cache::{DEFAULT_ORG_CACHE_BYTE_CAP, DEFAULT_ORG_CACHE_ENTRY_CAP};
pub use plane::MetadataCacheStats;
pub(crate) use plane::{
  EngineTableLocks, LOCAL_USAGE_BATCH_RING_CAP, LOCAL_USAGE_FLUSH_INTERVAL_MS,
};
pub use provision::{PgDbInstall, PgProvision};
pub(crate) use storage_usage::IndexUsageSyncReq;
pub use sub_sync::{
  SubTablePhase, SubTableSyncState, SubscriptionSyncState, subscription_state_key,
};
pub(crate) use util::{
  alloc_noncolliding_oid, nonzero_u32, overload_match_score, scan_prefix_in_shard,
};
pub use util::{normalize_db_name, seed_id, temp_schema_id, temp_schema_name};

use crate::{
  AnyDbConfig, Error, Result, RuntimeMetric,
  catalog_store::{self, LoadedDb},
  cluster::{ClusterViewState, LocalAbortHook, PeerDbHook, SessionActivity},
  plugin_host::EmbedPluginHost,
  repl::EmbedReplBackend,
  sql::{CachedPlanEntry, EmbedTable},
  tier2::{PartEntrySnapshot, SqlRoutine, Tier2State},
};

/// Lease lifetime granted to one advisory-lock holder, in milliseconds.
pub(crate) const ADVISORY_LOCK_TTL_MS: u64 = 60_000;

/// Lease lifetime granted to one materialized-view refresh holder, in milliseconds.
pub(crate) const MATVIEW_REFRESH_LEASE_TTL_MS: u64 = 30_000;

/// Renewal interval of a materialized-view refresh lease, in milliseconds.
pub(crate) const MATVIEW_REFRESH_RENEW_MS: u64 = MATVIEW_REFRESH_LEASE_TTL_MS / 3;

/// Lifetime of one locally verified descriptor proof, in milliseconds.
///
/// The proof only skips the commit-time catalog read; it never weakens the
/// durable fence, which a live lease still rechecks on expiry.
pub(crate) const SCHEMA_VALIDATOR_TTL_MS: u64 = 200;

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
  /// Leased exclusive per-view refresh fence while a refresh runs.
  pub refresh_fence: Option<ViewRefreshLease>,
}

/// Leased exclusive materialized-view refresh holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ViewRefreshLease {
  /// Process-unique owner nonce of the refreshing node.
  pub owner_id: LeaseOwnerId,
  /// TSO physical millisecond when the lease expires.
  pub expire_ms: u64,
  /// Unique fence token guarding one refresh generation.
  pub fence_token: u64,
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
  /// Whether `nextval` has already advanced once.
  pub called: bool,
  /// Persisted revision of the durable cursor and options.
  pub revision: u64,
}

/// One incremental privilege update of a single role on one object.
///
/// The catalog applies it to the latest committed bitmap, so concurrent
/// `GRANT`/`REVOKE` statements compose instead of overwriting each other.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TableAclDelta {
  /// Updated grantee.
  pub role_id: RoleId,
  /// Role that issued this grant or revocation.
  pub grantor: RoleId,
  /// Privilege bits to add.
  pub grant_bits: u16,
  /// Grant-option bits to add.
  pub grant_option_bits: u16,
  /// Privilege bits to remove.
  pub revoke_bits: u16,
  /// Grant-option bits to remove without revoking the base privilege.
  pub revoke_grant_option_bits: u16,
  /// Whether a revocation by owner/superuser applies across all grantors.
  pub match_any_grantor: bool,
}

/// One write of a table's single ACL record.
#[derive(Debug)]
pub(crate) enum TableAclUpdate {
  /// Whole-record replacement used by table creation and database cloning.
  Full(Vec<TableAclGrant>),
  /// Per-role bit merges applied against the latest stored bitmap.
  DeltaList(Vec<TableAclDelta>),
  /// Seeds `seed_li` when no record exists yet, then applies `delta_li`.
  SeedAndDelta {
    seed_li: Vec<TableAclGrant>,
    delta_li: Vec<TableAclDelta>,
  },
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

/// Schema plus unqualified name of one directory object.
type TableName = (SchemaId, LocalHipStr<'static>);

/// One incoming foreign key reference of a parent table.
///
/// The child descriptor and constraint are snapshotted so DML validation can
/// inspect every referencing table without rescanning the directory.
#[derive(Debug, Clone)]
pub struct IncomingFk {
  /// Referencing child table.
  pub child: TableMeta,
  /// Foreign key declared on the child.
  pub fk: ForeignKey,
  pub(crate) position: usize,
}

type IncomingIndex = HashMap<TableId, Vec<(TableId, usize)>>;

/// Table catalog keyed by `(schema_id, name)` with secondary unqualified-name lookup.
#[derive(Debug, Default)]
struct IndexedTableMap {
  entries: HashMap<TableName, EmbedTable>,
  by_name: HashMap<LocalHipStr<'static>, Vec<SchemaId>>,
}

/// Enum catalog keyed by `(schema_id, name)` with secondary OID lookup.
#[derive(Debug, Default)]
struct IndexedEnumMap {
  entries: HashMap<TableName, EnumTypeMeta>,
  by_oid: HashMap<u32, TableName>,
}

/// Indexed objects of one `(OrgId, DatabaseId)` directory domain.
#[derive(Debug, Default)]
struct DbCatalogDomain {
  name: Option<LocalHipStr<'static>>,
  meta: Option<DatabaseMeta>,
  schema_map: HashMap<SchemaId, SchemaMeta>,
  schema_by_name: HashMap<LocalHipStr<'static>, SchemaId>,
  table_by_name: IndexedTableMap,
  table_id_index: HashMap<TableId, TableName>,
  table_phys_index: HashMap<i64, TableId>,
  view_map: HashMap<TableName, ViewEntry>,
  sequence_map: HashMap<TableName, SequenceEntry>,
  enum_map: IndexedEnumMap,
  publication_map: HashMap<LocalHipStr<'static>, PublicationEntry>,
  subscription_map: HashMap<LocalHipStr<'static>, SubscriptionEntry>,
  // Child id and declaration position; the descriptor belongs to the live table.
  incoming_fk: IncomingIndex,
}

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
  pub revision: u64,
}

impl SequenceSpecSig {
  pub(crate) fn from_entry(entry: &SequenceEntry) -> Self {
    Self {
      pg_oid: entry.meta.pg_oid.get(),
      start: entry.meta.start,
      increment_by: entry.meta.increment,
      min_value: entry.meta.min_value,
      max_value: entry.meta.max_value,
      revision: entry.revision,
    }
  }
}

/// Lazily populated per-database catalog view of one core.
///
/// The catalog keys orgs and databases by id, while a login names them. This
/// view holds only the databases a session actually touched; every entry is
/// loaded on demand from `catalog_store::load_database`. A scope-local
/// invalidation only marks the scope stale, so the resident rows stay readable
/// until the next entry point replaces them atomically.
#[derive(Debug, Default)]
pub struct OrgCatalog {
  org_by_name: HashMap<LocalHipStr<'static>, OrgId>,
  org_name: HashMap<OrgId, LocalHipStr<'static>>,
  db_by_name: HashMap<(OrgId, LocalHipStr<'static>), DatabaseId>,
  db_names_by_org: HashMap<OrgId, HashMap<DatabaseId, LocalHipStr<'static>>>,
  db_map: HashMap<(OrgId, DatabaseId), DbCatalogDomain>,
  /// Databases with a resident domain, indexed per org.
  ///
  /// Keeps [`Self::has_org_resident`] O(1) so one org invalidation never scans
  /// the resident databases of every other tenant.
  org_domains: HashMap<OrgId, HashSet<DatabaseId>>,
  table_org_db: HashMap<TableId, (OrgId, DatabaseId)>,
  /// Orgs whose complete database list has been loaded into this view.
  ///
  /// A single lazy `ensure_db_loaded` inserts one database row without proving
  /// that the org's whole list is resident, so the marker is the only sound
  /// signal for [`EngineCtx::ensure_org_dbs_loaded`].
  org_dbs_loaded: HashSet<OrgId>,
  /// Monotonic generation per org bumped whenever its resident database
  /// names or `DatabaseMeta` descriptors change.
  org_dbs_epoch: HashMap<OrgId, u64>,
  /// Pre-DDL `(table_id, table_version)` pairs touched while an active DDL
  /// touch guard scopes schema-fence refreshes.
  ddl_touch_log: DdlTouchSnapshot,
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

/// Fully-qualified name of one relation inside an org database.
#[derive(Clone, Copy)]
pub(crate) struct TableRef<'a> {
  /// Owning org.
  pub org_id: OrgId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Relation name.
  pub name: &'a str,
}

/// Login role fields of one `CREATE ROLE`.
pub struct CreateRoleSpec<'a> {
  /// Owning org.
  pub org_id: OrgId,
  /// Database the role may connect to, when the catalog grants one up front.
  pub allowed_db_id: Option<DatabaseId>,
  /// Role name.
  pub name: &'a str,
  /// Whether this role has superuser privileges.
  pub superuser: bool,
  /// Default inheritance policy for new memberships.
  pub inherit: bool,
  /// Unified control-plane capability bitmask.
  pub cap_mask: CapMask,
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

impl<'a> CreateRoleSpec<'a> {
  /// Builds one login-role spec with PG superuser/default login capabilities.
  #[must_use]
  pub fn login(
    org_id: OrgId,
    db_id: DatabaseId,
    name: &'a str,
    superuser: bool,
    cap_mask: CapMask,
    scram_verifier: Option<Vec<u8>>,
  ) -> Self {
    Self {
      org_id,
      allowed_db_id: Some(db_id),
      inherit: true,
      name,
      superuser,
      cap_mask,
      can_login: true,
      can_create_db: superuser,
      can_create_role: superuser,
      bypass_rls: superuser,
      can_replicate: true,
      scram_verifier,
    }
  }
}

/// Builds the shared distributed identity of one serial column.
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
  let key = AutoIdKey::column(
    table.org_id.get(),
    table.db_id.get(),
    table.table_id.get(),
    col.get(),
  );
  Ok((key, kind))
}

use plane::{
  CatalogPlane, ClusterPlane, InvalPlane, LeasePlane, PluginPlane, RuntimePlane, StorePlane,
};
pub(crate) use sequence::{ControlEvalHooks, SequenceEvalGuard, SequenceRuntime};

/// One core's engine handles.
type UsageBucketMap = BTreeMap<(u64, u64), RawUsageDelta>;
/// Local DDL invalidation producer forwarded to the Infra core.
type InvalidationTx = MAsyncTx<mpmc::Ring<CatalogInvalidation>>;
/// Lazy load state of every database a session touched.
type DbStateMap = HashMap<(OrgId, DatabaseId), DbState>;
type SubAbortMap = HashMap<(OrgId, DatabaseId, LocalHipStr<'static>), (u64, AbortSource)>;

/// Lazy load state and invalidation epochs of one `(org_id, db_id)`.
#[derive(Debug, Clone, Default)]
pub(crate) struct DbState {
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
  /// Highest storage TSO that observed this database existing in storage.
  exist_ts: Tso,
  /// Highest `DatabaseDropped` commit TSO applied to this scope.
  dropped_ts: Tso,
  /// Whether the resident objects match the latest committed catalog.
  loaded: bool,
  /// Whether a full database reload is required.
  needs_full: bool,
  /// Pending point refreshes keyed by `(schema_id, table_id)` with their epoch.
  pending_table: HashMap<(SchemaId, TableId), u64>,
  /// Pending schema-scoped refreshes.
  pending_schema: HashSet<SchemaId>,
}

/// One local backend registered for cross-node cancellation.
pub(crate) struct CancelReg {
  /// Abort source observed by the owning session.
  pub source: Rc<AbortSource>,
}
pub struct EngineCtx<B: KvStore, P: TenantPlaneSpi> {
  /// Full compute-node ID for leases and usage. Only backend PIDs project it.
  pub node_id: NodeId,
  /// Active storage backend of this core.
  ///
  /// The handle is a static generic, so an injected client keeps monomorphised
  /// storage calls and no storage enum dispatch.
  pub backend: B,
  /// Worker counters exposed by `/metrics`.
  pub metric: Rc<RuntimeMetric>,
  /// PL/pgSQL, trigger, partition, row-security and `NOTIFY` state of this core.
  pub tier2: Tier2State<B>,
  /// Resident catalog, allocators and open stores of this core.
  pub(crate) catalog: CatalogPlane<B, P>,
  /// Storage wiring of this core: backends, keyspaces and the timestamp source.
  pub(crate) store: StorePlane<B>,
  /// Cluster and session coordination of this core.
  pub(crate) cluster: ClusterPlane<B>,
  /// Runtime knobs, billing and GC control of this core.
  pub(crate) runtime: RuntimePlane,
  /// Node lease, schema proofs and transaction snapshot pins of this core.
  pub(crate) lease: LeasePlane,
  /// Volatile per-session state owned by this core.
  pub(crate) core: Rc<CoreState>,
  /// Catalog invalidation and org snapshot plumbing of this core.
  pub(crate) inval: InvalPlane,
  /// Plugin registry and native host of this core.
  pub(crate) plugin: PluginPlane,
  /// Per-core synchronous cron backend backing the built-in `pg_cron` plugin.
  #[cfg(feature = "cron")]
  pub(crate) cron: cron::EngineCron<B>,
  /// Per-core synchronous mail backend backing built-in `mail.*` control functions.
  pub(crate) mail: mail::EngineMail<B>,
  /// Per-core synchronous auth token backend backing built-in `auth.*` control functions.
  pub(crate) auth: auth::EngineAuth<P>,
  /// Per-core synchronous S3 credential backend backing built-in `anydb.s3_*` control functions.
  pub(crate) s3: s3::EngineS3<B>,
  /// Per-core TLS certificate backend backing built-in `anydb.tls_*` control functions.
  pub(crate) tls_cert: tls_cert::EngineTlsCert<B>,
  /// Per-core trigger backend backing built-in `anydb.trigger_*` control functions.
  pub(crate) trigger: trigger::EngineTrigger<B>,
  /// Per-core DNS backend backing built-in `anydb.dns_*` control functions.
  pub(crate) dns: dns::EngineDns<B>,
  /// Cross-core query scheduler client installed by the topology boot.
  pub(crate) parallel: RefCell<Option<Rc<ParallelClient>>>,
  /// Monotonic generation of subscription reconciliation scheduled on this core.
  pub(crate) sub_reconcile_gen: Rc<Cell<u64>>,
  /// Pre-created per-instance directory external executor operators spill into.
  pub(crate) spill_dir: PathBuf,
}

/// Full 32-bit compute-node ID. The PID encoder applies the wire mask.
#[inline]
pub(crate) const fn node_id_wire(node_id: NodeId) -> u32 {
  node_id.get() as u32
}

/// Whether the lease map still holds a verification younger than the lease.
impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Returns the pre-created per-instance spill directory of executor operators.
  ///
  /// The directory is created and validated once while the engine is assembled,
  /// so statement and portal paths read the stored path without touching the
  /// filesystem on the event loop.
  #[inline]
  #[must_use]
  pub fn spill_dir(&self) -> &Path {
    &self.spill_dir
  }

  /// Whether the node-local lease proof accepts `fence` at `now`.
  ///
  /// The validator is zero-RPC: a live lease whose applied version equals the
  /// planned descriptor version skips the commit-time catalog read entirely.
  pub fn is_schema_fence_fresh(&self, fence: &SchemaFence, _now: Instant) -> bool {
    self.sync_worker_lease_from_summary();
    self
      .lease
      .schema_validator
      .check(fence, self.lease_now_ms())
      .is_ok()
  }

  /// Records one successful commit-time verification of `fence`.
  ///
  /// The proof is a short-lived node lease carrying the verified version, so a
  /// later commit can reuse it until the TTL elapses or an invalidation raises
  /// the applied floor.
  pub fn record_schema_fence_verified(&self, fence: &SchemaFence, _now: Instant) {
    let now = self.lease_now_ms();
    // A rejected proof record only costs the next commit one catalog read, so a
    // rejection is reported instead of silently disabling the zero-RPC path.
    if !self.lease.schema_validator.record_table_verified(
      LeaseOwnerId::new(self.node_owner_raw()),
      fence,
      now,
      now.saturating_add(SCHEMA_VALIDATOR_TTL_MS),
    ) {
      log::debug!("anydb: schema proof record was rejected");
    }
  }

  /// Current TSO physical millisecond projected from the wall clock.
  pub(crate) fn lease_now_ms(&self) -> u64 {
    (now_ms() as i64 + self.lease.tso_wall_offset_ms.get()).max(0) as u64
  }

  /// Whether this node's lease proof is currently valid for CDC-backed caches.
  #[inline]
  pub(crate) fn is_node_lease_live(&self) -> bool {
    self.sync_worker_lease_from_summary();
    self.lease.schema_validator.lease_live(self.lease_now_ms())
  }

  /// Attaches the current node-local fence proof to a transaction.
  pub(crate) fn attach_schema_validator(&self, txn: &mut SqlTxn<B>) {
    txn.attach_schema_validator(Rc::clone(&self.lease.schema_validator));
  }

  /// Registers the start timestamp of one live explicit transaction.
  pub(crate) fn register_active_txn(&self, pid: u32, start_ts: u64) {
    if start_ts != 0 {
      self
        .lease
        .watermark
        .register_snapshot(u64::from(pid), start_ts);
      self.lease.active_txn_ts.borrow_mut().insert(pid, start_ts);
    }
  }

  /// Forgets one transaction that committed or rolled back.
  pub(crate) fn release_active_txn(&self, pid: u32) {
    self.lease.watermark.release_snapshot(u64::from(pid));
    self.lease.active_txn_ts.borrow_mut().remove(&pid);
  }

  /// Oldest start timestamp still pinned by a live transaction, or zero.
  ///
  /// Zero means this core holds no explicit snapshot, so it never constrains
  /// the cluster safe point beyond the GC lifetime horizon.
  #[must_use]
  pub fn oldest_active_start_ts(&self) -> u64 {
    self.lease.watermark.oldest_snapshot_ts().unwrap_or(0)
  }

  /// Bound-plan cache shared by every session of this core.
  #[inline]
  pub(crate) fn plan_cache(&self) -> &SharedPlanCache<CachedPlanEntry> {
    &self.runtime.plan_cache
  }

  /// Generation counter incremented whenever the shared plan cache is cleared.
  #[inline]
  pub(crate) fn plan_cache_gen(&self) -> u64 {
    self.runtime.plan_cache_gen.get()
  }

  /// Generation counter incremented whenever `_sys` org/role snapshots invalidate.
  #[inline]
  pub(crate) fn sys_org_epoch(&self) -> u64 {
    self.inval.org_cache.borrow().sys_org_epoch()
  }
}

pub use probe::EngineProbe;
use probe::{BuiltinControlPlugins, init_plugin_set};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Returns the plugin registry of this core.
  ///
  /// The registry is core-local state shared by the DDL, executor and catalog
  /// views; callers borrow it only for the duration of one lookup or mutation.
  pub fn plugin_reg(&self) -> &Rc<RefCell<PluginRegistry>> {
    &self.plugin.reg
  }

  /// Returns the runtime safe-point registry of this core.
  pub fn safe_point(&self) -> &Rc<SafePointSet> {
    &self.runtime.safe_point
  }

  /// Control-plane tenant manager of this core.
  #[inline]
  pub fn tenant_plane(&self) -> &Rc<P> {
    &self.catalog.tenant_plane
  }

  /// Per-core static & dynamic relational engine bound to `_sys`.
  #[inline]
  pub fn rel_catalog(&self) -> &KvRelEngine<B> {
    &self.catalog.rel_catalog
  }

  /// Registers additional R14 static table schemas (for example from a `ServerModule`).
  pub fn register_static_schemas(&self, schemas: &[&'static TableSchema]) {
    let mut reg = self.catalog.static_rel.borrow_mut();
    reg.register_refs(schemas);
    reg.mount_into_rel_engine(&self.catalog.rel_catalog);
  }

  /// Returns all mounted static table schemas.
  #[inline]
  pub fn static_schemas(&self) -> Vec<&'static TableSchema> {
    self.catalog.static_rel.borrow().as_slice().to_vec()
  }

  /// Looks up a mounted static table schema by [`TableId`].
  #[inline]
  pub fn static_schema(&self, table_id: TableId) -> Option<&'static TableSchema> {
    self.catalog.static_rel.borrow().get(table_id)
  }

  /// Builds an evaluation guard synchronizing sequence, cron, and mail replay frames.
  pub(crate) fn eval_guard(
    &self,
    sequence: &Rc<RefCell<anydb_pg_sysview::SequenceState>>,
  ) -> SequenceEvalGuard {
    let hooks = ControlEvalHooks {
      #[cfg(feature = "cron")]
      cron: Some(Rc::new(self.cron.clone())),
      mail: Rc::new(self.mail.clone()),
      auth: Rc::new(self.auth.clone()),
      s3: Rc::new(self.s3.clone()),
      tls_cert: Rc::new(self.tls_cert.clone()),
      trigger: Rc::new(self.trigger.clone()),
      dns: Rc::new(self.dns.clone()),
    };
    SequenceEvalGuard::with_hooks(Rc::clone(sequence), hooks)
  }
}

pub use self::tso::EmbedTso;

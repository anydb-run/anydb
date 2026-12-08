//! Per-core engine wiring: catalog, auto-increment cache and executor state.

mod catalog_view;
mod directory;
mod id;
mod invalidation;
mod persist;
mod runtime;
mod subscription;
mod table;
mod tenant;
mod util;

use core::cell::{Cell, RefCell};
use std::{
  collections::BTreeMap,
  rc::{Rc, Weak},
  time::{Duration, Instant},
};

use anydb_autoid::{
  AutoIdErr, AutoIdKey, AutoIdKind, BoundedAutoIdCache, SysIdAllocator, TiKvAutoIdStore,
};
use anydb_base::{
  AuthCredential, ColId, DatabaseId, EngineKind, IndexId, KeyspaceSlot, LeaseOwnerId, RoleId,
  RoleScope, RootScope, SchemaId, SqlType, TableId, TenantId, TierPolicy, TimeoutBudget,
  TimeoutCeiling, Tso, UsageSlice, now_ms,
};
use anydb_catalog::{
  CancelReason, Catalog, CatalogInvalidation, ColumnMeta, ConstraintMeta, DatabaseMeta,
  EnumTypeMeta, FIRST_USER_OID, IndexMeta, MetaKind, ReplicaIdentity, RoleMeta, SchemaFence,
  TableExtList, TableMeta, TenantMeta,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, GcQueue, GcTask};
use anydb_exec::{AutoIdCache, ExecContext, NoSysViewProvider};
use anydb_expr::{CastContext, can_cast};
use anydb_index::{KvHnsw, KvHnswIndex};
use anydb_kv::{
  CoprClient, KeyspaceCodec, KvBackend, KvCompressionCfg, KvCompressionMode, KvResult,
  LocalRegionCache, MockCluster, MockTiKvClient, PdClient, TiKvClient, TiKvTransport, TsoBatcher,
  connect_transport, resolve_keyspace,
};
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
  ReplicationSlotMeta, SequenceRefillHook, SequenceState, SubscriptionMeta, TriggerMeta,
};
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, TenantInvalidation, TenantMeta as SysTenantMeta, TenantRole,
  TenantSnapshot, TiKvTenantStore,
};
use anydb_trigger::{Event, Level, Timing};
use anydb_usage::{TiKvUsageStore, UsageSink};
pub(crate) use catalog_view::EmbedCatalog;
use hio::chan::{MAsyncTx, mpmc};
use hio_sync::{AbortSource, AbortToken};
use hipstr::LocalHipStr;
use ihash::{HashMap, hash64};
pub use invalidation::RuntimeInvalidation;
pub use util::seed_id;
pub(crate) use util::{
  mock_backend, overload_match_score, resolve_mock_keyspace, seed_oid, snapshot_role,
  unique_node_id,
};

use crate::{
  advisory::AdvisoryCoordinator,
  auth::EmbedTenantPlane,
  catalog_store::{self, LoadedCatalog},
  cluster::{ClusterViewState, SessionActivity},
  config::{AnyDbConfig, GrpcCompression},
  error::{Error, Result},
  metric::RuntimeMetric,
  plugin_host::EmbedPluginHost,
  repl::EmbedReplBackend,
  sql::EmbedTable,
  tier2::{GinEntrySnapshot, HnswEntrySnapshot, PartEntrySnapshot, SqlRoutine, Tier2State},
};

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

/// Name index that maps the login namespace onto numeric identifiers.
///
/// The catalog keys tenants and databases by id, while a login names them. The
/// directory is the single mutable name table of one core.
#[derive(Debug, Default)]
pub struct CatalogDirectory {
  tenant_by_name: HashMap<LocalHipStr<'static>, TenantId>,
  tenant_name: HashMap<TenantId, LocalHipStr<'static>>,
  db_by_name: HashMap<(TenantId, LocalHipStr<'static>), DatabaseId>,
  db_name: HashMap<(TenantId, DatabaseId), LocalHipStr<'static>>,
  schema_map: HashMap<(TenantId, DatabaseId, SchemaId), SchemaMeta>,
  schema_by_name: HashMap<(TenantId, DatabaseId, LocalHipStr<'static>), SchemaId>,
  table_by_name: HashMap<SchemaObjectKey, EmbedTable>,
  table_id_index: HashMap<TableIdKey, TableName>,
  view_map: HashMap<SchemaObjectKey, ViewEntry>,
  sequence_map: HashMap<SchemaObjectKey, SequenceEntry>,
  enum_map: HashMap<SchemaObjectKey, EnumTypeMeta>,
  publication_map: HashMap<(TenantId, DatabaseId, LocalHipStr<'static>), PublicationEntry>,
  subscription_map: HashMap<(TenantId, DatabaseId, LocalHipStr<'static>), SubscriptionEntry>,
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
  /// Default database of the role.
  pub db_id: DatabaseId,
  /// Role name.
  pub name: &'a str,
  /// Privilege scope.
  pub scope: RoleScope,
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
  dir: Rc<RefCell<CatalogDirectory>>,
  sequence: Rc<RefCell<SequenceState>>,
}

impl SequenceRuntime {
  /// Builds a runtime over the three sequence handles of one engine core.
  fn new(
    auto_id: Rc<AutoIdCache>,
    dir: Rc<RefCell<CatalogDirectory>>,
    sequence: Rc<RefCell<SequenceState>>,
  ) -> Self {
    Self {
      auto_id,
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

  /// Reserves every value requested since the last refill round.
  async fn refill_pending(&self, budget: TimeoutBudget) -> Result<()> {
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
type SubAbortMap = HashMap<(TenantId, DatabaseId, LocalHipStr<'static>), (u64, AbortSource)>;
/// Verified schema-fence timestamps keyed by `(table_id, table_version)`.
type SchemaFenceLease = HashMap<(u64, u64), Instant>;
/// How long a verified descriptor version skips the commit-time fence check.
const SCHEMA_FENCE_LEASE: Duration = Duration::from_millis(200);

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
  /// Login name table of this core.
  pub dir: Rc<RefCell<CatalogDirectory>>,
  /// Cluster handle used to open more clients on this thread.
  ///
  /// A real-cluster engine keeps an unused empty mock handle so the embedded
  /// replication backend and mock helpers stay callable; storage itself goes
  /// through [`Self::real_client`].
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
  /// Recently verified `(table_id, table_version)` fences.
  ///
  /// Only a real TiKV target uses the lease; every mock cluster keeps the
  /// commit-time check so deterministic tests still observe DDL races.
  schema_fence_lease: RefCell<SchemaFenceLease>,
  /// Worker counters exposed by `/metrics`.
  pub metric: Rc<RuntimeMetric>,
  /// Worker sink forwarding usage slices to the Infra core.
  pub usage_sink: RefCell<Option<UsageSink>>,
  /// Local DDL invalidations forwarded to the Infra core for cross-worker fan-out.
  inv_tx: RefCell<Option<MAsyncTx<mpmc::Ring<CatalogInvalidation>>>>,
  /// Monotonic local catalog epoch bumped on DDL / invalidation.
  catalog_epoch: Cell<u64>,
  /// Whether this core received an invalidation requiring an object-level catalog reload.
  dir_dirty: Cell<bool>,
  /// Pending dropped table ranges queued for GC safe-point drain.
  gc_queue: RefCell<GcQueue>,
  /// Shared online DDL executor of this core, created on first use.
  ddl_exec: RefCell<Option<Rc<DdlExecutor<KvBackend>>>>,
  /// Compacted usage totals indexed by `(tenant_id, db_id)`.
  usage_committed: RefCell<UsageBucketMap>,
  /// PL/pgSQL, trigger, partition, row-security and `NOTIFY` state of this core.
  pub tier2: Tier2State,
  /// Per-core advisory-lease cache for sessions of this core.
  ///
  /// The durable authority is `SYS_ADVISORY_LOCK` arbitrated through TiKV CAS;
  /// this handle only tracks the leases those sessions currently hold.
  pub advisory: Rc<AdvisoryCoordinator>,
  /// Cached cluster activity and replication rows.
  pub cluster_view: RefCell<ClusterViewState>,
  /// Backend signals staged for the asynchronous catalog writer.
  pub signal_li: Rc<RefCell<Vec<BackendSignal>>>,
  /// Local backend activity exposed by `pg_stat_activity`.
  pub activity_map: RefCell<HashMap<u32, SessionActivity>>,
  /// Local backends that a cross-node cancel signal can abort.
  pub(crate) cancel_map: RefCell<HashMap<u32, Rc<AbortSource>>>,
  /// Reason of the latest cancel signal delivered to each local backend.
  pub(crate) cancel_reason_map: RefCell<HashMap<u32, CancelReason>>,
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
fn lease_is_fresh(lease: &RefCell<SchemaFenceLease>, key: (u64, u64), now: Instant) -> bool {
  lease
    .borrow()
    .get(&key)
    .is_some_and(|verified| now.duration_since(*verified) < SCHEMA_FENCE_LEASE)
}

impl EngineCtx {
  /// Whether `fence` was verified within the lease on a real TiKV target.
  ///
  /// A mock cluster always reports false so tests that inject DDL races keep
  /// checking the descriptor version on every commit.
  pub(crate) fn is_schema_fence_fresh(&self, fence: &SchemaFence, now: Instant) -> bool {
    if self.real_client.is_none() {
      return false;
    }
    lease_is_fresh(
      &self.schema_fence_lease,
      (fence.table_id.get(), fence.version),
      now,
    )
  }

  /// Records one successful commit-time verification of `fence`.
  pub(crate) fn record_schema_fence_verified(&self, fence: &SchemaFence, now: Instant) {
    if self.real_client.is_none() {
      return;
    }
    self
      .schema_fence_lease
      .borrow_mut()
      .insert((fence.table_id.get(), fence.version), now);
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
  Mock(TsoBatcher<MockCluster>),
  /// Shared real transport and its single TSO micro-batcher.
  Real(TiKvTransport),
}

impl EmbedTso {
  /// Allocates one timestamp from the active source.
  pub async fn tso(&self) -> KvResult<u64> {
    match self {
      Self::Mock(batcher) => batcher.tso().await,
      Self::Real(transport) => transport.tso().await,
    }
  }
}

#[cfg(test)]
mod tests {
  use anydb_catalog::CatalogInvalidation;

  use super::*;
  use crate::config::AnyDbConfig;

  fn sample_fence() -> SchemaFence {
    SchemaFence {
      tenant_id: TenantId::new(1),
      db_id: DatabaseId::new(1),
      schema_id: SchemaId::new(1),
      table_id: TableId::new(42),
      version: 7,
    }
  }

  fn mock_engine() -> EngineCtx {
    EngineCtx::new_mock(&AnyDbConfig::default()).expect("mock engine")
  }

  #[test]
  fn schema_fence_lease_holds_and_expires() {
    let lease = RefCell::new(HashMap::default());
    let key = (42, 7);
    let start = Instant::now();
    lease.borrow_mut().insert(key, start);
    assert!(lease_is_fresh(
      &lease,
      key,
      start + Duration::from_millis(199)
    ));
    assert!(!lease_is_fresh(&lease, key, start + SCHEMA_FENCE_LEASE));
  }

  #[test]
  fn mock_cluster_never_uses_the_schema_fence_lease() {
    let engine = mock_engine();
    let fence = sample_fence();
    let now = Instant::now();
    engine
      .schema_fence_lease
      .borrow_mut()
      .insert((fence.table_id.get(), fence.version), now);
    assert!(!engine.is_schema_fence_fresh(&fence, now));
  }

  #[test]
  fn invalidation_and_local_ddl_clear_the_schema_fence_lease() {
    let engine = mock_engine();
    let fence = sample_fence();
    let key = (fence.table_id.get(), fence.version);
    engine
      .schema_fence_lease
      .borrow_mut()
      .insert(key, Instant::now());
    let _ = engine.apply_invalidation(CatalogInvalidation {
      tenant_id: fence.tenant_id.get(),
      db_id: fence.db_id.get(),
      schema_id: fence.schema_id.get(),
      table_id: fence.table_id.get(),
      new_epoch: 2,
    });
    assert!(engine.schema_fence_lease.borrow().is_empty());

    engine
      .schema_fence_lease
      .borrow_mut()
      .insert(key, Instant::now());
    let _ = engine.bump_catalog_epoch();
    assert!(engine.schema_fence_lease.borrow().is_empty());
  }
}

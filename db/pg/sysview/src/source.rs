//! Catalog access contract, immutable session authority and usage counters.
//!
//! The scanner never receives a SQL `WHERE` clause. It receives an immutable
//! [`SessionAuth`] whose [`RoleScope`] produces a physical clamp, and a
//! [`MetaSource`] whose OID lookup is backed by `SYS_META_OID`. A database
//! scoped session therefore cannot widen its scan by crafting a predicate.

use core::ops::Range;

use anydb_base::{DatabaseId, RoleId, RoleScope, SchemaId, TableId, TenantId};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta, RoleMeta, TableMeta};
use anydb_plan::{SchemaMeta, SchemaSnapshot, SequenceMeta, TableSnapshot, ViewMeta};
use ihash::{HashMap, HashMapExt};

use crate::error::{Error, Result};

/// Physical tenant/database clamp derived from [`SessionAuth`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhysicalClamp {
  /// Pinned tenant, or `None` for a cluster-wide superuser.
  pub tenant: Option<TenantId>,
  /// Pinned database, or `None` when every database of the tenant is visible.
  pub db: Option<DatabaseId>,
}

impl PhysicalClamp {
  /// Whether a row owned by `(tenant, db)` is visible.
  pub fn admits(self, tenant: TenantId, db: DatabaseId) -> bool {
    let tenant_ok = self.tenant.is_none_or(|pinned| pinned == tenant);
    let db_ok = self.db.is_none_or(|pinned| pinned == db);
    tenant_ok && db_ok
  }
}

/// Immutable authenticated identity of one session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionAuth {
  /// Tenant owning the session.
  pub tenant_id: TenantId,
  /// Database owning the session.
  pub db_id: DatabaseId,
  /// Authenticated role.
  pub role_id: RoleId,
  /// Administrative breadth.
  pub scope: RoleScope,
  /// Bare database name matching `pg_database.datname`.
  pub db_name: String,
  /// Tenant name.
  pub tenant_name: String,
  /// Role name.
  pub user_name: String,
  /// Whether the role is a superuser.
  pub is_superuser: bool,
  /// Whether the role carries `BYPASSRLS`.
  pub bypass_rls: bool,
}

impl SessionAuth {
  /// Builds a database-scoped session.
  pub fn database_scoped(
    tenant_id: TenantId,
    db_id: DatabaseId,
    role_id: RoleId,
    db_name: impl Into<String>,
    tenant_name: impl Into<String>,
    user_name: impl Into<String>,
  ) -> Self {
    Self {
      tenant_id,
      db_id,
      role_id,
      scope: RoleScope::DatabaseScoped,
      db_name: db_name.into(),
      tenant_name: tenant_name.into(),
      user_name: user_name.into(),
      is_superuser: false,
      bypass_rls: false,
    }
  }

  /// Sets `BYPASSRLS`.
  #[must_use]
  pub const fn with_bypass_rls(mut self, bypass_rls: bool) -> Self {
    self.bypass_rls = bypass_rls;
    self
  }

  /// Replaces the administrative breadth.
  pub const fn with_scope(mut self, scope: RoleScope) -> Self {
    self.scope = scope;
    self
  }

  /// Marks the role as a superuser.
  pub const fn with_superuser(mut self, is_superuser: bool) -> Self {
    self.is_superuser = is_superuser;
    self
  }

  /// Derives the immutable physical clamp.
  pub const fn clamp(&self) -> PhysicalClamp {
    match self.scope {
      RoleScope::ClusterSuperuser => PhysicalClamp {
        tenant: None,
        db: None,
      },
      RoleScope::TenantAdmin => PhysicalClamp {
        tenant: Some(self.tenant_id),
        db: None,
      },
      RoleScope::DatabaseScoped => PhysicalClamp {
        tenant: Some(self.tenant_id),
        db: Some(self.db_id),
      },
    }
  }

  /// Whether this session may read rows owned by `(tenant, db)`.
  pub fn admits(&self, tenant: TenantId, db: DatabaseId) -> bool {
    self.clamp().admits(tenant, db)
  }

  /// Rejects every write against a virtual relation.
  pub fn reject_write(&self, relation: &str) -> Result<()> {
    Err(Error::ReadOnly(String::from(relation)))
  }
}

/// One per-node usage counter row from `SYS_USAGE_CURRENT`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct UsageCounter {
  /// Tenant owning the counter.
  pub tenant_id: TenantId,
  /// Database owning the counter.
  pub db_id: DatabaseId,
  /// TiKV node that accumulated it.
  pub node_id: u32,
  /// Current logical storage bytes.
  pub storage_byte: u64,
  /// Current index bytes.
  pub index_byte: u64,
  /// Rolled-up byte-seconds; idle time is synthesized lazily on read.
  pub storage_byte_sec: u128,
  /// CPU milliseconds.
  pub cpu_ms: f64,
  /// Active milliseconds.
  pub active_ms: u64,
  /// Queries executed.
  pub query_cnt: u64,
  /// Committed transactions.
  pub txn_commit_cnt: u64,
  /// Rolled-back transactions.
  pub txn_rollback_cnt: u64,
  /// Rows read.
  pub row_read_cnt: u64,
  /// Rows written.
  pub row_write_cnt: u64,
  /// Bytes read from TiKV.
  pub kv_read_byte: u64,
  /// Bytes written to TiKV.
  pub kv_write_byte: u64,
  /// Timestamp of the last rollup, in seconds.
  pub last_rollup_ts: i64,
}

impl UsageCounter {
  /// Byte-seconds with lazy carry-forward applied at `now_ts`.
  ///
  /// No empty bucket is ever written for an idle database: the current logical
  /// size is multiplied by the elapsed seconds on demand.
  pub fn carried_byte_sec(&self, now_ts: i64) -> u128 {
    let elapsed = now_ts.saturating_sub(self.last_rollup_ts).max(0) as u128;
    self
      .storage_byte_sec
      .saturating_add(u128::from(self.storage_byte).saturating_mul(elapsed))
  }

  /// CPU hours derived from the millisecond counter.
  pub fn cpu_hour(&self) -> f64 {
    self.cpu_ms / 3_600_000.0
  }
}

/// One hourly billing bucket from `SYS_USAGE_BUCKET`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct UsageBucket {
  /// Tenant owning the bucket.
  pub tenant_id: TenantId,
  /// Database owning the bucket.
  pub db_id: DatabaseId,
  /// TiKV node that accumulated it.
  pub node_id: u32,
  /// Bucket start, in seconds since the Unix epoch.
  pub bucket_start: i64,
  /// Byte-seconds accumulated in the bucket.
  pub storage_byte_sec: u128,
  /// CPU milliseconds.
  pub cpu_ms: f64,
  /// Rows read.
  pub row_read_cnt: u64,
  /// Rows written.
  pub row_write_cnt: u64,
  /// Bytes read from TiKV.
  pub kv_read_byte: u64,
  /// Bytes written to TiKV.
  pub kv_write_byte: u64,
  /// Queries executed.
  pub query_cnt: u64,
  /// Committed transactions.
  pub txn_commit_cnt: u64,
  /// Rolled-back transactions.
  pub txn_rollback_cnt: u64,
}

/// One per-table usage row from `SYS_USAGE_TABLE`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct TableUsage {
  /// Tenant owning the table.
  pub tenant_id: TenantId,
  /// Database owning the table.
  pub db_id: DatabaseId,
  /// Logical table identifier.
  pub table_id: TableId,
  /// Heap bytes.
  pub storage_byte: u64,
  /// Index bytes.
  pub index_byte: u64,
}

/// Metering snapshot consumed by the billing views and size functions.
#[derive(Debug, Clone, Default)]
pub struct UsageSnapshot {
  /// Current per-node counters.
  pub current_li: Vec<UsageCounter>,
  /// Hourly buckets.
  pub bucket_li: Vec<UsageBucket>,
  /// Per-table counters.
  pub table_li: Vec<TableUsage>,
}

impl UsageSnapshot {
  /// Sums the current counters visible under `session`.
  pub fn current_for(
    &self,
    session: &SessionAuth,
    tenant: TenantId,
    db: DatabaseId,
  ) -> UsageCounter {
    let mut total = UsageCounter {
      tenant_id: tenant,
      db_id: db,
      ..UsageCounter::default()
    };
    for counter in &self.current_li {
      if counter.tenant_id == tenant && counter.db_id == db && session.admits(tenant, db) {
        total.storage_byte = total.storage_byte.saturating_add(counter.storage_byte);
        total.index_byte = total.index_byte.saturating_add(counter.index_byte);
        total.storage_byte_sec = total
          .storage_byte_sec
          .saturating_add(counter.storage_byte_sec);
        total.cpu_ms += counter.cpu_ms;
        total.active_ms = total.active_ms.saturating_add(counter.active_ms);
        total.query_cnt = total.query_cnt.saturating_add(counter.query_cnt);
        total.txn_commit_cnt = total.txn_commit_cnt.saturating_add(counter.txn_commit_cnt);
        total.txn_rollback_cnt = total
          .txn_rollback_cnt
          .saturating_add(counter.txn_rollback_cnt);
        total.row_read_cnt = total.row_read_cnt.saturating_add(counter.row_read_cnt);
        total.row_write_cnt = total.row_write_cnt.saturating_add(counter.row_write_cnt);
        total.kv_read_byte = total.kv_read_byte.saturating_add(counter.kv_read_byte);
        total.kv_write_byte = total.kv_write_byte.saturating_add(counter.kv_write_byte);
        total.last_rollup_ts = total.last_rollup_ts.max(counter.last_rollup_ts);
      }
    }
    total
  }

  /// Byte-seconds with lazy carry-forward for one tenant/database.
  pub fn carried_byte_sec(
    &self,
    session: &SessionAuth,
    tenant: TenantId,
    db: DatabaseId,
    now_ts: i64,
  ) -> u128 {
    self
      .current_for(session, tenant, db)
      .carried_byte_sec(now_ts)
  }

  /// Storage bytes of one table.
  pub fn table_byte(&self, tenant: TenantId, db: DatabaseId, table_id: TableId) -> u64 {
    self
      .table_li
      .iter()
      .filter(|row| row.tenant_id == tenant && row.db_id == db && row.table_id == table_id)
      .map(|row| row.storage_byte.saturating_add(row.index_byte))
      .fold(0_u64, u64::saturating_add)
  }

  /// Heap plus index bytes of one database.
  pub fn database_byte(&self, session: &SessionAuth, tenant: TenantId, db: DatabaseId) -> u64 {
    let counter = self.current_for(session, tenant, db);
    counter.storage_byte.saturating_add(counter.index_byte)
  }

  /// Hourly buckets visible under `session`, clamped to a time range.
  pub fn bucket_li_for(
    &self,
    session: &SessionAuth,
    tenant: TenantId,
    db: DatabaseId,
    range: Option<Range<i64>>,
  ) -> impl Iterator<Item = &UsageBucket> {
    self.bucket_li.iter().filter(move |row| {
      row.tenant_id == tenant
        && row.db_id == db
        && session.admits(tenant, db)
        && range
          .as_ref()
          .is_none_or(|window| window.contains(&row.bucket_start))
    })
  }
}

/// One user-defined routine exposed through `pg_proc`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RoutineMeta {
  /// `pg_proc.oid`.
  pub oid: u32,
  /// `pg_proc.proname`.
  pub name: String,
  /// `pg_proc.pronamespace`.
  pub namespace_oid: u32,
  /// `pg_proc.proargtypes`, one type OID per argument.
  pub arg_ty_li: Vec<u32>,
  /// `pg_proc.proargnames`, one name per argument.
  pub arg_name_li: Vec<String>,
  /// `pg_proc.prorettype`.
  pub rettype: u32,
  /// `pg_proc.prokind`.
  pub kind: char,
  /// `pg_proc.proretset`.
  pub retset: bool,
  /// `pg_proc.provolatile`.
  pub volatile: char,
  /// `pg_proc.proisstrict`.
  pub strict: bool,
  /// `pg_proc.prolang`.
  pub lang: u32,
  /// `pg_proc.prosrc`.
  pub src: String,
}

/// Installed extension row backing `pg_extension`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionMeta {
  /// Catalog OID (`pg_extension.oid`).
  pub oid: u32,
  /// Extension name (`extname`).
  pub name: String,
  /// Owner role OID (`extowner`).
  pub owner: u32,
  /// Target schema OID (`extnamespace`).
  pub schema_oid: u32,
  /// Relocatable flag (`extrelocatable`).
  pub relocatable: bool,
  /// Installed version (`extversion`).
  pub version: String,
}

/// Available extension row backing `pg_available_extensions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvailableExtensionMeta {
  /// Extension name (`name`).
  pub name: String,
  /// Default version (`default_version`).
  pub default_version: String,
  /// Currently installed version (`installed_version`).
  pub installed_version: Option<String>,
  /// Comment string (`comment`).
  pub comment: String,
}

/// One table listed by a publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationTableMeta {
  /// Schema owning the table.
  pub schema: String,
  /// Table name.
  pub name: String,
  /// Optional published column list (`pg_publication_tables.attnames`).
  pub attnames: Option<String>,
  /// Optional row filter (`pg_publication_tables.rowfilter`).
  pub rowfilter: Option<String>,
}

/// Publication descriptor backing `pg_publication`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationMeta {
  /// `pg_publication.oid`.
  pub oid: u32,
  /// `pg_publication.pubname`.
  pub name: String,
  /// `pg_publication.pubowner`.
  pub owner_oid: u32,
  /// `pg_publication.puballtables`.
  pub all_tables: bool,
  /// Explicitly listed tables.
  pub table_li: Vec<PublicationTableMeta>,
}

/// Subscription descriptor backing `pg_subscription` and `pg_stat_subscription`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscriptionMeta {
  /// `pg_subscription.oid`.
  pub oid: u32,
  /// `pg_subscription.subname`.
  pub name: String,
  /// `pg_subscription.subowner`.
  pub owner_oid: u32,
  /// `pg_subscription.subenabled`.
  pub enabled: bool,
  /// `pg_subscription.subslotname`.
  pub slot_name: Option<String>,
  /// `pg_subscription.subconninfo`.
  pub conninfo: String,
  /// `pg_subscription.subpublications`.
  pub pub_li: Vec<String>,
  /// `pg_subscription.subbinary`.
  pub binary: bool,
  /// Whether a worker is attached and receiving changes.
  pub active: bool,
  /// Backend pid of the attached worker, or zero.
  pub worker_pid: i32,
  /// Last position received from the publisher.
  pub received_lsn: u64,
  /// Latest position reached by the worker.
  pub latest_end_lsn: u64,
}

/// Logical replication slot descriptor backing `pg_replication_slots`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationSlotMeta {
  /// `slot_name`.
  pub name: String,
  /// Output plugin.
  pub plugin: String,
  /// `slot_type`, always `logical` here.
  pub slot_type: String,
  /// Database OID the slot belongs to.
  pub datoid: u32,
  /// Database name.
  pub database: Option<String>,
  /// Whether the slot is temporary.
  pub temporary: bool,
  /// Whether a stream currently owns the slot.
  pub active: bool,
  /// Backend pid of the active stream.
  pub active_pid: Option<i32>,
  /// `restart_lsn`.
  pub restart_lsn: u64,
  /// `confirmed_flush_lsn`.
  pub confirmed_flush_lsn: u64,
  /// Whether two-phase decoding was negotiated.
  pub two_phase: bool,
  /// Whether the slot survives failover.
  pub failover: bool,
  /// Wall-clock seconds when the slot went inactive.
  pub inactive_since: Option<i64>,
}

/// User-defined trigger descriptor backing `pg_trigger` and `pg_get_triggerdef`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerMeta {
  /// `pg_trigger.oid`.
  pub oid: u32,
  /// `pg_trigger.tgrelid`.
  pub table_oid: u32,
  /// `pg_trigger.tgfoid`.
  pub function_oid: u32,
  /// `pg_trigger.tgname`.
  pub name: String,
  /// Schema owning the target relation.
  pub schema: String,
  /// Target relation name.
  pub table: String,
  /// `B` before, `A` after or `I` instead of.
  pub timing: char,
  /// Whether the trigger fires once per row.
  pub for_each_row: bool,
  /// Watched events in `I`, `U`, `D`, `T` notation.
  pub event_li: Vec<char>,
  /// `WHEN (...)` predicate source.
  pub when_expr: Option<String>,
  /// Trigger function, optionally schema-qualified.
  pub function: String,
  /// Function arguments in source notation.
  pub arg_li: Vec<String>,
  /// `pg_trigger.tgenabled`.
  pub enabled: char,
}

impl TriggerMeta {
  /// `pg_trigger.tgtype` bitmap.
  pub fn tgtype(&self) -> i16 {
    let mut flag = 0i16;
    if self.for_each_row {
      flag |= 1;
    }
    flag |= match self.timing {
      'B' => 2,
      'I' => 64,
      _ => 0,
    };
    for event in &self.event_li {
      flag |= match event {
        'I' => 4,
        'D' => 8,
        'U' => 16,
        'T' => 32,
        _ => 0,
      };
    }
    flag
  }
}

/// Projects one catalog trigger onto the deparser's descriptor.
pub(crate) fn trigger_deparse_meta(trigger: &TriggerMeta) -> anydb_pg_gen::TriggerMeta {
  let timing = match trigger.timing {
    'B' => anydb_pg_gen::TriggerTiming::Before,
    'I' => anydb_pg_gen::TriggerTiming::InsteadOf,
    _ => anydb_pg_gen::TriggerTiming::After,
  };
  let event_li = trigger
    .event_li
    .iter()
    .filter_map(|event| match event {
      'I' => Some(anydb_pg_gen::TriggerEvent::Insert),
      'U' => Some(anydb_pg_gen::TriggerEvent::Update),
      'D' => Some(anydb_pg_gen::TriggerEvent::Delete),
      'T' => Some(anydb_pg_gen::TriggerEvent::Truncate),
      _ => None,
    })
    .collect();
  anydb_pg_gen::TriggerMeta {
    name: trigger.name.clone(),
    schema: trigger.schema.clone(),
    table: trigger.table.clone(),
    timing,
    event_li,
    for_each_row: trigger.for_each_row,
    when_expr: trigger.when_expr.clone(),
    function: trigger.function.clone(),
    arg_li: trigger.arg_li.clone(),
  }
}

/// Read-only catalog contract backing one virtual scan.
///
/// `table_by_oid` is the `SYS_META_OID` point lookup: it must resolve
/// `(tenant_id, db_id, oid)` to one object without enumerating the namespace.
pub trait MetaSource {
  /// Tenant at `index` in the cluster-wide list; only cluster superusers use it.
  fn tenant_at(&self, _index: usize) -> Option<TenantId> {
    None
  }
  /// Human-readable tenant name, when the source stores one.
  fn tenant_name(&self, _tenant: TenantId) -> Option<String> {
    None
  }
  /// Database at `index` in the caller's visible list.
  fn database_at(&self, tenant: TenantId, index: usize) -> Option<DatabaseMeta>;
  /// Schema at `index` inside `db`.
  fn schema_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<SchemaMeta>;
  /// Schema by identifier.
  fn schema_by_id(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<SchemaMeta>;
  /// Table at `index` inside `db`.
  fn table_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<TableSnapshot>;
  /// Table by PostgreSQL OID; this is the `SYS_META_OID` point lookup.
  fn table_by_oid(&self, tenant: TenantId, db: DatabaseId, oid: u32) -> Option<TableSnapshot>;
  /// Table by schema and unqualified name.
  fn table_by_name(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<TableSnapshot>;
  /// View at `index` inside `db`.
  fn view_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<ViewMeta>;
  /// View by PostgreSQL OID.
  fn view_by_oid(&self, tenant: TenantId, db: DatabaseId, oid: u32) -> Option<ViewMeta>;
  /// Sequence at `index` inside `db`.
  fn sequence_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<SequenceMeta>;
  /// User-defined enum type at `index` inside `db`.
  fn enum_at(&self, _tenant: TenantId, _db: DatabaseId, _index: usize) -> Option<EnumTypeMeta> {
    None
  }
  /// User-defined enum type by `pg_type.oid`.
  fn enum_by_oid(&self, _tenant: TenantId, _db: DatabaseId, _oid: u32) -> Option<EnumTypeMeta> {
    None
  }
  /// User-defined enum type by schema and name.
  fn enum_by_name(
    &self,
    _tenant: TenantId,
    _db: DatabaseId,
    _schema_id: SchemaId,
    _name: &str,
  ) -> Option<EnumTypeMeta> {
    None
  }
  /// Role at `index` in the tenant role namespace.
  ///
  /// Sources without role metadata return `None`; the scanner then falls back
  /// to synthesizing the session's own role row.
  fn role_at(&self, _tenant: TenantId, _index: usize) -> Option<RoleMeta> {
    None
  }
  /// Role by PostgreSQL OID inside one tenant.
  fn role_by_oid(&self, _tenant: TenantId, _oid: u32) -> Option<RoleMeta> {
    None
  }
  /// Defining SQL recorded for a view, if the catalog stores it.
  fn view_definition(&self, _tenant: TenantId, _db: DatabaseId, _view_id: u32) -> Option<String> {
    None
  }
  /// Trigger descriptor addressed by its PostgreSQL OID.
  fn trigger_by_oid(
    &self,
    _tenant: TenantId,
    _db: DatabaseId,
    _oid: u32,
  ) -> Option<anydb_pg_gen::TriggerMeta> {
    None
  }
  /// Rewrite-rule descriptor addressed by its PostgreSQL OID.
  fn rule_by_oid(
    &self,
    _tenant: TenantId,
    _db: DatabaseId,
    _oid: u32,
  ) -> Option<anydb_pg_gen::RuleMeta> {
    None
  }
  /// Partition key of one partitioned table.
  fn partition_key(
    &self,
    _tenant: TenantId,
    _db: DatabaseId,
    _table_oid: u32,
  ) -> Option<(anydb_pg_gen::PartitionStrategy, Vec<String>)> {
    None
  }
  /// Bound of one partition.
  fn partition_bound(
    &self,
    _tenant: TenantId,
    _db: DatabaseId,
    _table_oid: u32,
  ) -> Option<anydb_pg_gen::PartitionBound> {
    None
  }
  /// User-defined triggers visible in `pg_trigger`.
  fn trigger_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<TriggerMeta> {
    Vec::new()
  }
  /// Publications visible in `pg_publication`.
  fn publication_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<PublicationMeta> {
    Vec::new()
  }
  /// Subscriptions visible in `pg_subscription`.
  fn subscription_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<SubscriptionMeta> {
    Vec::new()
  }
  /// Logical replication slots visible in `pg_replication_slots`.
  fn replication_slot_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<ReplicationSlotMeta> {
    Vec::new()
  }
  /// User-defined routines visible in `pg_proc`.
  fn routine_li(&self) -> Vec<RoutineMeta> {
    Vec::new()
  }
  /// Installed extensions visible in `pg_extension`.
  fn extension_li(&self) -> Vec<ExtensionMeta> {
    Vec::new()
  }
  /// Available extensions visible in `pg_available_extensions`.
  fn available_extension_li(&self) -> Vec<AvailableExtensionMeta> {
    Vec::new()
  }
}

/// `(tenant, database, oid) -> table index`.
type OidIndex = HashMap<(u64, u64, u32), usize>;
/// `(tenant, database, schema, relation name) -> table index`.
type NameIndex = HashMap<(u64, u64, u64, String), usize>;
/// `(tenant, database) -> table indices` in declaration order.
type TableIndex = HashMap<(u64, u64), Vec<usize>>;
/// `(tenant, role oid) -> role index`.
type RoleOidIndex = HashMap<(u64, u32), usize>;
/// `tenant -> role indices` in declaration order.
type RoleIndex = HashMap<u64, Vec<usize>>;

/// In-memory [`MetaSource`] used by the executor's offline snapshot and tests.
#[derive(Debug, Clone, Default)]
pub struct SnapshotSource {
  tenant_id: TenantId,
  db_li: Vec<DatabaseMeta>,
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
  view_li: Vec<ViewMeta>,
  sequence_li: Vec<SequenceMeta>,
  enum_li: Vec<EnumTypeMeta>,
  oid_index: OidIndex,
  name_index: NameIndex,
  table_index: TableIndex,
  role_li: Vec<RoleMeta>,
  role_oid_index: RoleOidIndex,
  role_index: RoleIndex,
  view_def: HashMap<u32, String>,
  routine_li: Vec<RoutineMeta>,
  extension_li: Vec<ExtensionMeta>,
  available_extension_li: Vec<AvailableExtensionMeta>,
  trigger_li: Vec<TriggerMeta>,
  publication_li: Vec<PublicationMeta>,
  subscription_li: Vec<SubscriptionMeta>,
  replication_slot_li: Vec<ReplicationSlotMeta>,
}

impl SnapshotSource {
  /// Builds a source from one materialized snapshot.
  pub fn from_snapshot(snapshot: &SchemaSnapshot) -> Self {
    let tenant_id = snapshot.tenant_id();
    let mut source = Self {
      tenant_id,
      db_li: snapshot.db_li().to_vec(),
      schema_li: snapshot.schema_li().to_vec(),
      table_li: snapshot.table_li().to_vec(),
      view_li: snapshot.view_li().to_vec(),
      sequence_li: snapshot.sequence_li().to_vec(),
      enum_li: snapshot.enum_li().to_vec(),
      oid_index: HashMap::new(),
      name_index: HashMap::new(),
      table_index: HashMap::new(),
      role_li: Vec::new(),
      role_oid_index: HashMap::new(),
      role_index: HashMap::new(),
      view_def: HashMap::new(),
      routine_li: Vec::new(),
      extension_li: Vec::new(),
      available_extension_li: Vec::new(),
      trigger_li: Vec::new(),
      publication_li: Vec::new(),
      subscription_li: Vec::new(),
      replication_slot_li: Vec::new(),
    };
    source.rebuild_index();
    source
  }

  /// Builds a source directly from catalog rows.
  pub fn new(
    tenant_id: TenantId,
    db_li: Vec<DatabaseMeta>,
    schema_li: Vec<SchemaMeta>,
    table_li: Vec<TableSnapshot>,
    view_li: Vec<ViewMeta>,
    sequence_li: Vec<SequenceMeta>,
  ) -> Self {
    let mut source = Self {
      tenant_id,
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li: Vec::new(),
      oid_index: HashMap::new(),
      name_index: HashMap::new(),
      table_index: HashMap::new(),
      role_li: Vec::new(),
      role_oid_index: HashMap::new(),
      role_index: HashMap::new(),
      view_def: HashMap::new(),
      routine_li: Vec::new(),
      extension_li: Vec::new(),
      available_extension_li: Vec::new(),
      trigger_li: Vec::new(),
      publication_li: Vec::new(),
      subscription_li: Vec::new(),
      replication_slot_li: Vec::new(),
    };
    source.rebuild_index();
    source
  }

  /// Attaches user-defined enum type rows.
  #[must_use]
  pub fn with_enum_li(mut self, enum_li: Vec<EnumTypeMeta>) -> Self {
    self.enum_li = enum_li;
    self
  }

  /// Registers one more enum type descriptor.
  pub fn push_enum(&mut self, item: EnumTypeMeta) {
    self.enum_li.push(item);
  }

  /// Attaches user-defined routine rows for `pg_proc`.
  #[must_use]
  pub fn with_routine_li(mut self, routine_li: Vec<RoutineMeta>) -> Self {
    self.routine_li = routine_li;
    self
  }

  /// Attaches installed extension rows for `pg_extension`.
  pub fn with_extension_li(mut self, extension_li: Vec<ExtensionMeta>) -> Self {
    self.extension_li = extension_li;
    self
  }

  /// Attaches available extension rows for `pg_available_extensions`.
  pub fn with_available_extension_li(mut self, available_li: Vec<AvailableExtensionMeta>) -> Self {
    self.available_extension_li = available_li;
    self
  }

  /// Attaches user-defined trigger rows for `pg_trigger`.
  pub fn with_trigger_li(mut self, trigger_li: Vec<TriggerMeta>) -> Self {
    self.trigger_li = trigger_li;
    self
  }

  /// Attaches publication rows for `pg_publication`.
  pub fn with_publication_li(mut self, publication_li: Vec<PublicationMeta>) -> Self {
    self.publication_li = publication_li;
    self
  }

  /// Attaches subscription rows for `pg_subscription`.
  pub fn with_subscription_li(mut self, subscription_li: Vec<SubscriptionMeta>) -> Self {
    self.subscription_li = subscription_li;
    self
  }

  /// Attaches logical replication slot rows for `pg_replication_slots`.
  pub fn with_replication_slot_li(mut self, slot_li: Vec<ReplicationSlotMeta>) -> Self {
    self.replication_slot_li = slot_li;
    self
  }

  /// Registers the tenant role namespace and refreshes the role indexes.
  pub fn with_role_li(mut self, role_li: Vec<RoleMeta>) -> Self {
    self.role_li = role_li;
    self.rebuild_role_index();
    self
  }

  /// Registers one more role and refreshes the role indexes.
  pub fn push_role(&mut self, role: RoleMeta) {
    self.role_li.push(role);
    self.rebuild_role_index();
  }

  /// Registers one more table and refreshes the point indexes.
  pub fn push_table(&mut self, table: TableSnapshot) {
    self.table_li.push(table);
    self.rebuild_index();
  }

  /// Records the defining SQL of one view.
  pub fn with_view_definition(mut self, view_id: u32, definition: impl Into<String>) -> Self {
    self.view_def.insert(view_id, definition.into());
    self
  }

  /// Rebuilds the `SYS_META_OID`, name and per-database indexes.
  pub fn rebuild_index(&mut self) {
    self.oid_index.clear();
    self.name_index.clear();
    self.table_index.clear();
    for (index, table) in self.table_li.iter().enumerate() {
      let meta = &table.meta;
      self
        .oid_index
        .insert((meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid), index);
      self.name_index.insert(
        (
          meta.tenant_id.get(),
          meta.db_id.get(),
          meta.schema_id.get(),
          meta.name.to_string(),
        ),
        index,
      );
      self
        .table_index
        .entry((meta.tenant_id.get(), meta.db_id.get()))
        .or_default()
        .push(index);
    }
  }

  /// Rebuilds the role OID, name and per-tenant indexes.
  pub fn rebuild_role_index(&mut self) {
    self.role_oid_index.clear();
    self.role_index.clear();
    for (index, role) in self.role_li.iter().enumerate() {
      let tenant = role.tenant_id.get();
      self.role_oid_index.insert((tenant, role.pg_oid), index);
      self.role_index.entry(tenant).or_default().push(index);
    }
  }

  /// Tenant this source models.
  pub const fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  /// Number of tables registered in the source.
  pub fn table_count(&self) -> usize {
    self.table_li.len()
  }

  fn schema_in_db(&self, db: DatabaseId, schema_id: SchemaId) -> bool {
    self
      .schema_li
      .iter()
      .any(|schema| schema.db_id == db && schema.schema_id == schema_id)
  }
}

impl MetaSource for SnapshotSource {
  fn tenant_at(&self, index: usize) -> Option<TenantId> {
    (index == 0).then_some(self.tenant_id)
  }

  fn database_at(&self, tenant: TenantId, index: usize) -> Option<DatabaseMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    self.db_li.get(index).cloned()
  }

  fn schema_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<SchemaMeta> {
    self
      .schema_li
      .iter()
      .filter(|schema| tenant == self.tenant_id && schema.db_id == db)
      .nth(index)
      .cloned()
  }

  fn schema_by_id(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| {
        tenant == self.tenant_id && schema.db_id == db && schema.schema_id == schema_id
      })
      .cloned()
  }

  fn table_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<TableSnapshot> {
    if tenant != self.tenant_id {
      return None;
    }
    let slot = *self
      .table_index
      .get(&(tenant.get(), db.get()))?
      .get(index)?;
    self.table_li.get(slot).cloned()
  }

  fn table_by_oid(&self, tenant: TenantId, db: DatabaseId, oid: u32) -> Option<TableSnapshot> {
    let index = self.oid_index.get(&(tenant.get(), db.get(), oid))?;
    self.table_li.get(*index).cloned()
  }

  fn table_by_name(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<TableSnapshot> {
    let key = (tenant.get(), db.get(), schema_id.get(), String::from(name));
    let index = self.name_index.get(&key)?;
    self.table_li.get(*index).cloned()
  }

  fn view_definition(&self, _tenant: TenantId, _db: DatabaseId, view_id: u32) -> Option<String> {
    self.view_def.get(&view_id).cloned()
  }

  fn view_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<ViewMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    self
      .view_li
      .iter()
      .filter(|view| self.schema_in_db(db, view.schema_id))
      .nth(index)
      .cloned()
  }

  fn view_by_oid(&self, tenant: TenantId, db: DatabaseId, oid: u32) -> Option<ViewMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    self
      .view_li
      .iter()
      .find(|view| view.view_id == oid && self.schema_in_db(db, view.schema_id))
      .cloned()
  }

  fn sequence_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<SequenceMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    self
      .sequence_li
      .iter()
      .filter(|sequence| self.schema_in_db(db, sequence.schema_id))
      .nth(index)
      .cloned()
  }

  fn enum_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<EnumTypeMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    self
      .enum_li
      .iter()
      .filter(|item| self.schema_in_db(db, item.schema_id))
      .nth(index)
      .cloned()
  }

  fn enum_by_oid(&self, tenant: TenantId, db: DatabaseId, oid: u32) -> Option<EnumTypeMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    self
      .enum_li
      .iter()
      .find(|item| {
        (item.pg_oid == oid || item.array_oid == oid) && self.schema_in_db(db, item.schema_id)
      })
      .cloned()
  }

  fn enum_by_name(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    self
      .enum_li
      .iter()
      .find(|item| {
        item.schema_id == schema_id
          && item.name.as_str() == name
          && self.schema_in_db(db, schema_id)
      })
      .cloned()
  }

  fn role_at(&self, tenant: TenantId, index: usize) -> Option<RoleMeta> {
    let slot = *self.role_index.get(&tenant.get())?.get(index)?;
    self.role_li.get(slot).cloned()
  }

  fn role_by_oid(&self, tenant: TenantId, oid: u32) -> Option<RoleMeta> {
    let slot = self.role_oid_index.get(&(tenant.get(), oid))?;
    self.role_li.get(*slot).cloned()
  }

  fn trigger_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<TriggerMeta> {
    if tenant != self.tenant_id {
      return Vec::new();
    }
    self
      .trigger_li
      .iter()
      .filter(|trigger| self.table_by_oid(tenant, db, trigger.table_oid).is_some())
      .cloned()
      .collect()
  }

  fn trigger_by_oid(
    &self,
    tenant: TenantId,
    _db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_pg_gen::TriggerMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    self
      .trigger_li
      .iter()
      .find(|trigger| trigger.oid == oid)
      .map(trigger_deparse_meta)
  }

  fn publication_li(&self, tenant: TenantId, _db: DatabaseId) -> Vec<PublicationMeta> {
    if tenant != self.tenant_id {
      return Vec::new();
    }
    self.publication_li.clone()
  }

  fn subscription_li(&self, tenant: TenantId, _db: DatabaseId) -> Vec<SubscriptionMeta> {
    if tenant != self.tenant_id {
      return Vec::new();
    }
    self.subscription_li.clone()
  }

  fn replication_slot_li(&self, tenant: TenantId, _db: DatabaseId) -> Vec<ReplicationSlotMeta> {
    if tenant != self.tenant_id {
      return Vec::new();
    }
    self.replication_slot_li.clone()
  }

  fn routine_li(&self) -> Vec<RoutineMeta> {
    self.routine_li.clone()
  }

  fn extension_li(&self) -> Vec<ExtensionMeta> {
    self.extension_li.clone()
  }

  fn available_extension_li(&self) -> Vec<AvailableExtensionMeta> {
    self.available_extension_li.clone()
  }
}

/// PostgreSQL `pg_namespace.oid` of one schema identifier.
pub const fn schema_pg_oid(schema_id: SchemaId) -> u32 {
  match schema_id.get() {
    0 => 11,
    1 => 2_200,
    u64::MAX => 13_207,
    other => 16_384 + (other as u32 % 1_000_000),
  }
}

/// PostgreSQL `pg_class` OID of one table descriptor.
pub const fn table_pg_oid(meta: &TableMeta) -> u32 {
  meta.pg_oid
}

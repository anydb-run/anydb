//! Catalog access contract, immutable session authority and usage counters.
//!
//! The scanner never receives a SQL `WHERE` clause. It receives an immutable
//! [`SessionAuth`] whose [`RoleScope`] produces a physical clamp, and a
//! [`MetaSource`] whose OID lookup is backed by `SYS_META_OID`. A database
//! scoped session therefore cannot widen its scan by crafting a predicate.
//!
//! Every metadata accessor is keyed by `(tenant, database)` so a session never
//! sees sibling databases and a multi-database scan emits each object once.

use core::ops::Range;

use anydb_base::{DatabaseId, RoleId, RoleScope, SchemaId, TableId, TenantId};
use anydb_catalog::{DatabaseMeta, EnumTypeMeta, RoleMeta};
use anydb_pg_gen::{TriggerEvent, TriggerTiming};
use anydb_plan::{SchemaMeta, SchemaSnapshot, SequenceMeta, TableSnapshot, ViewMeta};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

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
  #[must_use]
  pub const fn with_scope(mut self, scope: RoleScope) -> Self {
    self.scope = scope;
    self
  }

  /// Marks the role as a superuser.
  #[must_use]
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
  /// size is multiplied by the elapsed seconds on demand. A counter that has
  /// never rolled up (`last_rollup_ts == 0`) contributes only what it recorded,
  /// because its storage size has not been observed for any interval yet.
  pub fn carried_byte_sec(&self, now_ts: i64) -> u128 {
    if self.last_rollup_ts == 0 {
      return self.storage_byte_sec;
    }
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
  ///
  /// Each node counter carries its own idle byte-seconds forward from its own
  /// last rollup timestamp before the totals are summed. Collapsing timestamps
  /// first would drop the idle interval of a lagging node or bill a node that
  /// has never rolled up for its whole lifetime.
  pub fn current_for(
    &self,
    session: &SessionAuth,
    tenant: TenantId,
    db: DatabaseId,
    now_ts: i64,
  ) -> UsageCounter {
    let mut total = UsageCounter {
      tenant_id: tenant,
      db_id: db,
      ..UsageCounter::default()
    };
    if !session.admits(tenant, db) {
      return total;
    }
    for counter in &self.current_li {
      if counter.tenant_id != tenant || counter.db_id != db {
        continue;
      }
      total.storage_byte = total.storage_byte.saturating_add(counter.storage_byte);
      total.index_byte = total.index_byte.saturating_add(counter.index_byte);
      total.storage_byte_sec = total
        .storage_byte_sec
        .saturating_add(counter.carried_byte_sec(now_ts));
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
      .current_for(session, tenant, db, now_ts)
      .storage_byte_sec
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
  pub fn database_byte(
    &self,
    session: &SessionAuth,
    tenant: TenantId,
    db: DatabaseId,
    now_ts: i64,
  ) -> u64 {
    let counter = self.current_for(session, tenant, db, now_ts);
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
    'B' => TriggerTiming::Before,
    'I' => TriggerTiming::InsteadOf,
    _ => TriggerTiming::After,
  };
  let event_li = trigger
    .event_li
    .iter()
    .filter_map(|event| match event {
      'I' => Some(TriggerEvent::Insert),
      'U' => Some(TriggerEvent::Update),
      'D' => Some(TriggerEvent::Delete),
      'T' => Some(TriggerEvent::Truncate),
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
/// Every collection accessor takes `(tenant, database)` so a database-scoped
/// session never sees a sibling database.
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
  /// Database by identifier.
  fn database_by_id(&self, tenant: TenantId, db: DatabaseId) -> Option<DatabaseMeta> {
    let mut index = 0;
    while let Some(meta) = self.database_at(tenant, index) {
      if meta.db_id == db {
        return Some(meta);
      }
      index += 1;
    }
    None
  }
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
  /// Number of tables in one database, without enumerating them.
  fn table_count(&self, tenant: TenantId, db: DatabaseId) -> u64 {
    let mut count = 0_u64;
    while self.table_at(tenant, db, count as usize).is_some() {
      count = count.saturating_add(1);
    }
    count
  }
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
  /// Role by catalog role identifier.
  fn role_by_id(&self, tenant: TenantId, role_id: RoleId) -> Option<RoleMeta> {
    let mut index = 0;
    while let Some(role) = self.role_at(tenant, index) {
      if role.role_id == role_id {
        return Some(role);
      }
      index += 1;
    }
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
  /// User-defined triggers of one table, resolved without cloning the whole list.
  fn trigger_li_for_table(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Vec<TriggerMeta> {
    self
      .trigger_li(tenant, db)
      .into_iter()
      .filter(|trigger| trigger.table_oid == table_oid)
      .collect()
  }
  /// Publications visible in `pg_publication` for one database.
  fn publication_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<PublicationMeta> {
    Vec::new()
  }
  /// Subscriptions visible in `pg_subscription` for one database.
  fn subscription_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<SubscriptionMeta> {
    Vec::new()
  }
  /// Logical replication slots visible in `pg_replication_slots` for one database.
  fn replication_slot_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<ReplicationSlotMeta> {
    Vec::new()
  }
  /// User-defined routines visible in `pg_proc` for one database.
  fn routine_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<RoutineMeta> {
    Vec::new()
  }
  /// Installed extensions visible in `pg_extension` for one database.
  fn extension_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<ExtensionMeta> {
    Vec::new()
  }
  /// Available extensions visible in `pg_available_extensions` for one database.
  fn available_extension_li(
    &self,
    _tenant: TenantId,
    _db: DatabaseId,
  ) -> Vec<AvailableExtensionMeta> {
    Vec::new()
  }
}

/// `(tenant, database, oid) -> table index`.
type OidIndex = HashMap<(u64, u64, u32), usize>;
/// `hash(relation name) -> (tenant, database, schema, name, table index)` list.
type NameIndex = HashMap<u64, Vec<(u64, u64, u64, String, usize)>>;
/// `(tenant, database) -> table indices` in declaration order.
type TableIndex = HashMap<(u64, u64), Vec<usize>>;
/// `(tenant, database) -> schema indices` in declaration order.
type ScopeIndex = HashMap<(u64, u64), Vec<usize>>;
/// `(tenant, role oid) -> role index`.
type RoleOidIndex = HashMap<(u64, u32), usize>;
/// `(tenant, role id) -> role index`.
type RoleIdIndex = HashMap<(u64, u64), usize>;
/// `tenant -> role indices` in declaration order.
type RoleIndex = HashMap<u64, Vec<usize>>;
/// One `(tenant, database)` pair.
type ScopeKey = (u64, u64);
/// `(tenant, database, table OID)`.
type TriggerTableKey = (u64, u64, u32);

/// Hash of a relation name used by the name index.
fn name_hash(name: &str) -> u64 {
  ihash::hash64(name.as_bytes())
}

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
  schema_index: ScopeIndex,
  view_index: ScopeIndex,
  sequence_index: ScopeIndex,
  enum_index: ScopeIndex,
  db_index: HashMap<u64, usize>,
  schema_key_set: HashSet<(u64, u64, u64)>,
  schema_db_map: HashMap<u64, DatabaseId>,
  role_li: Vec<RoleMeta>,
  role_oid_index: RoleOidIndex,
  role_id_index: RoleIdIndex,
  role_index: RoleIndex,
  view_def: HashMap<(u64, u32), String>,
  routine_map: HashMap<ScopeKey, Vec<RoutineMeta>>,
  extension_map: HashMap<ScopeKey, Vec<ExtensionMeta>>,
  available_extension_map: HashMap<ScopeKey, Vec<AvailableExtensionMeta>>,
  trigger_map: HashMap<ScopeKey, Vec<TriggerMeta>>,
  trigger_table_map: HashMap<TriggerTableKey, Vec<TriggerMeta>>,
  publication_map: HashMap<ScopeKey, Vec<PublicationMeta>>,
  subscription_map: HashMap<ScopeKey, Vec<SubscriptionMeta>>,
  replication_slot_map: HashMap<ScopeKey, Vec<ReplicationSlotMeta>>,
}

impl SnapshotSource {
  /// Builds a source from one materialized snapshot.
  pub fn from_snapshot(snapshot: &SchemaSnapshot) -> Self {
    let mut source = Self::new(
      snapshot.tenant_id(),
      snapshot.db_li().to_vec(),
      snapshot.schema_li().to_vec(),
      snapshot.table_li().to_vec(),
      snapshot.view_li().to_vec(),
      snapshot.sequence_li().to_vec(),
    );
    source.enum_li = snapshot.enum_li().to_vec();
    source.rebuild_scope_index();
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
      schema_index: HashMap::new(),
      view_index: HashMap::new(),
      sequence_index: HashMap::new(),
      enum_index: HashMap::new(),
      db_index: HashMap::new(),
      schema_key_set: HashSet::new(),
      schema_db_map: HashMap::new(),
      role_li: Vec::new(),
      role_oid_index: HashMap::new(),
      role_id_index: HashMap::new(),
      role_index: HashMap::new(),
      view_def: HashMap::new(),
      routine_map: HashMap::new(),
      extension_map: HashMap::new(),
      available_extension_map: HashMap::new(),
      trigger_map: HashMap::new(),
      trigger_table_map: HashMap::new(),
      publication_map: HashMap::new(),
      subscription_map: HashMap::new(),
      replication_slot_map: HashMap::new(),
    };
    source.rebuild_index();
    source
  }

  /// Attaches user-defined enum type rows.
  #[must_use]
  pub fn with_enum_li(mut self, enum_li: Vec<EnumTypeMeta>) -> Self {
    self.enum_li = enum_li;
    self.rebuild_scope_index();
    self
  }

  /// Registers one more enum type descriptor.
  pub fn push_enum(&mut self, item: EnumTypeMeta) {
    let slot = self.enum_li.len();
    self.enum_li.push(item);
    self.index_scope_item(slot, ScopeCollection::Enum);
  }

  /// Attaches user-defined routine rows for `pg_proc` to the first database.
  #[must_use]
  pub fn with_routine_li(self, routine_li: Vec<RoutineMeta>) -> Self {
    let db_id = self.default_db();
    self.with_routine_li_for(db_id, routine_li)
  }

  /// Attaches user-defined routine rows to one database.
  #[must_use]
  pub fn with_routine_li_for(mut self, db_id: DatabaseId, routine_li: Vec<RoutineMeta>) -> Self {
    self
      .routine_map
      .insert((self.tenant_id.get(), db_id.get()), routine_li);
    self
  }

  /// Attaches installed extension rows for `pg_extension` to the first database.
  #[must_use]
  pub fn with_extension_li(self, extension_li: Vec<ExtensionMeta>) -> Self {
    let db_id = self.default_db();
    self.with_extension_li_for(db_id, extension_li)
  }

  /// Attaches installed extension rows to one database.
  #[must_use]
  pub fn with_extension_li_for(
    mut self,
    db_id: DatabaseId,
    extension_li: Vec<ExtensionMeta>,
  ) -> Self {
    self
      .extension_map
      .insert((self.tenant_id.get(), db_id.get()), extension_li);
    self
  }

  /// Attaches available extension rows to the first database.
  #[must_use]
  pub fn with_available_extension_li(self, available_li: Vec<AvailableExtensionMeta>) -> Self {
    let db_id = self.default_db();
    self.with_available_extension_li_for(db_id, available_li)
  }

  /// Attaches available extension rows to one database.
  #[must_use]
  pub fn with_available_extension_li_for(
    mut self,
    db_id: DatabaseId,
    available_li: Vec<AvailableExtensionMeta>,
  ) -> Self {
    self
      .available_extension_map
      .insert((self.tenant_id.get(), db_id.get()), available_li);
    self
  }

  /// Attaches user-defined trigger rows for `pg_trigger` to the first database.
  #[must_use]
  pub fn with_trigger_li(self, trigger_li: Vec<TriggerMeta>) -> Self {
    let db_id = self.default_db();
    self.with_trigger_li_for(db_id, trigger_li)
  }

  /// Attaches user-defined trigger rows to one database.
  #[must_use]
  pub fn with_trigger_li_for(mut self, db_id: DatabaseId, trigger_li: Vec<TriggerMeta>) -> Self {
    let scope = (self.tenant_id.get(), db_id.get());
    for trigger in &trigger_li {
      self
        .trigger_table_map
        .entry((scope.0, scope.1, trigger.table_oid))
        .or_default()
        .push(trigger.clone());
    }
    self.trigger_map.insert(scope, trigger_li);
    self
  }

  /// Attaches publication rows to the first database.
  #[must_use]
  pub fn with_publication_li(self, publication_li: Vec<PublicationMeta>) -> Self {
    let db_id = self.default_db();
    self.with_publication_li_for(db_id, publication_li)
  }

  /// Attaches publication rows to one database.
  #[must_use]
  pub fn with_publication_li_for(
    mut self,
    db_id: DatabaseId,
    publication_li: Vec<PublicationMeta>,
  ) -> Self {
    self
      .publication_map
      .insert((self.tenant_id.get(), db_id.get()), publication_li);
    self
  }

  /// Attaches subscription rows to the first database.
  #[must_use]
  pub fn with_subscription_li(self, subscription_li: Vec<SubscriptionMeta>) -> Self {
    let db_id = self.default_db();
    self.with_subscription_li_for(db_id, subscription_li)
  }

  /// Attaches subscription rows to one database.
  #[must_use]
  pub fn with_subscription_li_for(
    mut self,
    db_id: DatabaseId,
    subscription_li: Vec<SubscriptionMeta>,
  ) -> Self {
    self
      .subscription_map
      .insert((self.tenant_id.get(), db_id.get()), subscription_li);
    self
  }

  /// Attaches logical replication slot rows to the first database.
  #[must_use]
  pub fn with_replication_slot_li(self, slot_li: Vec<ReplicationSlotMeta>) -> Self {
    let db_id = self.default_db();
    self.with_replication_slot_li_for(db_id, slot_li)
  }

  /// Attaches logical replication slot rows to one database.
  #[must_use]
  pub fn with_replication_slot_li_for(
    mut self,
    db_id: DatabaseId,
    slot_li: Vec<ReplicationSlotMeta>,
  ) -> Self {
    self
      .replication_slot_map
      .insert((self.tenant_id.get(), db_id.get()), slot_li);
    self
  }

  /// Registers the tenant role namespace and refreshes the role indexes.
  pub fn with_role_li(mut self, role_li: Vec<RoleMeta>) -> Self {
    self.role_li = role_li;
    self.rebuild_role_index();
    self
  }

  /// Registers one more role and refreshes the role indexes incrementally.
  pub fn push_role(&mut self, role: RoleMeta) {
    let slot = self.role_li.len();
    self.role_li.push(role);
    self.index_role(slot);
  }

  /// Registers one more table and refreshes the point indexes incrementally.
  pub fn push_table(&mut self, table: TableSnapshot) {
    let slot = self.table_li.len();
    self.table_li.push(table);
    self.index_table(slot);
  }

  /// Records the defining SQL of one view in the first database.
  pub fn with_view_definition(self, view_id: u32, definition: impl Into<String>) -> Self {
    let db_id = self.default_db();
    self.with_view_definition_for(db_id, view_id, definition)
  }

  /// Records the defining SQL of one view in one database.
  pub fn with_view_definition_for(
    mut self,
    db_id: DatabaseId,
    view_id: u32,
    definition: impl Into<String>,
  ) -> Self {
    self
      .view_def
      .insert((db_id.get(), view_id), definition.into());
    self
  }

  /// Connected database used by the unscoped builders.
  ///
  /// A session snapshot carries every sibling database in `db_li` so that
  /// `pg_database` lists them, but its schema, table, view and sequence rows
  /// only cover the connected database. Anchoring on those rows therefore
  /// identifies the session scope, whereas `db_li` order is arbitrary.
  fn default_db(&self) -> DatabaseId {
    self
      .schema_li
      .first()
      .map(|schema| schema.db_id)
      .or_else(|| self.table_li.first().map(|table| table.meta.db_id))
      .or_else(|| {
        self
          .sequence_li
          .first()
          .and_then(|sequence| self.db_for_schema(sequence.schema_id))
      })
      .or_else(|| {
        self
          .view_li
          .first()
          .and_then(|view| self.db_for_schema(view.schema_id))
      })
      .unwrap_or_else(|| {
        self
          .db_li
          .first()
          .map_or(DatabaseId::new(0), |meta| meta.db_id)
      })
  }

  /// Rebuilds every index.
  pub fn rebuild_index(&mut self) {
    self.oid_index.clear();
    self.name_index.clear();
    self.table_index.clear();
    self.db_index.clear();
    for (index, database) in self.db_li.iter().enumerate() {
      self.db_index.insert(database.db_id.get(), index);
    }
    for index in 0..self.table_li.len() {
      self.index_table(index);
    }
    self.rebuild_scope_index();
  }

  fn index_table(&mut self, index: usize) {
    let meta = &self.table_li[index].meta;
    let scope = (self.tenant_id.get(), meta.db_id.get());
    self
      .oid_index
      .insert((meta.tenant_id.get(), meta.db_id.get(), meta.pg_oid), index);
    self
      .name_index
      .entry(name_hash(meta.name.as_str()))
      .or_default()
      .push((
        meta.tenant_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.name.to_string(),
        index,
      ));
    self.table_index.entry(scope).or_default().push(index);
  }

  fn rebuild_scope_index(&mut self) {
    self.schema_index.clear();
    self.view_index.clear();
    self.sequence_index.clear();
    self.enum_index.clear();
    self.schema_key_set.clear();
    self.schema_db_map.clear();
    for index in 0..self.schema_li.len() {
      self.index_scope_item(index, ScopeCollection::Schema);
    }
    for index in 0..self.view_li.len() {
      self.index_scope_item(index, ScopeCollection::View);
    }
    for index in 0..self.sequence_li.len() {
      self.index_scope_item(index, ScopeCollection::Sequence);
    }
    for index in 0..self.enum_li.len() {
      self.index_scope_item(index, ScopeCollection::Enum);
    }
  }

  fn index_scope_item(&mut self, index: usize, collection: ScopeCollection) {
    match collection {
      ScopeCollection::Schema => {
        let Some(schema) = self.schema_li.get(index) else {
          return;
        };
        let key = (self.tenant_id.get(), schema.db_id.get());
        self.schema_index.entry(key).or_default().push(index);
        self.schema_key_set.insert((
          self.tenant_id.get(),
          schema.db_id.get(),
          schema.schema_id.get(),
        ));
        self
          .schema_db_map
          .insert(schema.schema_id.get(), schema.db_id);
      }
      ScopeCollection::View => {
        if let Some(view) = self.view_li.get(index)
          && let Some(db_id) = self.db_for_schema(view.schema_id)
        {
          self
            .view_index
            .entry((self.tenant_id.get(), db_id.get()))
            .or_default()
            .push(index);
        }
      }
      ScopeCollection::Sequence => {
        if let Some(sequence) = self.sequence_li.get(index)
          && let Some(db_id) = self.db_for_schema(sequence.schema_id)
        {
          self
            .sequence_index
            .entry((self.tenant_id.get(), db_id.get()))
            .or_default()
            .push(index);
        }
      }
      ScopeCollection::Enum => {
        if let Some(item) = self.enum_li.get(index)
          && let Some(db_id) = self.db_for_schema(item.schema_id)
        {
          self
            .enum_index
            .entry((self.tenant_id.get(), db_id.get()))
            .or_default()
            .push(index);
        }
      }
    }
  }

  fn db_for_schema(&self, schema_id: SchemaId) -> Option<DatabaseId> {
    self.schema_db_map.get(&schema_id.get()).copied()
  }

  /// Rebuilds the role OID, name and per-tenant indexes.
  pub fn rebuild_role_index(&mut self) {
    self.role_oid_index.clear();
    self.role_id_index.clear();
    self.role_index.clear();
    for index in 0..self.role_li.len() {
      self.index_role(index);
    }
  }

  fn index_role(&mut self, index: usize) {
    let role = &self.role_li[index];
    let tenant = role.tenant_id.get();
    self.role_oid_index.insert((tenant, role.pg_oid), index);
    self
      .role_id_index
      .insert((tenant, role.role_id.get()), index);
    self.role_index.entry(tenant).or_default().push(index);
  }

  /// Tenant this source models.
  pub const fn tenant_id(&self) -> TenantId {
    self.tenant_id
  }

  /// Number of tables registered in the source.
  pub fn table_count(&self) -> usize {
    self.table_li.len()
  }
}

#[derive(Clone, Copy)]
enum ScopeCollection {
  Schema,
  View,
  Sequence,
  Enum,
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

  fn database_by_id(&self, tenant: TenantId, db: DatabaseId) -> Option<DatabaseMeta> {
    let _ = tenant;
    let index = self.db_index.get(&db.get()).copied()?;
    self.db_li.get(index).cloned()
  }

  fn schema_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<SchemaMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    let slot = *self
      .schema_index
      .get(&(tenant.get(), db.get()))?
      .get(index)?;
    self.schema_li.get(slot).cloned()
  }

  fn schema_by_id(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<SchemaMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    let slot_li = self.schema_index.get(&(tenant.get(), db.get()))?;
    slot_li
      .iter()
      .map(|slot| &self.schema_li[*slot])
      .find(|schema| schema.schema_id == schema_id)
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

  fn table_count(&self, tenant: TenantId, db: DatabaseId) -> u64 {
    if tenant != self.tenant_id {
      return 0;
    }
    self
      .table_index
      .get(&(tenant.get(), db.get()))
      .map_or(0, |table_li| table_li.len() as u64)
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
    let item_li = self.name_index.get(&name_hash(name))?;
    let slot = item_li
      .iter()
      .find(|(tenant_id, db_id, schema, table_name, _)| {
        *tenant_id == tenant.get()
          && *db_id == db.get()
          && *schema == schema_id.get()
          && table_name == name
      })
      .map(|(_, _, _, _, slot)| *slot)?;
    self.table_li.get(slot).cloned()
  }

  fn view_definition(&self, tenant: TenantId, db: DatabaseId, view_id: u32) -> Option<String> {
    if tenant != self.tenant_id {
      return None;
    }
    self.view_def.get(&(db.get(), view_id)).cloned()
  }

  fn view_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<ViewMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    let slot = *self.view_index.get(&(tenant.get(), db.get()))?.get(index)?;
    self.view_li.get(slot).cloned()
  }

  fn view_by_oid(&self, tenant: TenantId, db: DatabaseId, oid: u32) -> Option<ViewMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    let slot_li = self.view_index.get(&(tenant.get(), db.get()))?;
    slot_li
      .iter()
      .map(|slot| &self.view_li[*slot])
      .find(|view| view.view_id == oid)
      .cloned()
  }

  fn sequence_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<SequenceMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    let slot = *self
      .sequence_index
      .get(&(tenant.get(), db.get()))?
      .get(index)?;
    self.sequence_li.get(slot).cloned()
  }

  fn enum_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<EnumTypeMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    let slot = *self.enum_index.get(&(tenant.get(), db.get()))?.get(index)?;
    self.enum_li.get(slot).cloned()
  }

  fn enum_by_oid(&self, tenant: TenantId, db: DatabaseId, oid: u32) -> Option<EnumTypeMeta> {
    if tenant != self.tenant_id {
      return None;
    }
    let slot_li = self.enum_index.get(&(tenant.get(), db.get()))?;
    slot_li
      .iter()
      .map(|slot| &self.enum_li[*slot])
      .find(|item| item.pg_oid == oid || item.array_oid == oid)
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
    let slot_li = self.enum_index.get(&(tenant.get(), db.get()))?;
    slot_li
      .iter()
      .map(|slot| &self.enum_li[*slot])
      .find(|item| item.schema_id == schema_id && item.name.as_str() == name)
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

  fn role_by_id(&self, tenant: TenantId, role_id: RoleId) -> Option<RoleMeta> {
    let slot = self.role_id_index.get(&(tenant.get(), role_id.get()))?;
    self.role_li.get(*slot).cloned()
  }

  fn trigger_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<TriggerMeta> {
    self
      .trigger_map
      .get(&(tenant.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn trigger_li_for_table(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Vec<TriggerMeta> {
    self
      .trigger_table_map
      .get(&(tenant.get(), db.get(), table_oid))
      .cloned()
      .unwrap_or_default()
  }

  fn trigger_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_pg_gen::TriggerMeta> {
    self
      .trigger_map
      .get(&(tenant.get(), db.get()))?
      .iter()
      .find(|trigger| trigger.oid == oid)
      .map(trigger_deparse_meta)
  }

  fn publication_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<PublicationMeta> {
    self
      .publication_map
      .get(&(tenant.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn subscription_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<SubscriptionMeta> {
    self
      .subscription_map
      .get(&(tenant.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn replication_slot_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<ReplicationSlotMeta> {
    self
      .replication_slot_map
      .get(&(tenant.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn routine_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<RoutineMeta> {
    self
      .routine_map
      .get(&(tenant.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn extension_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<ExtensionMeta> {
    self
      .extension_map
      .get(&(tenant.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }

  fn available_extension_li(
    &self,
    tenant: TenantId,
    db: DatabaseId,
  ) -> Vec<AvailableExtensionMeta> {
    self
      .available_extension_map
      .get(&(tenant.get(), db.get()))
      .cloned()
      .unwrap_or_default()
  }
}

/// PostgreSQL `pg_namespace.oid` of one schema identifier.
///
/// Sharded 64-bit identifiers that do not fit the linear window fall back to a
/// stable high-range allocation; the inverse only accepts the linear window so
/// an unrelated low OID never aliases `pg_catalog`.
pub const fn schema_pg_oid(schema_id: SchemaId) -> u32 {
  match schema_id.get() {
    0 => 11,
    1 => 2_200,
    u64::MAX => 13_207,
    other => {
      let offset = other.saturating_sub(2);
      if offset <= (u32::MAX - 16_384) as u64 {
        16_384 + offset as u32
      } else {
        16_384 + (fnv_u64(other) & 0x7FFF_FFFF) as u32
      }
    }
  }
}

const fn fnv_u64(raw: u64) -> u64 {
  let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
  let byte_li = raw.to_le_bytes();
  let mut index = 0;
  while index < byte_li.len() {
    hash ^= byte_li[index] as u64;
    hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    index += 1;
  }
  hash
}

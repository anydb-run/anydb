//! Per-core engine wiring: catalog, auto-increment cache and executor state.

mod invalidation;

use core::cell::{Cell, RefCell};
use std::{
  collections::BTreeMap,
  rc::{Rc, Weak},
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
  EnumTypeMeta, FIRST_USER_OID, IndexMeta, MetaKind, ReplicaIdentity, RoleMeta, TableExtList,
  TableMeta, TenantMeta,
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
use hio::chan::{MAsyncTx, mpmc};
use hio_sync::{AbortSource, AbortToken};
use hipstr::LocalHipStr;
use ihash::{HashMap, hash64};
pub use invalidation::RuntimeInvalidation;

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

/// Name index that maps the login namespace onto numeric identifiers.
///
/// The catalog keys tenants and databases by id, while a login names them. The
/// directory is the single mutable name table of one core.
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

impl CatalogDirectory {
  /// Records one tenant.
  pub fn insert_tenant(&mut self, name: &str, tenant_id: TenantId) {
    self
      .tenant_by_name
      .insert(LocalHipStr::from(name), tenant_id);
    self.tenant_name.insert(tenant_id, LocalHipStr::from(name));
  }

  /// Looks up a tenant by name.
  #[inline]
  pub fn tenant(&self, name: &str) -> Option<TenantId> {
    self.tenant_by_name.get(&LocalHipStr::from(name)).copied()
  }

  /// Looks up a tenant name by identifier.
  #[inline]
  pub fn tenant_name(&self, tenant_id: TenantId) -> Option<&str> {
    self.tenant_name.get(&tenant_id).map(LocalHipStr::as_str)
  }

  /// Records one database under its tenant.
  pub fn insert_database(&mut self, tenant_id: TenantId, name: &str, db_id: DatabaseId) {
    self
      .db_by_name
      .insert((tenant_id, LocalHipStr::from(name)), db_id);
    self
      .db_name
      .insert((tenant_id, db_id), LocalHipStr::from(name));
    if self.schema(tenant_id, db_id, "public").is_none() {
      self.insert_schema(
        tenant_id,
        SchemaMeta {
          schema_id: DEFAULT_SCHEMA_ID,
          db_id,
          name: LocalHipStr::from("public"),
          owner_role_id: RoleId::new(1),
        },
      );
    }
  }

  /// Registers or replaces one schema.
  pub fn insert_schema(&mut self, tenant_id: TenantId, schema: SchemaMeta) {
    let db_id = schema.db_id;
    self
      .schema_by_name
      .insert((tenant_id, db_id, schema.name.clone()), schema.schema_id);
    self
      .schema_map
      .insert((tenant_id, db_id, schema.schema_id), schema);
  }

  /// Looks up one schema by name.
  pub fn schema(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    let schema_id = self
      .schema_by_name
      .get(&(tenant_id, db_id, LocalHipStr::from(name)))?;
    self.schema_map.get(&(tenant_id, db_id, *schema_id))
  }

  /// Looks up one schema by identifier.
  pub fn schema_by_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<&SchemaMeta> {
    self.schema_map.get(&(tenant_id, db_id, schema_id))
  }

  /// Iterates over every schema of one database.
  pub fn schema_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SchemaMeta> + '_ {
    self
      .schema_map
      .iter()
      .filter_map(move |((tenant, db, _), schema)| {
        (*tenant == tenant_id && *db == db_id).then_some(schema)
      })
  }

  /// Removes one schema by name.
  pub fn drop_schema(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SchemaMeta> {
    let schema_id = self
      .schema_by_name
      .remove(&(tenant_id, db_id, LocalHipStr::from(name)))?;
    self.schema_map.remove(&(tenant_id, db_id, schema_id))
  }

  /// Looks up a database name by identifier.
  #[inline]
  pub fn database_name(&self, tenant_id: TenantId, db_id: DatabaseId) -> Option<&str> {
    self
      .db_name
      .get(&(tenant_id, db_id))
      .map(LocalHipStr::as_str)
  }

  /// Looks up a database by tenant and name.
  #[inline]
  pub fn database(&self, tenant_id: TenantId, name: &str) -> Option<DatabaseId> {
    self
      .db_by_name
      .get(&(tenant_id, LocalHipStr::from(name)))
      .copied()
  }

  /// Iterates over every database of one tenant.
  pub fn database_li(
    &self,
    tenant_id: TenantId,
  ) -> impl Iterator<Item = (&LocalHipStr<'static>, DatabaseId)> + '_ {
    self
      .db_by_name
      .iter()
      .filter_map(move |((tenant, name), db_id)| (*tenant == tenant_id).then_some((name, *db_id)))
  }

  /// Removes one database and every directory object it owns.
  ///
  /// Returns the dropped database name, or `None` when the identifier is not
  /// registered under `tenant_id`. Physical row ranges are reclaimed by the
  /// caller through the GC queue.
  pub fn drop_database(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Option<LocalHipStr<'static>> {
    let name = self.db_name.remove(&(tenant_id, db_id))?;
    self.db_by_name.remove(&(tenant_id, name.clone()));
    self
      .schema_map
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    self
      .schema_by_name
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    self
      .table_by_name
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .table_id_index
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    self
      .view_map
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .sequence_map
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .enum_map
      .retain(|(tenant, db, ..), _| *tenant != tenant_id || *db != db_id);
    self
      .publication_map
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    self
      .subscription_map
      .retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    Some(name)
  }

  /// Records one table under its tenant, database and declared schema.
  pub fn insert_table(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: String,
    table: EmbedTable,
  ) {
    let schema_id = table.meta.schema_id;
    self.table_id_index.insert(
      (tenant_id, db_id, table.meta.table_id),
      (schema_id, LocalHipStr::from(name.as_str())),
    );
    self.table_by_name.insert(
      (tenant_id, db_id, schema_id, LocalHipStr::from(name)),
      table,
    );
  }

  /// Looks up a table by identifier.
  #[inline]
  pub fn table_by_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: TableId,
  ) -> Option<&EmbedTable> {
    let (schema_id, name) = self.table_id_index.get(&(tenant_id, db_id, table_id))?;
    self
      .table_by_name
      .get(&(tenant_id, db_id, *schema_id, name.clone()))
  }

  /// Looks up a table by identifier without requiring its tenant and database.
  #[inline]
  pub fn table_by_id_any(&self, table_id: TableId) -> Option<&EmbedTable> {
    self
      .table_by_name
      .values()
      .find(|table| table.meta.table_id == table_id)
  }

  /// Iterates over every table of one database.
  pub fn table_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = (&str, &EmbedTable)> + '_ {
    self
      .table_by_name
      .iter()
      .filter_map(move |((tenant, db, _, name), table)| {
        (*tenant == tenant_id && *db == db_id).then_some((name.as_str(), table))
      })
  }

  /// Resolves an unqualified table name, preferring `public`.
  fn table_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SchemaObjectKey> {
    let mut fallback = None;
    for key in self.table_by_name.keys() {
      if key.0 == tenant_id && key.1 == db_id && key.3.as_str() == name {
        if key.2 == DEFAULT_SCHEMA_ID {
          return Some(key.clone());
        }
        if fallback
          .as_ref()
          .is_none_or(|current: &SchemaObjectKey| key.2 < current.2)
        {
          fallback = Some(key.clone());
        }
      }
    }
    fallback
  }

  /// Looks up a table by tenant, database, schema and name.
  #[inline]
  pub fn table_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&EmbedTable> {
    self
      .table_by_name
      .get(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Looks up a table by tenant, database and unqualified name.
  #[inline]
  pub fn table(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> Option<&EmbedTable> {
    let key = self.table_key(tenant_id, db_id, name)?;
    self.table_by_name.get(&key)
  }

  /// Mutable reference to one registered table by schema and name.
  #[inline]
  pub fn table_mut_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&mut EmbedTable> {
    self
      .table_by_name
      .get_mut(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Mutable reference to one registered table by unqualified name.
  #[inline]
  pub fn table_mut(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<&mut EmbedTable> {
    let key = self.table_key(tenant_id, db_id, name)?;
    self.table_by_name.get_mut(&key)
  }

  /// Drops one table entry selected by schema and name.
  pub fn drop_table_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EmbedTable> {
    let removed =
      self
        .table_by_name
        .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))?;
    self
      .table_id_index
      .remove(&(tenant_id, db_id, removed.meta.table_id));
    Some(removed)
  }

  /// Drops one table entry and returns its removed metadata.
  pub fn drop_table(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<EmbedTable> {
    let key = self.table_key(tenant_id, db_id, name)?;
    let removed = self.table_by_name.remove(&key)?;
    self
      .table_id_index
      .remove(&(tenant_id, db_id, removed.meta.table_id));
    Some(removed)
  }

  /// Moves one table into `dst_schema`, returning the updated descriptor.
  pub fn move_table(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src_schema: SchemaId,
    name: &str,
    dst_schema: SchemaId,
  ) -> Option<EmbedTable> {
    let mut table = self.drop_table_in(tenant_id, db_id, src_schema, name)?;
    table.meta.schema_id = dst_schema;
    let table_id = table.meta.table_id;
    let key = (tenant_id, db_id, dst_schema, LocalHipStr::from(name));
    self.table_id_index.insert(
      (tenant_id, db_id, table_id),
      (dst_schema, LocalHipStr::from(name)),
    );
    self.table_by_name.insert(key, table.clone());
    Some(table)
  }

  /// Renames one table in place, keeping its identifier and indexes.
  ///
  /// `None` means the source name is not registered; callers reject a
  /// destination that already exists before calling this method.
  pub fn rename_table(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    new_name: &str,
  ) -> Option<EmbedTable> {
    let mut table =
      self
        .table_by_name
        .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))?;
    table.meta.name = LocalHipStr::from(new_name);
    let table_id = table.meta.table_id;
    self.table_id_index.insert(
      (tenant_id, db_id, table_id),
      (schema_id, LocalHipStr::from(new_name)),
    );
    self.table_by_name.insert(
      (tenant_id, db_id, schema_id, LocalHipStr::from(new_name)),
      table.clone(),
    );
    Some(table)
  }

  /// Registers or replaces a view / materialized view.
  pub fn insert_view(&mut self, tenant_id: TenantId, db_id: DatabaseId, entry: ViewEntry) -> u32 {
    let id = entry.meta.view_id;
    let key = (
      tenant_id,
      db_id,
      entry.meta.schema_id,
      entry.meta.name.clone(),
    );
    self.view_map.insert(key, entry);
    id
  }

  /// Looks up one view entry by schema and name.
  pub fn view_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&ViewEntry> {
    self
      .view_map
      .get(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Looks up one view entry by unqualified name.
  pub fn view(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> Option<&ViewEntry> {
    let key = Self::unqualified_key(&self.view_map, tenant_id, db_id, name)?;
    self.view_map.get(&key)
  }

  /// Removes one view entry by unqualified name.
  pub fn drop_view(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<ViewEntry> {
    let key = Self::unqualified_key(&self.view_map, tenant_id, db_id, name)?;
    self.view_map.remove(&key)
  }

  /// Removes one view entry by schema and name.
  pub fn drop_view_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<ViewEntry> {
    self
      .view_map
      .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Iterates over every view in one database.
  pub fn view_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &ViewEntry> + '_ {
    self
      .view_map
      .iter()
      .filter_map(move |((t, d, ..), entry)| (*t == tenant_id && *d == db_id).then_some(entry))
  }

  fn unqualified_key<V>(
    map: &HashMap<SchemaObjectKey, V>,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SchemaObjectKey> {
    let mut fallback = None;
    for key in map.keys() {
      if key.0 == tenant_id && key.1 == db_id && key.3.as_str() == name {
        if key.2 == DEFAULT_SCHEMA_ID {
          return Some(key.clone());
        }
        if fallback
          .as_ref()
          .is_none_or(|current: &SchemaObjectKey| key.2 < current.2)
        {
          fallback = Some(key.clone());
        }
      }
    }
    fallback
  }

  /// Registers a sequence.
  pub fn insert_sequence(&mut self, tenant_id: TenantId, db_id: DatabaseId, entry: SequenceEntry) {
    let key = (
      tenant_id,
      db_id,
      entry.meta.schema_id,
      entry.meta.name.clone(),
    );
    self.sequence_map.insert(key, entry);
  }

  /// Looks up a sequence state by schema and name.
  pub fn sequence_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&SequenceEntry> {
    self
      .sequence_map
      .get(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Looks up a mutable sequence state by schema and name.
  pub fn sequence_mut_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&mut SequenceEntry> {
    self
      .sequence_map
      .get_mut(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Looks up a mutable sequence state by unqualified name.
  pub fn sequence_mut(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<&mut SequenceEntry> {
    let key = Self::unqualified_key(&self.sequence_map, tenant_id, db_id, name)?;
    self.sequence_map.get_mut(&key)
  }

  /// Removes a sequence by unqualified name.
  pub fn drop_sequence(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SequenceEntry> {
    let key = Self::unqualified_key(&self.sequence_map, tenant_id, db_id, name)?;
    self.sequence_map.remove(&key)
  }

  /// Removes a sequence by schema and name.
  pub fn drop_sequence_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<SequenceEntry> {
    self
      .sequence_map
      .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Iterates over all sequences in one database.
  pub fn sequence_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SequenceEntry> + '_ {
    self
      .sequence_map
      .iter()
      .filter_map(move |((t, d, ..), entry)| (*t == tenant_id && *d == db_id).then_some(entry))
  }

  /// Registers or replaces one user-defined enum type.
  pub fn insert_enum(&mut self, tenant_id: TenantId, db_id: DatabaseId, entry: EnumTypeMeta) {
    let key = (tenant_id, db_id, entry.schema_id, entry.name.clone());
    self.enum_map.insert(key, entry);
  }

  /// Looks up one enum type by schema and name.
  pub fn enum_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<&EnumTypeMeta> {
    self
      .enum_map
      .get(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Looks up one enum type by unqualified name.
  pub fn enum_by_name(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<&EnumTypeMeta> {
    let key = Self::unqualified_key(&self.enum_map, tenant_id, db_id, name)?;
    self.enum_map.get(&key)
  }

  /// Looks up one enum type by `pg_type.oid`.
  pub fn enum_by_oid(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    oid: u32,
  ) -> Option<&EnumTypeMeta> {
    self.enum_map.iter().find_map(|((tenant, db, ..), item)| {
      (*tenant == tenant_id && *db == db_id && (item.pg_oid == oid || item.array_oid == oid))
        .then_some(item)
    })
  }

  /// Iterates over every enum type of one database.
  pub fn enum_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &EnumTypeMeta> + '_ {
    self
      .enum_map
      .iter()
      .filter_map(move |((tenant, db, ..), item)| {
        (*tenant == tenant_id && *db == db_id).then_some(item)
      })
  }

  /// Removes one enum type by schema and name.
  pub fn drop_enum_in(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta> {
    self
      .enum_map
      .remove(&(tenant_id, db_id, schema_id, LocalHipStr::from(name)))
  }

  /// Registers a replication publication.
  pub fn insert_publication(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    entry: PublicationEntry,
  ) {
    let key = (tenant_id, db_id, LocalHipStr::from(entry.name.as_str()));
    self.publication_map.insert(key, entry);
  }

  /// Drops a replication publication.
  pub fn drop_publication(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PublicationEntry> {
    self
      .publication_map
      .remove(&(tenant_id, db_id, LocalHipStr::from(name)))
  }

  /// Iterates over publications in one database.
  pub fn publication_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &PublicationEntry> + '_ {
    self
      .publication_map
      .iter()
      .filter_map(move |((t, d, _), entry)| (*t == tenant_id && *d == db_id).then_some(entry))
  }

  /// Registers a replication subscription.
  pub fn insert_subscription(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    entry: SubscriptionEntry,
  ) {
    let key = (tenant_id, db_id, LocalHipStr::from(entry.name.as_str()));
    self.subscription_map.insert(key, entry);
  }

  /// Drops a replication subscription.
  pub fn drop_subscription(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SubscriptionEntry> {
    self
      .subscription_map
      .remove(&(tenant_id, db_id, LocalHipStr::from(name)))
  }

  /// Looks up whether a replication subscription exists in one database.
  #[must_use]
  pub fn has_subscription(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    self
      .subscription_map
      .contains_key(&(tenant_id, db_id, LocalHipStr::from(name)))
  }

  /// Iterates over subscriptions in one database.
  pub fn subscription_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> impl Iterator<Item = &SubscriptionEntry> + '_ {
    self
      .subscription_map
      .iter()
      .filter_map(move |((t, d, _), entry)| (*t == tenant_id && *d == db_id).then_some(entry))
  }

  /// Number of indexed tenants.
  #[inline]
  pub fn tenant_cnt(&self) -> usize {
    self.tenant_by_name.len()
  }

  /// Atomically replaces the in-memory directory from a decoded cluster snapshot.
  pub(crate) fn apply_loaded(&mut self, img: &LoadedCatalog) {
    self.tenant_by_name.clear();
    self.tenant_name.clear();
    for (name, id) in &img.tenant_li {
      self.insert_tenant(name, *id);
    }
    self.db_by_name.clear();
    self.db_name.clear();
    self.schema_map.clear();
    self.schema_by_name.clear();
    for (tid, name, db_id) in &img.db_li {
      self.insert_database(*tid, name, *db_id);
    }
    for (tid, schema) in &img.schema_li {
      self.insert_schema(*tid, schema.clone());
    }
    self.table_by_name.clear();
    self.table_id_index.clear();
    for (tid, db_id, name, tbl) in &img.table_li {
      self.insert_table(*tid, *db_id, name.clone(), tbl.clone());
    }
    self.view_map.clear();
    for (tid, db_id, entry) in &img.view_li {
      self.insert_view(*tid, *db_id, entry.clone());
    }
    self.sequence_map.clear();
    for (tid, db_id, entry) in &img.sequence_li {
      self.insert_sequence(*tid, *db_id, entry.clone());
    }
    self.enum_map.clear();
    for (tid, db_id, item) in &img.enum_li {
      self.insert_enum(*tid, *db_id, item.clone());
    }
    self.publication_map.clear();
    for (tid, db_id, entry) in &img.pub_li {
      self.insert_publication(*tid, *db_id, entry.clone());
    }
    self.subscription_map.clear();
    for (tid, db_id, entry) in &img.sub_li {
      self.insert_subscription(*tid, *db_id, entry.clone());
    }
  }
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
  /// Cluster advisory-lock leases of every session of this core.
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
  /// Sequence counters shared by every session of this core.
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

impl EngineCtx {
  /// Builds a mock-backed engine context.
  ///
  /// # Errors
  ///
  /// Returns a keyspace or auto-increment configuration failure.
  pub fn new_mock(cfg: &AnyDbConfig) -> Result<Self> {
    let cluster = MockCluster::new();
    let keyspace = resolve_mock_keyspace(&cluster, cfg)?;
    let catalog = Rc::new(Catalog::new(mock_backend(&cluster, &keyspace))?);
    let auto_id = Rc::new(AutoIdCache::TiKv(
      BoundedAutoIdCache::new(
        TiKvAutoIdStore::new(Rc::new(mock_backend(&cluster, &keyspace))),
        cfg.autoid,
      )
      .map_err(Error::AutoId)?,
    ));
    let sys_id = Rc::new(
      SysIdAllocator::new(
        TiKvAutoIdStore::new(Rc::new(mock_backend(&cluster, &keyspace))),
        cfg.autoid,
      )
      .map_err(Error::AutoId)?,
    );
    let exec = ExecContext::new(TimeoutBudget::empty()).with_work_mem(cfg.work_mem);
    let tso = EmbedTso::Mock(TsoBatcher::new(cluster.clone()));
    let (plugin_reg, plugin_host) = init_plugin_set();
    let advisory = Rc::new(AdvisoryCoordinator::new(Rc::clone(&catalog), 1));
    Ok(Self {
      node_id: 1,
      core_id: Cell::new(0),
      catalog,
      auto_id,
      sys_id,
      exec,
      dir: Rc::new(RefCell::new(CatalogDirectory::default())),
      cluster,
      real_client: None,
      real_transport: None,
      copr_client: None,
      real_pd: None,
      keyspace,
      default_tenant_timeout: cfg.default_tenant_timeout,
      on_conflict_defer_autoid: cfg.on_conflict_defer_autoid,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      region_cache: LocalRegionCache::new(1024),
      tso,
      table_store: RefCell::new(HashMap::default()),
      metric: Rc::new(RuntimeMetric::new()),
      usage_sink: RefCell::new(None),
      inv_tx: RefCell::new(None),
      catalog_epoch: Cell::new(1),
      dir_dirty: Cell::new(false),
      gc_queue: RefCell::new(GcQueue::new()),
      ddl_exec: RefCell::new(None),
      usage_committed: RefCell::new(BTreeMap::new()),
      tier2: Tier2State::new(),
      advisory,
      cluster_view: RefCell::new(ClusterViewState::default()),
      signal_li: Rc::new(RefCell::new(Vec::new())),
      activity_map: RefCell::new(HashMap::default()),
      cancel_map: RefCell::new(HashMap::default()),
      cancel_reason_map: RefCell::new(HashMap::default()),
      pid_route_core_cnt: Cell::new(0),
      sequence: Rc::new(RefCell::new(SequenceState::new())),
      sub_abort: Rc::new(RefCell::new(HashMap::default())),
      next_sub_id: Cell::new(0),
      plugin_reg,
      plugin_host,
      tenant_plane_li: RefCell::new(Vec::new()),
    })
  }

  /// Builds an engine over a real PD/TiKV cluster.
  ///
  /// Connects across all configured `pd_endpoint_li` until one responds,
  /// discovers every live store in the cluster, and installs `.with_store_li`
  /// on [`TiKvClient`] so range GC and multi-region routing cover the cluster.
  ///
  /// # Errors
  ///
  /// Returns the PD connection, keyspace resolution, store discovery, catalog
  /// or auto-increment configuration failure.
  pub async fn new_real(cfg: &AnyDbConfig) -> Result<Self> {
    if cfg.pd_endpoint_li.is_empty() {
      return Err(Error::Config(String::from(
        "pd_endpoint_li must not be empty",
      )));
    }
    let pd = PdClient::connect_li(cfg.pd_endpoint_li.clone(), Default::default())
      .await
      .map_err(Error::Kv)?;
    let compression = KvCompressionCfg {
      mode: match cfg.grpc_compression.mode {
        GrpcCompression::None => KvCompressionMode::None,
        GrpcCompression::Gzip => KvCompressionMode::Gzip {
          level: cfg.grpc_compression.gzip_level,
          min_byte: cfg.grpc_compression.compress_min_byte,
        },
      },
      max_decode_byte: cfg.grpc_compression.max_decode_byte,
      accept_encoding: cfg.grpc_compression.accept_encoding,
    };
    let scope = match cfg.keyspace_id {
      Some(id) => RootScope::Id(id),
      None => RootScope::named(&cfg.keyspace)
        .map_err(|err| Error::Config(format!("invalid keyspace: {err}")))?,
    };
    let keyspace = resolve_keyspace(&pd, &scope, cfg.auto_create_keyspace)
      .await
      .map_err(Error::Kv)?;
    let pd = Rc::new(pd);
    let transport = connect_transport(Rc::clone(&pd), compression)
      .await
      .map_err(Error::Kv)?;
    // The embedded engine uses one resolved keyspace for both control-plane
    // metadata and user data, so it occupies the system slot.
    transport.register_keyspace(KeyspaceSlot::Sys, keyspace.clone());
    let client = transport.client_for(keyspace.clone());
    let catalog = Rc::new(Catalog::new(KvBackend::TiKv(client.clone()))?);
    let auto_id = Rc::new(AutoIdCache::TiKv(
      BoundedAutoIdCache::new(
        TiKvAutoIdStore::new(Rc::new(KvBackend::TiKv(client.clone()))),
        cfg.autoid,
      )
      .map_err(Error::AutoId)?,
    ));
    let sys_id = Rc::new(
      SysIdAllocator::new(
        TiKvAutoIdStore::new(Rc::new(KvBackend::TiKv(client.clone()))),
        cfg.autoid,
      )
      .map_err(Error::AutoId)?,
    );
    let copr_client = Rc::new(CoprClient::new(KvBackend::TiKv(client.clone())));
    let cluster = MockCluster::new();
    let tso = EmbedTso::Real(transport.clone());
    let (plugin_reg, plugin_host) = init_plugin_set();
    let node_id = cfg.node_id.unwrap_or_else(unique_node_id);
    let advisory = Rc::new(AdvisoryCoordinator::new(Rc::clone(&catalog), node_id));
    let ctx = Self {
      node_id,
      core_id: Cell::new(0),
      catalog,
      auto_id,
      sys_id,
      exec: ExecContext::new(TimeoutBudget::empty()).with_work_mem(cfg.work_mem),
      dir: Rc::new(RefCell::new(CatalogDirectory::default())),
      cluster,
      real_client: Some(client),
      real_transport: Some(transport),
      copr_client: Some(copr_client),
      real_pd: Some(Rc::clone(&pd)),
      keyspace,
      default_tenant_timeout: cfg.default_tenant_timeout,
      on_conflict_defer_autoid: cfg.on_conflict_defer_autoid,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      region_cache: LocalRegionCache::new(1024),
      tso,
      table_store: RefCell::new(HashMap::default()),
      metric: Rc::new(RuntimeMetric::new()),
      usage_sink: RefCell::new(None),
      inv_tx: RefCell::new(None),
      catalog_epoch: Cell::new(1),
      dir_dirty: Cell::new(false),
      gc_queue: RefCell::new(GcQueue::new()),
      ddl_exec: RefCell::new(None),
      usage_committed: RefCell::new(BTreeMap::new()),
      tier2: Tier2State::new(),
      advisory,
      cluster_view: RefCell::new(ClusterViewState::default()),
      signal_li: Rc::new(RefCell::new(Vec::new())),
      activity_map: RefCell::new(HashMap::default()),
      cancel_map: RefCell::new(HashMap::default()),
      cancel_reason_map: RefCell::new(HashMap::default()),
      pid_route_core_cnt: Cell::new(0),
      sequence: Rc::new(RefCell::new(SequenceState::new())),
      sub_abort: Rc::new(RefCell::new(HashMap::default())),
      next_sub_id: Cell::new(0),
      plugin_reg,
      plugin_host,
      tenant_plane_li: RefCell::new(Vec::new()),
    };
    let _ = ctx.reload_catalog(TimeoutBudget::empty()).await?;
    Ok(ctx)
  }

  /// Creates a fresh mock context sharing `cluster`.
  ///
  /// Used to open an independent catalog cache for another logical core while
  /// keeping one deterministic storage backend.
  ///
  /// # Errors
  ///
  /// Returns a catalog or auto-increment configuration failure.
  pub fn clone_mock(&self, cfg: &AnyDbConfig) -> Result<Self> {
    let (plugin_reg, plugin_host) = init_plugin_set();
    // Each cloned context models an independent compute node sharing the
    // same storage cluster, so it must carry its own node identity.
    let node_id = unique_node_id();
    let catalog = Rc::new(Catalog::new(mock_backend(&self.cluster, &self.keyspace))?);
    let advisory = Rc::new(AdvisoryCoordinator::new(Rc::clone(&catalog), node_id));
    Ok(Self {
      node_id,
      core_id: Cell::new(0),
      catalog,
      auto_id: Rc::new(AutoIdCache::TiKv(
        BoundedAutoIdCache::new(
          TiKvAutoIdStore::new(Rc::new(mock_backend(&self.cluster, &self.keyspace))),
          cfg.autoid,
        )
        .map_err(Error::AutoId)?,
      )),
      sys_id: Rc::new(
        SysIdAllocator::new(
          TiKvAutoIdStore::new(Rc::new(mock_backend(&self.cluster, &self.keyspace))),
          cfg.autoid,
        )
        .map_err(Error::AutoId)?,
      ),
      exec: ExecContext::new(TimeoutBudget::empty()).with_work_mem(cfg.work_mem),
      dir: Rc::new(RefCell::new(CatalogDirectory::default())),
      cluster: self.cluster.clone(),
      real_client: self.real_client.clone(),
      real_transport: self.real_transport.clone(),
      copr_client: self.copr_client.clone(),
      real_pd: self.real_pd.clone(),
      keyspace: self.keyspace.clone(),
      default_tenant_timeout: cfg.default_tenant_timeout,
      on_conflict_defer_autoid: cfg.on_conflict_defer_autoid,
      enable_rc_check_ts: cfg.enable_rc_check_ts,
      region_cache: LocalRegionCache::new(1024),
      tso: self.tso.clone(),
      table_store: RefCell::new(HashMap::default()),
      metric: Rc::clone(&self.metric),
      usage_sink: RefCell::new(None),
      inv_tx: RefCell::new(None),
      catalog_epoch: Cell::new(self.catalog_epoch.get()),
      dir_dirty: Cell::new(true),
      gc_queue: RefCell::new(GcQueue::new()),
      ddl_exec: RefCell::new(None),
      usage_committed: RefCell::new(BTreeMap::new()),
      tier2: Tier2State::new(),
      advisory,
      cluster_view: RefCell::new(ClusterViewState::default()),
      signal_li: Rc::new(RefCell::new(Vec::new())),
      activity_map: RefCell::new(HashMap::default()),
      cancel_map: RefCell::new(HashMap::default()),
      cancel_reason_map: RefCell::new(HashMap::default()),
      pid_route_core_cnt: Cell::new(0),
      sequence: Rc::new(RefCell::new(SequenceState::new())),
      sub_abort: Rc::new(RefCell::new(HashMap::default())),
      next_sub_id: Cell::new(0),
      plugin_reg,
      plugin_host,
      tenant_plane_li: RefCell::new(Vec::new()),
    })
  }

  /// Replaces the core's plugin configuration from a Rust [`PluginSet`].
  ///
  /// # Errors
  ///
  /// Returns an error if an auto-installed plugin fails initialization.
  pub fn apply_plugin_set(&self, set: &PluginSet) -> Result<()> {
    let mut fresh = PluginRegistry::new();
    set
      .populate(&mut fresh)
      .map_err(|err| Error::Config(err.message.to_string()))?;
    *self.plugin_reg.borrow_mut() = fresh;
    self.plugin_host.configure_from_set(set);
    Ok(())
  }

  /// Current active KV backend (`TiKV` when connected to a real cluster, else mock).
  #[must_use]
  pub fn kv_backend(&self) -> KvBackend {
    match &self.real_client {
      Some(client) => KvBackend::TiKv(client.clone()),
      None => mock_backend(&self.cluster, &self.keyspace),
    }
  }

  /// Opens one independent system transaction on this core's storage.
  ///
  /// Used for auxiliary work such as GIN index maintenance that must become
  /// durable after the user transaction commits without joining it. The
  /// auxiliary transaction inherits the caller's statement budget so index
  /// maintenance cannot outlive the user-visible deadline.
  ///
  /// # Errors
  ///
  /// Returns the transaction-begin failure.
  pub async fn begin_aux_txn(&self, budget: TimeoutBudget) -> Result<SqlTxn> {
    let cfg = SqlTxnCfg::new().with_budget(budget);
    let txn = match &self.real_client {
      Some(client) => SqlTxn::begin_tikv(client.clone(), cfg).await?,
      None => SqlTxn::begin_mock(self.cluster.clone(), self.keyspace.clone(), cfg).await?,
    };
    Ok(txn)
  }

  /// Queue of dropped physical ranges awaiting safe-point destruction.
  #[inline]
  pub const fn gc_queue(&self) -> &RefCell<GcQueue> {
    &self.gc_queue
  }

  /// Current local catalog epoch used for snapshot and plan caching.
  #[inline]
  pub fn catalog_epoch(&self) -> u64 {
    self.catalog_epoch.get()
  }

  /// Shared online DDL executor of this core, created on first use.
  ///
  /// Every executor carries a process-unique durable DDL shard lease owner, so
  /// reusing one executor lets consecutive statements renew the same lease
  /// instead of colliding with the still-live lease of the previous one.
  ///
  /// # Errors
  ///
  /// Returns the executor configuration failure.
  pub(crate) fn ddl_executor(&self) -> anydb_ddl::Result<Rc<DdlExecutor<KvBackend>>> {
    if let Some(executor) = self.ddl_exec.borrow().clone() {
      return Ok(executor);
    }
    let executor = Rc::new(DdlExecutor::new(
      self.kv_backend(),
      DEFAULT_DDL_SHARD_CNT,
      self.catalog_epoch.get(),
    )?);
    *self.ddl_exec.borrow_mut() = Some(Rc::clone(&executor));
    Ok(executor)
  }

  /// Allocates one distributed user schema identifier (never colliding with `public`).
  pub async fn alloc_schema_id(&self, budget: TimeoutBudget) -> Result<SchemaId> {
    let now = now_ms();
    loop {
      let id = self
        .sys_id
        .next_schema_id(now, budget)
        .await
        .map_err(Error::AutoId)?;
      if id != DEFAULT_SCHEMA_ID {
        return Ok(id);
      }
    }
  }

  /// Allocates one distributed view identifier inside `(tenant_id, db_id)`.
  pub async fn alloc_view_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    let raw = self
      .sys_id
      .next_view_id(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::AutoId)?;
    u32::try_from(raw).map_err(|_| {
      Error::AutoId(AutoIdErr::Overflow {
        max: i64::from(u32::MAX),
      })
    })
  }

  /// Allocates one distributed PostgreSQL OID inside `(tenant_id, db_id)`.
  pub async fn alloc_oid(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<u32> {
    self
      .sys_id
      .next_oid(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::AutoId)
  }

  /// Allocates one distributed synthetic row handle inside `(tenant_id, db_id)`.
  pub async fn alloc_row_id(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .sys_id
      .next_row_id(tenant_id, db_id, now_ms(), budget)
      .await
      .map_err(Error::AutoId)
  }

  /// Advances the local catalog epoch after a local DDL mutation and broadcasts it.
  #[inline]
  pub fn bump_catalog_epoch(&self) -> u64 {
    let next = self.catalog_epoch.get().saturating_add(1);
    self.catalog_epoch.set(next);
    if let Some(tx) = self.inv_tx.borrow().as_ref() {
      let _ = tx.try_send(CatalogInvalidation {
        tenant_id: 0,
        db_id: 0,
        schema_id: 0,
        table_id: 0,
        new_epoch: next,
      });
    }
    next
  }

  /// Builds the shared sequence allocation handles of this core.
  fn sequence_runtime(&self) -> SequenceRuntime {
    SequenceRuntime::new(
      Rc::clone(&self.auto_id),
      Rc::clone(&self.dir),
      Rc::clone(&self.sequence),
    )
  }

  /// Resolves the distributed key of one sequence.
  pub(crate) fn sequence_auto_key(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    pg_oid: u32,
  ) -> Result<(AutoIdKey, AutoIdKind)> {
    self
      .sequence_runtime()
      .auto_key(tenant_id, db_id, schema_id, name, pg_oid)
  }

  /// Reserves the next value of one sequence from the distributed allocator.
  pub(crate) async fn alloc_sequence_nextval(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    self
      .sequence_runtime()
      .alloc_nextval(tenant_id, db_id, schema_id, name, budget)
      .await
  }

  /// Reserves every sequence value requested by a failed synchronous `nextval`.
  pub(crate) async fn refill_sequence_pending(&self, budget: TimeoutBudget) -> Result<()> {
    self.sequence_runtime().refill_pending(budget).await
  }

  /// Records the cancel-hub width used by this node's server-allocated pids.
  pub fn set_pid_route_core_cnt(&self, core_cnt: usize) {
    self.pid_route_core_cnt.set(core_cnt);
  }

  /// Records the worker core index of this engine inside its compute node.
  pub fn set_core_id(&self, core_id: usize) {
    self.core_id.set(core_id);
  }

  /// Whether the wire `pid` was allocated by the server core `core`.
  ///
  /// Without cancel routing every embedded pid belongs to this core. With a
  /// routed hub, the pid stores its owner in `pid % core_cnt`, so a listener
  /// claims only the cancel rows of its own listener core.
  pub(crate) fn owns_wire_pid(&self, core: usize, pid: u32) -> bool {
    let core_cnt = self.pid_route_core_cnt.get();
    if core_cnt <= 1 {
      return true;
    }
    pid_core(core_cnt, pid)
      .and_then(|owner| usize::try_from(owner).ok())
      .is_some_and(|owner| owner == core)
  }

  /// Whether `pid` was allocated by a server of this compute node.
  ///
  /// Server pids embed the node id in the routed slot, while sessions opened
  /// without a server use [`embedded_pid`] and carry the node id in the high
  /// bits. Either layout lets a listener suppress its own node's echo even
  /// after the sending backend disconnected.
  pub(crate) fn owns_backend_pid(&self, pid: u32) -> bool {
    if pid == 0 {
      return false;
    }
    let core_cnt = self.pid_route_core_cnt.get();
    if core_cnt == 0 {
      return ((pid >> 16) & 0x7fff) == (self.node_id & 0x7fff);
    }
    is_local_pid(core_cnt, self.node_id, pid)
  }

  /// Cancel token of the local backend `pid`, when it is still registered.
  pub(crate) fn session_cancel_token(&self, pid: u32) -> Option<AbortToken> {
    self
      .cancel_map
      .borrow()
      .get(&pid)
      .map(|source| source.token())
  }

  /// Builds the cluster advisory facade attached to one session's `SysContext`.
  pub(crate) fn advisory_remote(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    session: u64,
    budget: TimeoutBudget,
  ) -> Rc<AdvisoryRemote> {
    let cancel = self.session_cancel_token(u32::try_from(session).unwrap_or(0));
    self.advisory.remote(tenant, db, session, budget, cancel)
  }

  /// Builds the callback a system-function host uses to reserve sequence values.
  pub(crate) fn sequence_refill_hook(&self, budget: TimeoutBudget) -> SequenceRefillHook {
    let runtime = self.sequence_runtime();
    SequenceRefillHook::new(Rc::new(move || {
      let runtime = runtime.clone();
      Box::pin(async move {
        runtime
          .refill_pending(budget)
          .await
          .map_err(|err| AnydbSysviewError::NotFound(err.to_string()))
      })
    }))
  }

  /// Reloads every persisted catalog object across `SYS_META_DB..=SYS_META_EXT`.
  ///
  /// Decodes the full cluster state before mutating in-memory structures so an
  /// interrupted reload never leaves the core partially cleared.
  ///
  /// # Errors
  ///
  /// Returns catalog read or decode failure.
  pub async fn reload_catalog(&self, budget: TimeoutBudget) -> Result<bool> {
    let Some(loaded) = catalog_store::load_catalog_snapshot(&self.catalog, budget).await? else {
      self.dir_dirty.set(false);
      return Ok(false);
    };
    self.dir.borrow_mut().apply_loaded(&loaded);
    // A remote `ALTER SEQUENCE` may have rebound the durable watermark, so
    // drop the local counters and every cached allocation window before any
    // subsequent statement can serve a stale value.
    self.sequence.borrow_mut().clear_all();
    for (tenant_id, db_id, entry) in &loaded.sequence_li {
      if let Ok((key, _)) = self.sequence_auto_key(
        *tenant_id,
        *db_id,
        entry.meta.schema_id,
        entry.meta.name.as_str(),
        entry.meta.pg_oid,
      ) {
        self.auto_id.invalidate(key);
      }
    }
    {
      let mut reg = self.plugin_reg.borrow_mut();
      self
        .plugin_host
        .restore_catalog_ext_li(&loaded.extension_li, &loaded.c_func_li, &mut reg);
    }
    {
      let dir = self.dir.borrow();
      self.tier2.restore_catalog_state(
        loaded,
        |tenant_id, db_id, schema_id| {
          dir
            .schema_by_id(tenant_id, db_id, schema_id)
            .map(|schema| schema.name.to_string())
            .unwrap_or_else(|| String::from("public"))
        },
        |table_id, col_id| {
          dir
            .table_by_id_any(TableId::new(table_id))
            .and_then(|table| table.meta.column(col_id))
            .is_none_or(|col| col.pg_type != SqlType::TsVector)
        },
        |snapshot| {
          let spec = KvHnsw {
            phys_table_id: snapshot.phys_table_id,
            index_id: IndexId::new(snapshot.index_id),
            scope_id: snapshot.scope_id,
          };
          KvHnswIndex::new(self.kv_backend(), spec, snapshot.metric, 4096).ok()
        },
      );
    }
    self.table_store.borrow_mut().clear();
    self.dir_dirty.set(false);
    // Sessions cache the catalog snapshot by epoch, so a reload must advance
    // it or the next statement keeps resolving against the pre-DDL directory.
    self
      .catalog_epoch
      .set(self.catalog_epoch.get().saturating_add(1));
    Ok(true)
  }

  /// Reloads persisted directory metadata if a cross-core invalidation marked this core dirty.
  ///
  /// # Errors
  ///
  /// Returns catalog read or decode failure.
  pub async fn sync_catalog_if_dirty(&self) -> Result<()> {
    self
      .sync_catalog_if_dirty_budget(TimeoutBudget::empty())
      .await
  }

  /// Reloads persisted directory metadata under an explicit statement budget when dirty.
  pub async fn sync_catalog_if_dirty_budget(&self, budget: TimeoutBudget) -> Result<()> {
    if !self.dir_dirty.get() {
      return Ok(());
    }
    let _ = self.reload_catalog(budget).await?;
    Ok(())
  }

  /// Persists the current in-memory table descriptor plus its identity, FK, partition, and GIN state.
  pub(crate) async fn persist_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_in(tenant_id, db_id, schema_id, name)
      .cloned()
    else {
      return Ok(());
    };
    let table_id = embed.meta.table_id.get();
    let part_entry = self
      .tier2
      .part_snapshot_for_table(tenant_id, db_id, table_id);
    let gin_li = self.tier2.gin_snapshot_li_for_table(table_id);
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(table_id);
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry.as_ref(),
      &gin_li,
      &hnsw_li,
    );
    self
      .catalog
      .put_table_with_ext(&embed.meta, self.catalog_epoch.get(), &ext_li, budget)
      .await?;
    self.table_store.borrow_mut().remove(&embed.meta.table_id);
    Ok(())
  }

  /// Persists one table descriptor with an explicit partition snapshot.
  ///
  /// Callers use this to stage a partition detachment in storage before the
  /// in-memory partition scheme is mutated.
  pub(crate) async fn persist_table_with_part(
    &self,
    table: TableRef<'_>,
    part_entry: Option<&PartEntrySnapshot>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_in(table.tenant_id, table.db_id, table.schema_id, table.name)
      .cloned()
    else {
      return Ok(());
    };
    let table_id = embed.meta.table_id.get();
    let gin_li = self.tier2.gin_snapshot_li_for_table(table_id);
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(table_id);
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry,
      &gin_li,
      &hnsw_li,
    );
    self
      .catalog
      .put_table_with_ext(&embed.meta, self.catalog_epoch.get(), &ext_li, budget)
      .await?;
    self.table_store.borrow_mut().remove(&embed.meta.table_id);
    Ok(())
  }

  /// Commits one table descriptor with an explicit Tier-2 index snapshot.
  ///
  /// GIN and HNSW `CREATE INDEX` / `DROP INDEX` stage the post-change snapshot
  /// here first, so the in-memory registry only changes after storage accepts
  /// the new definition.
  pub(crate) async fn persist_table_index_ext(
    &self,
    meta: &TableMeta,
    gin_li: &[GinEntrySnapshot],
    hnsw_li: &[HnswEntrySnapshot],
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_by_id(meta.tenant_id, meta.db_id, meta.table_id)
      .cloned()
    else {
      return Ok(());
    };
    let part_entry =
      self
        .tier2
        .part_snapshot_for_table(meta.tenant_id, meta.db_id, meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry.as_ref(),
      gin_li,
      hnsw_li,
    );
    self
      .catalog
      .put_table_with_ext(meta, self.catalog_epoch.get(), &ext_li, budget)
      .await?;
    self.table_store.borrow_mut().remove(&meta.table_id);
    Ok(())
  }

  /// Persists an explicit table metadata value with a partition snapshot and
  /// the table's current identity, foreign-key, and GIN extension state.
  pub(crate) async fn persist_table_meta_with_part(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    meta: &TableMeta,
    part_entry: Option<&PartEntrySnapshot>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_by_id(tenant_id, db_id, meta.table_id)
      .cloned()
    else {
      return Ok(());
    };
    let gin_li = self.tier2.gin_snapshot_li_for_table(meta.table_id.get());
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry,
      &gin_li,
      &hnsw_li,
    );
    self
      .catalog
      .put_table_with_ext(meta, self.catalog_epoch.get(), &ext_li, budget)
      .await?;
    self.table_store.borrow_mut().remove(&meta.table_id);
    Ok(())
  }

  /// Persists one table descriptor and its open GC task in one transaction.
  ///
  /// `task` carries the ranges of the indexes this statement removed; the
  /// helper finalises it after the descriptor commit, so a crash can never
  /// leave the descriptor updated without a recoverable task row.
  pub(crate) async fn persist_table_meta_with_part_and_gc(
    &self,
    meta: &TableMeta,
    part_entry: Option<&PartEntrySnapshot>,
    task_li: Vec<GcTask>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_by_id(meta.tenant_id, meta.db_id, meta.table_id)
      .cloned()
    else {
      return Ok(0);
    };
    let gin_li = self.tier2.gin_snapshot_li_for_table(meta.table_id.get());
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry,
      &gin_li,
      &hnsw_li,
    );
    self
      .persist_table_ext_with_gc(meta, &ext_li, task_li, budget)
      .await
  }

  /// Persists one table descriptor with an explicit index extension and GC task.
  pub(crate) async fn persist_table_index_ext_and_gc(
    &self,
    meta: &TableMeta,
    gin_li: &[GinEntrySnapshot],
    hnsw_li: &[HnswEntrySnapshot],
    task_li: Vec<GcTask>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let Some(embed) = self
      .dir
      .borrow()
      .table_by_id(meta.tenant_id, meta.db_id, meta.table_id)
      .cloned()
    else {
      return Ok(0);
    };
    let part_entry =
      self
        .tier2
        .part_snapshot_for_table(meta.tenant_id, meta.db_id, meta.table_id.get());
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry.as_ref(),
      gin_li,
      hnsw_li,
    );
    self
      .persist_table_ext_with_gc(meta, &ext_li, task_li, budget)
      .await
  }

  /// Commits one descriptor plus its open tasks, then finalises the tasks.
  async fn persist_table_ext_with_gc(
    &self,
    meta: &TableMeta,
    ext_li: &TableExtList,
    task_li: Vec<GcTask>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let (commit_ts, committed_li) = catalog_store::put_table_with_gc(
      &self.catalog,
      meta,
      self.catalog_epoch.get(),
      ext_li,
      task_li,
      budget,
    )
    .await?;
    // Finalisation is stateless, so a local queue avoids holding the
    // engine's `RefCell` borrow across the storage round trip.
    let queue = GcQueue::new();
    for task in &committed_li {
      if let Err(err) = queue.finalise(&self.kv_backend(), task, budget).await {
        // The range is already unreachable; leaving the task open lets a later
        // scan repair it from the durable row instead of failing the DDL.
        log::warn!(
          "GC task {} stayed open after its DDL committed: {err}",
          task.task_id
        );
      }
    }
    self.table_store.borrow_mut().remove(&meta.table_id);
    Ok(commit_ts)
  }

  /// Moves one table across schemas in `SYS_META_OBJ`, `SYS_META_OID`, `SYS_META_POLICY`, and `SYS_META_TRIGGER`.
  pub(crate) async fn move_table_persisted(
    &self,
    src: TableRef<'_>,
    dst_schema: SchemaId,
    budget: TimeoutBudget,
  ) -> Result<Option<EmbedTable>> {
    let TableRef {
      tenant_id,
      db_id,
      schema_id: src_schema,
      name,
    } = src;
    let Some(mut embed) = self
      .dir
      .borrow()
      .table_in(tenant_id, db_id, src_schema, name)
      .cloned()
    else {
      return Ok(None);
    };
    embed.meta.schema_id = dst_schema;
    embed.meta.table_version = embed.meta.table_version.saturating_add(1);
    let table_id = embed.meta.table_id.get();
    let part_entry = self
      .tier2
      .part_snapshot_for_table(tenant_id, db_id, table_id);
    let gin_li = self.tier2.gin_snapshot_li_for_table(table_id);
    let hnsw_li = self.tier2.hnsw_snapshot_li_for_table(table_id);
    let ext_li = catalog_store::encode_table_ext(
      embed.identity_col,
      &embed.fk_li,
      part_entry.as_ref(),
      &gin_li,
      &hnsw_li,
    );
    let rls_li = self.tier2.policy_li_for_table(table_id);
    let mut meta_move_li = Vec::new();
    for policy_meta in &embed.policy_li {
      if let Some(pid) = self.tier2.policy_id_of(table_id, policy_meta.name.as_str())
        && let Some(rls) = rls_li.iter().find(|r| r.id == pid)
      {
        meta_move_li.push((
          MetaKind::Policy,
          catalog_store::meta_obj(
            catalog_store::MetaKey {
              tenant_id,
              db_id,
              schema_id: dst_schema,
              object_id: pid,
            },
            policy_meta.name.as_str(),
            u32::try_from(pid).unwrap_or(0),
            catalog_store::encode_policy_payload(policy_meta, rls),
          ),
        ));
      }
    }
    for (tid_obj, trig) in self.tier2.trigger_li_for_table(table_id) {
      meta_move_li.push((
        MetaKind::Trigger,
        catalog_store::meta_obj(
          catalog_store::MetaKey {
            tenant_id,
            db_id,
            schema_id: dst_schema,
            object_id: tid_obj,
          },
          trig.name.as_str(),
          u32::try_from(tid_obj).unwrap_or(0),
          catalog_store::encode_trigger_payload(table_id, &trig),
        ),
      ));
    }
    // Commit the storage move, including dependent object rows, before
    // mutating in-memory `dir` so a failed RPC cannot leave local directory
    // state diverged from TiKV.
    self
      .catalog
      .move_table_bundle(
        (src_schema, self.catalog_epoch.get()),
        &embed.meta,
        &ext_li,
        &meta_move_li,
        budget,
      )
      .await?;

    let _ = self
      .dir
      .borrow_mut()
      .move_table(tenant_id, db_id, src_schema, name, dst_schema);
    if let Some(slot) = self
      .dir
      .borrow_mut()
      .table_mut_in(tenant_id, db_id, dst_schema, name)
    {
      slot.meta.table_version = embed.meta.table_version;
    }
    self.table_store.borrow_mut().remove(&embed.meta.table_id);
    Ok(Some(embed))
  }

  /// Records a compacted billing usage slice into the per-core committed map.
  pub fn record_usage_compaction(&self, slice: UsageSlice) {
    if slice.is_zero() {
      return;
    }
    let mut map = self.usage_committed.borrow_mut();
    map
      .entry((slice.tenant_id, slice.db_id))
      .and_modify(|prev| prev.merge(slice))
      .or_insert(slice);
  }

  /// Returns the committed billing slice observed for `(tenant_id, db_id)`.
  pub fn committed_usage(&self, tenant_id: TenantId, db_id: DatabaseId) -> UsageSlice {
    self
      .usage_committed
      .borrow()
      .get(&(tenant_id.get(), db_id.get()))
      .copied()
      .unwrap_or_default()
  }

  /// Opens a logical replication backend bound to `tenant_id` and `db_id`.
  #[must_use]
  pub fn repl_backend(&self, tenant_id: u64, db_id: u64) -> EmbedReplBackend {
    EmbedReplBackend::new(
      self.cluster.clone(),
      self.keyspace.clone(),
      Rc::clone(&self.catalog),
      tenant_id,
      db_id,
    )
    .with_dir(Rc::clone(&self.dir))
    .with_real(self.real_client.clone(), self.real_pd.clone())
  }

  /// Materializes a binder catalog snapshot for `(tenant_id, db_id)`.
  pub(crate) fn build_catalog_snapshot(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    db: DatabaseMeta,
    owner_role_id: RoleId,
  ) -> EmbedCatalog {
    let dir = self.dir.borrow();
    // `pg_database` must name every database of the tenant, not only the
    // connected one, so the binder snapshot carries the sibling metadata.
    let mut db_li: Vec<DatabaseMeta> = dir
      .database_li(tenant_id)
      .map(|(name, id)| {
        if id == db_id {
          db.clone()
        } else {
          DatabaseMeta {
            pg_oid: seed_oid(name.as_str()),
            db_id: id,
            owner_role_id,
            name: name.clone(),
            datlocale: LocalHipStr::from("C"),
            datlocprovider: 'c',
            encoding: 6,
            collate: LocalHipStr::from("C"),
            ctype: LocalHipStr::from("C"),
            timeout_ceiling: TimeoutCeiling::default(),
            max_conn: 0,
          }
        }
      })
      .collect();
    if !db_li.iter().any(|item| item.db_id == db_id) {
      db_li.push(db.clone());
    }
    let mut schema_li: Vec<SchemaMeta> = dir.schema_li(tenant_id, db_id).cloned().collect();
    if schema_li.is_empty() {
      schema_li.push(SchemaMeta {
        schema_id: DEFAULT_SCHEMA_ID,
        db_id,
        name: LocalHipStr::from("public"),
        owner_role_id,
      });
    }
    let enum_li: Vec<EnumTypeMeta> = dir.enum_li(tenant_id, db_id).cloned().collect();
    let table_li: Vec<TableSnapshot> = dir
      .table_li(tenant_id, db_id)
      .map(|(_, table)| TableSnapshot {
        meta: table.meta.clone(),
        policy_li: table.policy_li.clone(),
        fk_li: table.fk_li.clone(),
        auto_id_col_li: table.identity_col.into_iter().collect(),
      })
      .collect();
    let view_li = dir
      .view_li(tenant_id, db_id)
      .map(|entry| entry.meta.clone())
      .collect();
    let sequence_li = dir
      .sequence_li(tenant_id, db_id)
      .map(|entry| entry.meta.clone())
      .collect();
    let schema_for_id = |schema_id: SchemaId| -> String {
      schema_li
        .iter()
        .find(|schema| schema.schema_id == schema_id)
        .map_or_else(|| String::from("public"), |schema| schema.name.to_string())
    };
    let publication_li = dir
      .publication_li(tenant_id, db_id)
      .map(|entry| PublicationMeta {
        oid: if entry.pg_oid != 0 {
          entry.pg_oid
        } else {
          seed_oid(&format!("publication.{}", entry.name))
        },
        name: entry.name.clone(),
        owner_oid: owner_role_id.get() as u32,
        all_tables: entry.all_table,
        table_li: entry
          .table_name_li
          .iter()
          .map(|raw| {
            // A publication keeps the qualifier the caller wrote, so
            // `schema.table` must be split before catalog rows are emitted.
            let (schema, name) = match raw.rsplit_once('.') {
              Some((schema, name)) => (schema.to_owned(), name.to_owned()),
              None => {
                let schema = dir.table(tenant_id, db_id, raw).map_or_else(
                  || String::from("public"),
                  |table| schema_for_id(table.meta.schema_id),
                );
                (schema, raw.clone())
              }
            };
            PublicationTableMeta {
              schema,
              name,
              attnames: None,
              rowfilter: None,
            }
          })
          .collect(),
      })
      .collect();
    let subscription_li = dir
      .subscription_li(tenant_id, db_id)
      .map(|entry| SubscriptionMeta {
        oid: if entry.pg_oid != 0 {
          entry.pg_oid
        } else {
          seed_oid(&format!("subscription.{}", entry.name))
        },
        name: entry.name.clone(),
        owner_oid: owner_role_id.get() as u32,
        enabled: entry.enabled,
        slot_name: (!entry.slot_name.is_empty()).then(|| entry.slot_name.clone()),
        conninfo: entry.conninfo.clone(),
        pub_li: entry.pub_li.clone(),
        binary: entry.binary,
        active: entry.enabled && !entry.conninfo.trim().is_empty(),
        worker_pid: 0,
        received_lsn: 0,
        latest_end_lsn: 0,
      })
      .collect();
    let table_by_id: HashMap<u64, &TableSnapshot> = table_li
      .iter()
      .map(|table| (table.meta.table_id.get(), table))
      .collect();
    let trigger_li = self
      .tier2
      .trigger_snapshot_li()
      .into_iter()
      .filter_map(|(table_id, trigger)| {
        let table = table_by_id.get(&table_id)?;
        Some(TriggerMeta {
          oid: seed_oid(&format!(
            "trigger.{}.{}",
            table.meta.pg_oid,
            trigger.name.as_str()
          )),
          table_oid: table.meta.pg_oid,
          // Match the `pg_proc` OID the routine catalog derives so
          // `pg_trigger.tgfoid` joins to the trigger function. Trigger
          // functions take no arguments and default to the `public` schema.
          function_oid: {
            let lower = trigger.function.as_str().to_ascii_lowercase();
            let sig = if lower.contains('.') {
              lower
            } else {
              format!("public.{lower}")
            };
            seed_oid(&format!("routine.pl.{sig}()"))
          },
          name: trigger.name.to_string(),
          schema: schema_for_id(table.meta.schema_id),
          table: table.meta.name.to_string(),
          timing: match trigger.timing {
            Timing::Before => 'B',
            Timing::InsteadOf => 'I',
            Timing::After => 'A',
          },
          for_each_row: trigger.level == Level::Row,
          event_li: [
            (Event::Insert, 'I'),
            (Event::Update, 'U'),
            (Event::Delete, 'D'),
            (Event::Truncate, 'T'),
          ]
          .into_iter()
          .filter_map(|(event, code)| trigger.event_set.has(event).then_some(code))
          .collect(),
          when_expr: trigger.when_expr.as_ref().map(ToString::to_string),
          function: trigger.function.to_string(),
          arg_li: trigger.arg_li.iter().map(ToString::to_string).collect(),
          enabled: trigger.enable.as_char(),
        })
      })
      .collect();
    EmbedCatalog {
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li,
      role_li: Vec::new(),
      role_member_li: Vec::new(),
      trigger_li,
      publication_li,
      subscription_li,
      replication_slot_li: Vec::new(),
      plugin_reg: Some(Rc::clone(&self.plugin_reg)),
      sql_func_li: self.tier2.sql_function_li(tenant_id, db_id),
    }
  }

  /// Installs the worker usage sink bound to the Infra collector ring.
  pub fn set_usage_sink(&self, sink: UsageSink) {
    *self.usage_sink.borrow_mut() = Some(sink);
  }

  /// Builds the TiKV-backed usage store of this core.
  ///
  /// The embedded engine occupies one keyspace for both control-plane data and
  /// user data, so the same backend serves the engine bucket and the tenant
  /// total; the target discriminant keeps their idempotency sequences apart.
  #[must_use]
  pub fn usage_store(&self) -> TiKvUsageStore<KvBackend> {
    let backend = self.kv_backend();
    TiKvUsageStore::new(backend.clone()).with_engine(EngineKind::Pg, backend)
  }

  /// Installs the invalidation producer forwarding local DDL updates to the Infra core.
  pub fn set_invalidation_tx(&self, tx: MAsyncTx<mpmc::Ring<CatalogInvalidation>>) {
    *self.inv_tx.borrow_mut() = Some(tx);
  }

  /// Registers one per-core tenant plane for local snapshot invalidation.
  pub(crate) fn register_tenant_plane(&self, plane: &Rc<EmbedTenantPlane>) {
    let mut plane_li = self.tenant_plane_li.borrow_mut();
    plane_li.retain(|weak| weak.strong_count() > 0);
    plane_li.push(Rc::downgrade(plane));
  }

  /// Builds the TiKV-backed tenant control-plane store of this core.
  #[must_use]
  pub fn tenant_store(&self) -> TiKvTenantStore<KvBackend> {
    TiKvTenantStore::new(self.kv_backend())
  }

  /// Applies one invalidation to every live tenant plane of this core.
  fn invalidate_tenant_plane_li(&self, msg: TenantInvalidation) {
    let mut plane_li = self.tenant_plane_li.borrow_mut();
    plane_li.retain(|weak| match weak.upgrade() {
      Some(plane) => {
        plane.apply_invalidation(msg);
        true
      }
      None => false,
    });
  }

  /// Rewrites the `<prefix>_sys` snapshot of one tenant from the catalog.
  ///
  /// Returns the commit timestamp of the snapshot transaction so callers can
  /// fence a later reload.
  ///
  /// # Errors
  ///
  /// Returns the catalog read or `<prefix>_sys` write failure.
  pub async fn sync_tenant_snapshot(&self, tenant_id: TenantId) -> Result<Tso> {
    let store = self.tenant_store();
    let Some(tenant) = self
      .catalog
      .get_tenant(tenant_id, TimeoutBudget::empty())
      .await?
    else {
      store
        .delete_tenant(tenant_id, TimeoutBudget::empty())
        .await?;
      self.invalidate_tenant_plane_li(TenantInvalidation::tenant(tenant_id, Tso::ZERO));
      return Ok(Tso::ZERO);
    };
    let role_li = self
      .catalog
      .list_role_li(tenant_id, TimeoutBudget::empty())
      .await?;
    let snapshot = TenantSnapshot {
      meta: SysTenantMeta {
        tenant_id,
        name: tenant.name,
        timeout_ceiling: tenant.timeout_ceiling,
        max_conn: tenant.max_conn,
        require_tls: tenant.require_tls,
        enabled_engine_set: EnabledEngineSet::ALL,
      },
      commit_ts: Tso::ZERO,
      allocation_li: vec![EngineAllocation::new(
        tenant_id,
        EngineKind::Pg,
        self.keyspace.id().get(),
        0,
      )],
      role_li: role_li.into_iter().map(snapshot_role).collect(),
      acl_li: Vec::new(),
      binding_li: Vec::new(),
    };
    let commit_ts = store
      .put_snapshot(&snapshot, TimeoutBudget::empty())
      .await?;
    self.invalidate_tenant_plane_li(TenantInvalidation::tenant(tenant_id, commit_ts));
    Ok(commit_ts)
  }

  /// Replaces one tenant row and rewrites its `<prefix>_sys` snapshot.
  ///
  /// # Errors
  ///
  /// Returns the catalog write or snapshot failure.
  pub async fn update_tenant(&self, meta: &TenantMeta) -> Result<()> {
    self
      .catalog
      .register_tenant(meta, TimeoutBudget::empty())
      .await?;
    self
      .dir
      .borrow_mut()
      .insert_tenant(meta.name.as_str(), meta.tenant_id);
    self.sync_tenant_snapshot(meta.tenant_id).await?;
    Ok(())
  }

  /// Creates one role and rewrites its tenant `<prefix>_sys` snapshot.
  ///
  /// # Errors
  ///
  /// Returns the catalog write or snapshot failure.
  pub async fn register_role(&self, meta: &RoleMeta) -> Result<()> {
    self
      .catalog
      .create_role(meta, TimeoutBudget::empty())
      .await?;
    self.sync_tenant_snapshot(meta.tenant_id).await?;
    Ok(())
  }

  /// Replaces one role and rewrites its tenant `<prefix>_sys` snapshot.
  ///
  /// # Errors
  ///
  /// Returns the catalog write or snapshot failure.
  pub async fn alter_role(&self, meta: &RoleMeta) -> Result<()> {
    self.alter_role_budget(meta, TimeoutBudget::empty()).await
  }

  /// Replaces one role under an explicit statement budget.
  pub async fn alter_role_budget(&self, meta: &RoleMeta, budget: TimeoutBudget) -> Result<()> {
    self.catalog.alter_role(meta, budget).await?;
    self.sync_tenant_snapshot(meta.tenant_id).await?;
    Ok(())
  }

  /// Drops one role and rewrites its tenant `<prefix>_sys` snapshot.
  ///
  /// # Errors
  ///
  /// Returns the catalog write or snapshot failure.
  pub async fn drop_role(&self, tenant_id: TenantId, role_id: RoleId) -> Result<()> {
    self
      .drop_role_budget(tenant_id, role_id, TimeoutBudget::empty())
      .await
  }

  /// Drops one role under an explicit statement budget.
  pub async fn drop_role_budget(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.catalog.drop_role(tenant_id, role_id, budget).await?;
    self.sync_tenant_snapshot(tenant_id).await?;
    Ok(())
  }

  /// Creates one tenant row and indexes its name.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_tenant(&self, name: &str, timeout: TimeoutCeiling) -> Result<TenantMeta> {
    self
      .create_tenant_budget(name, timeout, TimeoutBudget::empty())
      .await
  }

  /// Creates one tenant row under an explicit statement budget.
  pub async fn create_tenant_budget(
    &self,
    name: &str,
    timeout: TimeoutCeiling,
    budget: TimeoutBudget,
  ) -> Result<TenantMeta> {
    let tenant_id = TenantId::new(seed_id("tenant", name));
    let meta = TenantMeta {
      tenant_id,
      name: LocalHipStr::from(name),
      catalog_epoch: 1,
      timeout_ceiling: timeout,
      max_conn: 0,
      require_tls: false,
    };
    self.catalog.register_tenant(&meta, budget).await?;
    self.dir.borrow_mut().insert_tenant(name, tenant_id);
    self.sync_tenant_snapshot(tenant_id).await?;
    Ok(meta)
  }

  /// Ensures one database exists, creating it with `owner_role_id` when missing.
  ///
  /// # Errors
  ///
  /// Returns the catalog read or write failure.
  pub async fn ensure_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    owner_role_id: RoleId,
  ) -> Result<DatabaseMeta> {
    let candidate_id = self
      .dir
      .borrow()
      .database(tenant_id, name)
      .unwrap_or_else(|| DatabaseId::new(seed_id(&format!("{}.db", tenant_id.get()), name)));
    if let Some(meta) = self
      .catalog
      .get_database(tenant_id, candidate_id, TimeoutBudget::empty())
      .await?
    {
      let public_schema = SchemaMeta {
        schema_id: DEFAULT_SCHEMA_ID,
        db_id: meta.db_id,
        name: LocalHipStr::from("public"),
        owner_role_id: meta.owner_role_id,
      };
      if self
        .catalog
        .get_schema(
          tenant_id,
          meta.db_id,
          DEFAULT_SCHEMA_ID,
          TimeoutBudget::empty(),
        )
        .await?
        .is_none()
      {
        catalog_store::persist_schema_row(
          &self.catalog,
          tenant_id,
          &public_schema,
          TimeoutBudget::empty(),
        )
        .await?;
      }
      self
        .dir
        .borrow_mut()
        .insert_database(tenant_id, name, meta.db_id);
      return Ok(meta);
    }
    self.create_database(tenant_id, name, owner_role_id).await
  }

  /// Creates one database under an existing tenant.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    owner_role_id: RoleId,
  ) -> Result<DatabaseMeta> {
    self
      .create_database_budget(tenant_id, name, owner_role_id, TimeoutBudget::empty())
      .await
  }

  /// Creates one database under an explicit statement budget.
  pub async fn create_database_budget(
    &self,
    tenant_id: TenantId,
    name: &str,
    owner_role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<DatabaseMeta> {
    let db_id = DatabaseId::new(seed_id(&format!("{}.db", tenant_id.get()), name));
    let meta = DatabaseMeta {
      pg_oid: seed_oid(name),
      db_id,
      owner_role_id,
      name: LocalHipStr::from(name),
      datlocale: LocalHipStr::from("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: LocalHipStr::from("C"),
      ctype: LocalHipStr::from("C"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
    };
    self
      .catalog
      .register_database(tenant_id, &meta, budget)
      .await?;
    let public_schema = SchemaMeta {
      schema_id: DEFAULT_SCHEMA_ID,
      db_id,
      name: LocalHipStr::from("public"),
      owner_role_id,
    };
    catalog_store::persist_schema_row(&self.catalog, tenant_id, &public_schema, budget).await?;
    {
      let mut dir = self.dir.borrow_mut();
      dir.insert_database(tenant_id, name, db_id);
      dir.insert_schema(tenant_id, public_schema);
    }
    Ok(meta)
  }

  /// Creates one login role.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_role(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    scope: RoleScope,
    scram_verifier: Option<Vec<u8>>,
  ) -> Result<RoleMeta> {
    self
      .create_role_budget(
        CreateRoleSpec {
          tenant_id,
          db_id,
          name,
          scope,
          scram_verifier,
        },
        TimeoutBudget::empty(),
      )
      .await
  }

  /// Creates one login role under an explicit statement budget.
  pub async fn create_role_budget(
    &self,
    spec: CreateRoleSpec<'_>,
    budget: TimeoutBudget,
  ) -> Result<RoleMeta> {
    let CreateRoleSpec {
      tenant_id,
      db_id,
      name,
      scope,
      scram_verifier,
    } = spec;
    let role_id = RoleId::new(seed_id(&format!("{}.role", tenant_id.get()), name));
    let superuser = matches!(scope, RoleScope::ClusterSuperuser);
    let meta = RoleMeta {
      role_id,
      tenant_id,
      pg_oid: seed_oid(name),
      name: LocalHipStr::from(name),
      scope,
      allowed_db_id: Some(db_id),
      can_login: true,
      can_create_db: superuser,
      can_create_role: superuser,
      bypass_rls: superuser,
      can_replicate: true,
      conn_limit: -1,
      valid_until_us: None,
      scram_verifier,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    self.catalog.create_role(&meta, budget).await?;
    self.sync_tenant_snapshot(tenant_id).await?;
    Ok(meta)
  }

  /// Seeds one tenant, database and superuser used by embedded sessions.
  ///
  /// # Errors
  ///
  /// Returns the first catalog write failure.
  pub async fn seed(
    &self,
    tenant_name: &str,
    db_name: &str,
    role_name: &str,
    timeout: TimeoutCeiling,
  ) -> Result<(TenantMeta, DatabaseMeta, RoleMeta)> {
    let candidate_tid = TenantId::new(seed_id("tenant", tenant_name));
    let tenant = if let Some(existing) = self
      .catalog
      .get_tenant(candidate_tid, TimeoutBudget::empty())
      .await?
    {
      self
        .dir
        .borrow_mut()
        .insert_tenant(existing.name.as_str(), existing.tenant_id);
      existing
    } else {
      self.create_tenant(tenant_name, timeout).await?
    };
    let role_id = RoleId::new(seed_id(
      &format!("{}.role", tenant.tenant_id.get()),
      role_name,
    ));
    let db = self
      .ensure_database(tenant.tenant_id, db_name, role_id)
      .await?;
    let role = if let Some(existing) = self
      .catalog
      .get_role(tenant.tenant_id, role_id, TimeoutBudget::empty())
      .await?
    {
      self.sync_tenant_snapshot(tenant.tenant_id).await?;
      existing
    } else {
      self
        .create_role(
          tenant.tenant_id,
          db.db_id,
          role_name,
          RoleScope::ClusterSuperuser,
          None,
        )
        .await?
    };
    Ok((tenant, db, role))
  }

  /// Registers one table descriptor with optional embedded extensions under `budget`.
  pub(crate) async fn create_table_with_ext(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    spec: CreateTableSpec,
    ext: TableExt<'_>,
    budget: TimeoutBudget,
  ) -> Result<TableMeta> {
    let CreateTableSpec {
      schema_id,
      name,
      column_li,
      constraint_li,
      index_li,
      owner,
      temporary,
      unlogged,
    } = spec;
    let TableExt {
      identity_col,
      fk_li,
    } = ext;
    let now = now_ms();
    let table_id = self
      .sys_id
      .next_table_id(now, budget)
      .await
      .map_err(Error::AutoId)?;
    let phys_table_id = self
      .sys_id
      .next_phys_table_id(now, budget)
      .await
      .map_err(Error::AutoId)?;
    let pg_oid = self
      .sys_id
      .next_oid(tenant_id, db_id, now, budget)
      .await
      .map_err(Error::AutoId)?;
    let meta = TableMeta {
      tenant_id,
      db_id,
      schema_id,
      table_id,
      name: LocalHipStr::from(name.as_str()),
      pg_oid,
      phys_table_id,
      scope_id: None,
      temporary,
      unlogged,
      replica_identity: ReplicaIdentity::Default,
      relallfrozen: 0,
      table_version: 1,
      column_li,
      constraint_li,
      index_li,
      tier_policy: TierPolicy::HOT_ONLY,
      rls: false,
      force_rls: false,
      owner,
    };
    let ext_li = catalog_store::encode_table_ext(identity_col, fk_li, None, &[], &[]);
    self
      .catalog
      .register_table_with_ext(&meta, self.catalog_epoch.get(), &ext_li, budget)
      .await?;
    Ok(meta)
  }

  /// Registers one table descriptor and returns it.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    spec: CreateTableSpec,
  ) -> Result<TableMeta> {
    self
      .create_table_with_ext(
        tenant_id,
        db_id,
        spec,
        TableExt {
          identity_col: None,
          fk_li: &[],
        },
        TimeoutBudget::empty(),
      )
      .await
  }

  /// Builds the default `id int8` column list for a test table.
  #[must_use]
  pub fn default_column_li() -> Vec<ColumnMeta> {
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)]
  }

  /// Stops and removes any active inbound subscription task matching `name`.
  pub(crate) fn stop_subscription(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) {
    if let Some((_, source)) =
      self
        .sub_abort
        .borrow_mut()
        .remove(&(tenant_id, db_id, LocalHipStr::from(name)))
    {
      source.abort();
    }
  }

  /// Registers a fresh abort handle for a subscription, aborting any previous run.
  pub(crate) fn register_subscription_abort(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> (u64, AbortToken) {
    let key = (tenant_id, db_id, LocalHipStr::from(name));
    let mut map = self.sub_abort.borrow_mut();
    if let Some((_, prev)) = map.remove(&key) {
      prev.abort();
    }
    let run_id = self.next_sub_id.get().wrapping_add(1).max(1);
    self.next_sub_id.set(run_id);
    let source = AbortSource::new();
    let token = source.token();
    map.insert(key, (run_id, source));
    (run_id, token)
  }

  /// Moves the abort registration when a subscription is renamed.
  pub(crate) fn rename_subscription_abort(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    old_name: &str,
    new_name: &str,
  ) {
    let mut map = self.sub_abort.borrow_mut();
    if let Some(entry) = map.remove(&(tenant_id, db_id, LocalHipStr::from(old_name))) {
      map.insert((tenant_id, db_id, LocalHipStr::from(new_name)), entry);
    }
  }
  /// Aborts every running background inbound subscription on this engine.
  pub fn stop_all_subscription(&self) {
    for (_, (_, source)) in self.sub_abort.borrow_mut().drain() {
      source.abort();
    }
  }
}

impl Drop for EngineCtx {
  fn drop(&mut self) {
    self.stop_all_subscription();
  }
}

/// Binder catalog snapshot over one core's directory.
#[derive(Debug, Clone, Default)]
pub(crate) struct EmbedCatalog {
  pub db_li: Vec<DatabaseMeta>,
  pub schema_li: Vec<SchemaMeta>,
  pub table_li: Vec<TableSnapshot>,
  pub view_li: Vec<ViewMeta>,
  pub sequence_li: Vec<SequenceMeta>,
  pub enum_li: Vec<EnumTypeMeta>,
  pub role_li: Vec<RoleMeta>,
  pub role_member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)>,
  pub trigger_li: Vec<TriggerMeta>,
  pub publication_li: Vec<PublicationMeta>,
  pub subscription_li: Vec<SubscriptionMeta>,
  pub replication_slot_li: Vec<ReplicationSlotMeta>,
  pub plugin_reg: Option<Rc<RefCell<PluginRegistry>>>,
  pub sql_func_li: Vec<SqlRoutine>,
}

impl CatalogView for EmbedCatalog {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.db_id == db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.db_li.iter().find(|db| db.name.as_str() == name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.db_id == db_id && schema.name.as_str() == name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .schema_li
      .iter()
      .find(|schema| schema.schema_id == schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.schema_id == schema_id && table.meta.name.as_str() == name)
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self
      .table_li
      .iter()
      .find(|table| table.meta.table_id == table_id)
  }

  fn view_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&ViewMeta> {
    self
      .view_li
      .iter()
      .find(|view| view.schema_id == schema_id && view.name.as_str() == name)
  }

  fn sequence_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&SequenceMeta> {
    self
      .sequence_li
      .iter()
      .find(|sequence| sequence.schema_id == schema_id && sequence.name.as_str() == name)
  }

  fn enum_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&EnumTypeMeta> {
    self
      .enum_li
      .iter()
      .find(|item| item.schema_id == schema_id && item.name.as_str() == name)
  }

  fn enum_by_oid(&self, oid: u32) -> Option<&EnumTypeMeta> {
    self.enum_li.iter().find(|item| item.pg_oid == oid)
  }

  fn is_role_member(&self, user: &str, target_role: &str) -> bool {
    resolve_role_member(&self.role_member_li, user, target_role)
  }

  fn plugin_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef> {
    let lower = name.to_ascii_lowercase();
    if let Some(routine) = self
      .sql_func_li
      .iter()
      .find(|r| r.name == lower && r.arg_ty_li.len() == arg_cnt && r.schema == "public")
      .or_else(|| {
        self
          .sql_func_li
          .iter()
          .find(|r| r.name == lower && r.arg_ty_li.len() == arg_cnt)
      })
    {
      return Some(routine.to_plugin_def());
    }
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_func(name, arg_cnt).cloned())
  }

  fn resolve_plugin_func(
    &self,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    let lower = name.to_ascii_lowercase();
    let mut best: Option<(u32, &SqlRoutine)> = None;
    for routine in &self.sql_func_li {
      if routine.name != lower || routine.arg_ty_li.len() != arg_ty_li.len() {
        continue;
      }
      if let Some(target_schema) = schema
        && !routine.schema.eq_ignore_ascii_case(target_schema)
      {
        continue;
      }
      let Some(mut score) = overload_match_score(arg_ty_li, &routine.arg_ty_li) else {
        continue;
      };
      if schema.is_none() && routine.schema != "public" {
        score = score.saturating_add(1);
      }
      if best.is_none_or(|(best_score, _)| score < best_score) {
        best = Some((score, routine));
      }
    }
    if let Some((_, routine)) = best {
      return Some(routine.to_plugin_def());
    }
    if let Some(target_schema) = schema
      && !target_schema.eq_ignore_ascii_case("public")
      && !target_schema.eq_ignore_ascii_case("pg_catalog")
      && let Some(reg) = &self.plugin_reg
    {
      let reg_ref = reg.borrow();
      let in_ext_schema = reg_ref.installed_li().into_iter().any(|ext| {
        ext.schema.eq_ignore_ascii_case(target_schema)
          && ext.func_name_li.iter().any(|f| f == &lower)
      });
      if !in_ext_schema {
        return None;
      }
    }
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_func(name, arg_ty_li.len()).cloned())
  }

  fn plugin_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_op(symbol, left_ty, right_ty).cloned())
  }

  fn plugin_type(&self, name: &str) -> Option<PluginTypeDef> {
    self
      .plugin_reg
      .as_ref()
      .and_then(|reg| reg.borrow().resolve_type(name).cloned())
  }
}

fn overload_match_score(actual_li: &[SqlType], target_li: &[SqlType]) -> Option<u32> {
  let mut score = 0_u32;
  for (&actual, &target) in actual_li.iter().zip(target_li) {
    if actual == target {
      continue;
    }
    if actual == SqlType::Unknown {
      score = score.saturating_add(2);
    } else if matches!(
      target,
      SqlType::Any | SqlType::AnyArray | SqlType::AnyElement | SqlType::AnyNonArray
    ) {
      score = score.saturating_add(4);
    } else if can_cast(actual, target, CastContext::Implicit) {
      let step = if actual.is_integer() && target.is_integer() {
        6
      } else if actual.is_numeric() && target.is_numeric() {
        8
      } else {
        12
      };
      score = score.saturating_add(step);
    } else {
      return None;
    }
  }
  Some(score)
}

/// Derives a stable non-zero identifier from a namespace and a name.
#[inline]
pub fn seed_id(namespace: &str, name: &str) -> u64 {
  let mut raw = Vec::with_capacity(namespace.len() + name.len() + 1);
  raw.extend_from_slice(namespace.as_bytes());
  raw.push(b'@');
  raw.extend_from_slice(name.as_bytes());
  // Keep seeded IDs within positive signed 64-bit bounds so index/table encoding never overflows.
  (hash64(&raw) & 0x7fff_ffff_ffff_ffff).max(1)
}

/// Derives a stable user OID from a name.
#[inline]
pub fn seed_oid(name: &str) -> u32 {
  FIRST_USER_OID.saturating_add((hash64(name.as_bytes()) & 0x3fff_ffff) as u32)
}

/// Maps one catalog role onto its `<prefix>_sys` control-plane row.
fn snapshot_role(role: RoleMeta) -> TenantRole {
  TenantRole {
    tenant_id: role.tenant_id,
    role_id: role.role_id,
    engine: EngineKind::Pg,
    name: role.name,
    credential: role
      .scram_verifier
      .map_or(AuthCredential::None, AuthCredential::ScramSha256),
    scope: role.scope,
    can_login: role.can_login,
    bypass_rls: role.bypass_rls,
    can_replicate: role.can_replicate,
    conn_limit: role.conn_limit,
    valid_until_us: role
      .valid_until_us
      .and_then(|value| u64::try_from(value).ok()),
    timeout_ceiling: role.timeout_ceiling,
  }
}

/// Creates one mock client over `cluster`.
#[inline]
fn mock_backend(cluster: &MockCluster, keyspace: &KeyspaceCodec) -> KvBackend {
  KvBackend::Mock(MockTiKvClient::new(cluster.clone(), keyspace.clone()))
}

/// Derives a non-zero compute-node identifier from per-process startup entropy.
///
/// Every compute node must be distinguishable in usage rows, node leases and
/// cancellation signals; taking the first TiKV store id made every node share
/// one identity.
fn unique_node_id() -> u32 {
  let raw = LeaseOwnerId::generate().get();
  let mut bytes = [0_u8; 4];
  bytes.copy_from_slice(&raw[..4]);
  u32::from_le_bytes(bytes).max(1)
}

/// Resolves the configured keyspace against the mock cluster.
fn resolve_mock_keyspace(cluster: &MockCluster, cfg: &AnyDbConfig) -> Result<KeyspaceCodec> {
  if let Some(id) = cfg.keyspace_id {
    return Ok(KeyspaceCodec::new(id, &cfg.keyspace));
  }
  match cluster.codec(&cfg.keyspace) {
    Ok(codec) => Ok(codec),
    Err(_) if cfg.auto_create_keyspace => {
      cluster.add_keyspace(&cfg.keyspace);
      cluster.codec(&cfg.keyspace).map_err(Error::Kv)
    }
    Err(err) => Err(Error::Kv(err)),
  }
}

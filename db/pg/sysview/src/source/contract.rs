use super::*;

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
  /// Role membership pairs `(granted role, member role)` of one tenant.
  fn role_member_li(&self, _tenant: TenantId) -> &[(String, String)] {
    &[]
  }
  /// Role at `index` in the tenant role namespace.
  ///
  /// Sources without role metadata return `None`; the scanner then falls back
  /// to synthesizing the session's own role row.
  fn role_at(&self, _tenant: TenantId, _index: usize) -> Option<TenantRole> {
    None
  }
  /// Role by PostgreSQL OID inside one tenant.
  fn role_by_oid(&self, _tenant: TenantId, _oid: u32) -> Option<TenantRole> {
    None
  }
  /// Role by catalog role identifier.
  fn role_by_id(&self, tenant: TenantId, role_id: RoleId) -> Option<TenantRole> {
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
  /// Inheritance edges visible in `pg_inherits`, as
  /// `(child oid, parent oid, sequence number, detach pending)`.
  fn inherits_li(&self, _tenant: TenantId, _db: DatabaseId) -> Vec<(u32, u32, i32, bool)> {
    Vec::new()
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
  /// Live backends of every node, visible in `pg_stat_activity`.
  fn activity_li(&self) -> Vec<ActivityMeta> {
    Vec::new()
  }
  /// WAL senders of every node, visible in `pg_stat_replication`.
  fn replication_li(&self) -> Vec<ReplicationMeta> {
    Vec::new()
  }
  /// Delivers one backend signal to the node owning the target pid.
  fn signal_backend(&self, _request: BackendSignal) -> bool {
    false
  }
}

use super::*;

/// Read-only catalog contract backing one virtual scan.
///
/// `table_by_oid` is the `SYS_META_OID` point lookup: it must resolve
/// `(tenant_id, db_id, oid)` to one object without enumerating the namespace.
/// Every collection accessor takes `(tenant, database)` so a database-scoped
/// session never sees a sibling database.
///
/// Every accessor is mandatory: a source states exactly which metadata it
/// owns, and a missing object yields `None` or an empty collection instead of
/// inheriting a silent default.
pub trait MetaSource {
  /// Tenant at `index` in the cluster-wide list; only cluster superusers use it.
  fn tenant_at(&self, index: usize) -> Option<TenantId>;
  /// Human-readable tenant name, when the source stores one.
  fn tenant_name(&self, tenant: TenantId) -> Option<String>;
  /// Database at `index` in the caller's visible list.
  fn database_at(&self, tenant: TenantId, index: usize) -> Option<DatabaseMeta>;
  /// Database by identifier, resolved without enumerating the namespace.
  fn database_by_id(&self, tenant: TenantId, db: DatabaseId) -> Option<DatabaseMeta>;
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
  fn table_count(&self, tenant: TenantId, db: DatabaseId) -> u64;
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
  fn enum_at(&self, tenant: TenantId, db: DatabaseId, index: usize) -> Option<EnumTypeMeta>;
  /// User-defined enum type by `pg_type.oid`.
  fn enum_by_oid(&self, tenant: TenantId, db: DatabaseId, oid: u32) -> Option<EnumTypeMeta>;
  /// User-defined enum type by schema and name.
  fn enum_by_name(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<EnumTypeMeta>;
  /// Role membership pairs `(granted role, member role)` of one tenant.
  fn role_member_li(&self, tenant: TenantId) -> &[(String, String)];
  /// Every role of `tenant`, in catalog order.
  fn role_li(&self, tenant: TenantId) -> &[TenantRole];
  /// Role by PostgreSQL OID inside one tenant.
  fn role_by_oid(&self, tenant: TenantId, oid: u32) -> Option<TenantRole>;
  /// Role by catalog role identifier, resolved through the role index.
  fn role_by_id(&self, tenant: TenantId, role_id: RoleId) -> Option<TenantRole>;
  /// Defining SQL recorded for a view, if the catalog stores it.
  fn view_definition(&self, tenant: TenantId, db: DatabaseId, view_id: u32) -> Option<String>;
  /// Trigger descriptor addressed by its PostgreSQL OID.
  fn trigger_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_pg_gen::TriggerMeta>;
  /// Rewrite-rule descriptor addressed by its PostgreSQL OID.
  fn rule_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_pg_gen::RuleMeta>;
  /// Partition key of one partitioned table.
  fn partition_key(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<(anydb_pg_gen::PartitionStrategy, Vec<String>)>;
  /// Bound of one partition.
  fn partition_bound(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<anydb_pg_gen::PartitionBound>;
  /// Inheritance edges visible in `pg_inherits`, as
  /// `(child oid, parent oid, sequence number, detach pending)`.
  fn inherits_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<(u32, u32, i32, bool)>;
  /// User-defined triggers visible in `pg_trigger`.
  fn trigger_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<TriggerMeta>;
  /// User-defined triggers of one table, resolved without scanning every trigger.
  fn trigger_li_for_table(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Vec<TriggerMeta>;
  /// Publications visible in `pg_publication` for one database.
  fn publication_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<PublicationMeta>;
  /// Subscriptions visible in `pg_subscription` for one database.
  fn subscription_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<SubscriptionMeta>;
  /// Logical replication slots visible in `pg_replication_slots` for one database.
  fn replication_slot_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<ReplicationSlotMeta>;
  /// User-defined routines visible in `pg_proc` for one database.
  fn routine_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<RoutineMeta>;
  /// Installed extensions visible in `pg_extension` for one database.
  fn extension_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<ExtensionMeta>;
  /// Available extensions visible in `pg_available_extensions` for one database.
  fn available_extension_li(&self, tenant: TenantId, db: DatabaseId)
  -> Vec<AvailableExtensionMeta>;
  /// Live backends of every node, visible in `pg_stat_activity`.
  fn activity_li(&self) -> Vec<ActivityMeta>;
  /// WAL senders of every node, visible in `pg_stat_replication`.
  fn replication_li(&self) -> Vec<ReplicationMeta>;
  /// Delivers one backend signal to the node owning the target pid.
  fn signal_backend(&self, request: BackendSignal) -> bool;
}

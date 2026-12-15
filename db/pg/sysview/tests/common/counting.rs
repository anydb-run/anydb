//! Counting metadata source used by point-lookup allocation tests.

use core::cell::Cell;

use anydb_base::{DatabaseId, RoleId, SchemaId, TableId, TenantId};
use anydb_sysview::{MetaSource, SnapshotSource};

pub struct CountingSource {
  pub inner: SnapshotSource,
  pub oid_read: Cell<usize>,
  pub enum_read: Cell<usize>,
  pub name_read: Cell<usize>,
}

impl CountingSource {
  pub fn new(inner: SnapshotSource) -> Self {
    Self {
      inner,
      oid_read: Cell::new(0),
      enum_read: Cell::new(0),
      name_read: Cell::new(0),
    }
  }
}

impl MetaSource for CountingSource {
  fn tenant_at(&self, index: usize) -> Option<TenantId> {
    self.inner.tenant_at(index)
  }

  fn tenant_name(&self, tenant: TenantId) -> Option<String> {
    self.inner.tenant_name(tenant)
  }

  fn database_at(&self, tenant: TenantId, index: usize) -> Option<anydb_catalog::DatabaseMeta> {
    self.inner.database_at(tenant, index)
  }

  fn database_by_id(
    &self,
    tenant: TenantId,
    db: DatabaseId,
  ) -> Option<anydb_catalog::DatabaseMeta> {
    self.inner.database_by_id(tenant, db)
  }

  fn schema_at(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::SchemaMeta> {
    self.inner.schema_at(tenant, db, index)
  }

  fn schema_by_id(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<anydb_plan::SchemaMeta> {
    self.inner.schema_by_id(tenant, db, schema_id)
  }

  fn table_at(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::TableSnapshot> {
    self.enum_read.set(self.enum_read.get() + 1);
    self.inner.table_at(tenant, db, index)
  }

  fn table_count(&self, tenant: TenantId, db: DatabaseId) -> u64 {
    self.inner.table_count(tenant, db)
  }

  fn table_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_plan::TableSnapshot> {
    self.oid_read.set(self.oid_read.get() + 1);
    self.inner.table_by_oid(tenant, db, oid)
  }

  fn table_by_name(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<anydb_plan::TableSnapshot> {
    self.name_read.set(self.name_read.get() + 1);
    self.inner.table_by_name(tenant, db, schema_id, name)
  }

  fn table_acl_li(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[anydb_sysview::TableAclEntry] {
    self.inner.table_acl_li(tenant, db, table_id)
  }

  fn table_acl_grant_li(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_id: TableId,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    self.inner.table_acl_grant_li(tenant, db, table_id)
  }

  fn obj_acl_grant_li(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    kind: u8,
    obj_id: u64,
  ) -> &[(RoleId, u16, u16, RoleId)] {
    self.inner.obj_acl_grant_li(tenant, db, kind, obj_id)
  }

  fn has_obj_acl_record(&self, tenant: TenantId, db: DatabaseId, kind: u8, obj_id: u64) -> bool {
    self.inner.has_obj_acl_record(tenant, db, kind, obj_id)
  }

  fn obj_owner_id(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    kind: u8,
    obj_id: u64,
  ) -> Option<RoleId> {
    self.inner.obj_owner_id(tenant, db, kind, obj_id)
  }

  fn default_acl_li(
    &self,
    tenant: TenantId,
    db: DatabaseId,
  ) -> &[anydb_sysview::DefaultAclMeta] {
    self.inner.default_acl_li(tenant, db)
  }

  fn catalog_epoch(&self, tenant: TenantId, db: DatabaseId) -> u64 {
    self.inner.catalog_epoch(tenant, db)
  }

  fn view_at(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::ViewMeta> {
    self.inner.view_at(tenant, db, index)
  }

  fn view_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_plan::ViewMeta> {
    self.inner.view_by_oid(tenant, db, oid)
  }

  fn sequence_at(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::SequenceMeta> {
    self.inner.sequence_at(tenant, db, index)
  }

  fn enum_at(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_catalog::EnumTypeMeta> {
    self.inner.enum_at(tenant, db, index)
  }

  fn enum_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_catalog::EnumTypeMeta> {
    self.inner.enum_by_oid(tenant, db, oid)
  }

  fn enum_by_name(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<anydb_catalog::EnumTypeMeta> {
    self.inner.enum_by_name(tenant, db, schema_id, name)
  }

  fn role_member_li(&self, tenant: TenantId) -> &[(String, String)] {
    self.inner.role_member_li(tenant)
  }

  fn role_li(&self, tenant: TenantId) -> &[anydb_tenant::TenantRole] {
    self.inner.role_li(tenant)
  }

  fn role_by_oid(&self, tenant: TenantId, oid: u32) -> Option<anydb_tenant::TenantRole> {
    self.inner.role_by_oid(tenant, oid)
  }

  fn role_by_id(
    &self,
    tenant: TenantId,
    role_id: anydb_base::RoleId,
  ) -> Option<anydb_tenant::TenantRole> {
    self.inner.role_by_id(tenant, role_id)
  }

  fn view_definition(&self, tenant: TenantId, db: DatabaseId, view_id: u32) -> Option<String> {
    self.inner.view_definition(tenant, db, view_id)
  }

  fn trigger_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_pg_gen::TriggerMeta> {
    self.inner.trigger_by_oid(tenant, db, oid)
  }

  fn rule_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_pg_gen::RuleMeta> {
    self.inner.rule_by_oid(tenant, db, oid)
  }

  fn partition_key(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<(anydb_pg_gen::PartitionStrategy, Vec<String>)> {
    self.inner.partition_key(tenant, db, table_oid)
  }

  fn partition_bound(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Option<anydb_pg_gen::PartitionBound> {
    self.inner.partition_bound(tenant, db, table_oid)
  }

  fn inherits_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<(u32, u32, i32, bool)> {
    self.inner.inherits_li(tenant, db)
  }

  fn trigger_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<anydb_sysview::TriggerMeta> {
    self.inner.trigger_li(tenant, db)
  }

  fn trigger_li_for_table(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
  ) -> Vec<anydb_sysview::TriggerMeta> {
    self.inner.trigger_li_for_table(tenant, db, table_oid)
  }

  fn publication_li(
    &self,
    tenant: TenantId,
    db: DatabaseId,
  ) -> Vec<anydb_sysview::PublicationMeta> {
    self.inner.publication_li(tenant, db)
  }

  fn subscription_li(
    &self,
    tenant: TenantId,
    db: DatabaseId,
  ) -> Vec<anydb_sysview::SubscriptionMeta> {
    self.inner.subscription_li(tenant, db)
  }

  fn replication_slot_li(
    &self,
    tenant: TenantId,
    db: DatabaseId,
  ) -> Vec<anydb_sysview::ReplicationSlotMeta> {
    self.inner.replication_slot_li(tenant, db)
  }

  fn routine_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<anydb_sysview::RoutineMeta> {
    self.inner.routine_li(tenant, db)
  }

  fn extension_li(&self, tenant: TenantId, db: DatabaseId) -> Vec<anydb_sysview::ExtensionMeta> {
    self.inner.extension_li(tenant, db)
  }

  fn available_extension_li(
    &self,
    tenant: TenantId,
    db: DatabaseId,
  ) -> Vec<anydb_sysview::AvailableExtensionMeta> {
    self.inner.available_extension_li(tenant, db)
  }

  fn activity_li(&self) -> Vec<anydb_sysview::ActivityMeta> {
    self.inner.activity_li()
  }

  fn replication_li(&self) -> Vec<anydb_sysview::ReplicationMeta> {
    self.inner.replication_li()
  }

  fn signal_backend(&self, request: anydb_sysview::BackendSignal) -> bool {
    self.inner.signal_backend(request)
  }
}

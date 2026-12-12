//! Tenant-filtered view over the listener's resident catalog snapshot.

use super::*;

/// Read-only view filtered to one tenant.
pub struct TenantCatalog<'a> {
  dir: &'a Directory,
  tenant_id: TenantId,
}

impl<'a> TenantCatalog<'a> {
  /// Binds one directory snapshot to a tenant.
  pub const fn new(dir: &'a Directory, tenant_id: TenantId) -> Self {
    Self { dir, tenant_id }
  }
}

impl CatalogView for TenantCatalog<'_> {
  fn database_by_id(&self, db_id: DatabaseId) -> Option<&DatabaseMeta> {
    self.dir.database_by_id(db_id)
  }

  fn database_by_name(&self, name: &str) -> Option<&DatabaseMeta> {
    self.dir.database(self.tenant_id, name)
  }

  fn schema_by_name(&self, db_id: DatabaseId, name: &str) -> Option<&SchemaMeta> {
    self
      .dir
      .schema_li
      .iter()
      .find(|schema| schema.db_id == db_id && schema.name.as_str() == name)
  }

  fn schema_by_id(&self, schema_id: SchemaId) -> Option<&SchemaMeta> {
    self
      .dir
      .schema_li
      .iter()
      .find(|schema| schema.schema_id == schema_id)
  }

  fn table_by_name(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.dir.table(schema_id, name)
  }

  fn table_by_name_fold(&self, schema_id: SchemaId, name: &str) -> Option<&TableSnapshot> {
    self.dir.table_li.iter().find(|table| {
      table.meta.schema_id == schema_id && table.meta.name.as_str().eq_ignore_ascii_case(name)
    })
  }

  fn table_by_id(&self, table_id: TableId) -> Option<&TableSnapshot> {
    self.dir.table_by_id(table_id)
  }

  fn view_by_name(&self, _schema_id: SchemaId, _name: &str) -> Option<&ViewMeta> {
    None
  }

  fn sequence_by_name(&self, _schema_id: SchemaId, _name: &str) -> Option<&SequenceMeta> {
    None
  }

  fn enum_by_name(&self, _schema_id: SchemaId, _name: &str) -> Option<&EnumTypeMeta> {
    None
  }

  fn enum_by_oid(&self, _oid: u32) -> Option<&EnumTypeMeta> {
    None
  }

  fn is_role_member(&self, _user: &str, _target_role: &str) -> bool {
    false
  }

  fn resolve_plugin_func(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_ty_li: &[SqlType],
  ) -> Option<PluginFuncDef> {
    None
  }

  fn func_arg_name_li(
    &self,
    _schema: Option<&str>,
    _name: &str,
    _arg_cnt: usize,
  ) -> Option<Vec<String>> {
    None
  }

  fn plugin_op(
    &self,
    _symbol: &str,
    _left_ty: Option<SqlType>,
    _right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    None
  }

  fn plugin_type(&self, _name: &str) -> Option<PluginTypeDef> {
    None
  }
}

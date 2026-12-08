//! Persistence helpers for PG object ACLs, default privileges, and startup role defaults.

use anydb_base::{DatabaseId, RoleId, SchemaId, TenantId, TimeoutBudget};
use anydb_catalog::Catalog;
use anydb_kv::KvBackend;

use super::{
  MetaKey,
  codec::{
    encode_db_acl_strict_payload, encode_default_acl_payload, encode_role_default_payload,
    encode_table_acl_payload,
  },
  meta_obj,
};
use crate::{
  engine::{DEFAULT_SCHEMA_ID, DefaultAclPayload, RoleDefaultPayload, TableAclPayload, seed_id},
  error::Result,
};

const ACL_DOMAIN_BIT: u64 = 1_u64 << 63;

fn acl_object_id(tag: &str) -> u64 {
  seed_id("acl", tag) | ACL_DOMAIN_BIT
}

fn acl_meta_key(tenant_id: TenantId, db_id: DatabaseId, schema_id: SchemaId, tag: &str) -> MetaKey {
  MetaKey {
    tenant_id,
    db_id,
    schema_id,
    object_id: acl_object_id(tag),
  }
}

async fn resolve_db_anchor_schema(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<SchemaId> {
  let mut schema_li = catalog.list_schema_li(tenant_id, db_id, budget).await?;
  schema_li.sort_by_key(|s| s.schema_id.get());
  Ok(schema_li.first().map_or(DEFAULT_SCHEMA_ID, |s| s.schema_id))
}

async fn resolve_tenant_anchor(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  budget: TimeoutBudget,
) -> Result<Option<(DatabaseId, SchemaId)>> {
  let mut db_li = catalog.list_database_li(tenant_id, budget).await?;
  db_li.sort_by_key(|d| d.db_id.get());
  for db in db_li {
    let mut schema_li = catalog.list_schema_li(tenant_id, db.db_id, budget).await?;
    schema_li.sort_by_key(|s| s.schema_id.get());
    if let Some(schema) = schema_li.first() {
      return Ok(Some((db.db_id, schema.schema_id)));
    }
  }
  Ok(None)
}

/// Marks `(tenant_id, db_id)` as ACL-strict in `SYS_META_EXT`.
pub(crate) async fn persist_db_acl_strict(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<()> {
  let schema_id = resolve_db_anchor_schema(catalog, tenant_id, db_id, budget).await?;
  let key = acl_meta_key(tenant_id, db_id, schema_id, "acl:strict");
  let obj = meta_obj(
    key,
    "acl:strict",
    u32::try_from(key.object_id).unwrap_or(0),
    encode_db_acl_strict_payload(),
  );
  catalog.put_extension(&obj, budget).await?;
  Ok(())
}

/// Persists or deletes one table-level ACL entry in `SYS_META_EXT`.
pub(crate) async fn persist_table_acl(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  entry: &TableAclPayload,
  budget: TimeoutBudget,
) -> Result<()> {
  let schema_id = resolve_db_anchor_schema(catalog, tenant_id, db_id, budget).await?;
  let name = format!("acl:t:{}:{}", entry.table_id.get(), entry.role_id.get());
  let key = acl_meta_key(tenant_id, db_id, schema_id, &name);
  if entry.bits == 0 {
    catalog
      .delete_extension(tenant_id, db_id, schema_id, key.object_id, budget)
      .await?;
    return Ok(());
  }
  let obj = meta_obj(
    key,
    &name,
    u32::try_from(key.object_id).unwrap_or(0),
    encode_table_acl_payload(entry),
  );
  catalog.put_extension(&obj, budget).await?;
  Ok(())
}

/// Persists or deletes one `ALTER DEFAULT PRIVILEGES` entry in `SYS_META_EXT`.
pub(crate) async fn persist_default_acl(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  entry: &DefaultAclPayload,
  budget: TimeoutBudget,
) -> Result<()> {
  let schema_id = resolve_db_anchor_schema(catalog, tenant_id, db_id, budget).await?;
  let name = format!(
    "acl:d:{}:{}:{}:{}",
    entry.owner_id.get(),
    entry.schema_id.get(),
    entry.obj_kind,
    entry.grantee_id.get()
  );
  let key = acl_meta_key(tenant_id, db_id, schema_id, &name);
  if entry.bits == 0 {
    catalog
      .delete_extension(tenant_id, db_id, schema_id, key.object_id, budget)
      .await?;
    return Ok(());
  }
  let obj = meta_obj(
    key,
    &name,
    u32::try_from(key.object_id).unwrap_or(0),
    encode_default_acl_payload(entry),
  );
  catalog.put_extension(&obj, budget).await?;
  Ok(())
}

/// Persists or deletes a role's startup `SET role` target under the tenant's anchor schema.
pub(crate) async fn persist_role_default_role(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  entry: Option<&RoleDefaultPayload>,
  role_id: RoleId,
  budget: TimeoutBudget,
) -> Result<()> {
  let Some((db_id, schema_id)) = resolve_tenant_anchor(catalog, tenant_id, budget).await? else {
    return Ok(());
  };
  let name = format!("acl:r:{}", role_id.get());
  let key = acl_meta_key(tenant_id, db_id, schema_id, &name);
  let Some(payload) = entry else {
    catalog
      .delete_extension(tenant_id, db_id, schema_id, key.object_id, budget)
      .await?;
    return Ok(());
  };
  let obj = meta_obj(
    key,
    &name,
    u32::try_from(key.object_id).unwrap_or(0),
    encode_role_default_payload(payload),
  );
  catalog.put_extension(&obj, budget).await?;
  Ok(())
}

//! Persistence helpers for PG object ACLs, default privileges, and startup role defaults.

use anydb_base::{DatabaseId, RoleId, SchemaId, TableId, TenantId, TimeoutBudget, Tso};
use anydb_catalog::{Catalog, MetaKind, meta_object_key};
use anydb_kv::KvClient;
use anydb_runtime::Result;

use super::{
  MetaKey,
  codec::{
    DecodedExtPayload, decode_ext_payload, encode_db_acl_strict_payload,
    encode_default_acl_payload, encode_role_default_payload, encode_table_acl_payload,
  },
  meta_obj,
};
use crate::engine::{
  DEFAULT_SCHEMA_ID, DefaultAclPayload, RoleDefaultPayload, TableAclPayload, seed_id,
};

const ACL_DOMAIN_BIT: u64 = 1_u64 << 63;
const TENANT_ACL_DB_ID: DatabaseId = DatabaseId::new(0);
const TENANT_ACL_SCHEMA_ID: SchemaId = SchemaId::new(0);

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

async fn resolve_db_anchor_schema<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<SchemaId> {
  let mut schema_li = catalog.list_schema_li(tenant_id, db_id, budget).await?;
  schema_li.sort_by_key(|s| s.schema_id.get());
  Ok(schema_li.first().map_or(DEFAULT_SCHEMA_ID, |s| s.schema_id))
}

/// Marks `(tenant_id, db_id)` as ACL-strict in `SYS_META_EXT`.
pub(crate) async fn persist_db_acl_strict<B: KvClient>(
  catalog: &Catalog<B>,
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
pub(crate) async fn persist_table_acl<B: KvClient>(
  catalog: &Catalog<B>,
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

/// Deletes every persisted `acl:t:<table_id>:*` entry inside one database.
pub(crate) async fn delete_table_acl_li<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  table_id: TableId,
  budget: TimeoutBudget,
) -> Result<()> {
  for obj in catalog
    .list_meta_object_db_li(MetaKind::Extension, tenant_id, db_id, budget)
    .await?
  {
    if let DecodedExtPayload::TableAcl(entry) = decode_ext_payload(&obj)?
      && entry.table_id == table_id
    {
      catalog
        .delete_extension(tenant_id, db_id, obj.schema_id, obj.object_id, budget)
        .await?;
    }
  }
  Ok(())
}

/// Persists or deletes one `ALTER DEFAULT PRIVILEGES` entry in `SYS_META_EXT`.
pub(crate) async fn persist_default_acl<B: KvClient>(
  catalog: &Catalog<B>,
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

/// Persists or deletes a role's startup `SET role` target under the tenant-level
/// ACL namespace (`db_id = 0, schema_id = 0`) so dropping user databases never
/// discards tenant-wide defaults.
pub(crate) async fn persist_role_default_role<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  role_id: RoleId,
  db_id: Option<DatabaseId>,
  entry: Option<&RoleDefaultPayload>,
  budget: TimeoutBudget,
) -> Result<()> {
  let name = format!(
    "acl:r:{}:{}",
    role_id.get(),
    db_id.map_or(0, DatabaseId::get)
  );
  let key = acl_meta_key(tenant_id, TENANT_ACL_DB_ID, TENANT_ACL_SCHEMA_ID, &name);
  let raw_key = meta_object_key(
    MetaKind::Extension.table_id(),
    tenant_id.get(),
    TENANT_ACL_DB_ID.get(),
    TENANT_ACL_SCHEMA_ID.get(),
    key.object_id,
  );
  let Some(payload) = entry else {
    catalog.delete_raw_li(&[raw_key], budget).await?;
    return Ok(());
  };
  let obj = meta_obj(
    key,
    &name,
    u32::try_from(key.object_id).unwrap_or(0),
    encode_role_default_payload(payload),
  );
  catalog.put_raw(&raw_key, &obj.encode()?, budget).await?;
  Ok(())
}

/// Loads every tenant-level startup `SET role` entry stored outside user
/// databases at an existing snapshot.
pub(crate) async fn load_tenant_role_default_li_at<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  ts: Tso,
  budget: TimeoutBudget,
) -> Result<Vec<RoleDefaultPayload>> {
  let mut out = Vec::new();
  for obj in catalog
    .list_meta_object_li_at(
      MetaKind::Extension,
      (tenant_id, TENANT_ACL_DB_ID, TENANT_ACL_SCHEMA_ID),
      ts,
      budget,
    )
    .await?
  {
    if let DecodedExtPayload::RoleDefaultRole(entry) = decode_ext_payload(&obj)? {
      out.push(entry);
    }
  }
  Ok(out)
}

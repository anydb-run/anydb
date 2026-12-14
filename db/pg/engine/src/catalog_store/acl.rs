//! Persistence helpers for PG object ACLs, default privileges, and startup role defaults.
//!
//! Every database-scoped ACL row lives in the reserved schema zero, which no
//! user schema drop can touch. Table ACLs are stored one record per table, so a
//! `DROP TABLE` removes the whole record with a single key instead of scanning
//! the extension table.

use anydb_base::{DatabaseId, RoleId, SchemaId, TableId, TenantId, TimeoutBudget, Tso};
use anydb_catalog::{Catalog, Error as CatalogError, MetaKind, MetaObject, meta_object_key};
use anydb_kv::KvClient;
use anydb_runtime::{Error, Result};

use super::{
  MetaKey,
  codec::{
    DecodedExtPayload, decode_ext_payload, encode_db_acl_strict_payload,
    encode_default_acl_payload, encode_role_default_payload, encode_table_acl_payload,
  },
  meta_obj,
};
use crate::engine::{
  DefaultAclPayload, RoleDefaultPayload, TableAclGrant, TableAclPayload, TableAclUpdate, seed_id,
};

/// Reserved schema identifier of the database-scoped ACL namespace.
const ACL_SCHEMA_ID: SchemaId = SchemaId::new(0);
/// Reserved database identifier of the tenant-wide ACL namespace.
const TENANT_ACL_DB_ID: DatabaseId = DatabaseId::new(0);
/// Object identifier of the per-database strict ACL marker.
const ACL_STRICT_OBJECT_ID: u64 = u64::MAX;

/// Derives a stable non-table ACL object identifier.
///
/// Table ACL records use the table identifier directly. Every allocated table
/// identifier stays below the signed 64-bit bound, so the mirrored hash range
/// at the top of `u64` never collides with a table record.
fn acl_object_id(namespace: &str, name: &str) -> u64 {
  u64::MAX - seed_id(namespace, name)
}

/// Raw key of one ACL row in the reserved namespace.
fn acl_raw_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
) -> Vec<u8> {
  meta_object_key(
    MetaKind::Extension.table_id(),
    tenant_id.get(),
    db_id.get(),
    schema_id.get(),
    object_id,
  )
}

/// Raw key of the single ACL record owned by `table_id`.
fn table_acl_raw_key(tenant_id: TenantId, db_id: DatabaseId, table_id: TableId) -> Vec<u8> {
  acl_raw_key(tenant_id, db_id, ACL_SCHEMA_ID, table_id.get())
}

/// Catalog name of the single ACL record owned by `table_id`.
fn table_acl_name(table_id: TableId) -> String {
  format!("acl:t:{}", table_id.get())
}

/// Marks `(tenant_id, db_id)` as ACL-strict in the reserved namespace.
pub(crate) async fn persist_db_acl_strict<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<()> {
  let key = acl_raw_key(tenant_id, db_id, ACL_SCHEMA_ID, ACL_STRICT_OBJECT_ID);
  let obj = meta_obj(
    MetaKey {
      tenant_id,
      db_id,
      schema_id: ACL_SCHEMA_ID,
      object_id: ACL_STRICT_OBJECT_ID,
    },
    "acl:strict",
    0,
    encode_db_acl_strict_payload(),
  );
  catalog.put_raw(&key, &obj.encode()?, budget).await?;
  Ok(())
}

/// Applies one table-level ACL update to the table's single grant record.
///
/// A [`TableAclUpdate::Full`] write replaces the whole grantee list and serves
/// table creation and database cloning. A [`TableAclUpdate::DeltaList`] write
/// merges per-role grant/revoke bits onto the latest committed bitmap, so
/// concurrent `GRANT`/`REVOKE` statements from other sessions or nodes compose
/// instead of overwriting each other. A zero bitmap removes that grantee and
/// an empty record removes the whole key, so `DROP TABLE` only needs the table
/// identifier to delete the complete record. The merged record is returned so
/// the caller can mirror the committed state in its local ACL cache.
pub(crate) async fn persist_table_acl<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  table_id: TableId,
  update: TableAclUpdate,
  budget: TimeoutBudget,
) -> Result<Vec<TableAclGrant>> {
  let key = table_acl_raw_key(tenant_id, db_id, table_id);
  let name = table_acl_name(table_id);
  let mut merged_li: Vec<TableAclGrant> = Vec::new();
  catalog
    .update_raw_with_retry(&key, budget, |current| {
      let mut grant_li = match current {
        Some(raw) => match decode_ext_payload(&MetaObject::decode(raw)?)? {
          DecodedExtPayload::TableAcl(stored) if stored.table_id == table_id => stored.grant_li,
          _ => return Err(Error::Catalog(Box::new(CatalogError::CorruptValue))),
        },
        None => Vec::new(),
      };
      match &update {
        TableAclUpdate::Full(replace_li) => grant_li.clone_from(replace_li),
        TableAclUpdate::DeltaList(delta_li) => {
          for delta in delta_li {
            match grant_li
              .iter_mut()
              .find(|stored| stored.role_id == delta.role_id)
            {
              Some(stored) => {
                stored.bits = (stored.bits | delta.grant_bits) & !delta.revoke_bits;
              }
              None => {
                let bits = delta.grant_bits & !delta.revoke_bits;
                if bits != 0 {
                  grant_li.push(TableAclGrant {
                    role_id: delta.role_id,
                    bits,
                  });
                }
              }
            }
          }
        }
      }
      grant_li.retain(|grant| grant.bits != 0);
      merged_li.clone_from(&grant_li);
      if grant_li.is_empty() {
        return Ok(None);
      }
      let obj = meta_obj(
        MetaKey {
          tenant_id,
          db_id,
          schema_id: ACL_SCHEMA_ID,
          object_id: table_id.get(),
        },
        &name,
        0,
        encode_table_acl_payload(&TableAclPayload { table_id, grant_li }),
      );
      Ok(Some(obj.encode()?))
    })
    .await?;
  Ok(merged_li)
}

/// Deletes the single ACL record owned by `table_id`.
pub(crate) async fn delete_table_acl_li<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  table_id: TableId,
  budget: TimeoutBudget,
) -> Result<()> {
  let key = table_acl_raw_key(tenant_id, db_id, table_id);
  catalog.delete_raw_li(&[key], budget).await?;
  Ok(())
}

/// Persists or deletes one `ALTER DEFAULT PRIVILEGES` entry in the reserved namespace.
pub(crate) async fn persist_default_acl<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  entry: &DefaultAclPayload,
  budget: TimeoutBudget,
) -> Result<()> {
  let name = format!(
    "acl:d:{}:{}:{}:{}",
    entry.owner_id.get(),
    entry.schema_id.get(),
    entry.obj_kind,
    entry.grantee_id.get()
  );
  let object_id = acl_object_id("acl:default", &name);
  let key = acl_raw_key(tenant_id, db_id, ACL_SCHEMA_ID, object_id);
  if entry.bits == 0 {
    catalog.delete_raw_li(&[key], budget).await?;
    return Ok(());
  }
  let obj = meta_obj(
    MetaKey {
      tenant_id,
      db_id,
      schema_id: ACL_SCHEMA_ID,
      object_id,
    },
    &name,
    0,
    encode_default_acl_payload(entry),
  );
  catalog.put_raw(&key, &obj.encode()?, budget).await?;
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
  let object_id = acl_object_id("acl:role_default", &name);
  let key = acl_raw_key(tenant_id, TENANT_ACL_DB_ID, ACL_SCHEMA_ID, object_id);
  let Some(payload) = entry else {
    catalog.delete_raw_li(&[key], budget).await?;
    return Ok(());
  };
  let obj = meta_obj(
    MetaKey {
      tenant_id,
      db_id: TENANT_ACL_DB_ID,
      schema_id: ACL_SCHEMA_ID,
      object_id,
    },
    &name,
    0,
    encode_role_default_payload(payload),
  );
  catalog.put_raw(&key, &obj.encode()?, budget).await?;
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
      (tenant_id, TENANT_ACL_DB_ID, ACL_SCHEMA_ID),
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

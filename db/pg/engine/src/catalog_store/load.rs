//! One-database lazy load over a single consistent catalog snapshot.

use anydb_base::{DatabaseId, TenantId, TimeoutBudget, Tso};
use anydb_catalog::{Catalog, MetaKind};
use anydb_kv::KvClient;
use anydb_runtime::Result;

use super::{
  DecodedPolicy, DecodedTrigger, LoadedAclState, LoadedDb, LoadedPolicy, LoadedTrigger,
  acl::load_tenant_acl_li_at,
  codec::{
    DecodedExtPayload, DecodedTableExt, decode_enum_meta, decode_ext_payload, decode_policy,
    decode_publication_entry, decode_schema_meta, decode_seq_entry, decode_subscription_entry,
    decode_table_ext, decode_trigger, decode_view_entry,
  },
};
use crate::sql::EmbedTable;

/// Loads exactly one database and every object it owns.
///
/// The scan is bounded by `(tenant_id, db_id)`, so a cold database costs one
/// metadata pass over its own rows and never enumerates the cluster. Every
/// sub-scan reuses the database row's `read_ts`, so a concurrent DDL can never
/// tear the snapshot across two TSOs.
pub(crate) async fn load_database<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<(Option<LoadedDb>, Tso)> {
  let (db, read_ts) = catalog
    .get_database_with_ts(tenant_id, db_id, budget)
    .await?;
  let Some(db) = db else {
    return Ok((None, read_ts));
  };
  let mut loaded = LoadedDb {
    db,
    read_ts,
    catalog_epoch: 0,
    schema_li: Vec::new(),
    table_li: Vec::new(),
    view_li: Vec::new(),
    sequence_li: Vec::new(),
    enum_li: Vec::new(),
    pub_li: Vec::new(),
    sub_li: Vec::new(),
    trigger_li: Vec::new(),
    policy_li: Vec::new(),
    part_li: Vec::new(),
    gin_li: Vec::new(),
    hnsw_li: Vec::new(),
    routine_li: Vec::new(),
    extension_li: Vec::new(),
    c_func_li: Vec::new(),
    acl: LoadedAclState::default(),
  };

  for obj in catalog
    .list_schema_li_at(tenant_id, db_id, read_ts, budget)
    .await?
  {
    loaded.schema_li.push(decode_schema_meta(&obj)?);
  }
  let table_start = loaded.table_li.len();
  for (meta, ext_li, catalog_epoch) in catalog
    .list_table_with_ext_li_at(tenant_id, db_id, read_ts, budget)
    .await?
  {
    loaded.catalog_epoch = loaded.catalog_epoch.max(catalog_epoch);
    let DecodedTableExt {
      identity_col,
      fk_li,
      temp_owner,
      part_entry,
      gin_snapshot_li,
      hnsw_snapshot_li,
    } = decode_table_ext(&meta, &ext_li)?;
    if let Some(part) = part_entry {
      loaded.part_li.push(part);
    }
    loaded.gin_li.extend(gin_snapshot_li);
    loaded.hnsw_li.extend(hnsw_snapshot_li);
    let name = meta.name.to_string();
    loaded.table_li.push((
      name,
      EmbedTable {
        meta,
        identity_col,
        temp_owner,
        policy_li: Vec::new(),
        fk_li,
      },
    ));
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::View, tenant_id, db_id, read_ts, budget)
    .await?
  {
    loaded.view_li.push(decode_view_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Sequence, tenant_id, db_id, read_ts, budget)
    .await?
  {
    loaded.sequence_li.push(decode_seq_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Enum, tenant_id, db_id, read_ts, budget)
    .await?
  {
    loaded.enum_li.push(decode_enum_meta(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Policy, tenant_id, db_id, read_ts, budget)
    .await?
  {
    let DecodedPolicy {
      policy_meta,
      rls_policy,
    } = decode_policy(&obj)?;
    let lower_name = policy_meta.name.as_str().to_ascii_lowercase();
    let table_id = policy_meta.table_id;
    if let Some((_, tbl)) = loaded.table_li[table_start..]
      .iter_mut()
      .find(|(_, tbl)| tbl.meta.table_id == table_id)
    {
      tbl.policy_li.push(policy_meta);
    }
    loaded.policy_li.push(LoadedPolicy {
      object_id: obj.object_id,
      table_id: table_id.get(),
      lower_name,
      rls_policy,
    });
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Trigger, tenant_id, db_id, read_ts, budget)
    .await?
  {
    let DecodedTrigger { table_id, meta } = decode_trigger(&obj)?;
    loaded.trigger_li.push(LoadedTrigger {
      object_id: obj.object_id,
      table_id,
      meta,
    });
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Publication, tenant_id, db_id, read_ts, budget)
    .await?
  {
    loaded.pub_li.push(decode_publication_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Subscription, tenant_id, db_id, read_ts, budget)
    .await?
  {
    loaded.sub_li.push(decode_subscription_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li_at(MetaKind::Extension, tenant_id, db_id, read_ts, budget)
    .await?
  {
    match decode_ext_payload(&obj)? {
      DecodedExtPayload::Extension(ext) => {
        loaded
          .extension_li
          .push((obj.schema_id, obj.object_id, ext));
      }
      DecodedExtPayload::CFunc(cf) => {
        loaded.c_func_li.push((obj.schema_id, obj.object_id, cf));
      }
      DecodedExtPayload::Routine { src, owner_role_id } => {
        loaded
          .routine_li
          .push((obj.schema_id, obj.object_id, src, owner_role_id));
      }
      DecodedExtPayload::TableAcl(entry) => {
        loaded.acl.table_acl_li.push((tenant_id, db_id, entry));
      }
      DecodedExtPayload::ObjAcl(entry) => {
        loaded.acl.obj_acl_li.push((tenant_id, db_id, entry));
      }
      DecodedExtPayload::ObjOwner(entry) => {
        loaded.acl.obj_owner_li.push((tenant_id, db_id, entry));
      }
      DecodedExtPayload::DefaultAcl(entry) => {
        loaded.acl.default_acl_li.push((tenant_id, db_id, entry));
      }
      DecodedExtPayload::RoleDefaultRole(entry) => {
        loaded.acl.role_default_li.push((tenant_id, entry));
      }
      DecodedExtPayload::DbAclStrict => {
        loaded.acl.strict_db_li.push((tenant_id, db_id));
      }
    }
  }
  let (role_default_li, db_acl_li) =
    load_tenant_acl_li_at(catalog, tenant_id, read_ts, budget).await?;
  for entry in role_default_li {
    loaded.acl.role_default_li.push((tenant_id, entry));
  }
  for entry in db_acl_li {
    loaded
      .acl
      .obj_acl_li
      .push((tenant_id, DatabaseId::new(entry.obj_id), entry));
  }
  Ok((Some(loaded), read_ts))
}

//! Object-level persistence and reload bridge over `anydb_catalog`.

use anydb_tenant::TiKvTenantStore;
mod acl;
mod codec;
mod tier2_codec;
mod txn;
mod wire;

use anydb_base::{DatabaseId, SchemaId, TenantId, TimeoutBudget};
use anydb_catalog::{Catalog, EnumTypeMeta, MetaKind, MetaObject};
use anydb_kv::KvBackend;
use anydb_pg_binder::rls::RlsPolicy;
use anydb_plan::{PolicyMeta, SchemaMeta};
use anydb_trigger::TriggerMeta;
use hipstr::LocalHipStr;

use self::codec::{
  DecodedExtPayload, DecodedPolicy, DecodedTableExt, DecodedTrigger, decode_enum_meta,
  decode_ext_payload, decode_policy, decode_publication_entry, decode_schema_meta,
  decode_seq_entry, decode_subscription_entry, decode_table_ext, decode_trigger, decode_view_entry,
  encode_c_func_payload, encode_enum_payload, encode_extension_payload, encode_publication_payload,
  encode_routine_payload, encode_schema_payload, encode_seq_payload, encode_subscription_payload,
  encode_view_payload,
};
pub(crate) use self::{
  acl::{persist_db_acl_strict, persist_default_acl, persist_role_default_role, persist_table_acl},
  codec::{encode_policy_payload, encode_table_ext, encode_trigger_payload},
  txn::{delete_table_with_gc, put_table_with_gc},
};
use crate::{
  engine::{
    DEFAULT_SCHEMA_ID, LoadedAclState, PublicationEntry, SequenceEntry, SubscriptionEntry,
    ViewEntry,
  },
  error::Result,
  plugin_host::{CFuncRow, ExtRow, PersistedCFunc, PersistedExtension},
  sql::EmbedTable,
  tier2::{GinEntrySnapshot, HnswEntrySnapshot, PartEntrySnapshot},
};

/// Address of one object-level catalog row.
#[derive(Clone, Copy)]
pub(crate) struct MetaKey {
  pub tenant_id: TenantId,
  pub db_id: DatabaseId,
  pub schema_id: SchemaId,
  pub object_id: u64,
}

/// Persisted routine row `(tenant, database, schema, object id, source)`.
pub(crate) type RoutineRow = (TenantId, DatabaseId, SchemaId, u64, String);

/// Decoded trigger entry bound to its owning table and object key identity.
pub(crate) struct LoadedTrigger {
  pub object_id: u64,
  pub table_id: u64,
  pub meta: TriggerMeta,
}

/// Decoded policy entry bound to its owning table and object key identity.
pub(crate) struct LoadedPolicy {
  pub object_id: u64,
  pub table_id: u64,
  pub lower_name: String,
  pub rls_policy: RlsPolicy,
}

/// Decoded full-cluster catalog snapshot assembled before atomic swap.
pub(crate) struct LoadedCatalog {
  pub tenant_li: Vec<(String, TenantId)>,
  pub db_li: Vec<(TenantId, String, DatabaseId)>,
  /// Full database descriptors kept alongside the name index.
  pub db_meta_li: Vec<(TenantId, anydb_catalog::DatabaseMeta)>,
  pub schema_li: Vec<(TenantId, SchemaMeta)>,
  pub table_li: Vec<(TenantId, DatabaseId, String, EmbedTable)>,
  pub view_li: Vec<(TenantId, DatabaseId, ViewEntry)>,
  pub sequence_li: Vec<(TenantId, DatabaseId, SequenceEntry)>,
  pub enum_li: Vec<(TenantId, DatabaseId, EnumTypeMeta)>,
  pub pub_li: Vec<(TenantId, DatabaseId, PublicationEntry)>,
  pub sub_li: Vec<(TenantId, DatabaseId, SubscriptionEntry)>,
  pub trigger_li: Vec<LoadedTrigger>,
  pub policy_li: Vec<LoadedPolicy>,
  /// Partition snapshots scoped to their owning database.
  pub part_li: Vec<(TenantId, DatabaseId, PartEntrySnapshot)>,
  pub gin_li: Vec<GinEntrySnapshot>,
  /// Persisted HNSW index definitions.
  pub hnsw_li: Vec<HnswEntrySnapshot>,
  /// Stored routine sources scoped to their owning `(tenant, db, schema)`.
  pub routine_li: Vec<RoutineRow>,
  pub extension_li: Vec<ExtRow>,
  pub c_func_li: Vec<CFuncRow>,
  pub acl: LoadedAclState,
}

pub(crate) fn meta_obj(key: MetaKey, name: &str, pg_oid: u32, payload: Vec<u8>) -> MetaObject {
  MetaObject {
    tenant_id: key.tenant_id,
    db_id: key.db_id,
    schema_id: key.schema_id,
    object_id: key.object_id,
    name: LocalHipStr::from(name),
    pg_oid,
    version: 1,
    payload,
  }
}

pub(crate) async fn persist_schema_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  schema: &SchemaMeta,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      tenant_id,
      db_id: schema.db_id,
      schema_id: schema.schema_id,
      object_id: schema.schema_id.get(),
    },
    schema.name.as_str(),
    0,
    encode_schema_payload(schema.owner_role_id),
  );
  catalog.put_schema(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn persist_view_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  entry: &ViewEntry,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      tenant_id,
      db_id,
      schema_id: entry.meta.schema_id,
      object_id: u64::from(entry.meta.view_id),
    },
    entry.meta.name.as_str(),
    entry.meta.view_id,
    encode_view_payload(entry),
  );
  catalog.put_view(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_view_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  view_id: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_view(tenant_id, db_id, schema_id, u64::from(view_id), budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_sequence_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  entry: &SequenceEntry,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      tenant_id,
      db_id,
      schema_id: entry.meta.schema_id,
      object_id: u64::from(entry.meta.pg_oid),
    },
    entry.meta.name.as_str(),
    entry.meta.pg_oid,
    encode_seq_payload(entry),
  );
  catalog.put_seq(&obj, budget).await?;
  Ok(())
}

/// Decodes the durable cursor state behind one sequence catalog row.
pub(crate) fn decode_sequence_entry(obj: &MetaObject) -> Result<SequenceEntry> {
  decode_seq_entry(obj)
}

pub(crate) async fn delete_sequence_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_seq(tenant_id, db_id, schema_id, u64::from(pg_oid), budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_enum_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  item: &EnumTypeMeta,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      tenant_id,
      db_id,
      schema_id: item.schema_id,
      object_id: u64::from(item.pg_oid),
    },
    item.name.as_str(),
    item.pg_oid,
    encode_enum_payload(item),
  );
  catalog.put_enum(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_enum_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_enum(tenant_id, db_id, schema_id, u64::from(pg_oid), budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_policy_row(
  catalog: &Catalog<KvBackend>,
  key: MetaKey,
  policy: &PolicyMeta,
  rls: &RlsPolicy,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    key,
    policy.name.as_str(),
    u32::try_from(key.object_id).unwrap_or(0),
    encode_policy_payload(policy, rls),
  );
  catalog.put_policy(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_policy_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  policy_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_policy(tenant_id, db_id, schema_id, policy_id, budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_trigger_row(
  catalog: &Catalog<KvBackend>,
  key: MetaKey,
  table_id: u64,
  trig: &TriggerMeta,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    key,
    trig.name.as_str(),
    u32::try_from(key.object_id).unwrap_or(0),
    encode_trigger_payload(table_id, trig),
  );
  catalog.put_trigger(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_trigger_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  trigger_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_trigger(tenant_id, db_id, schema_id, trigger_id, budget)
    .await?;
  Ok(())
}

pub(crate) async fn persist_publication_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  entry: &PublicationEntry,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      tenant_id,
      db_id,
      schema_id: DEFAULT_SCHEMA_ID,
      object_id: u64::from(entry.pg_oid),
    },
    &entry.name,
    entry.pg_oid,
    encode_publication_payload(entry),
  );
  catalog.put_publication(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_publication_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_publication(
      tenant_id,
      db_id,
      DEFAULT_SCHEMA_ID,
      u64::from(pg_oid),
      budget,
    )
    .await?;
  Ok(())
}

pub(crate) async fn persist_subscription_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  entry: &SubscriptionEntry,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    MetaKey {
      tenant_id,
      db_id,
      schema_id: DEFAULT_SCHEMA_ID,
      object_id: u64::from(entry.pg_oid),
    },
    &entry.name,
    entry.pg_oid,
    encode_subscription_payload(entry),
  );
  catalog.put_subscription(&obj, budget).await?;
  Ok(())
}

pub(crate) async fn delete_subscription_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  pg_oid: u32,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_subscription(
      tenant_id,
      db_id,
      DEFAULT_SCHEMA_ID,
      u64::from(pg_oid),
      budget,
    )
    .await?;
  Ok(())
}

/// Lists `(table_id, name, object_id)` of policies stored in one schema.
pub(crate) async fn live_policy_li(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> Result<Vec<(u64, String, u64)>> {
  let mut out = Vec::new();
  for obj in catalog
    .list_policy_li(tenant_id, db_id, schema_id, budget)
    .await?
  {
    let DecodedPolicy { policy_meta, .. } = decode_policy(&obj)?;
    out.push((
      policy_meta.table_id.get(),
      policy_meta.name.to_string(),
      obj.object_id,
    ));
  }
  Ok(out)
}

/// Lists `(table_id, name, object_id)` of triggers stored in one schema.
pub(crate) async fn live_trigger_li(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> Result<Vec<(u64, String, u64)>> {
  let mut out = Vec::new();
  for obj in catalog
    .list_trigger_li(tenant_id, db_id, schema_id, budget)
    .await?
  {
    let DecodedTrigger { table_id, meta } = decode_trigger(&obj)?;
    out.push((table_id, meta.name.to_string(), obj.object_id));
  }
  Ok(out)
}

/// Lists the names of extensions installed in one schema by any live node.
pub(crate) async fn live_extension_name_li(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> Result<Vec<String>> {
  let mut out = Vec::new();
  for obj in catalog
    .list_extension_li(tenant_id, db_id, schema_id, budget)
    .await?
  {
    if let DecodedExtPayload::Extension(ext) = decode_ext_payload(&obj)? {
      out.push(ext.name);
    }
  }
  Ok(out)
}

/// Lists the names of extensions installed anywhere in one database.
///
/// Extension names are unique per database across every schema, so a
/// cross-node `CREATE EXTENSION` must inspect all schemas instead of only the
/// target one.
pub(crate) async fn live_extension_name_db_li(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<Vec<String>> {
  let mut out = Vec::new();
  for obj in catalog
    .list_meta_object_db_li(MetaKind::Extension, tenant_id, db_id, budget)
    .await?
  {
    if let DecodedExtPayload::Extension(ext) = decode_ext_payload(&obj)? {
      out.push(ext.name);
    }
  }
  Ok(out)
}

/// Lists `(schema_id, object_id, record)` of extensions in one database.
pub(crate) async fn live_extension_record_db_li(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> Result<Vec<(SchemaId, u64, PersistedExtension)>> {
  let mut out = Vec::new();
  for obj in catalog
    .list_meta_object_db_li(MetaKind::Extension, tenant_id, db_id, budget)
    .await?
  {
    if let DecodedExtPayload::Extension(ext) = decode_ext_payload(&obj)? {
      out.push((obj.schema_id, obj.object_id, ext));
    }
  }
  Ok(out)
}

/// Lists `(name, object_id)` of C functions installed in one schema.
pub(crate) async fn live_c_func_name_li(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> Result<Vec<(String, u64)>> {
  let mut out = Vec::new();
  for obj in catalog
    .list_extension_li(tenant_id, db_id, schema_id, budget)
    .await?
  {
    if let DecodedExtPayload::CFunc(cf) = decode_ext_payload(&obj)? {
      out.push((cf.name, obj.object_id));
    }
  }
  Ok(out)
}

/// Lists `(signature, object_id)` of routines stored in one schema.
pub(crate) async fn live_routine_sig_li(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> Result<Vec<(String, u64)>> {
  let mut out = Vec::new();
  for obj in catalog
    .list_extension_li(tenant_id, db_id, schema_id, budget)
    .await?
  {
    if let DecodedExtPayload::Routine(_) = decode_ext_payload(&obj)? {
      out.push((obj.name.to_string(), obj.object_id));
    }
  }
  Ok(out)
}

/// Builds the `SYS_META_EXT` row of one installed extension.
pub(crate) fn extension_object(
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
  ext: &PersistedExtension,
) -> MetaObject {
  meta_obj(
    MetaKey {
      tenant_id,
      db_id,
      schema_id,
      object_id,
    },
    &ext.name,
    u32::try_from(object_id).unwrap_or(0),
    encode_extension_payload(ext),
  )
}

pub(crate) async fn persist_c_func_row(
  catalog: &Catalog<KvBackend>,
  key: MetaKey,
  cf: &PersistedCFunc,
  budget: TimeoutBudget,
) -> Result<()> {
  let obj = meta_obj(
    key,
    &cf.name,
    u32::try_from(key.object_id).unwrap_or(0),
    encode_c_func_payload(cf),
  );
  catalog.put_extension(&obj, budget).await?;
  Ok(())
}

/// Builds the `SYS_META_EXT` row of one stored routine.
pub(crate) fn routine_object(
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
  sig_text: &str,
  src: &str,
) -> MetaObject {
  meta_obj(
    MetaKey {
      tenant_id,
      db_id,
      schema_id,
      object_id,
    },
    sig_text,
    u32::try_from(object_id).unwrap_or(0),
    encode_routine_payload(src),
  )
}

pub(crate) async fn delete_ext_row(
  catalog: &Catalog<KvBackend>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
  budget: TimeoutBudget,
) -> Result<()> {
  catalog
    .delete_extension(tenant_id, db_id, schema_id, object_id, budget)
    .await?;
  Ok(())
}

/// Scans and decodes every persisted catalog object across all tenants and databases.
pub(crate) async fn load_catalog_snapshot(
  catalog: &Catalog<KvBackend>,
  budget: TimeoutBudget,
) -> Result<Option<LoadedCatalog>> {
  let tenant_store = TiKvTenantStore::new(catalog.backend().clone());
  let tenant_li = tenant_store.list_tenant_li(budget).await?;
  if tenant_li.is_empty() {
    return Ok(None);
  }
  let mut loaded = LoadedCatalog {
    tenant_li: Vec::with_capacity(tenant_li.len()),
    db_li: Vec::new(),
    db_meta_li: Vec::new(),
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

  for tenant in tenant_li {
    let tid = tenant.tenant_id;
    loaded.tenant_li.push((tenant.name.to_string(), tid));
    for db in catalog.list_database_li(tid, budget).await? {
      let db_id = db.db_id;
      loaded.db_li.push((tid, db.name.to_string(), db_id));
      loaded.db_meta_li.push((tid, db));
      for obj in catalog.list_schema_li(tid, db_id, budget).await? {
        loaded.schema_li.push((tid, decode_schema_meta(&obj)?));
      }
      let db_table_start = loaded.table_li.len();
      for (meta, ext_li) in catalog.list_table_with_ext_li(tid, db_id, budget).await? {
        let DecodedTableExt {
          identity_col,
          fk_li,
          part_entry,
          gin_li,
          hnsw_li,
        } = decode_table_ext(&meta, &ext_li)?;
        if let Some(part) = part_entry {
          loaded.part_li.push((tid, db_id, part));
        }
        loaded.gin_li.extend(gin_li);
        loaded.hnsw_li.extend(hnsw_li);
        let tname = meta.name.to_string();
        loaded.table_li.push((
          tid,
          db_id,
          tname,
          EmbedTable {
            meta,
            identity_col,
            policy_li: Vec::new(),
            fk_li,
          },
        ));
      }
      for obj in catalog
        .list_meta_object_db_li(MetaKind::View, tid, db_id, budget)
        .await?
      {
        loaded.view_li.push((tid, db_id, decode_view_entry(&obj)?));
      }
      for obj in catalog
        .list_meta_object_db_li(MetaKind::Sequence, tid, db_id, budget)
        .await?
      {
        loaded
          .sequence_li
          .push((tid, db_id, decode_seq_entry(&obj)?));
      }
      for obj in catalog
        .list_meta_object_db_li(MetaKind::Enum, tid, db_id, budget)
        .await?
      {
        loaded.enum_li.push((tid, db_id, decode_enum_meta(&obj)?));
      }
      for obj in catalog
        .list_meta_object_db_li(MetaKind::Policy, tid, db_id, budget)
        .await?
      {
        let DecodedPolicy {
          policy_meta,
          rls_policy,
        } = decode_policy(&obj)?;
        let lower_name = policy_meta.name.as_str().to_ascii_lowercase();
        let table_id = policy_meta.table_id;
        if let Some((_, _, _, tbl)) = loaded.table_li[db_table_start..]
          .iter_mut()
          .find(|(_, _, _, tbl)| tbl.meta.table_id == table_id)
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
        .list_meta_object_db_li(MetaKind::Trigger, tid, db_id, budget)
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
        .list_meta_object_db_li(MetaKind::Publication, tid, db_id, budget)
        .await?
      {
        loaded
          .pub_li
          .push((tid, db_id, decode_publication_entry(&obj)?));
      }
      for obj in catalog
        .list_meta_object_db_li(MetaKind::Subscription, tid, db_id, budget)
        .await?
      {
        loaded
          .sub_li
          .push((tid, db_id, decode_subscription_entry(&obj)?));
      }
      for obj in catalog
        .list_meta_object_db_li(MetaKind::Extension, tid, db_id, budget)
        .await?
      {
        match decode_ext_payload(&obj)? {
          DecodedExtPayload::Extension(ext) => {
            loaded
              .extension_li
              .push((tid, db_id, obj.schema_id, obj.object_id, ext));
          }
          DecodedExtPayload::CFunc(cf) => {
            loaded
              .c_func_li
              .push((tid, db_id, obj.schema_id, obj.object_id, cf));
          }
          DecodedExtPayload::Routine(src) => {
            loaded
              .routine_li
              .push((tid, db_id, obj.schema_id, obj.object_id, src));
          }
          DecodedExtPayload::TableAcl(entry) => {
            loaded.acl.table_acl_li.push((tid, db_id, entry));
          }
          DecodedExtPayload::DefaultAcl(entry) => {
            loaded.acl.default_acl_li.push((tid, db_id, entry));
          }
          DecodedExtPayload::RoleDefaultRole(entry) => {
            loaded.acl.role_default_li.push((tid, entry));
          }
          DecodedExtPayload::DbAclStrict => {
            loaded.acl.strict_db_li.push((tid, db_id));
          }
        }
      }
    }
  }
  Ok(Some(loaded))
}

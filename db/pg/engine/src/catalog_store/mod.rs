//! Object-level persistence and per-database lazy loading over `anydb_catalog`.

mod acl;
mod codec;
mod matview;
mod tier2_codec;
mod txn;
mod wire;

use anydb_base::{DatabaseId, RoleId, SchemaId, TenantId, TimeoutBudget, Tso};
use anydb_catalog::{Catalog, DatabaseMeta, EnumTypeMeta, MetaKind, MetaObject};
use anydb_kv::KvClient;
use anydb_plan::{PolicyMeta, SchemaMeta, rls::RlsPolicy};
use anydb_runtime::Result;
use anydb_trigger::TriggerMeta;
use hipstr::LocalHipStr;

use self::codec::{
  DecodedExtPayload, DecodedPolicy, DecodedTableExt, DecodedTrigger, decode_enum_meta,
  decode_ext_payload, decode_policy, decode_publication_entry, decode_schema_meta,
  decode_seq_entry, decode_subscription_entry, decode_trigger, decode_view_entry,
  encode_c_func_payload, encode_enum_payload, encode_extension_payload, encode_publication_payload,
  encode_routine_payload, encode_schema_payload, encode_seq_payload, encode_subscription_payload,
  encode_view_payload,
};
pub(crate) use self::{
  acl::{
    delete_table_acl_li, load_tenant_role_default_li, persist_db_acl_strict, persist_default_acl,
    persist_role_default_role, persist_table_acl,
  },
  codec::{
    decode_gin_kind_raw, decode_hnsw_kind_raw, decode_table_ext, encode_gin_kind_raw,
    encode_hnsw_kind_raw, encode_policy_payload, encode_table_ext, encode_trigger_payload,
  },
  matview::{
    SwapMatViewReq, ViewRefreshFence, abort_view_refresh, claim_view_refresh, finish_view_refresh,
    swap_matview_atomic, verify_view_refresh_fence,
  },
  txn::{PutTableGcReq, put_table_with_gc},
};
use crate::{
  engine::{
    DEFAULT_SCHEMA_ID, LoadedAclState, PublicationEntry, SequenceEntry, SubscriptionEntry,
    ViewEntry,
  },
  plugin_host::{PersistedCFunc, PersistedExtension},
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

/// Persisted stored routine `(schema_id, object_id, source, owner_role_id)`.
pub(crate) type LoadedRoutine = (SchemaId, u64, String, Option<RoleId>);

/// Decoded contents of exactly one `(tenant_id, db_id)` database.
///
/// Loading is lazy and database-scoped: a core never enumerates the cluster to
/// build this value, so one cold database cannot touch the caches of a peer
/// tenant or database.
pub(crate) struct LoadedDb {
  /// Database descriptor of the loaded scope.
  pub db: DatabaseMeta,
  /// Storage snapshot timestamp observed when `db` was read.
  pub read_ts: Tso,
  pub schema_li: Vec<SchemaMeta>,
  pub table_li: Vec<(String, EmbedTable)>,
  pub view_li: Vec<ViewEntry>,
  pub sequence_li: Vec<SequenceEntry>,
  pub enum_li: Vec<EnumTypeMeta>,
  pub pub_li: Vec<PublicationEntry>,
  pub sub_li: Vec<SubscriptionEntry>,
  pub trigger_li: Vec<LoadedTrigger>,
  pub policy_li: Vec<LoadedPolicy>,
  /// Partition snapshots of this database.
  pub part_li: Vec<PartEntrySnapshot>,
  pub gin_li: Vec<GinEntrySnapshot>,
  /// Persisted HNSW index definitions.
  pub hnsw_li: Vec<HnswEntrySnapshot>,
  /// Stored routine sources scoped to their owning schema.
  pub routine_li: Vec<LoadedRoutine>,
  pub extension_li: Vec<(SchemaId, u64, PersistedExtension)>,
  pub c_func_li: Vec<(SchemaId, u64, PersistedCFunc)>,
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

pub(crate) async fn persist_schema_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn persist_view_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn delete_view_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn persist_sequence_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn delete_sequence_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn persist_enum_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn delete_enum_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn persist_policy_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn delete_policy_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn persist_trigger_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn delete_trigger_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn persist_publication_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn delete_publication_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn persist_subscription_row<B: KvClient>(
  catalog: &Catalog<B>,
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

pub(crate) async fn delete_subscription_row<B: KvClient>(
  catalog: &Catalog<B>,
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
pub(crate) async fn live_policy_li<B: KvClient>(
  catalog: &Catalog<B>,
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
pub(crate) async fn live_trigger_li<B: KvClient>(
  catalog: &Catalog<B>,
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
pub(crate) async fn live_extension_name_li<B: KvClient>(
  catalog: &Catalog<B>,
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
pub(crate) async fn live_extension_name_db_li<B: KvClient>(
  catalog: &Catalog<B>,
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
pub(crate) async fn live_extension_record_db_li<B: KvClient>(
  catalog: &Catalog<B>,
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
pub(crate) async fn live_c_func_name_li<B: KvClient>(
  catalog: &Catalog<B>,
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
pub(crate) async fn live_routine_sig_li<B: KvClient>(
  catalog: &Catalog<B>,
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
    if let DecodedExtPayload::Routine { .. } = decode_ext_payload(&obj)? {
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

pub(crate) async fn persist_c_func_row<B: KvClient>(
  catalog: &Catalog<B>,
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
  key: MetaKey,
  sig_text: &str,
  src: &str,
  owner_role_id: Option<RoleId>,
) -> MetaObject {
  meta_obj(
    key,
    sig_text,
    u32::try_from(key.object_id).unwrap_or(0),
    encode_routine_payload(src, owner_role_id),
  )
}

pub(crate) async fn delete_ext_row<B: KvClient>(
  catalog: &Catalog<B>,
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

/// Loads exactly one database and every object it owns.
///
/// The scan is bounded by `(tenant_id, db_id)`, so a cold database costs one
/// metadata pass over its own rows and never enumerates the cluster.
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

  for obj in catalog.list_schema_li(tenant_id, db_id, budget).await? {
    loaded.schema_li.push(decode_schema_meta(&obj)?);
  }
  let table_start = loaded.table_li.len();
  for (meta, ext_li) in catalog
    .list_table_with_ext_li(tenant_id, db_id, budget)
    .await?
  {
    let DecodedTableExt {
      identity_col,
      fk_li,
      part_entry,
      gin_li,
      hnsw_li,
    } = decode_table_ext(&meta, &ext_li)?;
    if let Some(part) = part_entry {
      loaded.part_li.push(part);
    }
    loaded.gin_li.extend(gin_li);
    loaded.hnsw_li.extend(hnsw_li);
    let name = meta.name.to_string();
    loaded.table_li.push((
      name,
      EmbedTable {
        meta,
        identity_col,
        policy_li: Vec::new(),
        fk_li,
      },
    ));
  }
  for obj in catalog
    .list_meta_object_db_li(MetaKind::View, tenant_id, db_id, budget)
    .await?
  {
    loaded.view_li.push(decode_view_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li(MetaKind::Sequence, tenant_id, db_id, budget)
    .await?
  {
    loaded.sequence_li.push(decode_seq_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li(MetaKind::Enum, tenant_id, db_id, budget)
    .await?
  {
    loaded.enum_li.push(decode_enum_meta(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li(MetaKind::Policy, tenant_id, db_id, budget)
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
    .list_meta_object_db_li(MetaKind::Trigger, tenant_id, db_id, budget)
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
    .list_meta_object_db_li(MetaKind::Publication, tenant_id, db_id, budget)
    .await?
  {
    loaded.pub_li.push(decode_publication_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li(MetaKind::Subscription, tenant_id, db_id, budget)
    .await?
  {
    loaded.sub_li.push(decode_subscription_entry(&obj)?);
  }
  for obj in catalog
    .list_meta_object_db_li(MetaKind::Extension, tenant_id, db_id, budget)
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
  for entry in load_tenant_role_default_li(catalog, tenant_id, budget).await? {
    loaded.acl.role_default_li.push((tenant_id, entry));
  }
  Ok((Some(loaded), read_ts))
}

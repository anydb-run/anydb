//! Object-level persistence and per-database lazy loading over `anydb_catalog`.

mod acl;
mod acl_codec;
mod codec;
mod load;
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
  DecodedExtPayload, DecodedPolicy, DecodedTrigger, decode_ext_payload, decode_policy,
  decode_seq_entry, decode_trigger, encode_c_func_payload, encode_enum_payload,
  encode_extension_payload, encode_publication_payload, encode_routine_payload,
  encode_schema_payload, encode_seq_payload, encode_subscription_payload, encode_view_payload,
};
pub(crate) use self::{
  acl::{
    delete_obj_acl, delete_obj_owner, delete_table_acl_li, load_tenant_acl_li_at,
    persist_db_acl_strict, persist_default_acl, persist_obj_acl, persist_obj_owner,
    persist_role_default_role, persist_table_acl,
  },
  codec::{
    decode_gin_kind_raw, decode_hnsw_kind_raw, encode_gin_kind_raw, encode_hnsw_kind_raw,
    encode_policy_payload, encode_table_ext, encode_trigger_payload,
  },
  load::load_database,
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
  /// Highest catalog epoch persisted by any descriptor of this database.
  ///
  /// A restarted process starts its in-memory epoch from this floor, so the
  /// next rewrite continues the persisted monotonic sequence instead of
  /// regressing to the fresh-process counter.
  pub catalog_epoch: u64,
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
      object_id: u64::from(entry.meta.pg_oid.get()),
    },
    entry.meta.name.as_str(),
    entry.meta.pg_oid.get(),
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

/// Lists `(signature, object_id, owner_role_id)` of routines stored in one schema.
pub(crate) async fn live_routine_sig_li<B: KvClient>(
  catalog: &Catalog<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  budget: TimeoutBudget,
) -> Result<Vec<(String, u64, Option<RoleId>)>> {
  let mut out = Vec::new();
  for obj in catalog
    .list_extension_li(tenant_id, db_id, schema_id, budget)
    .await?
  {
    if let DecodedExtPayload::Routine { owner_role_id, .. } = decode_ext_payload(&obj)? {
      out.push((obj.name.to_string(), obj.object_id, owner_role_id));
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

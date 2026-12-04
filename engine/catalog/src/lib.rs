//! Unlimited `u64` catalog, Mode A/B physical layout and CDC invalidation.
//!
//! The namespace is `TenantId(u64) -> DatabaseId(u64) -> SchemaId(u64) ->
//! TableId(u64)` and lives entirely inside the reserved system tables, so
//! reading one object is a single point lookup regardless of how many objects
//! exist. Hot objects are served from a fixed-capacity per-core LRU, and a
//! committed DDL event is broadcast as a plain `Copy` invalidation message.

mod alloc;
mod cache;
mod catalog;
mod codec;
mod error;
mod key;
mod model;

pub use alloc::{
  DEFAULT_OID_WINDOW_CAP, DEFAULT_OID_WINDOW_TTL_MS, DbSlot, FIRST_PHYS_TABLE_ID, ID_BATCH,
  OidWindowMap, SHARD_BITS, SHARD_CNT, ShardedIdAllocator,
};

pub use cache::{BoundedLru, CatalogCache, CatalogInvalidation, MetaStream};
pub use catalog::{Catalog, DEFAULT_CACHE_CAP, RawPair};
pub use error::{Error, Result};
pub use key::{
  DATABASE_LAST_SYSTEM_OID, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, META_STREAM_END,
  ROLE_MEMBER_TAG, ROLE_NAME_TAG, ROLE_ROW_TAG, SYS_AUTOID, SYS_COLD_MANIFEST, SYS_DDL_JOB,
  SYS_GC_LEASE, SYS_GC_TASK, SYS_ID_GEN, SYS_IVM_LEASE, SYS_META_DB, SYS_META_EMBED, SYS_META_OBJ,
  SYS_META_OID, SYS_META_ROLE, SYS_META_SCHEMA, SYS_NOTIFY_LOG, SYS_REPL_SLOT, SYS_REPL_SNAPSHOT,
  SYS_SSI_EPOCH, SYS_STATS, SYS_USAGE_BUCKET, SYS_USAGE_CURRENT, SYS_USAGE_LEASE, SYS_USAGE_TABLE,
  SYSTEM_TABLE_END, autoid_key, autoid_tenant_end, autoid_tenant_prefix, db_key, db_tenant_prefix,
  embed_meta_key, gc_lease_key, gc_task_key, gc_task_prefix, gc_task_tenant_prefix, id_gen_key,
  is_meta_key, is_system_key, is_user_oid, meta_stream_range, obj_db_prefix, obj_key,
  obj_schema_prefix, oid_db_prefix, oid_key, oid_value, parse_obj_key, parse_role_key,
  parse_role_member_key, parse_role_name_key, repl_slot_key, repl_slot_prefix, repl_snapshot_key,
  repl_snapshot_prefix, role_key, role_member_key, role_member_tenant_prefix, role_name_key,
  role_name_prefix, role_row_prefix, role_tenant_prefix, schema_db_prefix, schema_key, tenant_key,
  tenant_prefix, usage_bucket_key, usage_bucket_prefix, usage_current_key, usage_current_prefix,
  usage_lease_key, usage_lease_prefix, usage_table_key, usage_table_prefix,
};
pub use model::{
  ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, EnumLabelMeta, EnumOidExt,
  EnumTypeMeta, GC_LEASE_LEN, GcLease, GeneratedKind, IndexKeyAttr, IndexMeta, IndexState,
  MariaDbTableExt, OBJ_HEADER_LEN, ObjHeader, OracleTableExt, PgTableExt, ReplicaIdentity,
  RoleMemberMeta, RoleMeta, TableExt, TableExtList, TableKey, TableMeta, TenantMeta,
};

//! Unlimited `u64` catalog, Mode A/B physical layout and CDC invalidation.
//!
//! The namespace is `TenantId(u64) -> DatabaseId(u64) -> SchemaId(u64) ->
//! TableId(u64)` and lives entirely inside the reserved system tables, so
//! reading one object is a single point lookup regardless of how many objects
//! exist. Hot objects are served from a fixed-capacity per-core LRU, and a
//! committed DDL event is broadcast as a plain `Copy` invalidation message.
//! Global identifier allocation lives in `anydb_autoid`; this crate owns only
//! the metadata, the schema version fence and the coordination lease rows.

mod advisory;
mod cache;
mod catalog;
mod codec;
mod error;
mod fence;
mod key;
mod lease;
mod lru;
mod model;
mod txn;
mod validator;
pub mod wire;

pub use advisory::{AdvisoryLockManager, LockMode, LockReq, LockWake};
pub use cache::{CachedTable, CatalogCache, CatalogInvalidation, MetaStream};
pub use catalog::{Catalog, DEFAULT_CACHE_CAP, RawPair};
pub use error::{Error, Result};
pub use fence::{CatalogFence, SchemaFence, SchemaFenceSpi};
pub use key::{
  DATABASE_LAST_SYSTEM_OID, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, META_STREAM_END,
  ROLE_MEMBER_TAG, ROLE_NAME_TAG, ROLE_ROW_TAG, SYS_ADVISORY_LOCK, SYS_AUTOID, SYS_CANCEL_SIGNAL,
  SYS_COLD_MANIFEST, SYS_DDL_JOB, SYS_DDL_LEASE, SYS_GC_LEASE, SYS_GC_TASK, SYS_IVM_LEASE,
  SYS_META_DB, SYS_META_ENUM, SYS_META_EXT, SYS_META_OBJ, SYS_META_OID, SYS_META_POLICY,
  SYS_META_PUB, SYS_META_ROLE, SYS_META_SCHEMA, SYS_META_SEQ, SYS_META_SUB, SYS_META_TRIGGER,
  SYS_META_VIEW, SYS_NODE_LEASE, SYS_NOTIFY_LOG, SYS_REPL_SLOT, SYS_REPL_SNAPSHOT, SYS_SCHEMA_DIFF,
  SYS_SCHEMA_VER, SYS_SSI_EPOCH, SYS_STATS, SYS_SUB_LEASE, SYSTEM_TABLE_END, advisory_lock_key,
  advisory_lock_prefix, autoid_key, autoid_tenant_end, autoid_tenant_prefix, cancel_signal_key,
  cancel_signal_prefix, db_key, db_tenant_prefix, ddl_shard_lease_key, enum_key, enum_prefix,
  ext_key, ext_prefix, gc_lease_key, gc_task_key, gc_task_prefix, gc_task_tenant_prefix,
  is_meta_key, is_meta_table, is_system_key, is_user_oid, ivm_lease_key, meta_object_db_prefix,
  meta_object_key, meta_object_schema_prefix, meta_stream_range, node_lease_key, node_lease_prefix,
  obj_db_prefix, obj_key, obj_schema_prefix, oid_db_prefix, oid_key, oid_value, parse_autoid_key,
  parse_cancel_signal_key, parse_db_key, parse_meta_object_key, parse_obj_key, parse_oid_db_key,
  parse_role_key, parse_role_member_key, parse_role_name_key, parse_schema_key,
  parse_schema_ver_key, policy_key, policy_prefix, pub_key, pub_prefix, repl_slot_key,
  repl_slot_prefix, repl_snapshot_key, repl_snapshot_prefix, role_key, role_member_key,
  role_member_tenant_prefix, role_name_key, role_name_prefix, role_row_prefix, role_tenant_prefix,
  schema_db_prefix, schema_diff_db_prefix, schema_diff_key, schema_diff_prefix, schema_key,
  schema_ver_db_prefix, schema_ver_key, schema_ver_prefix, seq_key, seq_prefix, sub_key,
  sub_lease_key, sub_prefix, table_boundary, table_id_of, table_prefix_with, table_range,
  tenant_key, tenant_prefix, trigger_key, trigger_prefix, view_key, view_prefix,
};
pub use lease::{
  ADVISORY_LOCK_LEN, AdvisoryKind, AdvisoryLock, AdvisoryLockId, CANCEL_SIGNAL_LEN, CancelAuth,
  CancelReason, CancelSignal, DDL_LEASE_LEN, DdlLease, GC_LEASE_LEN, GcLease,
  MAX_CANCEL_SECRET_LEN, NODE_LEASE_LEN, NodeLease, SUB_LEASE_LEN, SubLease,
};
pub use lru::BoundedLru;
pub use model::{
  ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, EnumLabelMeta, EnumOidExt,
  EnumTypeMeta, FkAction, FkMatch, ForeignKeyMeta, GeneratedKind, IndexKeyAttr, IndexKind,
  IndexMeta, IndexState, MariaDbTableExt, MetaKind, MetaObject, MetaObjectKey, OBJ_HEADER_LEN,
  ObjHeader, OracleTableExt, PartitionMeta, PgTableExt, ReplicaIdentity, RoleMemberMeta, RoleMeta,
  SCHEMA_VER_LEN, SchemaDiff, SchemaDiffKind, SchemaState, SchemaVer, TableExt, TableExtList,
  TableKey, TableMeta, TenantMeta,
};
pub use txn::{commit_mutation_li, commit_mutation_li_at, is_cas_conflict};
pub use validator::SchemaValidator;

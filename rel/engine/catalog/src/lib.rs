//! Unlimited `u64` catalog, Mode A/B physical layout and CDC invalidation.
//!
//! The namespace is `OrgId(u64) -> DatabaseId(u64) -> SchemaId(u64) ->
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
mod epoch;
mod error;
mod fence;
mod key;
mod lease;
mod meta_stream;
mod model;
mod node_watch;
mod scope_index;
mod table_lock;
mod txid;
mod txn;
mod validator;
pub mod wire;

pub use advisory::{AdvisoryLockManager, LockMode, LockReq, LockWake, MeshLockWake};
pub use cache::{CachedTable, CatalogCache, CatalogInvalidation};
pub use catalog::{
  CATALOG_SCAN_PAGE_BYTE_MAX, CATALOG_SCAN_PAGE_ROW_MAX, Catalog, DEFAULT_CACHE_CAP, DELETE_CHUNK,
  DatabasePhysTableAlloc, RawPair, RenameDatabaseReq, decode_table_lock_guard_mask,
  scan_range_page,
};
pub use codec::{decode_column, decode_index, encode_column, encode_index};
pub use epoch::{SchemaPublish, SchemaPublishReq, SchemaVerState, schema_publish_li};
pub use error::{Error, Result};
pub use fence::{SchemaFence, check_schema_fence};
pub use key::{
  AUTOID_KIND_COLUMN, AUTOID_KIND_TXID, AutoIdRowKey, CatalogNameKind, DATABASE_LAST_SYSTEM_OID,
  FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, META_STREAM_END, MetaNameKeyParts, REPL_NAME_MAX_LEN,
  SYS_ADVISORY_LOCK, SYS_AUTOID, SYS_CANCEL_SIGNAL, SYS_COLD_MANIFEST, SYS_DDL_JOB, SYS_DDL_LEASE,
  SYS_GC_LEASE, SYS_GC_LEASE_TABLE, SYS_GC_TASK, SYS_HNSW_INTENT, SYS_IVM_LEASE, SYS_META_DB,
  SYS_META_ENUM, SYS_META_EXT, SYS_META_NAME, SYS_META_OBJ, SYS_META_OID, SYS_META_POLICY,
  SYS_META_PUB, SYS_META_SCHEMA, SYS_META_SEQ, SYS_META_SUB, SYS_META_TRIGGER, SYS_META_VIEW,
  SYS_NODE_LEASE, SYS_NOTIFY_LOG, SYS_REPL_SLOT, SYS_REPL_SNAPSHOT, SYS_SCHEMA_DIFF,
  SYS_SCHEMA_VER, SYS_STATS, SYS_SUB_LEASE, SYSTEM_TABLE_END, SystemZone, TABLE_LOCK_GUARD_TAG,
  TABLE_LOCK_HOLDER_TAG, TableLockHolderKeyParts, ZONE_COORD_BEGIN, ZONE_COORD_END,
  ZONE_META_BEGIN, ZONE_META_END, ZONE_RUNTIME_BEGIN, ZONE_RUNTIME_END, ZONE_USAGE_BEGIN,
  ZONE_USAGE_END, advisory_lock_key, advisory_lock_prefix, advisory_named_lock_key, autoid_db_end,
  autoid_db_prefix, autoid_key, autoid_object_end, autoid_object_prefix, autoid_org_end,
  autoid_org_prefix, autoid_table_end, autoid_table_prefix, cancel_signal_key,
  cancel_signal_prefix, db_key, db_name_key, db_name_org_prefix, db_norm_key, db_org_prefix,
  ddl_shard_lease_key, enum_key, enum_prefix, ext_key, ext_prefix, gc_lease_key, gc_task_done_key,
  gc_task_final_keyspace_prefix, gc_task_final_prefix, gc_task_key, gc_task_open_key,
  gc_task_open_keyspace_prefix, gc_task_open_prefix, gc_task_prefix, gc_task_quarantine_key,
  gc_task_quarantine_keyspace_prefix, gc_task_quarantine_prefix, hnsw_intent_db_prefix,
  hnsw_intent_key, in_zone, is_advisory_key, is_db_aux_key, is_meta_key, is_meta_table,
  is_system_key, is_table_lock_key, is_user_oid, ivm_lease_key, meta_name_db_prefix, meta_name_key,
  meta_name_schema_prefix, meta_object_db_prefix, meta_object_key, meta_object_schema_prefix,
  meta_stream_range, node_lease_key, node_lease_prefix, obj_db_prefix, obj_key, obj_schema_prefix,
  oid_db_prefix, oid_key, oid_value, parse_autoid_key, parse_cancel_signal_key, parse_db_key,
  parse_db_name_key, parse_meta_name_key, parse_meta_object_key, parse_obj_key, parse_oid_db_key,
  parse_repl_slot_key, parse_repl_snapshot_key, parse_schema_key, parse_schema_ver_key,
  parse_table_lock_guard_key, parse_table_lock_holder_key, policy_key, policy_prefix, pub_key,
  pub_prefix, repl_slot_key, repl_slot_prefix, repl_snapshot_key, repl_snapshot_prefix,
  schema_db_prefix, schema_diff_db_prefix, schema_diff_key, schema_diff_prefix, schema_key,
  schema_ver_db_prefix, schema_ver_key, schema_ver_prefix, seq_key, seq_prefix, sub_key,
  sub_lease_key, sub_prefix, system_zone, table_boundary, table_id_of, table_lock_guard_key,
  table_lock_holder_key, table_lock_holder_prefix, table_prefix_with, table_range,
  table_scoped_name, trigger_key, trigger_prefix, txid_watermark_key, view_key, view_prefix,
};
pub use lease::{
  ADVISORY_LOCK_LEN, AdvisoryKind, AdvisoryLock, AdvisoryLockId, CANCEL_SIGNAL_LEN, CancelAuth,
  CancelReason, CancelSignal, DDL_LEASE_LEN, DdlLease, GC_LEASE_LEN, GcLease, LeaseOwnerKind,
  MAX_CANCEL_SECRET_LEN, NODE_LEASE_LEN, NodeLease, SUB_LEASE_LEN, SubLease, WireSecret,
  advisory_owner_raw,
};
pub use meta_stream::MetaStream;
pub use model::{
  ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, EnumLabelMeta, EnumOidExt,
  EnumTypeMeta, FkAction, FkMatch, ForeignKeyMeta, GeneratedKind, HandleLayout, IndexKeyAttr,
  IndexKind, IndexMeta, MariaDbTableExt, MetaKind, MetaObject, MetaObjectKey,
  OBJ_HEADER_FORMAT_VER, OBJ_HEADER_LEN, OBJ_HEADER_MAGIC, ObjHeader, OracleTableExt, OrgPolicy,
  PartitionMeta, PgTableExt, ReplicaIdentity, SCHEMA_VER_LEN, SchemaDiff, SchemaDiffKind,
  SchemaState, SchemaVer, TableExt, TableExtList, TableKey, TableMeta, handle_col,
  is_int_handle_type, try_handle_col,
};
pub use node_watch::{NodeLeaseState, NodeLeaseWatch, decode_live_cancel_signal};
pub use table_lock::{
  TABLE_LOCK_HOLDER_LEN, TableLockAcquire, TableLockHolder, TableLockHolderId, TableLockScope,
  table_lock_mode_conflict,
};
pub use txid::{FIRST_NORMAL_TXID, TXID_BATCH_SIZE, TxIdAllocator, TxIdWatermark};
pub use txn::{
  CatalogMutation, CatalogOp, commit_mutation_li, commit_txn_mutations, is_cas_conflict,
};
pub use validator::SchemaValidator;

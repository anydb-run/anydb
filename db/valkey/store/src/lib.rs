//! Valkey 9 versioned container metadata, physical key layout and container engines.
//!
//! A container owns one meta key plus a contiguous versioned sub-key interval
//! for its data, secondary index, BCT bucket, counter and stream group rows.
//! Lazy GC only has to destroy `[V{ver}, V{ver + 1})`, so `DEL` stays O(1) in
//! the foreground regardless of container size. Strings up to 64 KiB live
//! inline in the metadata row and canonical integers take an 8-byte inline
//! fast path; larger values are split into 64 KiB chunk rows. Hashes, sets and
//! sorted sets keep a serialized metadata payload of at most 64 KiB inline and
//! otherwise promote to one data row per element plus an ordered expiry or
//! sampling index, and lazily to 64 length-counter shards. An external hash also
//! carries a fixed Kvrocks-style metadata record with its persistent field count
//! and deadline bounds, keeping `HLEN` and whole-hash expiry O(1). Large sorted
//! sets lazily build dynamic anchor buckets that split and merge at local
//! medians instead of using fixed bit offsets, and spatial searches scan the
//! nine geohash cells covering the requested box. Bitmaps are plain strings, so
//! every bit command shares the same chunk layout, while HyperLogLogs pack
//! 16,384 registers into 12 KiB carried inline in `ext_header`.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod bitmap;
mod bitmap_command;
mod bitmap_field;
mod bitmap_op;
mod container;
mod container_copy;
mod container_expire;
mod container_move;
mod container_rotate;
mod container_stream;
mod counter;
mod db_map;
mod error;
mod gc;
mod gc_permit;
mod gc_stamp;
mod geo;
mod geo_command;
mod geo_search;
mod hash;
mod hash_command;
mod hash_external;
mod hash_meta;
mod hash_scan;
mod hash_ttl;
mod hll;
mod hll_command;
mod hook;
mod introspect;
mod json;
mod key;
mod keyspace;
mod meta;
mod number;
mod phys_db;
mod rand;
mod set;
mod set_algebra;
mod set_command;
mod set_scan;
mod store;
mod store_ctx;
mod store_mutation;
mod stream_version;
mod string;
mod string_chunk;
mod string_read;
mod system_key;
mod txn_read;
mod view;
mod write_commit;
mod zset;
mod zset_algebra;
mod zset_bct;
mod zset_bct_root;
mod zset_bound;
mod zset_command;
mod zset_query;
mod zset_scan;
mod zset_store;
mod zset_trim;

pub use bitmap::{
  BITMAP_MAX_BITS, BitFieldOffset, BitFieldOp, BitFieldType, BitOp, BitOverflow, BitUnit,
};
pub use container::{ExpireCond, ScanCfg, ScanCursor, ScanPage};
pub use container_move::MoveCfg;
pub use container_rotate::{DbKeyStat, DbRotation};
pub use counter::{
  ADAPTIVE_COUNTER_SHARD_CNT, ADAPTIVE_COUNTER_SPLIT_THRESHOLD, AdaptiveCounter, CounterDelta,
  CounterPlan, CounterShardKey, ONE_PC_MAX_MUTATION_CNT,
};
pub use db_map::{DbFence, DbMapCache};
pub use error::{Error, Result};
pub use gc::{
  DB_MAP_LEASE_TSO, GC_DRAIN_TASK_MAX, GC_GRACE_MS, GC_TASK_LEN, GcDrain, GcDrainReport, GcTask,
};
pub use gc_permit::{
  ActiveReadTracker, GcDenyReason, GcPermit, GcPermitCtx, ReadTsGuard, SharedGcPd, UnattachedGcPd,
};
pub use gc_stamp::{
  GC_COMMIT_STAMP_LEN, GC_STAMP_FINALIZED, GC_STAMP_PENDING, GcCommitStamp, SYS_VALKEY_DROP_TS,
  SYS_VALKEY_DROP_TS_END, gc_commit_stamp_key, parse_gc_commit_stamp_key,
};
pub use geo::{
  GEO_LAT_MAX, GEO_LAT_MIN, GEO_LON_MAX, GEO_LON_MIN, GeoAddCfg, GeoFrom, GeoItem, GeoPos,
  GeoResult, GeoSearchCfg, GeoShape, GeoSort, GeoUnit, geo_decode, geo_encode, geo_hash_string,
};
pub use hash::{
  FieldExpireCond, HASH_ENC_EXTERNAL, HASH_ENC_INLINE, HRandField, HRandFieldCfg, HashField,
  hash_inline_decode, hash_row_decode,
};
pub use hash_meta::hash_meta_empty;
pub use hash_scan::{
  HSCAN_DEFAULT_COUNT, HSCAN_MAX_COUNT, HSCAN_WORK_FACTOR, HScanCfg, HScanCursor, HScanPage,
};
pub use hll::{HLL_DENSE_BYTES, HLL_ENC_DENSE, HLL_ENC_SPARSE, HLL_REG_CNT, HLL_SPARSE_MAX_BYTES};
pub use hook::{NoHook, TxnHook};
pub use introspect::{MEMORY_SAMPLE_DEFAULT, MEMORY_SAMPLE_MAX, ObjectInfo};
pub use json::{JSON_ENC_CHUNKED, JSON_ENC_INLINE, JSON_INLINE_MAX_BYTES, JsonBlobStore, JsonEdit};
pub use key::{
  ByteRange, CONTAINER_INLINE_MAX_BYTES, COUNTER_SHARD_CNT, INLINE_MAX_ITEMS, JSON_TYPE_NAME,
  KEY_HASH_LEN, KeyValue, LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE,
  LIST_LEN_MODE_SHARDED, PhysicalMetaKey, PhysicalVersionKey, STRING_CHUNK_BYTES, STRING_MAX_BYTES,
  SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END, SYS_VALKEY_FUNC, SYS_VALKEY_FUNC_END, SYS_VALKEY_GC,
  SYS_VALKEY_GC_END, SYS_VALKEY_PREFIX_LI, SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END,
  SYS_VALKEY_SCRIPT, SYS_VALKEY_SCRIPT_END, SubTag, ValkeyType, chunk_key, counter_shard_key,
  counter_shard_of, counter_slot_key, db_end, db_prefix, gc_key, gc_queue_prefix, hash_data_end,
  hash_data_start, hash_field_key, hash_index_key, hash_index_start, index_end, key_hash8,
  meta_db_end, meta_db_prefix, meta_key, parse_gc_key, parse_meta_key, parse_phys_db_from_user_key,
  parse_user_key_scope, parse_version_key, set_data_end, set_data_key, set_data_start,
  set_index_end, set_index_key, set_index_member_end, set_index_start, set_slot_len_key, sub_key,
  tenant_end, tenant_gen_end, tenant_gen_prefix, tenant_prefix, version_end, version_key_byte,
  version_start,
};
pub use keyspace::ValkeyKeyspace;
pub use meta::{
  BCT_ENABLED_FLAG, ENCODING_MASK, META_FLAG_BCT_ENABLED, META_FLAG_HAS_EXT_AUX,
  META_FLAG_HAS_EXTERNAL, META_FLAG_HAS_TTL_INDEX, META_FLAG_LEN_SHARDED, META_FORMAT_VER_V1,
  STRING_ENC_INT64, STRING_INT64_BYTES, ValkeyMeta, decode_meta, encode_meta,
};
pub use phys_db::{DbSpace, PhysDb};
pub use set::{
  SET_ENC_EXTERNAL, SET_ENC_INLINE, set_inline_decode, set_pos_decode, set_pos_encode,
};
pub use set_algebra::SET_BATCH_MAX;
pub use set_scan::{
  SRandMember, SSCAN_DEFAULT_COUNT, SSCAN_MAX_COUNT, SScanCfg, SScanCursor, SScanPage,
};
pub use store::{ValkeyStore, View, int64_value};
pub use store_ctx::{DEFERRED_EXPIRE_MAX, DbMapLease, ExpiredEntry, ExpiredLi, MetaLoad};
pub use stream_version::{StreamVersionPlan, consumer_meta_version, group_meta_version_li};
pub use string::{Expire, GetExOpt, SetCfg, SetOutcome};
pub use system_key::{
  DB_DIR_VALUE_LEN, DB_MAP_FLAG_HAS_EXTERNAL, DB_MAP_FORMAT_VER_V1, DB_MAP_VALUE_LEN, DbMapEntry,
  PUBSUB_RETENTION_MS, PubSubKeyParts, SHA1_LEN, TenantKeyHead, db_dir_decode, db_dir_encode,
  db_dir_key, db_map_decode, db_map_encode, db_map_key, db_map_tenant_range, func_key, func_prefix,
  gc_queue_end, gc_tenant_range, parse_db_map_key, parse_pubsub_key, pubsub_end, pubsub_expired,
  pubsub_key, pubsub_key_ts, pubsub_prefix, script_key, system_key_tenant,
};
pub use write_commit::{WriteCommitFuture, WriteCommitLog, track_write_commit};
pub use zset::{
  ZAddCfg, ZAddOutcome, ZAggregate, ZItem, ZLexBound, ZRandMember, ZRangeBy, ZRangeCfg,
  ZRankOutcome, ZSET_BCT_LEAF_MAX, ZSET_BCT_LEAF_MIN, ZSET_BCT_LEVEL_LEAF, ZSET_BCT_LEVEL_ROOT,
  ZSET_BCT_MIN_CARD, ZSET_BCT_ROOT_FANOUT, ZSET_ENC_EXTERNAL, ZSET_ENC_INLINE, ZScanCfg,
  ZScanCursor, ZScanPage, ZScoreBound, zset_bct_key, zset_data_end, zset_data_key, zset_data_start,
  zset_index_end, zset_index_key, zset_index_start, zset_inline_decode, zset_meta_empty,
  zset_score_decode, zset_sortable_decode, zset_sortable_encode,
};
pub use zset_scan::{ZSCAN_DEFAULT_COUNT, ZSCAN_MAX_COUNT};

//! Valkey 9 versioned container metadata, physical key layout and container engines.
//!
//! A container owns one meta key plus a contiguous versioned sub-key interval
//! for its data, secondary index, BCT bucket, counter and stream group rows.
//! Lazy GC only has to destroy `[V{ver}, V{ver + 1})`, so `DEL` stays O(1) in
//! the foreground regardless of container size. Strings up to 256 bytes live
//! inline in the metadata row; larger values are split into 64 KiB chunk rows.
//! Hashes keep a serialized metadata payload of at most 256 bytes inline and
//! otherwise promote to one data row per field plus 64 length-counter shards
//! and an ordered expiry index carrying field-level TTLs. Sparse bitmaps keep
//! only their non-zero 4 KiB chunks, geo indexes reuse sorted-set score rows
//! and HyperLogLogs pack 16,384 registers into three 4 KiB dense chunks.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod bitmap;
mod bitmap_command;
mod bitmap_field;
mod bitmap_op;
mod bitmap_store;
mod container;
mod error;
mod gc;
mod geo;
mod geo_command;
mod geo_search;
mod glob;
mod hash;
mod hash_command;
mod hash_scan;
mod hash_ttl;
mod hll;
mod hll_command;
mod json;
mod key;
mod keyspace;
mod meta;
mod number;
mod rand;
mod set;
mod set_algebra;
mod set_command;
mod set_scan;
mod store;
mod string;
mod usage;
mod zset;
mod zset_algebra;
mod zset_bct;
mod zset_command;
mod zset_query;
mod zset_scan;
mod zset_store;
mod zset_trim;

pub use bitmap::{
  BITMAP_CHUNK_BYTES, BITMAP_MAX_BITS, BitFieldOffset, BitFieldOp, BitFieldType, BitOp,
  BitOverflow, BitUnit, bitmap_chunk_key,
};
pub use container::{ExpireCond, ScanCfg, ScanCursor, ScanPage};
pub use error::{Error, Result};
pub use gc::{GC_DELETE_BATCH, GC_RANGE_SCAN_LIMIT, GcDrain, GcTask};
pub use geo::{
  GEO_LAT_MAX, GEO_LAT_MIN, GEO_LON_MAX, GEO_LON_MIN, GeoAddCfg, GeoFrom, GeoItem, GeoPos,
  GeoResult, GeoSearchCfg, GeoShape, GeoSort, GeoUnit, geo_decode, geo_encode, geo_hash_string,
};
pub use hash::{FieldExpireCond, HRandField, HRandFieldCfg};
pub use hash_scan::{
  HSCAN_DEFAULT_COUNT, HSCAN_MAX_COUNT, HSCAN_WORK_FACTOR, HScanCfg, HScanCursor, HScanPage,
};
pub use hll::{HLL_DENSE_BYTES, HLL_ENC_DENSE, HLL_ENC_SPARSE, HLL_REG_CNT, HLL_SPARSE_MAX_BYTES};
pub use json::{JSON_ENC_CHUNKED, JSON_ENC_INLINE, JSON_INLINE_MAX_BYTES, JsonBlobStore, JsonEdit};
pub use key::{
  ByteRange, CONTAINER_INLINE_MAX_BYTES, COUNTER_SHARD_CNT, INLINE_MAX_BYTES, INLINE_MAX_ITEMS,
  JSON_TYPE_NAME, KEY_HASH_LEN, KeyValue, LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE,
  LIST_LEN_MODE_SHARDED, STRING_CHUNK_BYTES, STRING_MAX_BYTES, SYS_VALKEY_GC, SYS_VALKEY_GC_END,
  SubTag, ValkeyType, chunk_key, counter_shard_key, counter_shard_of, counter_slot_key, db_end,
  db_prefix, gc_key, gc_queue_end, gc_queue_prefix, hash_data_end, hash_data_start, hash_field_key,
  hash_index_key, hash_index_start, key_hash8, meta_db_end, meta_db_prefix, meta_key,
  parse_db_id_from_user_key, set_data_end, set_data_key, set_data_start, set_index_end,
  set_index_key, set_index_seek_key, set_index_start, sub_key, tenant_end, tenant_prefix,
  version_end, version_start,
};
pub use keyspace::ValkeyKeyspace;
pub use meta::{BCT_ENABLED_FLAG, ENCODING_MASK, ValkeyMeta, decode_meta, encode_meta};
pub use set::{SET_ENC_EXTERNAL, SET_ENC_INLINE};
pub use set_scan::{
  SRandMember, SSCAN_DEFAULT_COUNT, SSCAN_MAX_COUNT, SScanCfg, SScanCursor, SScanPage,
};
pub use store::ValkeyStore;
pub use string::{Expire, SetCfg, SetOutcome};
pub use usage::{usage_cfg, usage_key};
pub use zset::{
  ZAddCfg, ZAddOutcome, ZAggregate, ZItem, ZLexBound, ZRandMember, ZRangeBy, ZRangeCfg,
  ZRankOutcome, ZSET_BCT_LEVEL_ONE, ZSET_BCT_LEVEL_TWO, ZSET_BCT_MIN_CARD, ZSET_BCT_SHARD_CNT,
  ZSET_ENC_EXTERNAL, ZSET_ENC_INLINE, ZScanCfg, ZScanCursor, ZScanPage, ZScoreBound, zset_bct_key,
  zset_data_end, zset_data_key, zset_data_start, zset_index_end, zset_index_key, zset_index_start,
  zset_sortable_decode, zset_sortable_encode,
};
pub use zset_scan::{ZSCAN_DEFAULT_COUNT, ZSCAN_MAX_COUNT};

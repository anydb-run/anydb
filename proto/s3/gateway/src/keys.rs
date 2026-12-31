//! Gateway-side `b'o'` keyspace re-exports and HTTP/KV helper functions.

pub use anydb_obj_s3::key::{
  OBJ_BUCKET_CFG, OBJ_CORS_ROUTE, OBJ_EXTRA_META, OBJ_MP_PART, OBJ_VERSION_LIST, OBJ_VERSION_META,
  blob_entry_key, bucket_cfg_key, bucket_cfg_range, bucket_lifecycle_lock_key,
  cors_route_bucket_range, cors_route_key, decode_cors_route_tenant, decode_mp_part_num,
  decode_mp_upload_index_key, decode_pack_obj_ref_key, decode_version_list_key,
  decode_version_list_parts, extra_meta_bucket_range, extra_meta_key, mp_part_bucket_range,
  mp_part_key, mp_part_range, mp_upload_bucket_range, mp_upload_index_bucket_range,
  mp_upload_index_key, mp_upload_index_key_end, mp_upload_index_prefix_bounds, mp_upload_key,
  notify_route_key, object_version_bucket_range, object_version_range, pack_backref_bucket_range,
  pack_obj_ref_bucket_blob_range, pack_obj_ref_key, pack_obj_ref_pack_range,
  quota_lease_bucket_range, version_list_bucket_range, version_list_key, version_list_object_range,
  version_list_prefix_bounds, version_meta_bucket_range, version_meta_key,
};
pub use anydb_spi_kv::{FenceSet, push_unique_fence};
use anydb_spi_kv::{KvStore, ShardFence};
use anydb_spi_obj::ObjKey;

use crate::error::{S3ErrCode, S3Error, S3Result};

/// Intersects a bucket range with optional prefix bounds and cursor lower bound.
#[must_use]
pub(crate) fn intersect_list_bounds(
  bucket_range: (Vec<u8>, Vec<u8>),
  prefix_bounds: Option<(Vec<u8>, Vec<u8>)>,
  cursor_lower: Option<Vec<u8>>,
) -> (Vec<u8>, Vec<u8>) {
  let (mut lower, mut upper) = bucket_range;
  if let Some((p_lower, p_upper)) = prefix_bounds {
    lower = lower.max(p_lower);
    upper = upper.min(p_upper);
  }
  if let Some(cursor) = cursor_lower {
    lower = lower.max(cursor);
  }
  (lower, upper)
}

/// Returns whether a folded common prefix is strictly past the logical listing cursor.
///
/// S3 excludes common prefixes that are not lexicographically greater than the
/// marker or start-after key, even when an object inside the group sorts after it.
#[must_use]
pub(crate) fn common_prefix_past_cursor(common: &str, cursor: Option<&str>) -> bool {
  cursor.is_none_or(|cur| common > cur)
}

/// Formats a 64-bit internal `upload_id` into canonical 16-character lowercase hex for HTTP/XML boundaries.
#[must_use]
pub fn format_upload_id(upload_id: u64) -> String {
  format!("{upload_id:016x}")
}

/// Parses a 16-character hexadecimal S3 `uploadId` query parameter into `u64`.
pub fn parse_upload_id(raw: &str) -> S3Result<u64> {
  if raw.len() != 16 || !raw.bytes().all(|b| b.is_ascii_hexdigit()) {
    return Err(S3Error::new(
      S3ErrCode::InvalidArgument,
      "uploadId must be 16 hexadecimal characters",
    ));
  }
  u64::from_str_radix(raw, 16)
    .map_err(|_| S3Error::new(S3ErrCode::InvalidArgument, "invalid uploadId"))
}

/// Validates the canonical `ObjKey` addressing one immutable packed volume.
pub(crate) fn pack_obj_key(pack_id: u64) -> S3Result<ObjKey> {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).map_err(S3Error::from)
}

/// Collector abstraction allowing O(1) hash dedupe without forcing every caller to change types.
pub trait FenceSink {
  /// Records the unique shard fence authorizing `key`.
  fn push_key<K: KvStore>(&mut self, kv: &K, key: &[u8]) -> S3Result<()>;
}

impl FenceSink for FenceSet {
  fn push_key<K: KvStore>(&mut self, kv: &K, key: &[u8]) -> S3Result<()> {
    self.push(kv, key).map_err(S3Error::from)
  }
}

impl FenceSink for Vec<ShardFence> {
  fn push_key<K: KvStore>(&mut self, kv: &K, key: &[u8]) -> S3Result<()> {
    push_unique_fence(kv, self, key).map_err(S3Error::from)
  }
}

//! Order-preserving object metadata keys under the `b'o'` domain.

use anydb_spi_obj::{
  S3_CLEANUP_KIND_BUCKET, S3_OBJ_CLEANUP_PENDING, S3_OBJ_PREFIX, s3_cleanup_bucket_key,
};
use ordkey::{KeyCursor, KeyEncoder, bytes_prefix_bounds, prefix_end};

use crate::error::{Error, Result};

/// Top-level object metadata domain prefix.
pub const OBJ_PREFIX: u8 = S3_OBJ_PREFIX;
/// Exclusive upper bound of the object metadata domain.
pub const OBJ_UPPER: u8 = b'p';

/// `ObjectCurrent` subdomain: `(bucket_id, object_key)`.
pub const OBJ_OBJECT_CURRENT: u8 = 0x10;
/// `ObjectVersion` subdomain: `(bucket_id, object_key, hlc, seq)`.
pub const OBJ_OBJECT_VERSION: u8 = 0x11;
/// `PackBackRef` subdomain: `(bucket_id, pack_id, blob_id)`.
pub const OBJ_PACK_BACKREF: u8 = 0x23;
/// Global `PackCatalog` subdomain: `(pack_id)`.
pub const OBJ_PACK_CATALOG: u8 = 0x24;
/// Gateway KV `b'o'` subdomain for per-object extended metadata (`(bucket_id, key)`).
pub const OBJ_EXTRA_META: u8 = 0x30;
/// Gateway KV `b'o'` subdomain for active multipart uploads (`(bucket_id, upload_id)`).
pub const OBJ_MP_UPLOAD: u8 = 0x31;
/// Gateway KV `b'o'` subdomain for uploaded multipart parts (`(bucket_id, upload_id, part_num)`).
pub const OBJ_MP_PART: u8 = 0x32;
/// Gateway KV `b'o'` subdomain for shared blob reference counts (`blob_id`).
pub const OBJ_BLOB_ENTRY: u8 = 0x33;
/// Gateway KV `b'o'` subdomain for bucket-level protocol configurations (`(bucket_id, kind)`).
pub const OBJ_BUCKET_CFG: u8 = 0x34;
/// Gateway KV `b'o'` subdomain for per-version object metadata (`(bucket_id, key, version_id)`).
pub const OBJ_VERSION_META: u8 = 0x35;
/// Gateway KV `b'o'` subdomain for latest-first version listing summaries (`(bucket_id, key, hlc_desc, seq_desc)`).
pub const OBJ_VERSION_LIST: u8 = 0x36;
/// Gateway KV `b'o'` subdomain for key-ordered multipart upload listings (`(bucket_id, key, upload_id)`).
pub const OBJ_MP_UPLOAD_INDEX: u8 = 0x37;
/// Gateway KV `b'o'` subdomain for post-commit idempotent cleanup markers (`upload` or `bucket`).
pub const OBJ_CLEANUP_PENDING: u8 = S3_OBJ_CLEANUP_PENDING;
/// Gateway KV `b'o'` subdomain for bucket-to-tenant CORS preflight routing (`(bucket, tenant_id)`).
pub const OBJ_CORS_ROUTE: u8 = 0x39;
/// Gateway KV `b'o'` subdomain for bucket-to-tenant notification routing (`(bucket, tenant_id)`).
pub const OBJ_NOTIFY_ROUTE: u8 = 0x3A;
/// Gateway KV `b'o'` subdomain for persistent write intents keyed by `ScopedBlobCoord`.
pub const OBJ_WRITE_INTENT: u8 = 0x3B;
/// Gateway KV `b'o'` subdomain for per-bucket quota lease records (`(bucket_id, incarnation)`).
pub const OBJ_QUOTA_LEASE: u8 = 0x3C;
/// Gateway KV `b'o'` subdomain for packed blob object references
/// (`(pack_id, blob_id, bucket_id, version_seq, key)`).
pub const OBJ_PACK_OBJ_REF: u8 = 0x3D;

const BUCKET_LIFECYCLE_LOCK_KIND: u8 = 0xFF;
const CLEANUP_KIND_UPLOAD: u8 = 0;
const CLEANUP_KIND_BUCKET: u8 = S3_CLEANUP_KIND_BUCKET;

/// Half-open encoded key bounds `(start, end)`.
pub type ObjKeyBounds = (Vec<u8>, Vec<u8>);

/// Decoded object metadata key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjKey {
  /// Current object version pointer.
  ObjectCurrent {
    /// Owning bucket id.
    bucket_id: u64,
    /// Logical object key.
    key: String,
  },
  /// Latest-first immutable object version row.
  ObjectVersion {
    /// Owning bucket id.
    bucket_id: u64,
    /// Logical object key.
    key: String,
    /// HLC physical milliseconds.
    hlc_physical_ms: u64,
    /// HLC logical counter.
    hlc_logical: u32,
    /// Monotonic per-object sequence.
    seq: u64,
  },
  /// Reverse pointer from a packed blob to its live object row.
  PackBackRef {
    /// Owning bucket id.
    bucket_id: u64,
    /// Pack volume id.
    pack_id: u64,
    /// Blob id inside the pack.
    blob_id: u64,
  },
  /// Global live-byte catalogue row of one pack volume.
  PackCatalog {
    /// Pack volume id.
    pack_id: u64,
  },
}

fn head(sub: u8) -> Vec<u8> {
  vec![OBJ_PREFIX, sub]
}

/// Encodes an `ObjectCurrent` key.
#[must_use]
pub fn object_current_key(bucket_id: u64, key: &str) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_OBJECT_CURRENT))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .finish()
}

/// Encodes a latest-first `ObjectVersion` key using descending HLC and sequence.
#[must_use]
pub fn object_version_key(
  bucket_id: u64,
  key: &str,
  hlc_physical_ms: u64,
  hlc_logical: u32,
  seq: u64,
) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_OBJECT_VERSION))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .u64_desc(hlc_physical_ms)
    .u32_desc(hlc_logical)
    .u64_desc(seq)
    .finish()
}

/// Encodes a `PackBackRef` key.
#[must_use]
pub fn pack_backref_key(bucket_id: u64, pack_id: u64, blob_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_PACK_BACKREF))
    .u64(bucket_id)
    .u64(pack_id)
    .u64(blob_id)
    .finish()
}

/// Encodes a global `PackCatalog` key.
#[must_use]
pub fn pack_catalog_key(pack_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_PACK_CATALOG))
    .u64(pack_id)
    .finish()
}

/// Half-open bounds covering every `PackCatalog` row.
#[must_use]
pub fn pack_catalog_range() -> ObjKeyBounds {
  let start = head(OBJ_PACK_CATALOG);
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Half-open bounds covering `PackBackRef` rows of `(bucket_id, pack_id)`.
#[must_use]
pub fn pack_backref_pack_range(bucket_id: u64, pack_id: u64) -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(OBJ_PACK_BACKREF))
    .u64(bucket_id)
    .u64(pack_id)
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Decodes one object metadata key, rejecting invalid prefixes and trailing bytes.
pub fn decode_obj_key(raw: &[u8]) -> Result<ObjKey> {
  let Some(header) = raw.get(..2) else {
    return Err(Error::InvalidKey);
  };
  if header[0] != OBJ_PREFIX {
    return Err(Error::InvalidKey);
  }
  let sub = header[1];
  let mut cursor = KeyCursor::new(&raw[2..]);
  let decoded = match sub {
    OBJ_OBJECT_CURRENT => ObjKey::ObjectCurrent {
      bucket_id: cursor.u64().map_err(|_| Error::Decode)?,
      key: String::from_utf8(cursor.bytes().map_err(|_| Error::Decode)?)
        .map_err(|_| Error::Decode)?,
    },
    OBJ_OBJECT_VERSION => ObjKey::ObjectVersion {
      bucket_id: cursor.u64().map_err(|_| Error::Decode)?,
      key: String::from_utf8(cursor.bytes().map_err(|_| Error::Decode)?)
        .map_err(|_| Error::Decode)?,
      hlc_physical_ms: cursor.u64_desc().map_err(|_| Error::Decode)?,
      hlc_logical: cursor.u32_desc().map_err(|_| Error::Decode)?,
      seq: cursor.u64_desc().map_err(|_| Error::Decode)?,
    },
    OBJ_PACK_BACKREF => ObjKey::PackBackRef {
      bucket_id: cursor.u64().map_err(|_| Error::Decode)?,
      pack_id: cursor.u64().map_err(|_| Error::Decode)?,
      blob_id: cursor.u64().map_err(|_| Error::Decode)?,
    },
    OBJ_PACK_CATALOG => ObjKey::PackCatalog {
      pack_id: cursor.u64().map_err(|_| Error::Decode)?,
    },
    _ => return Err(Error::InvalidKey),
  };
  cursor.finish().map_err(|_| Error::Decode)?;
  Ok(decoded)
}

/// Half-open bounds covering all current objects of one bucket.
#[must_use]
pub fn bucket_object_range(bucket_id: u64) -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(OBJ_OBJECT_CURRENT))
    .u64(bucket_id)
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Computes the `O(log N)` jump bounds for a logical object prefix inside a bucket.
#[must_use]
pub fn object_prefix_bounds(bucket_id: u64, prefix: &str) -> Option<ObjKeyBounds> {
  let prefix_head = KeyEncoder::from_sink(head(OBJ_OBJECT_CURRENT))
    .u64(bucket_id)
    .finish();
  bytes_prefix_bounds(&prefix_head, prefix.as_bytes())
}

/// Encodes post-commit idempotent upload-parts cleanup marker `(bucket_id, upload_id)`.
#[must_use]
pub fn cleanup_upload_key(bucket_id: u64, upload_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_UPLOAD])
    .u64(bucket_id)
    .u64(upload_id)
    .finish()
}

/// Encodes post-retire idempotent bucket cleanup marker `(bucket_id)`.
#[must_use]
pub fn cleanup_bucket_key(bucket_id: u64) -> Vec<u8> {
  s3_cleanup_bucket_key(bucket_id)
}

/// Half-open bounds covering pending post-commit upload cleanup markers of `bucket_id`.
#[must_use]
pub fn cleanup_upload_bucket_range(bucket_id: u64) -> (Vec<u8>, Vec<u8>) {
  let start = KeyEncoder::from_sink(vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_UPLOAD])
    .u64(bucket_id)
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Half-open bounds covering all pending post-commit upload cleanup markers.
#[must_use]
pub fn cleanup_upload_all_range() -> (Vec<u8>, Vec<u8>) {
  let start = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_UPLOAD];
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Half-open bounds covering all pending retired-bucket cleanup markers.
#[must_use]
pub fn cleanup_bucket_all_range() -> (Vec<u8>, Vec<u8>) {
  let start = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_BUCKET];
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Decodes `(bucket_id, upload_id)` from a pending upload cleanup marker key.
#[must_use]
pub fn decode_cleanup_upload_key(raw: &[u8]) -> Option<(u64, u64)> {
  if raw.len() < 3
    || raw[0] != OBJ_PREFIX
    || raw[1] != OBJ_CLEANUP_PENDING
    || raw[2] != CLEANUP_KIND_UPLOAD
  {
    return None;
  }
  let mut cur = KeyCursor::new(&raw[3..]);
  let bucket_id = cur.u64().ok()?;
  let uid = cur.u64().ok()?;
  cur.finish().ok()?;
  Some((bucket_id, uid))
}

/// Decodes `bucket_id` from a pending retired-bucket cleanup marker key.
#[must_use]
pub fn decode_cleanup_bucket_key(raw: &[u8]) -> Option<u64> {
  if raw.len() < 3
    || raw[0] != OBJ_PREFIX
    || raw[1] != OBJ_CLEANUP_PENDING
    || raw[2] != CLEANUP_KIND_BUCKET
  {
    return None;
  }
  let mut cur = KeyCursor::new(&raw[3..]);
  let bucket_id = cur.u64().ok()?;
  cur.finish().ok()?;
  Some(bucket_id)
}

fn bucket_sub_range(kind: u8, bucket_id: u64) -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(kind)).u64(bucket_id).finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Encodes `ObjectExtraMeta` key.
#[must_use]
pub fn extra_meta_key(bucket_id: u64, key: &str) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_EXTRA_META))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .finish()
}

/// Half-open bounds covering all `ObjectExtraMeta` rows of `bucket_id`.
#[must_use]
pub fn extra_meta_bucket_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_EXTRA_META, bucket_id)
}

/// Encodes `MultipartUploadRecord` key.
#[must_use]
pub fn mp_upload_key(bucket_id: u64, upload_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_MP_UPLOAD))
    .u64(bucket_id)
    .u64(upload_id)
    .finish()
}

/// All part records of the retiring bucket, including uploads without a header.
#[must_use]
pub fn mp_part_bucket_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_MP_PART, bucket_id)
}

/// Half-open bounds covering all active multipart uploads of `bucket_id`.
#[must_use]
pub fn mp_upload_bucket_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_MP_UPLOAD, bucket_id)
}

/// Encodes key-ordered multipart upload index key (`(bucket_id, key, upload_id)`).
#[must_use]
pub fn mp_upload_index_key(bucket_id: u64, key: &str, upload_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_MP_UPLOAD_INDEX))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .u64(upload_id)
    .finish()
}

/// Half-open bounds covering all `OBJ_MP_UPLOAD_INDEX` rows of `bucket_id`.
#[must_use]
pub fn mp_upload_index_bucket_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_MP_UPLOAD_INDEX, bucket_id)
}

/// Half-open bounds covering `OBJ_MP_UPLOAD_INDEX` rows for `(bucket_id, prefix*)`.
#[must_use]
pub fn mp_upload_index_prefix_bounds(bucket_id: u64, prefix: &str) -> Option<ObjKeyBounds> {
  let start = KeyEncoder::from_sink(head(OBJ_MP_UPLOAD_INDEX))
    .u64(bucket_id)
    .finish();
  bytes_prefix_bounds(&start, prefix.as_bytes())
}

/// Encodes the lower scan bound for `(bucket_id, key)` inside `OBJ_MP_UPLOAD_INDEX`.
#[must_use]
pub fn mp_upload_index_key_start(bucket_id: u64, key: &str) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_MP_UPLOAD_INDEX))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .finish()
}

/// Encodes the exclusive upper scan bound for `(bucket_id, key)` inside `OBJ_MP_UPLOAD_INDEX`.
#[must_use]
pub fn mp_upload_index_key_end(bucket_id: u64, key: &str) -> Vec<u8> {
  prefix_end(&mp_upload_index_key_start(bucket_id, key)).unwrap_or_else(|| vec![OBJ_UPPER])
}

/// Decodes `(bucket_id, key, upload_id)` from an `OBJ_MP_UPLOAD_INDEX` key.
#[must_use]
pub fn decode_mp_upload_index_key(raw: &[u8]) -> Option<(u64, String, u64)> {
  if raw.len() < 2 || raw[0] != OBJ_PREFIX || raw[1] != OBJ_MP_UPLOAD_INDEX {
    return None;
  }
  let mut cur = KeyCursor::new(&raw[2..]);
  let bucket_id = cur.u64().ok()?;
  let key = String::from_utf8(cur.bytes().ok()?).ok()?;
  let upload_id = cur.u64().ok()?;
  cur.finish().ok()?;
  Some((bucket_id, key, upload_id))
}

/// Encodes `MultipartPartRecord` key.
#[must_use]
pub fn mp_part_key(bucket_id: u64, upload_id: u64, part_number: u32) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_MP_PART))
    .u64(bucket_id)
    .u64(upload_id)
    .u32(part_number)
    .finish()
}

/// Half-open bounds covering all parts of `(bucket_id, upload_id)`.
#[must_use]
pub fn mp_part_range(bucket_id: u64, upload_id: u64) -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(OBJ_MP_PART))
    .u64(bucket_id)
    .u64(upload_id)
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Decodes part number from a `MultipartPartRecord` key.
#[must_use]
pub fn decode_mp_part_num(raw: &[u8]) -> Option<u32> {
  if raw.len() < 2 || raw[0] != OBJ_PREFIX || raw[1] != OBJ_MP_PART {
    return None;
  }
  let mut cur = KeyCursor::new(&raw[2..]);
  let _ = cur.u64().ok()?;
  let _ = cur.u64().ok()?;
  let part_num = cur.u32().ok()?;
  cur.finish().ok()?;
  Some(part_num)
}

/// Encodes `BlobEntry` key.
#[must_use]
pub fn blob_entry_key(blob_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_BLOB_ENTRY))
    .u64(blob_id)
    .finish()
}

/// Encodes a bucket configuration key under `OBJ_BUCKET_CFG`.
#[must_use]
pub fn bucket_cfg_key(bucket_id: u64, kind: u8) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_BUCKET_CFG))
    .u64(bucket_id)
    .u8(kind)
    .finish()
}

/// Encodes the bucket lifecycle lock key serializing `DELETE /{bucket}` against concurrent writes.
#[must_use]
pub fn bucket_lifecycle_lock_key(bucket_id: u64) -> Vec<u8> {
  bucket_cfg_key(bucket_id, BUCKET_LIFECYCLE_LOCK_KIND)
}

/// Half-open bounds covering all bucket configuration rows of `bucket_id`.
#[must_use]
pub fn bucket_cfg_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_BUCKET_CFG, bucket_id)
}

/// Encodes a per-bucket quota lease key (`(bucket_id, incarnation)`).
#[must_use]
pub fn quota_lease_key(bucket_id: u64, incarnation: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_QUOTA_LEASE))
    .u64(bucket_id)
    .u64(incarnation)
    .finish()
}

/// Half-open bounds covering all quota lease rows of `bucket_id`.
#[must_use]
pub fn quota_lease_bucket_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_QUOTA_LEASE, bucket_id)
}

/// Encodes an `ObjectVersionMeta` key.
#[must_use]
pub fn version_meta_key(bucket_id: u64, key: &str, version_id: &str) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_VERSION_META))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .bytes(version_id.as_bytes())
    .finish()
}

/// Half-open bounds covering all `ObjectVersionMeta` rows of `bucket_id`.
#[must_use]
pub fn version_meta_bucket_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_VERSION_META, bucket_id)
}

/// Encodes a latest-first `VersionListEntry` key matching `object_version_key` ordering.
#[must_use]
pub fn version_list_key(
  bucket_id: u64,
  key: &str,
  hlc_physical_ms: u64,
  hlc_logical: u32,
  seq: u64,
) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_VERSION_LIST))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .u64_desc(hlc_physical_ms)
    .u32_desc(hlc_logical)
    .u64_desc(seq)
    .finish()
}

/// Half-open bounds covering all `VersionListEntry` rows of `bucket_id`.
#[must_use]
pub fn version_list_bucket_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_VERSION_LIST, bucket_id)
}

/// Half-open bounds covering all `VersionListEntry` rows for `(bucket_id, key)`, latest first.
#[must_use]
pub fn version_list_object_range(bucket_id: u64, key: &str) -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(OBJ_VERSION_LIST))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Half-open bounds covering `VersionListEntry` rows of `(bucket_id, prefix*)`.
#[must_use]
pub fn version_list_prefix_bounds(bucket_id: u64, prefix: &str) -> Option<ObjKeyBounds> {
  let start = KeyEncoder::from_sink(head(OBJ_VERSION_LIST))
    .u64(bucket_id)
    .finish();
  bytes_prefix_bounds(&start, prefix.as_bytes())
}

/// Decodes `(bucket_id, key)` from a `VersionListEntry` key.
#[must_use]
pub fn decode_version_list_key(raw: &[u8]) -> Option<(u64, String)> {
  let (bucket_id, key, ..) = decode_version_list_parts(raw)?;
  Some((bucket_id, key))
}

/// Decodes `(bucket_id, key, hlc_ms, hlc_logical, seq)` from a `VersionListEntry` key.
#[must_use]
pub fn decode_version_list_parts(raw: &[u8]) -> Option<(u64, String, u64, u32, u64)> {
  if raw.len() < 2 || raw[0] != OBJ_PREFIX || raw[1] != OBJ_VERSION_LIST {
    return None;
  }
  let mut cur = KeyCursor::new(&raw[2..]);
  let bucket_id = cur.u64().ok()?;
  let key = String::from_utf8(cur.bytes().ok()?).ok()?;
  let hlc_ms = cur.u64_desc().ok()?;
  let hlc_logical = cur.u32_desc().ok()?;
  let seq = cur.u64_desc().ok()?;
  cur.finish().ok()?;
  Some((bucket_id, key, hlc_ms, hlc_logical, seq))
}

/// Half-open bounds covering all `ObjectVersionRecord` rows for `(bucket_id, key)`, latest first.
#[must_use]
pub fn object_version_range(bucket_id: u64, key: &str) -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(OBJ_OBJECT_VERSION))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Half-open bounds covering all `ObjectVersionRecord` rows of `bucket_id`.
#[must_use]
pub fn object_version_bucket_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_OBJECT_VERSION, bucket_id)
}

/// Half-open bounds covering all `PackBackRef` rows of `bucket_id`.
#[must_use]
pub fn pack_backref_bucket_range(bucket_id: u64) -> ObjKeyBounds {
  bucket_sub_range(OBJ_PACK_BACKREF, bucket_id)
}

/// Encodes a packed blob object reference key `(pack_id, blob_id, bucket_id, version_seq, key)`.
#[must_use]
pub fn pack_obj_ref_key(
  pack_id: u64,
  blob_id: u64,
  bucket_id: u64,
  version_seq: u64,
  key: &str,
) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_PACK_OBJ_REF))
    .u64(pack_id)
    .u64(blob_id)
    .u64(bucket_id)
    .u64(version_seq)
    .bytes(key.as_bytes())
    .finish()
}

/// Half-open bounds covering every packed blob object reference of `pack_id`.
#[must_use]
pub fn pack_obj_ref_pack_range(pack_id: u64) -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(OBJ_PACK_OBJ_REF))
    .u64(pack_id)
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Half-open bounds covering `(pack_id, blob_id, bucket_id)` object references.
#[must_use]
pub fn pack_obj_ref_bucket_blob_range(pack_id: u64, blob_id: u64, bucket_id: u64) -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(OBJ_PACK_OBJ_REF))
    .u64(pack_id)
    .u64(blob_id)
    .u64(bucket_id)
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Decodes `(pack_id, blob_id, bucket_id, version_seq, key)` from a packed object reference key.
#[must_use]
pub fn decode_pack_obj_ref_key(raw: &[u8]) -> Option<(u64, u64, u64, u64, String)> {
  if raw.len() < 2 || raw[0] != OBJ_PREFIX || raw[1] != OBJ_PACK_OBJ_REF {
    return None;
  }
  let mut cur = KeyCursor::new(&raw[2..]);
  let pack_id = cur.u64().ok()?;
  let blob_id = cur.u64().ok()?;
  let bucket_id = cur.u64().ok()?;
  let version_seq = cur.u64().ok()?;
  let key = String::from_utf8(cur.bytes().ok()?).ok()?;
  cur.finish().ok()?;
  Some((pack_id, blob_id, bucket_id, version_seq, key))
}

/// Encodes a CORS preflight bucket-to-tenant route key (`(bucket, tenant_id)`).
#[must_use]
pub fn cors_route_key(bucket: &str, tenant_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_CORS_ROUTE))
    .bytes(bucket.as_bytes())
    .u64(tenant_id)
    .finish()
}

/// Half-open bounds covering all `OBJ_CORS_ROUTE` entries for `bucket`.
#[must_use]
pub fn cors_route_bucket_range(bucket: &str) -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(OBJ_CORS_ROUTE))
    .bytes(bucket.as_bytes())
    .finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

/// Decodes `tenant_id` from an `OBJ_CORS_ROUTE` key.
#[must_use]
pub fn decode_cors_route_tenant(raw: &[u8]) -> Option<u64> {
  if raw.len() < 2 || raw[0] != OBJ_PREFIX || raw[1] != OBJ_CORS_ROUTE {
    return None;
  }
  let mut cur = KeyCursor::new(&raw[2..]);
  let _ = cur.bytes().ok()?;
  let tid = cur.u64().ok()?;
  cur.finish().ok()?;
  Some(tid)
}

/// Encodes a bucket notification reverse route key (`(bucket, tenant_id)`).
#[must_use]
pub fn notify_route_key(bucket: &str, tenant_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_NOTIFY_ROUTE))
    .bytes(bucket.as_bytes())
    .u64(tenant_id)
    .finish()
}

/// Encodes a persistent write-intent key under `OBJ_WRITE_INTENT`.
#[must_use]
pub fn write_intent_parts_key(
  tenant_id: u64,
  bucket_id: u64,
  kind: u8,
  key_hash: &[u8; 16],
  ver: u64,
) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_WRITE_INTENT))
    .u64(tenant_id)
    .u64(bucket_id)
    .u8(kind)
    .bytes(key_hash)
    .u64(ver)
    .finish()
}

/// Half-open bounds covering all persistent write-intent entries.
#[must_use]
pub fn write_intent_range() -> ObjKeyBounds {
  let start = KeyEncoder::from_sink(head(OBJ_WRITE_INTENT)).finish();
  let end = prefix_end(&start).unwrap_or_else(|| vec![OBJ_UPPER]);
  (start, end)
}

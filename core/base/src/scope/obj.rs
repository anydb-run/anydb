//! Object metadata keyspace under the disjoint top-level `b'o'` domain.
//!
//! SQL lives under `b't'` and Valkey under `b'v'`; object metadata occupies
//! `[b'o', b'p')`. Every composite key uses `ordkey` tuple encoding so bucket
//! and object listings preserve unsigned lexicographical order without
//! heuristics.

use ordkey::{KeyCursor, KeyEncoder, bytes_prefix_bounds};

use crate::{
  error::{Error, Result},
  key::KeyRange,
};

/// Top-level object metadata domain prefix.
pub const OBJ_PREFIX: u8 = b'o';
/// Exclusive upper bound of the object metadata domain.
pub const OBJ_UPPER: u8 = b'p';

/// `BucketByName` subdomain: `(org_id, namespace, bucket_name)`.
pub const OBJ_BUCKET_BY_NAME: u8 = 0x01;
/// `BucketById` subdomain: `(bucket_id, incarnation)`.
pub const OBJ_BUCKET_BY_ID: u8 = 0x02;
/// `BucketConfig` subdomain: `bucket_id`.
pub const OBJ_BUCKET_CONFIG: u8 = 0x03;
/// `ObjectCurrent` subdomain: `(bucket_id, object_key)`.
pub const OBJ_OBJECT_CURRENT: u8 = 0x10;
/// `ObjectVersion` subdomain: `(bucket_id, object_key, hlc, seq)`.
pub const OBJ_OBJECT_VERSION: u8 = 0x11;
/// `MultipartSession` subdomain: `(bucket_id, upload_id)`.
pub const OBJ_MULTIPART_SESSION: u8 = 0x12;
/// `MultipartPart` subdomain: `(bucket_id, upload_id, part_no)`.
pub const OBJ_MULTIPART_PART: u8 = 0x13;
/// `BlobRef` subdomain: `blob_id`.
pub const OBJ_BLOB_REF: u8 = 0x20;
/// `PackCatalog` subdomain: `(bucket_id, pack_id)`.
pub const OBJ_PACK_CATALOG: u8 = 0x21;
/// `LifecycleExpire` subdomain: `(bucket_id, expire_ms, object_key)`.
pub const OBJ_LIFECYCLE_EXPIRE: u8 = 0x22;
/// `PackBackRef` subdomain: `(bucket_id, pack_id, blob_id)`.
pub const OBJ_PACK_BACKREF: u8 = 0x23;

/// Half-open encoded key bounds `(start, end)`.
pub type ObjKeyBounds = (Vec<u8>, Vec<u8>);

/// Decoded object metadata key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjKey {
  /// Global bucket name lookup key.
  BucketByName {
    org_id: u64,
    namespace: String,
    bucket_name: String,
  },
  /// Bucket incarnation guard keyed by global database id.
  BucketById { bucket_id: u64, incarnation: u64 },
  /// Hot bucket configuration row key.
  BucketConfig { bucket_id: u64 },
  /// Current object version pointer.
  ObjectCurrent { bucket_id: u64, key: String },
  /// Latest-first immutable object version row.
  ObjectVersion {
    bucket_id: u64,
    key: String,
    hlc_physical_ms: u64,
    hlc_logical: u32,
    seq: u64,
  },
  /// Multipart upload session row.
  MultipartSession { bucket_id: u64, upload_id: String },
  /// Multipart uploaded part row.
  MultipartPart {
    bucket_id: u64,
    upload_id: String,
    part_no: u32,
  },
  /// Blob reference count row.
  BlobRef { blob_id: u64 },
  /// Pack catalogue row.
  PackCatalog { bucket_id: u64, pack_id: u64 },
  /// Lifecycle expiry queue row ordered by timestamp.
  LifecycleExpire {
    bucket_id: u64,
    expire_ms: u64,
    key: String,
  },
  /// Reverse pointer from a packed blob to its live object row.
  PackBackRef {
    bucket_id: u64,
    pack_id: u64,
    blob_id: u64,
  },
}

fn head(sub: u8) -> Vec<u8> {
  vec![OBJ_PREFIX, sub]
}

fn require_obj_key(raw: &[u8], sub: u8) -> Result<&[u8]> {
  let Some(head) = raw.get(..2) else {
    return Err(Error::Scope("object key too short"));
  };
  if head[0] != OBJ_PREFIX {
    return Err(Error::Scope("key outside object domain"));
  }
  if head[1] != sub {
    return Err(Error::Scope("unexpected object subdomain"));
  }
  Ok(&raw[2..])
}

fn cursor_err(_: ordkey::Error) -> Error {
  Error::Scope("malformed ordkey object metadata key")
}

/// Encodes a `BucketByName` key.
pub fn bucket_by_name_key(org_id: u64, namespace: &str, bucket_name: &str) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_BUCKET_BY_NAME))
    .u64(org_id)
    .bytes(namespace.as_bytes())
    .bytes(bucket_name.as_bytes())
    .finish()
}

/// Encodes a `BucketById` key.
pub fn bucket_by_id_key(bucket_id: u64, incarnation: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_BUCKET_BY_ID))
    .u64(bucket_id)
    .u64(incarnation)
    .finish()
}

/// Encodes a `BucketConfig` key.
pub fn bucket_config_key(bucket_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_BUCKET_CONFIG))
    .u64(bucket_id)
    .finish()
}

/// Encodes an `ObjectCurrent` key.
pub fn object_current_key(bucket_id: u64, key: &str) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_OBJECT_CURRENT))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .finish()
}

/// Encodes a latest-first `ObjectVersion` key using descending HLC and sequence.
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

/// Encodes a `MultipartSession` key.
pub fn multipart_session_key(bucket_id: u64, upload_id: &str) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_MULTIPART_SESSION))
    .u64(bucket_id)
    .bytes(upload_id.as_bytes())
    .finish()
}

/// Encodes a `MultipartPart` key.
pub fn multipart_part_key(bucket_id: u64, upload_id: &str, part_no: u32) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_MULTIPART_PART))
    .u64(bucket_id)
    .bytes(upload_id.as_bytes())
    .u32(part_no)
    .finish()
}

/// Encodes a `BlobRef` key.
pub fn blob_ref_key(blob_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_BLOB_REF))
    .u64(blob_id)
    .finish()
}

/// Encodes a `PackCatalog` key.
pub fn pack_catalog_key(bucket_id: u64, pack_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_PACK_CATALOG))
    .u64(bucket_id)
    .u64(pack_id)
    .finish()
}

/// Encodes a `LifecycleExpire` key ordered by expiry timestamp then key bytes.
pub fn lifecycle_expire_key(bucket_id: u64, expire_ms: u64, key: &str) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_LIFECYCLE_EXPIRE))
    .u64(bucket_id)
    .u64(expire_ms)
    .bytes(key.as_bytes())
    .finish()
}

/// Encodes a `PackBackRef` key.
pub fn pack_backref_key(bucket_id: u64, pack_id: u64, blob_id: u64) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_PACK_BACKREF))
    .u64(bucket_id)
    .u64(pack_id)
    .u64(blob_id)
    .finish()
}

/// Decodes one object metadata key, rejecting invalid prefixes and trailing bytes.
pub fn decode_obj_key(raw: &[u8]) -> Result<ObjKey> {
  let Some(sub) = raw.get(1).copied() else {
    return Err(Error::Scope("object key too short"));
  };
  let body = require_obj_key(raw, sub)?;
  let mut cursor = KeyCursor::new(body);
  let key = match sub {
    OBJ_BUCKET_BY_NAME => ObjKey::BucketByName {
      org_id: cursor.u64().map_err(cursor_err)?,
      namespace: String::from_utf8(cursor.bytes().map_err(cursor_err)?)
        .map_err(|_| Error::Scope("non-utf8 namespace"))?,
      bucket_name: String::from_utf8(cursor.bytes().map_err(cursor_err)?)
        .map_err(|_| Error::Scope("non-utf8 bucket name"))?,
    },
    OBJ_BUCKET_BY_ID => ObjKey::BucketById {
      bucket_id: cursor.u64().map_err(cursor_err)?,
      incarnation: cursor.u64().map_err(cursor_err)?,
    },
    OBJ_BUCKET_CONFIG => ObjKey::BucketConfig {
      bucket_id: cursor.u64().map_err(cursor_err)?,
    },
    OBJ_OBJECT_CURRENT => ObjKey::ObjectCurrent {
      bucket_id: cursor.u64().map_err(cursor_err)?,
      key: String::from_utf8(cursor.bytes().map_err(cursor_err)?)
        .map_err(|_| Error::Scope("non-utf8 object key"))?,
    },
    OBJ_OBJECT_VERSION => ObjKey::ObjectVersion {
      bucket_id: cursor.u64().map_err(cursor_err)?,
      key: String::from_utf8(cursor.bytes().map_err(cursor_err)?)
        .map_err(|_| Error::Scope("non-utf8 object key"))?,
      hlc_physical_ms: cursor.u64_desc().map_err(cursor_err)?,
      hlc_logical: cursor.u32_desc().map_err(cursor_err)?,
      seq: cursor.u64_desc().map_err(cursor_err)?,
    },
    OBJ_MULTIPART_SESSION => ObjKey::MultipartSession {
      bucket_id: cursor.u64().map_err(cursor_err)?,
      upload_id: String::from_utf8(cursor.bytes().map_err(cursor_err)?)
        .map_err(|_| Error::Scope("non-utf8 upload id"))?,
    },
    OBJ_MULTIPART_PART => ObjKey::MultipartPart {
      bucket_id: cursor.u64().map_err(cursor_err)?,
      upload_id: String::from_utf8(cursor.bytes().map_err(cursor_err)?)
        .map_err(|_| Error::Scope("non-utf8 upload id"))?,
      part_no: cursor.u32().map_err(cursor_err)?,
    },
    OBJ_BLOB_REF => ObjKey::BlobRef {
      blob_id: cursor.u64().map_err(cursor_err)?,
    },
    OBJ_PACK_CATALOG => ObjKey::PackCatalog {
      bucket_id: cursor.u64().map_err(cursor_err)?,
      pack_id: cursor.u64().map_err(cursor_err)?,
    },
    OBJ_LIFECYCLE_EXPIRE => ObjKey::LifecycleExpire {
      bucket_id: cursor.u64().map_err(cursor_err)?,
      expire_ms: cursor.u64().map_err(cursor_err)?,
      key: String::from_utf8(cursor.bytes().map_err(cursor_err)?)
        .map_err(|_| Error::Scope("non-utf8 lifecycle key"))?,
    },
    OBJ_PACK_BACKREF => ObjKey::PackBackRef {
      bucket_id: cursor.u64().map_err(cursor_err)?,
      pack_id: cursor.u64().map_err(cursor_err)?,
      blob_id: cursor.u64().map_err(cursor_err)?,
    },
    _ => return Err(Error::Scope("unknown object subdomain")),
  };
  cursor.finish().map_err(cursor_err)?;
  Ok(key)
}

/// Half-open range covering every key in one subdomain.
pub fn obj_sub_range(sub: u8) -> KeyRange {
  KeyRange::prefix_range(&[OBJ_PREFIX, sub])
}

/// Half-open range covering all current objects of one bucket.
pub fn bucket_object_range(bucket_id: u64) -> KeyRange {
  let head = KeyEncoder::from_sink(head(OBJ_OBJECT_CURRENT))
    .u64(bucket_id)
    .finish();
  KeyRange::prefix_range(&head)
}

/// Half-open range covering every version of one object, latest first.
pub fn object_version_range(bucket_id: u64, key: &str) -> KeyRange {
  let head = KeyEncoder::from_sink(head(OBJ_OBJECT_VERSION))
    .u64(bucket_id)
    .bytes(key.as_bytes())
    .finish();
  KeyRange::prefix_range(&head)
}

/// Computes the `O(log N)` jump bounds for a logical object prefix inside a bucket.
pub fn object_prefix_bounds(bucket_id: u64, prefix: &str) -> Option<ObjKeyBounds> {
  let head = KeyEncoder::from_sink(head(OBJ_OBJECT_CURRENT))
    .u64(bucket_id)
    .finish();
  bytes_prefix_bounds(&head, prefix.as_bytes())
}

/// Returns the `ObjectCurrent` key's logical object name after validating its bucket.
pub fn decode_current_owner(raw: &[u8], bucket_id: u64) -> Result<String> {
  match decode_obj_key(raw)? {
    ObjKey::ObjectCurrent {
      bucket_id: found,
      key,
    } if found == bucket_id => Ok(key),
    _ => Err(Error::Scope("key does not belong to requested bucket")),
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn object_domain_is_disjoint_and_roundtrips() {
    const {
      assert!(OBJ_PREFIX == b'o');
      assert!(OBJ_PREFIX < OBJ_UPPER);
      assert!(OBJ_UPPER <= b'p');
    }
    let key_li = [
      bucket_by_name_key(7, "ns", "logs"),
      bucket_by_id_key(11, 3),
      bucket_config_key(11),
      object_current_key(11, "a/b/c.txt"),
      object_version_key(11, "a/b/c.txt", 99, 2, 5),
      multipart_session_key(11, "up-1"),
      multipart_part_key(11, "up-1", 9),
      blob_ref_key(55),
      pack_catalog_key(11, 3),
      lifecycle_expire_key(11, 1_700_000_000_000, "a/b/c.txt"),
      pack_backref_key(11, 3, 55),
    ];
    for key in key_li {
      assert_eq!(key[0], OBJ_PREFIX);
      assert!(decode_obj_key(&key).is_ok(), "{key:?}");
    }
    assert!(decode_obj_key(b"t\x01").is_err());
    assert!(decode_obj_key(&[OBJ_PREFIX, OBJ_BUCKET_CONFIG, 0]).is_err());
    let latest = object_version_key(11, "obj", 100, 0, 2);
    let older = object_version_key(11, "obj", 100, 0, 1);
    let oldest = object_version_key(11, "obj", 99, 9, 99);
    assert!(latest < older && older < oldest);
  }
}

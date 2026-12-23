//! Order-preserving object metadata keys under the `b'o'` domain.

use ordkey::{KeyCursor, KeyEncoder, bytes_prefix_bounds, prefix_end};

use crate::error::{Error, Result};

/// Top-level object metadata domain prefix.
pub const OBJ_PREFIX: u8 = b'o';
/// Exclusive upper bound of the object metadata domain.
pub const OBJ_UPPER: u8 = b'p';

/// `ObjectCurrent` subdomain: `(bucket_id, object_key)`.
pub const OBJ_OBJECT_CURRENT: u8 = 0x10;
/// `ObjectVersion` subdomain: `(bucket_id, object_key, hlc, seq)`.
pub const OBJ_OBJECT_VERSION: u8 = 0x11;
/// `LifecycleExpire` subdomain: `(bucket_id, expire_ms, object_key)`.
pub const OBJ_LIFECYCLE_EXPIRE: u8 = 0x22;
/// `PackBackRef` subdomain: `(bucket_id, pack_id, blob_id)`.
pub const OBJ_PACK_BACKREF: u8 = 0x23;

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
  /// Lifecycle expiry queue row ordered by timestamp.
  LifecycleExpire {
    /// Owning bucket id.
    bucket_id: u64,
    /// Expiry timestamp.
    expire_ms: u64,
    /// Logical object key.
    key: String,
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

/// Encodes a `LifecycleExpire` key ordered by expiry timestamp then key bytes.
#[must_use]
pub fn lifecycle_expire_key(bucket_id: u64, expire_ms: u64, key: &str) -> Vec<u8> {
  KeyEncoder::from_sink(head(OBJ_LIFECYCLE_EXPIRE))
    .u64(bucket_id)
    .u64(expire_ms)
    .bytes(key.as_bytes())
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
    OBJ_LIFECYCLE_EXPIRE => ObjKey::LifecycleExpire {
      bucket_id: cursor.u64().map_err(|_| Error::Decode)?,
      expire_ms: cursor.u64().map_err(|_| Error::Decode)?,
      key: String::from_utf8(cursor.bytes().map_err(|_| Error::Decode)?)
        .map_err(|_| Error::Decode)?,
    },
    OBJ_PACK_BACKREF => ObjKey::PackBackRef {
      bucket_id: cursor.u64().map_err(|_| Error::Decode)?,
      pack_id: cursor.u64().map_err(|_| Error::Decode)?,
      blob_id: cursor.u64().map_err(|_| Error::Decode)?,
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

/// Whether `raw` falls inside the `ObjectCurrent` subdomain.
#[must_use]
pub fn is_in_sub(sub: u8, raw: &[u8]) -> bool {
  raw.starts_with(&[OBJ_PREFIX, sub])
}

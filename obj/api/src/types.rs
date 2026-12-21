//! Identifiers, keys, metadata and request modes for object storage.

use core::fmt::{Display, Formatter, Result as FmtResult};

use crate::error::{ObjErr, ObjResult};

/// Identifier of one immutable erasure-coded storage pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct PoolId(pub u32);

/// Identifier of one erasure set within a storage pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SetId(pub u32);

/// Monotonic fencing epoch used to reject writes from stale shard owners.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Epoch(pub u64);

impl Display for Epoch {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "{}", self.0)
  }
}

/// Validated relative object key using forward slashes as separators.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjKey(Box<str>);

impl ObjKey {
  /// Validates and wraps a raw object key string.
  ///
  /// Rejects empty keys, leading slashes, NUL bytes, backslashes, trailing
  /// slashes, empty segments and dot segments (`.` or `..`).
  pub fn parse(raw: &str) -> ObjResult<Self> {
    if raw.is_empty() || raw.starts_with('/') || raw.ends_with('/') {
      return Err(ObjErr::InvalidKey);
    }
    if raw.as_bytes().iter().any(|b| *b == 0 || *b == b'\\') {
      return Err(ObjErr::InvalidKey);
    }
    if raw.split('/').any(|seg| seg.is_empty() || seg == "." || seg == "..") {
      return Err(ObjErr::InvalidKey);
    }
    Ok(Self(raw.into()))
  }

  /// Borrows the validated key text.
  #[inline]
  pub fn as_str(&self) -> &str {
    &self.0
  }
}

impl Display for ObjKey {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.0)
  }
}

/// Metadata recorded for one committed object version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjMeta {
  /// Validated object key.
  pub key: ObjKey,
  /// Payload length in bytes.
  pub size_byte: u64,
  /// Deterministic content hash / version tag for cache validation.
  pub etag: u64,
  /// CRC32C checksum over the full payload.
  pub crc32c: u32,
  /// Fencing epoch that produced this version.
  pub epoch: Epoch,
  /// Monotonic object version counter assigned by the store.
  pub version: u64,
}

/// Write precondition enforced atomically by the object store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutMode {
  /// Unconditionally replaces any existing version.
  Overwrite,
  /// Succeeds only when the key does not exist yet.
  IfAbsent,
  /// Succeeds only when `epoch` is at least the fenced epoch of `scope`.
  Fence {
    /// Fencing scope identifier (for example a shard id string).
    scope: Box<str>,
    /// Epoch presented by the writer.
    epoch: Epoch,
  },
}

/// Exact half-open byte slice `[off, off + len)` requested from an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeSpec {
  /// Starting byte offset.
  pub off: u64,
  /// Number of bytes requested.
  pub len: u32,
}

impl RangeSpec {
  /// Validates `[off, off + len)` against `total` object bytes.
  ///
  /// Returns `(start, end)` offsets when the range lies inside the object.
  pub fn resolve(self, total: u64) -> ObjResult<(u64, u64)> {
    if self.len == 0 {
      return Err(ObjErr::InvalidRange);
    }
    let end = self
      .off
      .checked_add(u64::from(self.len))
      .ok_or(ObjErr::InvalidRange)?;
    if end > total {
      return Err(ObjErr::InvalidRange);
    }
    Ok((self.off, end))
  }
}

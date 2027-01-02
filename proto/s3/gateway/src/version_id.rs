//! Shared version identifier types and HTTP/XML version id formatting.

use byte_b64::{decode_url, encode_url};
use icode::{Decode, Encode};

const VERSION_ID_WIRE_V2: u8 = 2;
const VERSION_ID_RAW_LEN: usize = 1 + 8 + 4 + 8;
const VERSION_ID_B64_LEN: usize = 28;

use crate::meta_bin::{
  EX_VER_MASK, ObjectExtraMeta, VM_FLAG_DELETE_MARKER, VM_FLAG_NULL_VERSION, format_etag_bytes,
};

/// Per-version metadata pointer row enabling `versionId` reads, delete markers, and version promotion.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct ObjectVersionMeta {
  /// HLC physical ms used in `object_version_key` (also serves as `updated_ms`).
  pub hlc_ms: u64,
  /// HLC logical counter used in `object_version_key`.
  pub hlc_logical: u32,
  /// Monotonic sequence used in `object_version_key`.
  pub seq: u64,
  /// Bitflags (`VM_FLAG_DELETE_MARKER`, `VM_FLAG_NULL_VERSION`) + forward-compatible flags.
  pub flags: u8,
  /// Extended object metadata (`None` for delete markers).
  pub extra: Option<ObjectExtraMeta>,
}

impl ObjectVersionMeta {
  /// Packs delete-marker and null-version booleans into `flags`.
  #[must_use]
  pub const fn pack_flags(is_delete_marker: bool, is_null_version: bool) -> u8 {
    (if is_delete_marker {
      VM_FLAG_DELETE_MARKER
    } else {
      0
    }) | (if is_null_version {
      VM_FLAG_NULL_VERSION
    } else {
      0
    })
  }

  /// Whether this version represents a delete marker.
  #[must_use]
  pub const fn is_delete_marker(&self) -> bool {
    (self.flags & VM_FLAG_DELETE_MARKER) != 0
  }

  /// Whether this version uses `"null"` version id instead of `"v{hlc_ms}{hlc_logical}{seq}"`.
  #[must_use]
  pub const fn is_null_version(&self) -> bool {
    (self.flags & VM_FLAG_NULL_VERSION) != 0
  }

  /// Canonical [`StoredVersionId`] derived from `flags`, `hlc_ms`, `hlc_logical`, and `seq`.
  #[must_use]
  pub const fn stored_version(&self) -> StoredVersionId {
    if self.is_null_version() {
      StoredVersionId::Null
    } else {
      StoredVersionId::Assigned {
        hlc_ms: self.hlc_ms,
        hlc_logical: self.hlc_logical,
        seq: self.seq,
      }
    }
  }

  /// Takes `extra` and rehydrates version-kind flags from this row's version identity.
  #[must_use]
  pub fn take_hydrated_extra(&mut self) -> ObjectExtraMeta {
    let mut ex = self.extra.take().unwrap_or_default();
    ex.set_version_kind(self.stored_version());
    ex
  }

  /// Clears redundant version-kind bits before persistence since `hlc_ms`/`hlc_logical`/`seq`/`flags` already encode it.
  pub fn set_stripped_extra(&mut self, mut ex: ObjectExtraMeta) {
    ex.ext_flags &= !EX_VER_MASK;
    ex.hlc_logical = 0;
    self.extra = Some(ex);
  }
}

/// Compact latest-first version summary stored under `OBJ_VERSION_LIST` (`hlc_ms`/`seq`/`key` live in KV key).
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct VersionListEntry {
  /// Plaintext logical size in bytes (`0` for delete markers).
  pub size_byte: u64,
  /// Full 128-bit ETag digest bytes.
  pub etag: [u8; 16],
  /// Multipart part count (`0` for non-multipart).
  pub multipart_parts: u32,
  /// Bitflags (`VM_FLAG_DELETE_MARKER`, `VM_FLAG_NULL_VERSION`) + forward-compatible flags.
  pub flags: u8,
}

impl VersionListEntry {
  /// Packs delete-marker and null-version booleans into `flags`.
  #[must_use]
  pub const fn pack_flags(is_delete_marker: bool, is_null_version: bool) -> u8 {
    ObjectVersionMeta::pack_flags(is_delete_marker, is_null_version)
  }

  /// Whether this entry is a delete marker.
  #[must_use]
  pub const fn is_delete_marker(&self) -> bool {
    (self.flags & VM_FLAG_DELETE_MARKER) != 0
  }

  /// Whether this entry uses `"null"` instead of `format_version_id(hlc_ms, hlc_logical, seq)`.
  #[must_use]
  pub const fn is_null_version(&self) -> bool {
    (self.flags & VM_FLAG_NULL_VERSION) != 0
  }

  /// Formats the unquoted S3 ETag string.
  #[must_use]
  pub fn etag_str(&self) -> String {
    format_etag_bytes(&self.etag, self.multipart_parts)
  }

  /// Formats the S3 version identifier using `(hlc_ms, hlc_logical, seq)` decoded from the KV key.
  #[must_use]
  pub fn version_id_str(&self, hlc_ms: u64, hlc_logical: u32, seq: u64) -> String {
    format_version_id_for(self.is_null_version(), hlc_ms, hlc_logical, seq)
  }
}

/// Compact S3 version identifier persisted in binary without ASCII `"v..."` hex expansion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
#[repr(u8)]
pub enum StoredVersionId {
  /// Bucket has never enabled versioning (omits `x-amz-version-id`).
  #[default]
  Unversioned = 0,
  /// Bucket versioning is suspended (`x-amz-version-id: null`).
  Null = 1,
  /// Bucket versioning is enabled (`x-amz-version-id: v{hlc_ms:016x}{hlc_logical:08x}{seq:016x}`).
  Assigned {
    /// HLC physical millisecond timestamp.
    hlc_ms: u64,
    /// HLC logical counter.
    hlc_logical: u32,
    /// Per-object monotonic sequence.
    seq: u64,
  } = 2,
}

impl StoredVersionId {
  /// Formats `x-amz-version-id` for HTTP headers (`None` when unversioned).
  #[must_use]
  pub fn format_http(&self) -> Option<String> {
    match *self {
      Self::Unversioned => None,
      Self::Null => Some(String::from("null")),
      Self::Assigned {
        hlc_ms,
        hlc_logical,
        seq,
      } => Some(format_version_id(hlc_ms, hlc_logical, seq)),
    }
  }

  /// Formats `x-amz-version-id` for write responses (`PutObject`, `CopyObject`,
  /// `CompleteMultipartUpload`).
  ///
  /// Mirrors AWS S3 and RustFS behavior: only assigned version ids are echoed on
  /// writes, while suspended (`Null`) buckets omit the header even though reads
  /// and deletes still report `null`.
  #[must_use]
  pub fn format_write_http(&self) -> Option<String> {
    match *self {
      Self::Assigned {
        hlc_ms,
        hlc_logical,
        seq,
      } => Some(format_version_id(hlc_ms, hlc_logical, seq)),
      Self::Unversioned | Self::Null => None,
    }
  }

  /// Formats the storage version key segment (`"null"` or `"v{16hex}{8hex}{16hex}"`).
  #[must_use]
  pub fn storage_key_id(&self) -> String {
    match *self {
      Self::Unversioned | Self::Null => String::from("null"),
      Self::Assigned {
        hlc_ms,
        hlc_logical,
        seq,
      } => format_version_id(hlc_ms, hlc_logical, seq),
    }
  }
}

/// Formats a versioned v2 external S3 version id (`"v"` + unpadded 28-char URL-safe base64).
#[must_use]
pub(crate) fn format_version_id(hlc_ms: u64, hlc_logical: u32, seq: u64) -> String {
  let mut raw = [0_u8; VERSION_ID_RAW_LEN];
  raw[0] = VERSION_ID_WIRE_V2;
  raw[1..9].copy_from_slice(&hlc_ms.to_be_bytes());
  raw[9..13].copy_from_slice(&hlc_logical.to_be_bytes());
  raw[13..21].copy_from_slice(&seq.to_be_bytes());
  let mut out = String::with_capacity(1 + VERSION_ID_B64_LEN);
  out.push('v');
  out.push_str(&encode_url(&raw));
  out
}

/// Decodes a canonical v2 external S3 version id (`"v<28-b64url>"`), rejecting legacy or corrupt tokens.
#[must_use]
pub(crate) fn parse_version_id(raw: &str) -> Option<(u64, u32, u64)> {
  let body = raw.strip_prefix('v')?;
  if body.len() != VERSION_ID_B64_LEN {
    return None;
  }
  let Ok(decoded) = decode_url(body.as_bytes()) else {
    return None;
  };
  if decoded.len() != VERSION_ID_RAW_LEN || decoded[0] != VERSION_ID_WIRE_V2 {
    return None;
  }
  let mut ms_buf = [0_u8; 8];
  ms_buf.copy_from_slice(&decoded[1..9]);
  let mut log_buf = [0_u8; 4];
  log_buf.copy_from_slice(&decoded[9..13]);
  let mut seq_buf = [0_u8; 8];
  seq_buf.copy_from_slice(&decoded[13..21]);
  Some((
    u64::from_be_bytes(ms_buf),
    u32::from_be_bytes(log_buf),
    u64::from_be_bytes(seq_buf),
  ))
}

/// Formats either `"null"` or `"v{hlc_ms:016x}{hlc_logical:08x}{seq:016x}"` from `VersionListEntry` + KV key parts.
#[must_use]
pub(crate) fn format_version_id_for(
  is_null_version: bool,
  hlc_ms: u64,
  hlc_logical: u32,
  seq: u64,
) -> String {
  if is_null_version {
    String::from("null")
  } else {
    format_version_id(hlc_ms, hlc_logical, seq)
  }
}

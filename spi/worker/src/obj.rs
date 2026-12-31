//! Cloudflare R2-compatible in-process object storage binding types.
//!
//! Shared primitive types (`RangeSpec`, `PutCond`, `ObjMeta`) are reused directly
//! from `anydb_spi_obj` to avoid duplicate definitions across SPI boundaries.

use anydb_spi_obj::{ObjMeta, PutCond, RangeSpec};
use anydb_spi_type::{Jurisdiction, LocationHint, ReadConsistency, TenantId};

/// Metadata describing one object-storage bucket binding injected into `env.<BUCKET>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketBindingSpec {
  /// Environment variable name (for example `ASSETS` or `CERTS`).
  pub binding: Box<str>,
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Isolated key prefix inside the underlying object store.
  pub prefix: Box<str>,
  /// Rejects `put` and `delete_batch` when `true`.
  pub read_only: bool,
  /// Regulatory jurisdiction enforced for bucket placement.
  pub jurisdiction: Jurisdiction,
  /// Placement hint guiding primary bucket locality.
  pub location_hint: LocationHint,
  /// Default read consistency level applied to bucket reads.
  pub default_consistency: ReadConsistency,
}

/// Conditional read preconditions matching Cloudflare R2 `onlyIf`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ObjOnlyIf {
  /// Succeed only when the object's ETag equals this value.
  pub etag_matches: Option<u64>,
  /// Succeed only when the object's ETag does not equal this value.
  pub etag_does_not_match: Option<u64>,
  /// Succeed only when the object upload timestamp is strictly before this epoch millisecond.
  pub uploaded_before_ms: Option<u64>,
  /// Succeed only when the object upload timestamp is strictly after this epoch millisecond.
  pub uploaded_after_ms: Option<u64>,
}

/// Options accepted by [`crate::ObjHost::get`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ObjGetOpt {
  /// Optional exact byte-range slice to fetch.
  pub range: Option<RangeSpec>,
  /// Optional ETag precondition check.
  pub only_if: Option<ObjOnlyIf>,
}

/// Key/value custom metadata entry stored alongside an object.
pub type ObjMetaPair = (Box<str>, Box<str>);

/// Options accepted by [`crate::ObjHost::put`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjPutOpt {
  /// Write preconditions and storage metadata hints (`PutCond`).
  pub cond: PutCond,
  /// Optional MIME content type metadata.
  pub content_type: Option<Box<str>>,
  /// Optional custom key/value metadata pairs.
  pub custom_meta: Vec<ObjMetaPair>,
}

impl Default for ObjPutOpt {
  fn default() -> Self {
    Self {
      cond: PutCond::overwrite(),
      content_type: None,
      custom_meta: Vec::new(),
    }
  }
}

/// Object metadata paired with payload bytes (R2 `R2ObjectBody`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjBody {
  /// Object metadata reused from `anydb_spi_obj`.
  pub meta: ObjMeta,
  /// Populated when the response reflects a byte-range slice.
  pub range: Option<RangeSpec>,
  /// Full or sliced payload bytes.
  pub data: Vec<u8>,
}

/// Outcome returned by [`crate::ObjHost::get`] matching R2 `null` / `R2Object` / `R2ObjectBody`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjGetRes {
  /// Object does not exist.
  NotFound,
  /// Object exists, but `only_if` precondition failed; metadata is returned without body.
  PreconditionFailed(ObjMeta),
  /// Object fetched successfully with payload bytes.
  Body(ObjBody),
}

/// Options accepted by [`crate::ObjHost::list`] matching R2 `R2ListOptions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjListOpt {
  /// Optional key prefix filter relative to the binding scope.
  pub prefix: Option<Box<str>>,
  /// Maximum number of objects/prefixes returned per page.
  pub limit: usize,
  /// Exclusive key cursor returned from a previous truncated page.
  pub cursor: Option<Box<str>>,
  /// Optional delimiter (typically `/`) to group common prefixes.
  pub delimiter: Option<Box<str>>,
}

impl Default for ObjListOpt {
  fn default() -> Self {
    Self {
      prefix: None,
      limit: 1000,
      cursor: None,
      delimiter: None,
    }
  }
}

/// Paginated result returned by [`crate::ObjHost::list`] matching R2 `R2Objects`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjListRes {
  /// Matched objects in ascending key order.
  pub object_li: Vec<ObjMeta>,
  /// Common directory prefixes collapsed by `delimiter`.
  pub delimited_prefix_li: Vec<Box<str>>,
  /// `true` when additional entries remain beyond `limit`.
  pub truncated: bool,
  /// Continuation cursor to pass into the next `list` call when `truncated` is `true`.
  pub cursor: Option<Box<str>>,
}

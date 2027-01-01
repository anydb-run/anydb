//! Cloudflare R2-compatible in-process object storage binding types.
//!
//! Shared primitive types (`RangeSpec`, `PutCond`, `ObjMeta`) are reused directly
//! from `anydb_spi_obj` to avoid duplicate definitions across SPI boundaries.

use core::future::Future;

use anydb_spi_obj::{ObjMeta, PutCond, RangeSpec};
use anydb_spi_type::{Jurisdiction, LocationHint, ReadConsistency, TenantId};

use crate::error::WorkerResult;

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

/// Extended R2 HTTP metadata fields (`httpMetadata`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjHttpMeta {
  /// MIME content type (`httpMetadata.contentType`).
  pub content_type: Option<Box<str>>,
  /// Content-Language header value.
  pub content_language: Option<Box<str>>,
  /// Content-Disposition header value.
  pub content_disposition: Option<Box<str>>,
  /// Content-Encoding header value.
  pub content_encoding: Option<Box<str>>,
  /// Cache-Control header value.
  pub cache_control: Option<Box<str>>,
  /// Optional Cache-Expiry timestamp in epoch milliseconds.
  pub cache_expiry_ms: Option<u64>,
}

/// Extended R2-compatible object metadata including upload timestamp and HTTP/custom fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjRichMeta {
  /// Core object metadata.
  pub meta: ObjMeta,
  /// Upload timestamp in epoch milliseconds (`0` when unknown).
  pub uploaded_ms: u64,
  /// Full HTTP metadata fields.
  pub http_meta: ObjHttpMeta,
  /// Custom user metadata pairs (`customFields`).
  pub custom_meta: Vec<ObjMetaPair>,
}

impl ObjRichMeta {
  /// Wraps core `ObjMeta` with empty R2 HTTP/custom metadata and zero upload timestamp.
  #[must_use]
  pub fn from_meta(meta: ObjMeta) -> Self {
    Self {
      meta,
      uploaded_ms: 0,
      http_meta: ObjHttpMeta::default(),
      custom_meta: Vec::new(),
    }
  }
}

/// Extended put options carrying full R2 HTTP metadata and preconditions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjPutExOpt {
  /// Write preconditions and storage metadata hints (`PutCond`).
  pub cond: PutCond,
  /// HTTP metadata fields persisted alongside the object.
  pub http_meta: ObjHttpMeta,
  /// Custom user metadata pairs.
  pub custom_meta: Vec<ObjMetaPair>,
  /// Optional conditional precondition evaluated before overwriting.
  pub only_if: Option<ObjOnlyIf>,
}

impl Default for ObjPutExOpt {
  fn default() -> Self {
    Self {
      cond: PutCond::overwrite(),
      http_meta: ObjHttpMeta::default(),
      custom_meta: Vec::new(),
      only_if: None,
    }
  }
}

/// Extended R2 list options supporting optional metadata inclusion flags.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjListExOpt {
  /// Base list prefix, cursor, delimiter, and limit.
  pub base: ObjListOpt,
  /// Whether to populate `http_meta` on returned entries.
  pub include_http_meta: bool,
  /// Whether to populate `custom_meta` on returned entries.
  pub include_custom_meta: bool,
}

/// Extended paginated list result carrying [`ObjRichMeta`] entries.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjListExRes {
  /// Matched objects with extended metadata in ascending key order.
  pub object_li: Vec<ObjRichMeta>,
  /// Common directory prefixes collapsed by `delimiter`.
  pub delimited_prefix_li: Vec<Box<str>>,
  /// `true` when additional entries remain beyond `limit`.
  pub truncated: bool,
  /// Continuation cursor to pass into the next `list_ex` call when `truncated` is `true`.
  pub cursor: Option<Box<str>>,
}

/// Extended get outcome supporting inline small payloads and chunked streaming reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjGetExRes {
  /// Object does not exist.
  NotFound,
  /// Object exists, but `onlyIf` precondition failed.
  PreconditionFailed(ObjRichMeta),
  /// Small object (`<= 16 KiB`) returned inline.
  Inline {
    /// Extended object metadata.
    meta: ObjRichMeta,
    /// Optional byte range satisfied by this response.
    range: Option<RangeSpec>,
    /// Full or ranged payload bytes.
    data: Vec<u8>,
  },
  /// Large object opened for chunked streaming via [`crate::ObjHost::read_chunk`].
  Stream {
    /// Extended object metadata.
    meta: ObjRichMeta,
    /// Optional byte range satisfied by this response.
    range: Option<RangeSpec>,
    /// Total object byte length.
    total_len: u64,
    /// Initial byte offset of the opened slice.
    offset: u64,
    /// Remaining bytes readable via `read_chunk`.
    remaining: u64,
  },
}

/// Streaming write chunk producer for [`crate::ObjHost::put_stream`].
pub trait ObjChunkSource {
  /// Produces the next chunk of object bytes, returning an empty vector on EOF.
  fn next_chunk(&mut self) -> impl Future<Output = WorkerResult<Vec<u8>>>;
}

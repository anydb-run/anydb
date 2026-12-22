//! Cloudflare R2-compatible in-process object storage binding types.

/// Metadata describing one object-storage bucket binding injected into `env.<BUCKET>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketBindingSpec {
  /// Environment variable name (for example `ASSETS` or `CERTS`).
  pub binding: Box<str>,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Isolated key prefix inside the underlying object store.
  pub prefix: Box<str>,
  /// Rejects `put` and `delete_batch` when `true`.
  pub read_only: bool,
}

/// Exact half-open byte slice `[offset, offset + length)` requested from an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjRange {
  /// Starting byte offset.
  pub offset: u64,
  /// Number of bytes to read.
  pub length: u32,
}

/// Conditional read preconditions matching Cloudflare R2 `onlyIf`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ObjOnlyIf {
  /// Succeed only when the object's ETag equals this value.
  pub etag_matches: Option<u64>,
  /// Succeed only when the object's ETag does not equal this value.
  pub etag_does_not_match: Option<u64>,
}

/// Options accepted by [`crate::ObjHost::get`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ObjGetOpt {
  /// Optional exact byte-range slice to fetch.
  pub range: Option<ObjRange>,
  /// Optional ETag precondition check.
  pub only_if: Option<ObjOnlyIf>,
}

/// Write precondition enforced by [`crate::ObjHost::put`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ObjPutMode {
  /// Unconditionally overwrites any existing version.
  #[default]
  Overwrite,
  /// Succeeds only when no object exists under the key yet.
  IfAbsent,
}

/// Key/value custom metadata entry stored alongside an object.
pub type ObjMetaPair = (Box<str>, Box<str>);

/// Options accepted by [`crate::ObjHost::put`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjPutOpt {
  /// Write precondition (`Overwrite` or `IfAbsent`).
  pub mode: ObjPutMode,
  /// Optional MIME content type metadata.
  pub content_type: Option<Box<str>>,
  /// Optional custom key/value metadata pairs.
  pub custom_meta: Vec<ObjMetaPair>,
}

/// Object metadata returned by `head`, `get`, `put`, and `list` (R2 `R2Object`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjInfo {
  /// Relative object key within the binding scope.
  pub key: Box<str>,
  /// Full object payload length in bytes.
  pub size_byte: u64,
  /// Deterministic version ETag.
  pub etag: u64,
  /// CRC32C checksum over the full payload.
  pub crc32c: u32,
  /// Monotonic object version counter.
  pub version: u64,
  /// Populated when the response reflects a byte-range slice.
  pub range: Option<ObjRange>,
}

/// Object metadata paired with payload bytes (R2 `R2ObjectBody`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjBody {
  /// Object metadata.
  pub info: ObjInfo,
  /// Full or sliced payload bytes.
  pub data: Vec<u8>,
}

/// Outcome returned by [`crate::ObjHost::get`] matching R2 `null` / `R2Object` / `R2ObjectBody`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjGetRes {
  /// Object does not exist.
  NotFound,
  /// Object exists, but `only_if` precondition failed; metadata is returned without body.
  PreconditionFailed(ObjInfo),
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
  pub object_li: Vec<ObjInfo>,
  /// Common directory prefixes collapsed by `delimiter`.
  pub delimited_prefix_li: Vec<Box<str>>,
  /// `true` when additional entries remain beyond `limit`.
  pub truncated: bool,
  /// Continuation cursor to pass into the next `list` call when `truncated` is `true`.
  pub cursor: Option<Box<str>>,
}

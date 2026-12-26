//! Binary object metadata rows encoded with `icode`.

/// Inline payload ceiling (16 KiB).
pub const INLINE_MAX_BYTE: u64 = 16 * 1024;
/// Packed payload ceiling (1 MiB).
pub const PACK_MAX_BYTE: u64 = 1024 * 1024;

/// Where an object payload physically resides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[repr(u8)]
pub enum Placement {
  /// Payload inlined directly in the metadata row.
  Inline = 0,
  /// Payload inside an immutable `BlobPack` volume.
  #[default]
  Pack = 1,
  /// Large object or multipart upload stored in striped extents.
  Strip = 2,
}

/// Returns the placement tier for `size_byte` and multipart status.
#[must_use]
pub const fn placement_for(size_byte: u64, multipart: bool) -> Placement {
  if multipart {
    Placement::Strip
  } else if size_byte <= INLINE_MAX_BYTE {
    Placement::Inline
  } else if size_byte <= PACK_MAX_BYTE {
    Placement::Pack
  } else {
    Placement::Strip
  }
}

/// One logical bucket configuration row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct BucketRecord {
  /// Global database id reused as bucket id.
  pub bucket_id: u64,
  /// Owning organization id.
  pub org_id: u64,
  /// Tenant namespace.
  pub namespace: String,
  /// Bucket name inside the namespace.
  pub bucket_name: String,
  /// Monotonic incarnation guarding delete/create reuse.
  pub incarnation: u64,
  /// Creation timestamp.
  pub created_ms: u64,
  /// Last update timestamp.
  #[icode(default)]
  pub updated_ms: u64,
}

/// Reference to bytes stored in a pack or striped extent.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct BlobRef {
  /// Blob identifier.
  pub blob_id: u64,
  /// Pack volume id when `packed` is true.
  pub pack_id: u64,
  /// Byte offset inside the pack or object extent.
  pub offset: u64,
  /// Byte length.
  pub len: u64,
  /// Whether bytes live in a packed volume rather than striped extents.
  #[icode(default)]
  pub packed: bool,
}

/// Current object metadata pointer row (`bucket_id` and `key` reside exclusively in the KV key).
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct ObjectCurrentRecord {
  /// Latest committed version sequence.
  pub version_seq: u64,
  /// Payload length.
  pub size_byte: u64,
  /// Full 128-bit deterministic content tag.
  pub etag: [u8; 16],
  /// Non-zero multipart part count suffix for S3 multipart ETags.
  pub multipart_parts: u32,
  /// Selected placement tier.
  pub placement: Placement,
  /// Last update timestamp.
  pub updated_ms: u64,
  /// Inline payload when `Placement::Inline`.
  #[icode(default)]
  pub inline_data: Vec<u8>,
  /// Pack or strip reference for non-inline payloads.
  #[icode(default)]
  pub blob_ref: Option<BlobRef>,
  /// Forward-compatible optional trailing flags.
  #[icode(default)]
  pub ext_flags: u32,
}

/// Immutable object version row stored latest-first (`bucket_id`, `key`, `hlc`, and `seq` reside in the KV key).
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct ObjectVersionRecord {
  /// Payload length.
  pub size_byte: u64,
  /// Full 128-bit deterministic content tag.
  pub etag: [u8; 16],
  /// Non-zero multipart part count suffix for S3 multipart ETags.
  pub multipart_parts: u32,
  /// Whether this version is the current pointer.
  pub is_current: bool,
  /// Placement tier.
  pub placement: Placement,
  /// Inline payload for inline versions.
  #[icode(default)]
  pub inline_data: Vec<u8>,
  /// Pack or strip reference.
  #[icode(default)]
  pub blob_ref: Option<BlobRef>,
  /// Forward-compatible optional trailing flags.
  #[icode(default)]
  pub ext_flags: u32,
}

/// Pack volume catalogue row tracking live bytes.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct PackCatalogRecord {
  /// Owning bucket id.
  pub bucket_id: u64,
  /// Pack volume id.
  pub pack_id: u64,
  /// Total pack bytes.
  pub total_byte: u64,
  /// Live referenced bytes.
  pub live_byte: u64,
  /// Sealed flag.
  #[icode(default)]
  pub sealed: bool,
}

/// Reverse pointer from a packed blob to its live object row.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct PackBackRefRecord {
  /// Owning bucket id.
  pub bucket_id: u64,
  /// Pack volume id.
  pub pack_id: u64,
  /// Blob id inside the pack.
  pub blob_id: u64,
  /// Object key referencing the blob.
  pub object_key: String,
  /// Object version sequence referencing the blob.
  #[icode(default)]
  pub version_seq: u64,
}

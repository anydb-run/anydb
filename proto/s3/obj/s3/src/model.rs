//! Binary object metadata rows encoded with `icode`.

use core::mem;

use icode::{
  __private::{Decoder, Encoder, In, Out},
  Decode, Encode, Error as IcodeError, Result as IcodeResult,
};

/// Inline payload ceiling (16 KiB).
pub const INLINE_MAX_BYTE: u64 = 16 * 1024;
/// Packed payload ceiling (1 MiB).
pub const PACK_MAX_BYTE: u64 = 1024 * 1024;

/// Compact trailing extension fields omitted from the wire when all empty.
#[derive(Default, Encode, Decode)]
struct ObjectExtTail {
  ext_flags: u32,
  origin_region: u16,
  kek_id: u32,
  wrapped_dek: Vec<u8>,
  http_meta_raw: Vec<u8>,
}

impl ObjectExtTail {
  /// Returns `None` when every extension field is zero or empty.
  fn from_fields(
    ext_flags: u32,
    origin_region: u16,
    kek_id: u32,
    wrapped_dek: &[u8],
    http_meta_raw: &[u8],
  ) -> Option<Self> {
    if ext_flags == 0
      && origin_region == 0
      && kek_id == 0
      && wrapped_dek.is_empty()
      && http_meta_raw.is_empty()
    {
      None
    } else {
      Some(Self {
        ext_flags,
        origin_region,
        kek_id,
        wrapped_dek: wrapped_dek.to_vec(),
        http_meta_raw: http_meta_raw.to_vec(),
      })
    }
  }
}

macro_rules! impl_metadata_codec {
  (
    $ty:ident, $version:ident;
    req { $( $rfield:ident : $rty:ty ),* $(,)? }
    opt { $( $ofield:ident : $oty:ty ),* $(,)? }
    $( $tail:ident; )?
  ) => {
    const _: () = {
      const REQUIRED: usize = [$(stringify!($rfield)),*].len();

      #[derive(Default, Decode)]
      struct Inner {
        $( $rfield: $rty, )*
        $( #[icode(default)] $ofield: $oty, )*
        $( #[icode(default)] $tail: Option<ObjectExtTail>, )?
      }

      impl From<Inner> for $ty {
        fn from(v: Inner) -> Self {
          $( let $tail = v.$tail.unwrap_or_default(); )?
          Self {
            $( $rfield: v.$rfield, )*
            $( $ofield: v.$ofield, )*
            $(
              ext_flags: $tail.ext_flags,
              origin_region: $tail.origin_region,
              kek_id: $tail.kek_id,
              wrapped_dek: $tail.wrapped_dek,
              http_meta_raw: $tail.http_meta_raw,
            )?
          }
        }
      }

      #[derive(Default)]
      pub struct Enc {
        ver: <u8 as Encode>::Enc,
        $( $rfield: <$rty as Encode>::Enc, )*
        $( $ofield: <$oty as Encode>::Enc, )*
        $( $tail: <Option<ObjectExtTail> as Encode>::Enc, )?
        field_count: usize,
      }

      impl Encode for $ty {
        type Enc = Enc;
      }

      impl Encoder<$ty> for Enc {
        #[inline(always)]
        fn reserve(&mut self, n: usize) {
          self.ver.reserve(n);
          $( Encoder::<$rty>::reserve(&mut self.$rfield, n); )*
          $( Encoder::<$oty>::reserve(&mut self.$ofield, n); )*
          $( Encoder::<Option<ObjectExtTail>>::reserve(&mut self.$tail, n); )?
        }

        #[inline(always)]
        fn encode(&mut self, v: &$ty) {
          $(
            let $tail = ObjectExtTail::from_fields(
              v.ext_flags, v.origin_region, v.kek_id, &v.wrapped_dek, &v.http_meta_raw,
            );
            self.$tail.encode(&$tail);
          )?
          // All rows in a columnar batch share a single field count.
          let optional = [$(v.$ofield != <$oty>::default(),)* $($tail.is_some())?]
            .iter().rposition(|&present| present).map_or(0, |i| i + 1);
          self.field_count = self.field_count.max(REQUIRED + optional);
          self.ver.encode(&$ty::$version);
          $( self.$rfield.encode(&v.$rfield); )*
          $( self.$ofield.encode(&v.$ofield); )*
        }

        fn collect(&mut self, out: &mut Out) {
          let count = mem::take(&mut self.field_count);
          if count == 0 {
            return;
          }
          self.ver.collect(out);
          let node = out.node(count);
          $( Encoder::<$rty>::collect(&mut self.$rfield, out); )*
          let mut index = REQUIRED;
          $(
            index += 1;
            if index <= count {
              Encoder::<$oty>::collect(&mut self.$ofield, out);
            } else {
              // Omitted default columns must not leak into a later batch.
              self.$ofield = Default::default();
            }
          )*
          $(
            if count > index {
              Encoder::<Option<ObjectExtTail>>::collect(&mut self.$tail, out);
            } else {
              self.$tail = Default::default();
            }
          )?
          out.node_end(node);
        }
      }

      #[derive(Default)]
      pub struct Dec<'a> {
        ver: <u8 as Decode<'a>>::Dec,
        inner: <Inner as Decode<'a>>::Dec,
      }

      impl<'a> Decode<'a> for $ty {
        type Dec = Dec<'a>;
      }

      impl<'a> Decoder<'a, $ty> for Dec<'a> {
        fn populate(&mut self, inp: &mut In<'a>, n: usize) -> IcodeResult<()> {
          self.ver.populate(inp, n)?;
          if (0..n).any(|_| self.ver.decode() != $ty::$version) {
            return Err(IcodeError::Variant);
          }
          self.inner.populate(inp, n)
        }

        #[inline]
        fn validate(&self) -> IcodeResult<()> {
          self.inner.validate()
        }

        #[inline(always)]
        fn decode(&mut self) -> $ty {
          self.inner.decode().into()
        }
      }
    };
  };
}

/// Where an object payload physically resides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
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
#[derive(Debug, Clone, PartialEq, Eq, Default)]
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
  pub updated_ms: u64,
  /// Phase-2 home region identifier (`0` in Phase 1).
  pub home_region: u16,
  /// Phase-2 jurisdiction tag (`0` in Phase 1).
  pub jurisdiction_tag: u8,
  /// Phase-2 custom jurisdiction code (`0` in Phase 1).
  pub jurisdiction_custom: u8,
  /// Phase-2 placement location hint (`0` = `Auto`).
  pub location_hint: u8,
  /// Phase-2 default read consistency (`0` = `Strong`).
  pub default_consistency: u8,
  /// Phase-2 replication policy version (`0` in Phase 1).
  pub repl_policy_ver: u64,
  /// Phase-2 default KEK identifier (`0` in Phase 1).
  pub default_kek_id: u32,
}

impl BucketRecord {
  /// Explicit V1 wire version tag written as the leading byte.
  pub const VERSION_V1: u8 = 1;
}

impl_metadata_codec!(
  BucketRecord, VERSION_V1;
  req {
    bucket_id: u64,
    org_id: u64,
    namespace: String,
    bucket_name: String,
    incarnation: u64,
    created_ms: u64,
  }
  opt {
    updated_ms: u64,
    home_region: u16,
    jurisdiction_tag: u8,
    jurisdiction_custom: u8,
    location_hint: u8,
    default_consistency: u8,
    repl_policy_ver: u64,
    default_kek_id: u32,
  }
);

/// Reference to bytes stored in a pack or striped extent.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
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
  pub packed: bool,
  /// Phase-2 storage pool identifier (`0` in Phase 1).
  pub pool_id: u32,
}

impl BlobRef {
  /// Explicit V1 wire version tag written as the leading byte.
  pub const VERSION_V1: u8 = 1;
}

impl_metadata_codec!(
  BlobRef, VERSION_V1;
  req {
    blob_id: u64,
    pack_id: u64,
    offset: u64,
    len: u64,
  }
  opt {
    packed: bool,
    pool_id: u32,
  }
);

/// Current object metadata pointer row (`bucket_id` and `key` reside exclusively in the KV key).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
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
  pub inline_data: Vec<u8>,
  /// Pack or strip reference for non-inline payloads.
  pub blob_ref: Option<BlobRef>,
  /// Forward-compatible optional trailing flags.
  pub ext_flags: u32,
  /// HLC physical millisecond timestamp (`0` or aligned with `updated_ms` in Phase 1).
  pub hlc_physical_ms: u64,
  /// HLC logical counter (`0` in Phase 1).
  pub hlc_logical: u32,
  /// Phase-2 origin region identifier (`0` in Phase 1).
  pub origin_region: u16,
  /// Object metadata bit flags (`OBJECT_FLAG_*`).
  pub flags: u8,
  /// Phase-2 KEK identifier (`0` in Phase 1).
  pub kek_id: u32,
  /// Phase-2 wrapped DEK bytes (empty in Phase 1).
  pub wrapped_dek: Vec<u8>,
  /// Phase-2 compact HTTP metadata payload (empty in Phase 1).
  pub http_meta_raw: Vec<u8>,
}

// Object records share the extension layout and flags. The old flat V1
// layout used the same field positions for different values and is rejected.
macro_rules! object_metadata {
  ($ty:ident) => {
    impl $ty {
      /// Leading wire tag for the compact extension layout.
      pub const VERSION_V2: u8 = 2;
      /// This version is the current pointer.
      pub const OBJECT_FLAG_IS_CURRENT: u8 = 1 << 0;
      /// This version is a delete marker.
      pub const OBJECT_FLAG_IS_TOMBSTONE: u8 = 1 << 1;
      /// The payload is encrypted with an envelope DEK.
      pub const OBJECT_FLAG_IS_ENCRYPTED: u8 = 1 << 2;
      /// `http_meta_raw` carries the inline encoded `ObjectExtraMeta` row.
      pub const OBJECT_FLAG_INLINE_EXTRA: u8 = 1 << 3;
    }
  };
}

object_metadata!(ObjectCurrentRecord);

impl ObjectCurrentRecord {
  /// Projects an immutable [`ObjectVersionRecord`] into a current pointer row.
  #[must_use]
  pub fn from_version(version_seq: u64, updated_ms: u64, ver: ObjectVersionRecord) -> Self {
    Self {
      version_seq,
      size_byte: ver.size_byte,
      etag: ver.etag,
      multipart_parts: ver.multipart_parts,
      placement: ver.placement,
      updated_ms,
      inline_data: ver.inline_data,
      blob_ref: ver.blob_ref,
      ext_flags: ver.ext_flags,
      hlc_physical_ms: ver.hlc_physical_ms,
      hlc_logical: ver.hlc_logical,
      origin_region: ver.origin_region,
      flags: ver.flags,
      kek_id: ver.kek_id,
      wrapped_dek: ver.wrapped_dek,
      http_meta_raw: ver.http_meta_raw,
    }
  }
}

impl_metadata_codec!(
  ObjectCurrentRecord, VERSION_V2;
  req {
    version_seq: u64,
    size_byte: u64,
    etag: [u8; 16],
    multipart_parts: u32,
    placement: Placement,
    updated_ms: u64,
  }
  opt {
    inline_data: Vec<u8>,
    blob_ref: Option<BlobRef>,
    hlc_physical_ms: u64,
    hlc_logical: u32,
    flags: u8,
  }
  ext_tail;
);

/// Immutable object version row stored latest-first (`bucket_id`, `key`, `hlc`, and `seq` reside in the KV key).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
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
  pub inline_data: Vec<u8>,
  /// Pack or strip reference.
  pub blob_ref: Option<BlobRef>,
  /// Forward-compatible optional trailing flags.
  pub ext_flags: u32,
  /// HLC physical millisecond timestamp (`0` in Phase 1 or aligned with version HLC).
  pub hlc_physical_ms: u64,
  /// HLC logical counter (`0` in Phase 1).
  pub hlc_logical: u32,
  /// Phase-2 origin region identifier (`0` in Phase 1).
  pub origin_region: u16,
  /// Object metadata bit flags (`OBJECT_FLAG_*`).
  pub flags: u8,
  /// Phase-2 KEK identifier (`0` in Phase 1).
  pub kek_id: u32,
  /// Phase-2 wrapped DEK bytes (empty in Phase 1).
  pub wrapped_dek: Vec<u8>,
  /// Phase-2 compact HTTP metadata payload (empty in Phase 1).
  pub http_meta_raw: Vec<u8>,
}

object_metadata!(ObjectVersionRecord);

impl_metadata_codec!(
  ObjectVersionRecord, VERSION_V2;
  req {
    size_byte: u64,
    etag: [u8; 16],
    multipart_parts: u32,
    is_current: bool,
    placement: Placement,
  }
  opt {
    inline_data: Vec<u8>,
    blob_ref: Option<BlobRef>,
    hlc_physical_ms: u64,
    hlc_logical: u32,
    flags: u8,
  }
  ext_tail;
);

/// Pack volume catalogue row tracking live bytes.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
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
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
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

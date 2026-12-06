//! Apache Fory Xlang wire type ids and header constants.

/// Unknown or polymorphic type marker.
pub(crate) const UNKNOWN: u32 = 0;
/// Boolean.
pub(crate) const BOOL: u32 = 1;
/// Signed 8-bit integer.
pub(crate) const INT8: u32 = 2;
/// Signed 16-bit integer.
pub(crate) const INT16: u32 = 3;
/// Fixed-width signed 32-bit integer.
pub(crate) const INT32: u32 = 4;
/// ZigZag variable-width signed 32-bit integer.
pub(crate) const VARINT32: u32 = 5;
/// Fixed-width signed 64-bit integer.
pub(crate) const INT64: u32 = 6;
/// ZigZag variable-width signed 64-bit integer.
pub(crate) const VARINT64: u32 = 7;
/// Tagged signed 64-bit integer.
pub(crate) const TAGGED_INT64: u32 = 8;
/// Unsigned 8-bit integer.
pub(crate) const UINT8: u32 = 9;
/// Unsigned 16-bit integer.
pub(crate) const UINT16: u32 = 10;
/// Fixed-width unsigned 32-bit integer.
pub(crate) const UINT32: u32 = 11;
/// Variable-width unsigned 32-bit integer.
pub(crate) const VAR_UINT32: u32 = 12;
/// Fixed-width unsigned 64-bit integer.
pub(crate) const UINT64: u32 = 13;
/// Variable-width unsigned 64-bit integer.
pub(crate) const VAR_UINT64: u32 = 14;
/// Tagged unsigned 64-bit integer.
pub(crate) const TAGGED_UINT64: u32 = 15;
/// 32-bit float.
pub(crate) const FLOAT32: u32 = 19;
/// 64-bit float.
pub(crate) const FLOAT64: u32 = 20;
/// UTF-8 string.
pub(crate) const STRING: u32 = 21;
/// List or vector.
pub const LIST: u32 = 22;
/// Set.
pub(crate) const SET: u32 = 23;
/// Map.
pub const MAP: u32 = 24;
/// Enum by numeric id.
pub const ENUM: u32 = 25;
/// Enum registered by name.
pub(crate) const NAMED_ENUM: u32 = 26;
/// Struct without compatible metadata.
pub(crate) const STRUCT: u32 = 27;
/// Compatible struct carrying inline metadata.
pub const COMPATIBLE_STRUCT: u32 = 28;
/// Struct registered by name.
pub(crate) const NAMED_STRUCT: u32 = 29;
/// Compatible struct registered by name.
pub(crate) const NAMED_COMPATIBLE_STRUCT: u32 = 30;
/// Extension type.
pub(crate) const EXT: u32 = 31;
/// Extension type registered by name.
pub(crate) const NAMED_EXT: u32 = 32;
/// Untyped union.
pub(crate) const UNION: u32 = 33;
/// Union with numeric id.
pub const TYPED_UNION: u32 = 34;
/// Union registered by name.
pub(crate) const NAMED_UNION: u32 = 35;
/// Timestamp with seconds and nanoseconds.
pub(crate) const TIMESTAMP: u32 = 38;
/// Arbitrary-precision decimal.
pub(crate) const DECIMAL: u32 = 40;
/// Byte sequence.
pub const BINARY: u32 = 41;
/// Dense unsigned 8-bit array.
pub(crate) const UINT8_ARRAY: u32 = 48;
/// Rust-specific unsigned 128-bit integer.
pub(crate) const U128: u32 = 64;
/// Rust-specific signed 128-bit integer.
pub(crate) const INT128: u32 = 65;

/// Cross-language flag in the root header bitmap.
pub(crate) const HEAD_XLANG: u8 = 0x01;
/// Out-of-band payload flag in the root header bitmap.
pub(crate) const HEAD_OUT_OF_BAND: u8 = 0x02;

/// Null reference flag.
pub const REF_NULL: i8 = -3;
/// Non-null value reference flag.
pub const REF_NOT_NULL: i8 = -1;
/// First-time referencable value flag.
pub(crate) const REF_VALUE: i8 = 0;

/// Shared-reference tracking marker in collection and map headers.
pub(crate) const TRACKING_REF: u8 = 0b1;
/// Shared-reference tracking marker for map values.
pub(crate) const TRACKING_VALUE_REF: u8 = 0b1000;
/// Null-element marker in collection headers.
pub(crate) const HAS_NULL: u8 = 0b10;
/// Element type is declared by the schema.
pub(crate) const DECL_ELEMENT_TYPE: u8 = 0b100;
/// Every element has the same type.
pub(crate) const IS_SAME_TYPE: u8 = 0b1000;
/// Map key is null.
pub(crate) const KEY_NULL: u8 = 0b10;
/// Map key type is declared by the schema.
pub(crate) const DECL_KEY_TYPE: u8 = 0b100;
/// Map value is null.
pub(crate) const VALUE_NULL: u8 = 0b1_0000;
/// Map value type is declared by the schema.
pub(crate) const DECL_VALUE_TYPE: u8 = 0b100_000;
/// Largest chunk emitted in one map header.
pub(crate) const MAP_CHUNK_MAX: usize = 255;

/// Whether a wire id names a struct kind.
pub(crate) const fn is_struct(id: u32) -> bool {
  matches!(
    id,
    STRUCT | COMPATIBLE_STRUCT | NAMED_STRUCT | NAMED_COMPATIBLE_STRUCT
  )
}

/// Whether a wire id names an enum kind.
pub(crate) const fn is_enum(id: u32) -> bool {
  matches!(id, ENUM | NAMED_ENUM)
}

/// Whether a wire id names a union kind.
pub(crate) const fn is_union(id: u32) -> bool {
  matches!(id, UNION | TYPED_UNION | NAMED_UNION)
}

/// Whether two wire ids name the same kind, treating the struct, enum and
/// union families as interchangeable members of their own kind.
pub(crate) const fn compatible_wire_id(local: u32, remote: u32) -> bool {
  local == remote
    || (is_struct(local) && is_struct(remote))
    || (is_enum(local) && is_enum(remote))
    || (is_union(local) && is_union(remote))
}

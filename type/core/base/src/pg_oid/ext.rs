//! Extension type OID constants for [`OidMap`].
//!
//! Kept in a submodule so the shared PostgreSQL table stays within the file
//! line budget while extension OIDs remain grouped by scalar and array ranges.

use super::OidMap;

impl OidMap {
  /// Signed 8-bit integer.
  pub const INT1: u32 = 1751711745;
  /// Unsigned 8-bit integer.
  pub const UINT1: u32 = 1751711746;
  /// Unsigned 16-bit integer.
  pub const UINT2: u32 = 1751711747;
  /// Unsigned 32-bit integer.
  pub const UINT4: u32 = 1751711748;
  /// Unsigned 64-bit integer.
  pub const UINT8: u32 = 1751711749;
  /// Signed 128-bit integer.
  pub const INT128: u32 = 1751711750;
  /// Unsigned 128-bit integer.
  pub const UINT128: u32 = 1751711751;
  /// `vector` (pgvector-compatible float4 vector).
  pub const VECTOR: u32 = 1751711752;
  /// `hash16` (16-byte fixed-width binary hash).
  pub const HASH16: u32 = 1751711760;
  /// `hash32` (32-byte fixed-width binary hash).
  pub const HASH32: u32 = 1751711761;
  /// `citext` (case-insensitive text).
  pub const CITEXT: u32 = 1751711762;
  /// `hstore` (key-value pair map).
  pub const HSTORE: u32 = 1751711763;

  /// First OID of the anydb extension array range.
  pub const ARRAY_EXT_BASE: u32 = Self::EXT_BASE + 0x100;
  /// `i8[]`.
  pub const INT1_ARRAY: u32 = 1751712001;
  /// `u8[]`.
  pub const UINT1_ARRAY: u32 = 1751712002;
  /// `u16[]`.
  pub const UINT2_ARRAY: u32 = 1751712003;
  /// `u32[]`.
  pub const UINT4_ARRAY: u32 = 1751712004;
  /// `u64[]`.
  pub const UINT8_ARRAY: u32 = 1751712005;
  /// `i128[]`.
  pub const INT128_ARRAY: u32 = 1751712006;
  /// `u128[]`.
  pub const UINT128_ARRAY: u32 = 1751712007;
  /// `vector[]`.
  pub const VECTOR_ARRAY: u32 = 1751712008;
  /// `hash16[]`.
  pub const HASH16_ARRAY: u32 = 1751712016;
  /// `hash32[]`.
  pub const HASH32_ARRAY: u32 = 1751712017;
  /// `citext[]`.
  pub const CITEXT_ARRAY: u32 = 1751712018;
  /// `hstore[]`.
  pub const HSTORE_ARRAY: u32 = 1751712019;
}

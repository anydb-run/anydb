//! Extension type OID constants for [`OidMap`].
//!
//! Kept in a submodule so the shared PostgreSQL table stays within the file
//! line budget while extension OIDs remain grouped by scalar and array ranges.

use super::OidMap;

impl OidMap {
  /// Signed 8-bit integer (`0x6869_0001`).
  pub const INT1: u32 = Self::EXT_BASE + 0x0001;
  /// Unsigned 8-bit integer (`0x6869_0002`).
  pub const UINT1: u32 = Self::EXT_BASE + 0x0002;
  /// Unsigned 16-bit integer (`0x6869_0003`).
  pub const UINT2: u32 = Self::EXT_BASE + 0x0003;
  /// Unsigned 32-bit integer (`0x6869_0004`).
  pub const UINT4: u32 = Self::EXT_BASE + 0x0004;
  /// Unsigned 64-bit integer (`0x6869_0005`).
  pub const UINT8: u32 = Self::EXT_BASE + 0x0005;
  /// Signed 128-bit integer (`0x6869_0006`).
  pub const INT128: u32 = Self::EXT_BASE + 0x0006;
  /// Unsigned 128-bit integer (`0x6869_0007`).
  pub const UINT128: u32 = Self::EXT_BASE + 0x0007;
  /// `vector` (pgvector-compatible float4 vector, `0x6869_0008`).
  pub const VECTOR: u32 = Self::EXT_BASE + 0x0008;
  /// `year` (signed 16-bit calendar year, `0x6869_0009`).
  pub const YEAR: u32 = Self::EXT_BASE + 0x0009;
  /// `set64` (64-bit bitset, `0x6869_000A`).
  pub const SET64: u32 = Self::EXT_BASE + 0x000A;
  /// `binary_float` (Oracle-compatible 32-bit binary float, `0x6869_000B`).
  pub const BINARY_FLOAT: u32 = Self::EXT_BASE + 0x000B;
  /// `binary_double` (Oracle-compatible 64-bit binary float, `0x6869_000C`).
  pub const BINARY_DOUBLE: u32 = Self::EXT_BASE + 0x000C;
  /// `raw` (variable-length binary string, `0x6869_000D`).
  pub const RAW: u32 = Self::EXT_BASE + 0x000D;
  /// `blob` (binary large object, `0x6869_000E`).
  pub const BLOB: u32 = Self::EXT_BASE + 0x000E;
  /// `clob` (character large object, `0x6869_000F`).
  pub const CLOB: u32 = Self::EXT_BASE + 0x000F;
  /// `hash16` (16-byte fixed-width binary hash, `0x6869_0010`).
  pub const HASH16: u32 = Self::EXT_BASE + 0x0010;
  /// `hash32` (32-byte fixed-width binary hash, `0x6869_0011`).
  pub const HASH32: u32 = Self::EXT_BASE + 0x0011;
  /// `citext` (case-insensitive text, `0x6869_0012`).
  pub const CITEXT: u32 = Self::EXT_BASE + 0x0012;
  /// `hstore` (key-value pair map, `0x6869_0013`).
  pub const HSTORE: u32 = Self::EXT_BASE + 0x0013;

  /// First OID of the anydb extension array range (`0x6869_0100`).
  pub const ARRAY_EXT_BASE: u32 = Self::EXT_BASE + 0x0100;
  /// `i8[]` (`0x6869_0101`).
  pub const INT1_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0001;
  /// `u8[]` (`0x6869_0102`).
  pub const UINT1_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0002;
  /// `u16[]` (`0x6869_0103`).
  pub const UINT2_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0003;
  /// `u32[]` (`0x6869_0104`).
  pub const UINT4_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0004;
  /// `u64[]` (`0x6869_0105`).
  pub const UINT8_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0005;
  /// `i128[]` (`0x6869_0106`).
  pub const INT128_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0006;
  /// `u128[]` (`0x6869_0107`).
  pub const UINT128_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0007;
  /// `vector[]` (`0x6869_0108`).
  pub const VECTOR_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0008;
  /// `year[]` (`0x6869_0109`).
  pub const YEAR_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0009;
  /// `set64[]` (`0x6869_010A`).
  pub const SET64_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x000A;
  /// `binary_float[]` (`0x6869_010B`).
  pub const BINARY_FLOAT_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x000B;
  /// `binary_double[]` (`0x6869_010C`).
  pub const BINARY_DOUBLE_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x000C;
  /// `raw[]` (`0x6869_010D`).
  pub const RAW_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x000D;
  /// `blob[]` (`0x6869_010E`).
  pub const BLOB_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x000E;
  /// `clob[]` (`0x6869_010F`).
  pub const CLOB_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x000F;
  /// `hash16[]` (`0x6869_0110`).
  pub const HASH16_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0010;
  /// `hash32[]` (`0x6869_0111`).
  pub const HASH32_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0011;
  /// `citext[]` (`0x6869_0112`).
  pub const CITEXT_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0012;
  /// `hstore[]` (`0x6869_0113`).
  pub const HSTORE_ARRAY: u32 = Self::ARRAY_EXT_BASE + 0x0013;
}

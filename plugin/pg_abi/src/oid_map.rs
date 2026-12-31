//! PostgreSQL type OID table delegated to `anydb_base::OidMap`.

pub use anydb_base::Oid;
use anydb_spi_type::SqlType;

/// PostgreSQL type OID table.
pub struct OidMap;

impl OidMap {
  /// First OID of the anydb extension range.
  pub const EXT_BASE: u32 = anydb_base::OidMap::EXT_BASE;
  /// `bool`.
  pub const BOOL: u32 = 16;
  /// `bytea`.
  pub const BYTEA: u32 = 17;
  /// `char`.
  pub const CHAR: u32 = 18;
  /// `name`.
  pub const NAME: u32 = 19;
  /// `int8`.
  pub const INT8: u32 = 20;
  /// `int2`.
  pub const INT2: u32 = 21;
  /// `int4`.
  pub const INT4: u32 = 23;
  /// `text`.
  pub const TEXT: u32 = 25;
  /// `oid`.
  pub const OID: u32 = 26;
  /// `float4`.
  pub const FLOAT4: u32 = 700;
  /// `float8`.
  pub const FLOAT8: u32 = 701;
  /// `bpchar`.
  pub const BPCHAR: u32 = 1042;
  /// `varchar`.
  pub const VARCHAR: u32 = 1043;

  /// PostgreSQL wire OID of `sql_type`.
  #[inline]
  #[must_use]
  pub const fn oid(sql_type: SqlType) -> Oid {
    anydb_base::OidMap::oid(sql_type)
  }

  /// Reverse of [`OidMap::oid`].
  #[inline]
  #[must_use]
  pub const fn from_oid(oid: Oid) -> Option<SqlType> {
    anydb_base::OidMap::from_oid(oid)
  }
}

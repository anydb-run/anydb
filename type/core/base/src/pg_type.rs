//! Shared `pg_type` metadata: wire length, alignment, by-value flag and the
//! extension type-name mapping.
//!
//! Every PostgreSQL layer that needs a type number, storage width or extension
//! spelling reads it from here, so the OID table in [`OidMap`] and the catalog
//! row projection can never drift apart.

use anydb_spi_type::SqlType;

use crate::pg_oid::OidMap;

/// Storage and catalog metadata of one builtin or extension type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgTypeMeta {
  /// Engine-neutral type.
  pub sql_type: SqlType,
  /// PostgreSQL wire OID.
  pub oid: u32,
  /// `pg_type.typname`, the spelling [`SqlType::name`] already uses.
  pub name: &'static str,
  /// `pg_type.typlen`; negative for variable-width types.
  pub len: i16,
  /// `pg_type.typalign`.
  pub align: char,
  /// `pg_type.typbyval`.
  pub byval: bool,
  /// `pg_type.typarray`, or `0` when the type has no array type.
  pub array_oid: u32,
  /// `pg_type.typelem`, or `0` when the type is not an array.
  pub elem_oid: u32,
}

impl OidMap {
  /// `pg_type.typlen` for `sql_type`.
  #[inline]
  #[must_use]
  pub const fn type_len(sql_type: SqlType) -> i16 {
    match sql_type {
      SqlType::Bool | SqlType::Char | SqlType::Int1 | SqlType::Uint1 => 1,
      SqlType::Int2 | SqlType::Uint2 | SqlType::Year => 2,
      SqlType::Int4
      | SqlType::Uint4
      | SqlType::Float4
      | SqlType::Oid
      | SqlType::Xid
      | SqlType::Cid
      | SqlType::Date
      | SqlType::Regproc
      | SqlType::Regprocedure
      | SqlType::Regoper
      | SqlType::Regoperator
      | SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regconfig
      | SqlType::Regdictionary
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::Regcollation
      | SqlType::Any
      | SqlType::Void
      | SqlType::Trigger
      | SqlType::LanguageHandler
      | SqlType::AnyElement
      | SqlType::AnyNonArray
      | SqlType::AnyEnum
      | SqlType::FdwHandler
      | SqlType::TsmHandler
      | SqlType::EventTrigger
      | SqlType::BinaryFloat => 4,
      SqlType::MacAddr | SqlType::Tid => 6,
      SqlType::Int8
      | SqlType::Uint8
      | SqlType::Float8
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Time
      | SqlType::Money
      | SqlType::PgLsn
      | SqlType::MacAddr8
      | SqlType::Xid8
      | SqlType::Set64
      | SqlType::BinaryDouble => 8,
      // `timetz`: 8-byte time plus a 4-byte zone.
      SqlType::TimeTz => 12,
      SqlType::Point
      | SqlType::AclItem
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Uuid
      | SqlType::Hash16
      | SqlType::Interval => 16,
      SqlType::Line | SqlType::Circle => 24,
      SqlType::Lseg | SqlType::Box | SqlType::Hash32 => 32,
      SqlType::Name => 64,
      // `cstring` and `unknown` keep only a pointer-sized in-memory form.
      SqlType::Cstring | SqlType::Unknown => -2,
      // `_aclitem` is a variable-width array, so it follows the array path of
      // `typalign` and `typbyval`.
      SqlType::AclItemArray => -1,
      // Every other type, including `vector`, is variable-width.
      _ => -1,
    }
  }

  /// `pg_type.typalign` for `sql_type`.
  #[inline]
  #[must_use]
  pub const fn type_align(sql_type: SqlType) -> char {
    let len = Self::type_len(sql_type);
    if len == 1
      || len == -2
      || matches!(
        sql_type,
        SqlType::Name | SqlType::Uuid | SqlType::Hash16 | SqlType::Hash32
      )
    {
      'c'
    } else if matches!(sql_type, SqlType::Tid) || len == 2 {
      's'
    } else if len == 4 || matches!(sql_type, SqlType::MacAddr) || len < 0 {
      'i'
    } else {
      'd'
    }
  }

  /// `pg_type.typbyval` for `sql_type`.
  #[inline]
  #[must_use]
  pub const fn type_byval(sql_type: SqlType) -> bool {
    // `macaddr8` is fixed-width but PostgreSQL keeps it pass-by-reference.
    (matches!(Self::type_len(sql_type), 1 | 2 | 4 | 8) && !matches!(sql_type, SqlType::MacAddr8))
      || matches!(sql_type, SqlType::Tid)
  }

  /// Catalog metadata of `sql_type`.
  #[inline]
  #[must_use]
  pub const fn meta(sql_type: SqlType) -> PgTypeMeta {
    let array_oid = match Self::array_oid(sql_type) {
      Some(oid) => oid.0,
      None => 0,
    };
    let elem_oid = match sql_type.array_element() {
      Some(element) => Self::oid(element).0,
      None => 0,
    };
    PgTypeMeta {
      sql_type,
      oid: Self::oid(sql_type).0,
      name: sql_type.name(),
      len: Self::type_len(sql_type),
      align: Self::type_align(sql_type),
      byval: Self::type_byval(sql_type),
      array_oid,
      elem_oid,
    }
  }

  /// Resolves a rendered PostgreSQL or anydb type name to its scalar type.
  ///
  /// Aliases accepted by the parser (`int`, `integer`, `float`, `i32`, ...)
  /// share this table so the binder, PL/pgSQL compiler and deparser cannot
  /// disagree about a spelling.
  #[must_use]
  pub fn sql_type_from_name(name: &str) -> Option<SqlType> {
    let text = name.trim().trim_matches('"').to_ascii_lowercase();
    Some(match text.as_str() {
      "timestamp with time zone" | "timestamptz" => SqlType::TimestampTz,
      "timestamp without time zone" | "timestamp" => SqlType::Timestamp,
      "time with time zone" | "timetz" => SqlType::TimeTz,
      "time without time zone" | "time" => SqlType::Time,
      "double precision" | "float8" | "f64" | "float" => SqlType::Float8,
      "character varying" => SqlType::Varchar,
      "character" | "char" => SqlType::Char,
      "bit varying" => SqlType::VarBit,
      "i8" | "int1" => SqlType::Int1,
      "u8" | "uint1" => SqlType::Uint1,
      "u16" | "uint2" => SqlType::Uint2,
      "u32" | "uint4" => SqlType::Uint4,
      "u64" | "uint8" => SqlType::Uint8,
      "i128" | "int16" => SqlType::Int128,
      "u128" | "uint16" => SqlType::Uint128,
      "i16" | "smallint" | "int2" | "smallserial" | "serial2" => SqlType::Int2,
      "i32" | "int" | "integer" | "int4" | "serial" | "serial4" => SqlType::Int4,
      "i64" | "bigint" | "int8" | "bigserial" | "serial8" => SqlType::Int8,
      "f32" | "real" | "float4" => SqlType::Float4,
      "boolean" | "bool" => SqlType::Bool,
      "decimal" | "numeric" => SqlType::Numeric,
      other => SqlType::list().find(|ty| ty.name() == other)?,
    })
  }

  /// Extension type named `name`, or `None` for a standard PostgreSQL type.
  ///
  /// Logical replication announces extension types with `Type ('Y')`, and the
  /// OID is assigned by the publisher rather than fixed here, so the name is
  /// the only stable key.
  #[must_use]
  pub fn extension_type(name: &str) -> Option<SqlType> {
    Some(match name {
      "i8" => SqlType::Int1,
      "u8" => SqlType::Uint1,
      "u16" => SqlType::Uint2,
      "u32" => SqlType::Uint4,
      "u64" => SqlType::Uint8,
      "i128" => SqlType::Int128,
      "u128" => SqlType::Uint128,
      "vector" => SqlType::Vector,
      "year" => SqlType::Year,
      "set64" => SqlType::Set64,
      "binary_float" => SqlType::BinaryFloat,
      "binary_double" => SqlType::BinaryDouble,
      "raw" => SqlType::Raw,
      "blob" => SqlType::Blob,
      "clob" => SqlType::Clob,
      "hash16" => SqlType::Hash16,
      "hash32" => SqlType::Hash32,
      "citext" => SqlType::Citext,
      "hstore" => SqlType::Hstore,
      _ => return None,
    })
  }

  /// Extension array catalog name (`_i8.._vector`) mapped to its scalar element type.
  #[must_use]
  pub fn extension_array_element(name: &str) -> Option<SqlType> {
    name.strip_prefix('_').and_then(Self::extension_type)
  }

  /// Extension array catalog name of `elem_ty`, or `None` for a builtin type.
  #[must_use]
  pub const fn extension_array_name(elem_ty: SqlType) -> Option<&'static str> {
    Some(match elem_ty {
      SqlType::Int1 => "_i8",
      SqlType::Uint1 => "_u8",
      SqlType::Uint2 => "_u16",
      SqlType::Uint4 => "_u32",
      SqlType::Uint8 => "_u64",
      SqlType::Int128 => "_i128",
      SqlType::Uint128 => "_u128",
      SqlType::Vector => "_vector",
      SqlType::Year => "_year",
      SqlType::Set64 => "_set64",
      SqlType::BinaryFloat => "_binary_float",
      SqlType::BinaryDouble => "_binary_double",
      SqlType::Raw => "_raw",
      SqlType::Blob => "_blob",
      SqlType::Clob => "_clob",
      SqlType::Hash16 => "_hash16",
      SqlType::Hash32 => "_hash32",
      SqlType::Citext => "_citext",
      SqlType::Hstore => "_hstore",
      _ => return None,
    })
  }
}

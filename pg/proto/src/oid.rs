//! Wire type OIDs, array OIDs and format codes.
//!
//! Scalar OIDs come from [`anydb_base::SqlType`], which already covers the
//! anydb extension integers. One-dimensional array OIDs use the stock
//! PostgreSQL values where they exist and a separate fixed extension range for
//! the extension integers.

use anydb_base::{Oid, SqlType};
use anydb_pg_err::OidMap;
use hipstr::LocalHipStr;
use ihash::HashMap;

/// One-dimensional array OIDs.
pub struct ArrayOid;

impl ArrayOid {
  /// First OID of the anydb extension array range.
  pub const EXT_BASE: u32 = OidMap::EXT_BASE + 0x100;
  /// `bool[]`.
  pub const BOOL: Oid = Oid::new(1_000);
  /// `bytea[]`.
  pub const BYTEA: Oid = Oid::new(1_001);
  /// `char[]`.
  pub const CHAR: Oid = Oid::new(1_002);
  /// `name[]`.
  pub const NAME: Oid = Oid::new(1_003);
  /// `int2[]`.
  pub const INT2: Oid = Oid::new(1_005);
  /// `int4[]`.
  pub const INT4: Oid = Oid::new(1_007);
  /// `text[]`.
  pub const TEXT: Oid = Oid::new(1_009);
  /// `xid[]`.
  pub const XID: Oid = Oid::new(1_011);
  /// `cid[]`.
  pub const CID: Oid = Oid::new(1_012);
  /// `bpchar[]`.
  pub const BPCHAR: Oid = Oid::new(1_014);
  /// `varchar[]`.
  pub const VARCHAR: Oid = Oid::new(1_015);
  /// `int8[]`.
  pub const INT8: Oid = Oid::new(1_016);
  /// `float4[]`.
  pub const FLOAT4: Oid = Oid::new(1_021);
  /// `float8[]`.
  pub const FLOAT8: Oid = Oid::new(1_022);
  /// `oid[]`.
  pub const OID: Oid = Oid::new(1_028);
  /// `inet[]`.
  pub const INET: Oid = Oid::new(1_041);
  /// `cidr[]`.
  pub const CIDR: Oid = Oid::new(651);
  /// `macaddr[]`.
  pub const MACADDR: Oid = Oid::new(1_040);
  /// `macaddr8[]`.
  pub const MACADDR8: Oid = Oid::new(775);
  /// `timestamp[]`.
  pub const TIMESTAMP: Oid = Oid::new(1_115);
  /// `date[]`.
  pub const DATE: Oid = Oid::new(1_182);
  /// `time[]`.
  pub const TIME: Oid = Oid::new(1_183);
  /// `timestamptz[]`.
  pub const TIMESTAMP_TZ: Oid = Oid::new(1_185);
  /// `interval[]`.
  pub const INTERVAL: Oid = Oid::new(1_187);
  /// `numeric[]`.
  pub const NUMERIC: Oid = Oid::new(1_231);
  /// `json[]`.
  pub const JSON: Oid = Oid::new(199);
  /// `jsonb[]`.
  pub const JSONB: Oid = Oid::new(3_807);
  /// `bit[]`.
  pub const BIT: Oid = Oid::new(1_561);
  /// `varbit[]`.
  pub const VAR_BIT: Oid = Oid::new(1_563);
  /// `uuid[]`.
  pub const UUID: Oid = Oid::new(2_951);
  /// `i8[]`, a anydb extension array.
  pub const INT1: Oid = Oid::new(Self::EXT_BASE + 1);
  /// `u8[]`.
  pub const UINT1: Oid = Oid::new(Self::EXT_BASE + 2);
  /// `u16[]`.
  pub const UINT2: Oid = Oid::new(Self::EXT_BASE + 3);
  /// `u32[]`.
  pub const UINT4: Oid = Oid::new(Self::EXT_BASE + 4);
  /// `u64[]`.
  pub const UINT8: Oid = Oid::new(Self::EXT_BASE + 5);
  /// `i128[]`.
  pub const INT128: Oid = Oid::new(OidMap::INT128_ARRAY);
  /// `u128[]`.
  pub const UINT128: Oid = Oid::new(OidMap::UINT128_ARRAY);
  /// `vector[]`.
  pub const VECTOR: Oid = Oid::new(OidMap::VECTOR_ARRAY);
}

/// Format of a parameter or result column.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[repr(i16)]
pub enum FormatCode {
  /// Textual representation.
  #[default]
  Text = 0,
  /// Binary representation.
  Binary = 1,
}

impl FormatCode {
  /// Wire encoding.
  #[inline]
  pub const fn as_i16(self) -> i16 {
    self as i16
  }

  /// Decodes the wire value, rejecting values outside `0..=1`.
  #[inline]
  pub const fn from_i16(value: i16) -> Option<Self> {
    match value {
      0 => Some(Self::Text),
      1 => Some(Self::Binary),
      _ => None,
    }
  }

  /// Whether this is the binary format.
  #[inline]
  pub const fn is_binary(self) -> bool {
    matches!(self, Self::Binary)
  }
}

/// OID of the one-dimensional array of `sql_type`.
#[inline]
pub const fn array_oid(sql_type: SqlType) -> Option<Oid> {
  OidMap::array_oid(sql_type)
}

/// Element type of a one-dimensional array OID.
#[inline]
pub const fn element_oid(array_oid: Oid) -> Option<SqlType> {
  OidMap::element_type(array_oid)
}

/// Whether `oid` names a one-dimensional array.
#[inline]
pub const fn is_array_oid(oid: Oid) -> bool {
  element_oid(oid).is_some()
}

/// `typlen` advertised in `RowDescription`, `-1` for variable width.
pub const fn type_len(sql_type: SqlType) -> i16 {
  match sql_type {
    SqlType::Bool | SqlType::Char | SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Uint2 => 2,
    SqlType::Int4
    | SqlType::Uint4
    | SqlType::Float4
    | SqlType::Oid
    | SqlType::Xid
    | SqlType::Cid
    | SqlType::Date => 4,
    SqlType::Int8
    | SqlType::Uint8
    | SqlType::Float8
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Time
    | SqlType::Money => 8,
    SqlType::Int128 | SqlType::Uint128 | SqlType::Uuid | SqlType::Interval => 16,
    // `timetz`: 8-byte time plus a 4-byte zone.
    SqlType::TimeTz => 12,
    SqlType::Name => 64,
    // `vector` and every other variable-width type.
    SqlType::Vector => -1,
    _ => -1,
  }
}

/// Extension type named `name`, or `None` for a standard PostgreSQL type.
///
/// Logical replication announces extension types with `Type ('Y')`, and the OID
/// is assigned by the publisher rather than fixed here, so the name is the only
/// stable key.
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
    _ => return None,
  })
}

/// Extension array catalog name (`_i8.._vector`) mapped to its scalar element type.
pub fn extension_array_element(name: &str) -> Option<SqlType> {
  name.strip_prefix('_').and_then(extension_type)
}

/// Session-local extension type OIDs learned from a logical replication stream.
///
/// Built-in OIDs are fixed by [`SqlType::oid`]; extension types are assigned by
/// the publisher, so a subscriber maps the announced `remote_oid` back to its
/// own [`SqlType`] (and element [`SqlType`] for extension arrays). Both
/// directions are kept so a `Relation` frame can resolve its column types and
/// a `Type` frame can be recorded by name.
#[derive(Debug, Clone, Default)]
pub struct DynamicOidMap {
  /// Remote OID to the local scalar type (or [`SqlType::AnyArray`] for arrays).
  oid_map: HashMap<u32, SqlType>,
  /// Remote array OID to the local extension element type.
  array_elem_map: HashMap<u32, SqlType>,
  /// Type name to the remote OID that announced it.
  name_map: HashMap<LocalHipStr<'static>, u32>,
}

impl DynamicOidMap {
  /// Creates an empty registry.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Records one announced extension type (scalar or array) and returns its
  /// local type (`SqlType::AnyArray` when `typname` names an extension array).
  ///
  /// A name outside the extension set is ignored and reported as `None`.
  pub fn learn(&mut self, remote_oid: u32, typname: &str) -> Option<SqlType> {
    if let Some(elem_ty) = extension_array_element(typname) {
      self.array_elem_map.insert(remote_oid, elem_ty);
      self.oid_map.insert(remote_oid, SqlType::AnyArray);
      self.name_map.insert(LocalHipStr::from(typname), remote_oid);
      return Some(SqlType::AnyArray);
    }
    let sql_type = extension_type(typname)?;
    self.oid_map.insert(remote_oid, sql_type);
    self.name_map.insert(LocalHipStr::from(typname), remote_oid);
    Some(sql_type)
  }

  /// Records an explicit scalar mapping learned from a `pg_type` query.
  pub fn insert(&mut self, remote_oid: u32, typname: &str, sql_type: SqlType) -> Option<SqlType> {
    self.name_map.insert(LocalHipStr::from(typname), remote_oid);
    self.oid_map.insert(remote_oid, sql_type)
  }

  /// Records an explicit extension array mapping learned from a `pg_type` query.
  pub fn insert_array(
    &mut self,
    remote_oid: u32,
    typname: &str,
    elem_type: SqlType,
  ) -> Option<SqlType> {
    self.name_map.insert(LocalHipStr::from(typname), remote_oid);
    self.oid_map.insert(remote_oid, SqlType::AnyArray);
    self.array_elem_map.insert(remote_oid, elem_type)
  }

  /// Local type previously learned for `remote_oid`.
  #[inline]
  pub fn resolve(&self, remote_oid: u32) -> Option<SqlType> {
    self.oid_map.get(&remote_oid).copied()
  }

  /// Local array element type previously learned for `remote_oid`.
  #[inline]
  pub fn resolve_array_elem(&self, remote_oid: u32) -> Option<SqlType> {
    self.array_elem_map.get(&remote_oid).copied()
  }

  /// Remote OID previously learned for `typname`.
  #[inline]
  pub fn oid_of(&self, typname: &str) -> Option<u32> {
    self.name_map.get(typname).copied()
  }

  /// Number of learned type OIDs.
  #[inline]
  pub fn len(&self) -> usize {
    self.oid_map.len()
  }

  /// Whether no extension type was learned yet.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.oid_map.is_empty()
  }
}

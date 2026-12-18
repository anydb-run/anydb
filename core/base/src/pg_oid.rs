//! PostgreSQL type OID table shared by the dialect error crate and the C-ABI host.
//!
//! PostgreSQL 19 `pg_type.dat` OIDs and the anydb extension range live in the
//! shared base crate so `db/pg/err` can re-export them while `plugin/pg_abi`
//! reaches the same contract without depending on a dialect crate. Extension
//! types PostgreSQL lacks natively start at [`OidMap::EXT_BASE`].

use crate::{Oid, SqlType};

/// PostgreSQL type OID table.
pub struct OidMap;

impl OidMap {
  /// First OID of the anydb extension range.
  pub const EXT_BASE: u32 = 0x6869_0000;

  /// PostgreSQL wire OID of `sql_type`.
  #[inline]
  #[must_use]
  pub const fn oid(sql_type: SqlType) -> Oid {
    Oid(match sql_type {
      SqlType::Bool => 16,
      SqlType::Bytea => 17,
      SqlType::Char => 18,
      SqlType::Name => 19,
      SqlType::Int8 => 20,
      SqlType::Int2 => 21,
      SqlType::Int2Vector => 22,
      SqlType::Int4 => 23,
      SqlType::Regproc => 24,
      SqlType::Text => 25,
      SqlType::Oid => 26,
      SqlType::Tid => 27,
      SqlType::Xid => 28,
      SqlType::Cid => 29,
      SqlType::OidVector => 30,
      SqlType::PgDdlCommand => 32,
      SqlType::Json => 114,
      SqlType::Xml => 142,
      SqlType::PgNodeTree => 194,
      SqlType::Smgr => 210,
      SqlType::TableAmHandler => 269,
      SqlType::IndexAmHandler => 325,
      SqlType::Point => 600,
      SqlType::Lseg => 601,
      SqlType::Path => 602,
      SqlType::Box => 603,
      SqlType::Polygon => 604,
      SqlType::Line => 628,
      SqlType::Cidr => 650,
      SqlType::Float4 => 700,
      SqlType::Float8 => 701,
      SqlType::Unknown => 705,
      SqlType::Circle => 718,
      SqlType::MacAddr8 => 774,
      SqlType::Money => 790,
      SqlType::MacAddr => 829,
      SqlType::Inet => 869,
      SqlType::AclItem => 1033,
      SqlType::Bpchar => 1042,
      SqlType::Varchar => 1043,
      SqlType::Date => 1082,
      SqlType::Time => 1083,
      SqlType::Timestamp => 1114,
      SqlType::TimestampTz => 1184,
      SqlType::Interval => 1186,
      SqlType::TimeTz => 1266,
      SqlType::Bit => 1560,
      SqlType::VarBit => 1562,
      SqlType::Numeric => 1700,
      SqlType::RefCursor => 1790,
      SqlType::Regprocedure => 2202,
      SqlType::Regoper => 2203,
      SqlType::Regoperator => 2204,
      SqlType::Regclass => 2205,
      SqlType::Regtype => 2206,
      SqlType::Record => 2249,
      SqlType::Cstring => 2275,
      SqlType::Any => 2276,
      SqlType::AnyArray => 2277,
      SqlType::Void => 2278,
      SqlType::Trigger => 2279,
      SqlType::LanguageHandler => 2280,
      SqlType::Internal => 2281,
      SqlType::AnyElement => 2283,
      SqlType::AnyNonArray => 2776,
      SqlType::Uuid => 2950,
      SqlType::TxidSnapshot => 2970,
      SqlType::FdwHandler => 3115,
      SqlType::PgLsn => 3220,
      SqlType::TsmHandler => 3310,
      SqlType::PgNdistinct => 3361,
      SqlType::PgDependency => 3402,
      SqlType::AnyEnum => 3500,
      SqlType::TsVector => 3614,
      SqlType::TsQuery => 3615,
      SqlType::GtsVector => 3642,
      SqlType::Regconfig => 3734,
      SqlType::Regdictionary => 3769,
      SqlType::Jsonb => 3802,
      SqlType::AnyRange => 3831,
      SqlType::EventTrigger => 3838,
      SqlType::Int4Range => 3904,
      SqlType::NumRange => 3906,
      SqlType::TsRange => 3908,
      SqlType::TsTzRange => 3910,
      SqlType::DateRange => 3912,
      SqlType::Int8Range => 3926,
      SqlType::Jsonpath => 4072,
      SqlType::Regnamespace => 4089,
      SqlType::Regrole => 4096,
      SqlType::Regcollation => 4191,
      SqlType::Int4MultiRange => 4451,
      SqlType::NumMultiRange => 4532,
      SqlType::TsMultiRange => 4533,
      SqlType::TsTzMultiRange => 4534,
      SqlType::DateMultiRange => 4535,
      SqlType::Int8MultiRange => 4536,
      SqlType::PgBrinBloomSummary => 4600,
      SqlType::PgBrinMinmaxMultiSummary => 4601,
      SqlType::PgMcvList => 5017,
      SqlType::PgSnapshot => 5038,
      SqlType::Xid8 => 5069,
      SqlType::AnyCompatible => 5077,
      SqlType::AnyCompatibleArray => 5078,
      SqlType::AnyCompatibleNonArray => 5079,
      SqlType::AnyCompatibleRange => 5080,
      SqlType::Int1 => 1751711745,
      SqlType::Uint1 => 1751711746,
      SqlType::Uint2 => 1751711747,
      SqlType::Uint4 => 1751711748,
      SqlType::Uint8 => 1751711749,
      SqlType::Int128 => 1751711750,
      SqlType::Uint128 => 1751711751,
      SqlType::Vector => 1751711752,
      SqlType::Year => 1751711753,
      SqlType::Set64 => 1751711754,
      SqlType::BinaryFloat => 1751711755,
      SqlType::BinaryDouble => 1751711756,
      SqlType::Raw => 1751711757,
      SqlType::Blob => 1751711758,
      SqlType::Clob => 1751711759,
      SqlType::BoolArray => 1_000,
      SqlType::ByteaArray => 1_001,
      SqlType::CharArray => 1_002,
      SqlType::NameArray => 1_003,
      SqlType::Int2Array => 1_005,
      SqlType::Int4Array => 1_007,
      SqlType::TextArray => 1_009,
      SqlType::OidArray => 1_028,
      SqlType::XidArray => 1_011,
      SqlType::CidArray => 1_012,
      SqlType::BpcharArray => 1_014,
      SqlType::VarcharArray => 1_015,
      SqlType::Int8Array => 1_016,
      SqlType::Float4Array => 1_021,
      SqlType::Float8Array => 1_022,
      SqlType::AclItemArray => 1_034,
      SqlType::InetArray => 1_041,
      SqlType::CidrArray => 651,
      SqlType::MacAddrArray => 1_040,
      SqlType::MacAddr8Array => 775,
      SqlType::TimestampArray => 1_115,
      SqlType::DateArray => 1_182,
      SqlType::TimeArray => 1_183,
      SqlType::TimestampTzArray => 1_185,
      SqlType::IntervalArray => 1_187,
      SqlType::NumericArray => 1_231,
      SqlType::JsonArray => 199,
      SqlType::JsonbArray => 3_807,
      SqlType::BitArray => 1_561,
      SqlType::VarBitArray => 1_563,
      SqlType::UuidArray => 2_951,
      SqlType::Int1Array => 1751712001,
      SqlType::Uint1Array => 1751712002,
      SqlType::Uint2Array => 1751712003,
      SqlType::Uint4Array => 1751712004,
      SqlType::Uint8Array => 1751712005,
      SqlType::Int128Array => 1751712006,
      SqlType::Uint128Array => 1751712007,
      SqlType::VectorArray => 1751712008,
      SqlType::YearArray => 1751712009,
      SqlType::Set64Array => 1751712010,
      SqlType::BinaryFloatArray => 1751712011,
      SqlType::BinaryDoubleArray => 1751712012,
      SqlType::RawArray => 1751712013,
      SqlType::BlobArray => 1751712014,
      SqlType::ClobArray => 1751712015,
      SqlType::RecordArray => 2287,
      SqlType::RegprocArray => 1008,
      SqlType::RegclassArray => 2210,
      SqlType::RegtypeArray => 2211,
      SqlType::RegnamespaceArray => 4090,
      SqlType::RegroleArray => 4097,
    })
  }

  /// Reverse of [`OidMap::oid`].
  #[inline]
  #[must_use]
  pub const fn from_oid(oid: Oid) -> Option<SqlType> {
    match oid.0 {
      16 => Some(SqlType::Bool),
      17 => Some(SqlType::Bytea),
      18 => Some(SqlType::Char),
      19 => Some(SqlType::Name),
      20 => Some(SqlType::Int8),
      21 => Some(SqlType::Int2),
      22 => Some(SqlType::Int2Vector),
      23 => Some(SqlType::Int4),
      24 => Some(SqlType::Regproc),
      25 => Some(SqlType::Text),
      26 => Some(SqlType::Oid),
      27 => Some(SqlType::Tid),
      28 => Some(SqlType::Xid),
      29 => Some(SqlType::Cid),
      30 => Some(SqlType::OidVector),
      32 => Some(SqlType::PgDdlCommand),
      114 => Some(SqlType::Json),
      142 => Some(SqlType::Xml),
      194 => Some(SqlType::PgNodeTree),
      210 => Some(SqlType::Smgr),
      269 => Some(SqlType::TableAmHandler),
      325 => Some(SqlType::IndexAmHandler),
      600 => Some(SqlType::Point),
      601 => Some(SqlType::Lseg),
      602 => Some(SqlType::Path),
      603 => Some(SqlType::Box),
      604 => Some(SqlType::Polygon),
      628 => Some(SqlType::Line),
      650 => Some(SqlType::Cidr),
      700 => Some(SqlType::Float4),
      701 => Some(SqlType::Float8),
      705 => Some(SqlType::Unknown),
      718 => Some(SqlType::Circle),
      774 => Some(SqlType::MacAddr8),
      790 => Some(SqlType::Money),
      829 => Some(SqlType::MacAddr),
      869 => Some(SqlType::Inet),
      1033 => Some(SqlType::AclItem),
      1042 => Some(SqlType::Bpchar),
      1043 => Some(SqlType::Varchar),
      1082 => Some(SqlType::Date),
      1083 => Some(SqlType::Time),
      1114 => Some(SqlType::Timestamp),
      1184 => Some(SqlType::TimestampTz),
      1186 => Some(SqlType::Interval),
      1266 => Some(SqlType::TimeTz),
      1560 => Some(SqlType::Bit),
      1562 => Some(SqlType::VarBit),
      1700 => Some(SqlType::Numeric),
      1790 => Some(SqlType::RefCursor),
      2202 => Some(SqlType::Regprocedure),
      2203 => Some(SqlType::Regoper),
      2204 => Some(SqlType::Regoperator),
      2205 => Some(SqlType::Regclass),
      2206 => Some(SqlType::Regtype),
      2249 => Some(SqlType::Record),
      2275 => Some(SqlType::Cstring),
      2276 => Some(SqlType::Any),
      2277 => Some(SqlType::AnyArray),
      2278 => Some(SqlType::Void),
      2279 => Some(SqlType::Trigger),
      2280 => Some(SqlType::LanguageHandler),
      2281 => Some(SqlType::Internal),
      2283 => Some(SqlType::AnyElement),
      2776 => Some(SqlType::AnyNonArray),
      2950 => Some(SqlType::Uuid),
      2970 => Some(SqlType::TxidSnapshot),
      3115 => Some(SqlType::FdwHandler),
      3220 => Some(SqlType::PgLsn),
      3310 => Some(SqlType::TsmHandler),
      3361 => Some(SqlType::PgNdistinct),
      3402 => Some(SqlType::PgDependency),
      3500 => Some(SqlType::AnyEnum),
      3614 => Some(SqlType::TsVector),
      3615 => Some(SqlType::TsQuery),
      3642 => Some(SqlType::GtsVector),
      3734 => Some(SqlType::Regconfig),
      3769 => Some(SqlType::Regdictionary),
      3802 => Some(SqlType::Jsonb),
      3831 => Some(SqlType::AnyRange),
      3838 => Some(SqlType::EventTrigger),
      3904 => Some(SqlType::Int4Range),
      3906 => Some(SqlType::NumRange),
      3908 => Some(SqlType::TsRange),
      3910 => Some(SqlType::TsTzRange),
      3912 => Some(SqlType::DateRange),
      3926 => Some(SqlType::Int8Range),
      4072 => Some(SqlType::Jsonpath),
      4089 => Some(SqlType::Regnamespace),
      4096 => Some(SqlType::Regrole),
      4191 => Some(SqlType::Regcollation),
      4451 => Some(SqlType::Int4MultiRange),
      4532 => Some(SqlType::NumMultiRange),
      4533 => Some(SqlType::TsMultiRange),
      4534 => Some(SqlType::TsTzMultiRange),
      4535 => Some(SqlType::DateMultiRange),
      4536 => Some(SqlType::Int8MultiRange),
      4600 => Some(SqlType::PgBrinBloomSummary),
      4601 => Some(SqlType::PgBrinMinmaxMultiSummary),
      5017 => Some(SqlType::PgMcvList),
      5038 => Some(SqlType::PgSnapshot),
      5069 => Some(SqlType::Xid8),
      5077 => Some(SqlType::AnyCompatible),
      5078 => Some(SqlType::AnyCompatibleArray),
      5079 => Some(SqlType::AnyCompatibleNonArray),
      5080 => Some(SqlType::AnyCompatibleRange),
      1751711745 => Some(SqlType::Int1),
      1751711746 => Some(SqlType::Uint1),
      1751711747 => Some(SqlType::Uint2),
      1751711748 => Some(SqlType::Uint4),
      1751711749 => Some(SqlType::Uint8),
      1751711750 => Some(SqlType::Int128),
      1751711751 => Some(SqlType::Uint128),
      1751711752 => Some(SqlType::Vector),
      1751711753 => Some(SqlType::Year),
      1751711754 => Some(SqlType::Set64),
      1751711755 => Some(SqlType::BinaryFloat),
      1751711756 => Some(SqlType::BinaryDouble),
      1751711757 => Some(SqlType::Raw),
      1751711758 => Some(SqlType::Blob),
      1751711759 => Some(SqlType::Clob),
      1_000 => Some(SqlType::BoolArray),
      1_001 => Some(SqlType::ByteaArray),
      1_002 => Some(SqlType::CharArray),
      1_003 => Some(SqlType::NameArray),
      1_005 => Some(SqlType::Int2Array),
      1_007 => Some(SqlType::Int4Array),
      1_009 => Some(SqlType::TextArray),
      1_028 => Some(SqlType::OidArray),
      1_011 => Some(SqlType::XidArray),
      1_012 => Some(SqlType::CidArray),
      1_014 => Some(SqlType::BpcharArray),
      1_015 => Some(SqlType::VarcharArray),
      1_016 => Some(SqlType::Int8Array),
      1_021 => Some(SqlType::Float4Array),
      1_022 => Some(SqlType::Float8Array),
      1_034 => Some(SqlType::AclItemArray),
      1_041 => Some(SqlType::InetArray),
      651 => Some(SqlType::CidrArray),
      1_040 => Some(SqlType::MacAddrArray),
      775 => Some(SqlType::MacAddr8Array),
      1_115 => Some(SqlType::TimestampArray),
      1_182 => Some(SqlType::DateArray),
      1_183 => Some(SqlType::TimeArray),
      1_185 => Some(SqlType::TimestampTzArray),
      1_187 => Some(SqlType::IntervalArray),
      1_231 => Some(SqlType::NumericArray),
      199 => Some(SqlType::JsonArray),
      3_807 => Some(SqlType::JsonbArray),
      1_561 => Some(SqlType::BitArray),
      1_563 => Some(SqlType::VarBitArray),
      2_951 => Some(SqlType::UuidArray),
      1751712001 => Some(SqlType::Int1Array),
      1751712002 => Some(SqlType::Uint1Array),
      1751712003 => Some(SqlType::Uint2Array),
      1751712004 => Some(SqlType::Uint4Array),
      1751712005 => Some(SqlType::Uint8Array),
      1751712006 => Some(SqlType::Int128Array),
      1751712007 => Some(SqlType::Uint128Array),
      1751712008 => Some(SqlType::VectorArray),
      1751712009 => Some(SqlType::YearArray),
      1751712010 => Some(SqlType::Set64Array),
      1751712011 => Some(SqlType::BinaryFloatArray),
      1751712012 => Some(SqlType::BinaryDoubleArray),
      1751712013 => Some(SqlType::RawArray),
      1751712014 => Some(SqlType::BlobArray),
      1751712015 => Some(SqlType::ClobArray),
      2287 => Some(SqlType::RecordArray),
      1008 => Some(SqlType::RegprocArray),
      2210 => Some(SqlType::RegclassArray),
      2211 => Some(SqlType::RegtypeArray),
      4090 => Some(SqlType::RegnamespaceArray),
      4097 => Some(SqlType::RegroleArray),
      _ => None,
    }
  }

  /// Whether `sql_type` belongs to the anydb extension range.
  #[inline]
  #[must_use]
  pub const fn is_extension(sql_type: SqlType) -> bool {
    Self::oid(sql_type).0 >= Self::EXT_BASE
  }

  /// Maps a scalar [`SqlType`] to its 1-D PostgreSQL array OID.
  ///
  /// The array pair table on [`SqlType`] is the single source of truth.
  #[inline]
  #[must_use]
  pub const fn array_oid(sql_type: SqlType) -> Option<Oid> {
    // Only scalar types name an array type; the reverse lookup of an array
    // type must stay unambiguous.
    if sql_type.is_array() {
      return None;
    }
    let array_ty = sql_type.array_of();
    if array_ty.array_element().is_some() {
      Some(Self::oid(array_ty))
    } else {
      None
    }
  }

  /// Reverse of [`OidMap::array_oid`].
  ///
  /// The catalog vector OIDs have their own scalar wire spelling and are not
  /// produced by [`OidMap::array_oid`], so parameter decoding keeps their text
  /// form instead of treating them as `{...}` arrays.
  #[inline]
  #[must_use]
  pub const fn element_type(array_oid: Oid) -> Option<SqlType> {
    match Self::from_oid(array_oid) {
      Some(ty) if !matches!(ty, SqlType::Int2Vector | SqlType::OidVector) => ty.array_element(),
      _ => None,
    }
  }

  /// Wire OID of a column, preferring the concrete array OID for `anyarray`.
  #[inline]
  #[must_use]
  pub const fn wire_oid(pg_type: SqlType, elem_type: Option<SqlType>) -> Oid {
    if matches!(pg_type, SqlType::AnyArray)
      && let Some(elem) = elem_type
      && let Some(arr_oid) = Self::array_oid(elem)
    {
      return arr_oid;
    }
    Self::oid(pg_type)
  }

  /// `pg_attribute.atttypid` including a user-defined enum type.
  ///
  /// The wire protocol keeps using [`Self::wire_oid`] so any PG client decodes
  /// the value as `text`; only catalog introspection exposes the enum OID.
  #[inline]
  #[must_use]
  pub const fn catalog_type_oid(
    pg_type: SqlType,
    elem_type: Option<SqlType>,
    enum_type_oid: Option<u32>,
    array_oid: Option<u32>,
  ) -> Oid {
    let array = pg_type.is_array() || matches!(pg_type, SqlType::AnyArray);
    match (enum_type_oid, array_oid) {
      (Some(_), Some(arr)) if array => Oid::new(arr),
      (Some(oid), _) => Oid::new(oid),
      (None, _) => Self::wire_oid(pg_type, elem_type),
    }
  }

  /// `bool`.
  pub const BOOL: u32 = 16;
  /// `bytea`.
  pub const BYTEA: u32 = 17;
  /// `"char"`.
  pub const CHAR: u32 = 18;
  /// `name`.
  pub const NAME: u32 = 19;
  /// `int8`.
  pub const INT8: u32 = 20;
  /// `int2`.
  pub const INT2: u32 = 21;
  /// `int2vector`.
  pub const INT2_VECTOR: u32 = 22;
  /// `int4`.
  pub const INT4: u32 = 23;
  /// `regproc`.
  pub const REGPROC: u32 = 24;
  /// `text`.
  pub const TEXT: u32 = 25;
  /// `oid`.
  pub const OID: u32 = 26;
  /// `tid`.
  pub const TID: u32 = 27;
  /// `xid`.
  pub const XID: u32 = 28;
  /// `cid`.
  pub const CID: u32 = 29;
  /// `oidvector`.
  pub const OID_VECTOR: u32 = 30;
  /// `pg_ddl_command`.
  pub const PG_DDL_COMMAND: u32 = 32;
  /// `json`.
  pub const JSON: u32 = 114;
  /// `xml`.
  pub const XML: u32 = 142;
  /// `pg_node_tree`.
  pub const PG_NODE_TREE: u32 = 194;
  /// `table_am_handler`.
  pub const TABLE_AM_HANDLER: u32 = 269;
  /// `index_am_handler`.
  pub const INDEX_AM_HANDLER: u32 = 325;
  /// `point`.
  pub const POINT: u32 = 600;
  /// `lseg`.
  pub const LSEG: u32 = 601;
  /// `path`.
  pub const PATH: u32 = 602;
  /// `box`.
  pub const BOX: u32 = 603;
  /// `polygon`.
  pub const POLYGON: u32 = 604;
  /// `line`.
  pub const LINE: u32 = 628;
  /// `cidr`.
  pub const CIDR: u32 = 650;
  /// `float4`.
  pub const FLOAT4: u32 = 700;
  /// `float8`.
  pub const FLOAT8: u32 = 701;
  /// `unknown`.
  pub const UNKNOWN: u32 = 705;
  /// `circle`.
  pub const CIRCLE: u32 = 718;
  /// `macaddr8`.
  pub const MACADDR8: u32 = 774;
  /// `money`.
  pub const MONEY: u32 = 790;
  /// `macaddr`.
  pub const MACADDR: u32 = 829;
  /// `inet`.
  pub const INET: u32 = 869;
  /// `aclitem`.
  pub const ACL_ITEM: u32 = 1033;
  /// `bpchar`.
  pub const BPCHAR: u32 = 1042;
  /// `varchar`.
  pub const VARCHAR: u32 = 1043;
  /// `date`.
  pub const DATE: u32 = 1082;
  /// `time`.
  pub const TIME: u32 = 1083;
  /// `timestamp`.
  pub const TIMESTAMP: u32 = 1114;
  /// `timestamptz`.
  pub const TIMESTAMP_TZ: u32 = 1184;
  /// `interval`.
  pub const INTERVAL: u32 = 1186;
  /// `timetz`.
  pub const TIME_TZ: u32 = 1266;
  /// `bit`.
  pub const BIT: u32 = 1560;
  /// `varbit`.
  pub const VAR_BIT: u32 = 1562;
  /// `numeric`.
  pub const NUMERIC: u32 = 1700;
  /// `refcursor`.
  pub const REF_CURSOR: u32 = 1790;
  /// `regprocedure`.
  pub const REGPROCEDURE: u32 = 2202;
  /// `regoper`.
  pub const REGOPER: u32 = 2203;
  /// `regoperator`.
  pub const REGOPERATOR: u32 = 2204;
  /// `regclass`.
  pub const REGCLASS: u32 = 2205;
  /// `regtype`.
  pub const REGTYPE: u32 = 2206;
  /// `record`.
  pub const RECORD: u32 = 2249;
  /// `cstring`.
  pub const CSTRING: u32 = 2275;
  /// `any`.
  pub const ANY: u32 = 2276;
  /// `anyarray`.
  pub const ANY_ARRAY: u32 = 2277;
  /// `void`.
  pub const VOID: u32 = 2278;
  /// `trigger`.
  pub const TRIGGER: u32 = 2279;
  /// `language_handler`.
  pub const LANGUAGE_HANDLER: u32 = 2280;
  /// `internal`.
  pub const INTERNAL: u32 = 2281;
  /// `anyelement`.
  pub const ANY_ELEMENT: u32 = 2283;
  /// `anynonarray`.
  pub const ANY_NON_ARRAY: u32 = 2776;
  /// `uuid`.
  pub const UUID: u32 = 2950;
  /// `txid_snapshot`.
  pub const TXID_SNAPSHOT: u32 = 2970;
  /// `fdw_handler`.
  pub const FDW_HANDLER: u32 = 3115;
  /// `pg_lsn`.
  pub const PG_LSN: u32 = 3220;
  /// `tsm_handler`.
  pub const TSM_HANDLER: u32 = 3310;
  /// `pg_ndistinct`.
  pub const PG_NDISTINCT: u32 = 3361;
  /// `pg_dependencies`.
  pub const PG_DEPENDENCY: u32 = 3402;
  /// `anyenum`.
  pub const ANY_ENUM: u32 = 3500;
  /// `tsvector`.
  pub const TS_VECTOR: u32 = 3614;
  /// `tsquery`.
  pub const TS_QUERY: u32 = 3615;
  /// `gtsvector`.
  pub const GTS_VECTOR: u32 = 3642;
  /// `regconfig`.
  pub const REGCONFIG: u32 = 3734;
  /// `regdictionary`.
  pub const REGDICTIONARY: u32 = 3769;
  /// `jsonb`.
  pub const JSONB: u32 = 3802;
  /// `anyrange`.
  pub const ANY_RANGE: u32 = 3831;
  /// `event_trigger`.
  pub const EVENT_TRIGGER: u32 = 3838;
  /// `int4range`.
  pub const INT4_RANGE: u32 = 3904;
  /// `numrange`.
  pub const NUM_RANGE: u32 = 3906;
  /// `tsrange`.
  pub const TS_RANGE: u32 = 3908;
  /// `tstzrange`.
  pub const TS_TZ_RANGE: u32 = 3910;
  /// `daterange`.
  pub const DATE_RANGE: u32 = 3912;
  /// `int8range`.
  pub const INT8_RANGE: u32 = 3926;
  /// `jsonpath`.
  pub const JSONPATH: u32 = 4072;
  /// `regnamespace`.
  pub const REGNAMESPACE: u32 = 4089;
  /// `regrole`.
  pub const REGROLE: u32 = 4096;
  /// `regcollation`.
  pub const REGCOLLATION: u32 = 4191;
  /// `int4multirange`.
  pub const INT4_MULTI_RANGE: u32 = 4451;
  /// `nummultirange`.
  pub const NUM_MULTI_RANGE: u32 = 4532;
  /// `tsmultirange`.
  pub const TS_MULTI_RANGE: u32 = 4533;
  /// `tstzmultirange`.
  pub const TS_TZ_MULTI_RANGE: u32 = 4534;
  /// `datemultirange`.
  pub const DATE_MULTI_RANGE: u32 = 4535;
  /// `int8multirange`.
  pub const INT8_MULTI_RANGE: u32 = 4536;
  /// `anymultirange` (PostgreSQL 14, `pg_type.dat` 4537).
  pub const ANY_MULTI_RANGE: u32 = 4_537;
  /// `anycompatiblemultirange` (PostgreSQL 14, `pg_type.dat` 4538).
  pub const ANY_COMPATIBLE_MULTI_RANGE: u32 = 4_538;
  /// `pg_brin_bloom_summary`.
  pub const PG_BRIN_BLOOM_SUMMARY: u32 = 4600;
  /// `pg_brin_minmax_multi_summary`.
  pub const PG_BRIN_MINMAX_MULTI_SUMMARY: u32 = 4601;
  /// `pg_mcv_list`.
  pub const PG_MCV_LIST: u32 = 5017;
  /// `pg_snapshot`.
  pub const PG_SNAPSHOT: u32 = 5038;
  /// `xid8`.
  pub const XID8: u32 = 5069;
  /// `anycompatible`.
  pub const ANY_COMPATIBLE: u32 = 5077;
  /// `anycompatiblearray`.
  pub const ANY_COMPATIBLE_ARRAY: u32 = 5078;
  /// `anycompatiblenonarray`.
  pub const ANY_COMPATIBLE_NON_ARRAY: u32 = 5079;
  /// `anycompatiblerange`.
  pub const ANY_COMPATIBLE_RANGE: u32 = 5080;
  /// `oid8` (PostgreSQL 19, `pg_type.dat` 6437).
  pub const OID8: u32 = 6_437;
  /// `regdatabase` (PostgreSQL 18, `pg_type.dat` 6490).
  pub const REGDATABASE: u32 = 6_490;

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

  /// `_bool`.
  pub const BOOL_ARRAY: u32 = 1_000;
  /// `_bytea`.
  pub const BYTEA_ARRAY: u32 = 1_001;
  /// `_char`.
  pub const CHAR_ARRAY: u32 = 1_002;
  /// `_name`.
  pub const NAME_ARRAY: u32 = 1_003;
  /// `_int2`.
  pub const INT2_ARRAY: u32 = 1_005;
  /// `_int4`.
  pub const INT4_ARRAY: u32 = 1_007;
  /// `_text`.
  pub const TEXT_ARRAY: u32 = 1_009;
  /// `_oid`.
  pub const OID_ARRAY: u32 = 1_028;
  /// `_xid`.
  pub const XID_ARRAY: u32 = 1_011;
  /// `_cid`.
  pub const CID_ARRAY: u32 = 1_012;
  /// `_bpchar`.
  pub const BPCHAR_ARRAY: u32 = 1_014;
  /// `_varchar`.
  pub const VARCHAR_ARRAY: u32 = 1_015;
  /// `_int8`.
  pub const INT8_ARRAY: u32 = 1_016;
  /// `_float4`.
  pub const FLOAT4_ARRAY: u32 = 1_021;
  /// `_float8`.
  pub const FLOAT8_ARRAY: u32 = 1_022;
  /// `_aclitem`.
  pub const ACL_ITEM_ARRAY: u32 = 1_034;
  /// `_inet`.
  pub const INET_ARRAY: u32 = 1_041;
  /// `_cidr`.
  pub const CIDR_ARRAY: u32 = 651;
  /// `_macaddr`.
  pub const MACADDR_ARRAY: u32 = 1_040;
  /// `_macaddr8`.
  pub const MACADDR8_ARRAY: u32 = 775;
  /// `_timestamp`.
  pub const TIMESTAMP_ARRAY: u32 = 1_115;
  /// `_date`.
  pub const DATE_ARRAY: u32 = 1_182;
  /// `_time`.
  pub const TIME_ARRAY: u32 = 1_183;
  /// `_timestamptz`.
  pub const TIMESTAMP_TZ_ARRAY: u32 = 1_185;
  /// `_interval`.
  pub const INTERVAL_ARRAY: u32 = 1_187;
  /// `_numeric`.
  pub const NUMERIC_ARRAY: u32 = 1_231;
  /// `_json`.
  pub const JSON_ARRAY: u32 = 199;
  /// `_jsonb`.
  pub const JSONB_ARRAY: u32 = 3_807;
  /// `_bit`.
  pub const BIT_ARRAY: u32 = 1_561;
  /// `_varbit`.
  pub const VAR_BIT_ARRAY: u32 = 1_563;
  /// `_uuid`.
  pub const UUID_ARRAY: u32 = 2_951;
}

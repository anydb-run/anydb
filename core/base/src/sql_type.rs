//! PostgreSQL 19 built-in types, the anydb extension integer widths and the
//! MariaDB / Oracle scalar types that have no PostgreSQL counterpart.

use strum::{EnumIter, IntoEnumIterator};

use crate::id::Oid;

/// PostgreSQL type OID table.
///
/// Stock entries follow `pg_type`. Types PostgreSQL lacks natively use a
/// fixed anydb range starting at [`OidMap::EXT_BASE`], keeping the mapping
/// deterministic across versions and hosts.
pub struct OidMap;

impl OidMap {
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
  /// `smgr`.
  pub const SMGR: u32 = 210;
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
  pub const ACL_ITEM: u32 = 1_033;
  /// `bpchar`.
  pub const BPCHAR: u32 = 1_042;
  /// `varchar`.
  pub const VARCHAR: u32 = 1_043;
  /// `date`.
  pub const DATE: u32 = 1_082;
  /// `time`.
  pub const TIME: u32 = 1_083;
  /// `timestamp`.
  pub const TIMESTAMP: u32 = 1_114;
  /// `timestamptz`.
  pub const TIMESTAMP_TZ: u32 = 1_184;
  /// `interval`.
  pub const INTERVAL: u32 = 1_186;
  /// `timetz`.
  pub const TIME_TZ: u32 = 1_266;
  /// `bit`.
  pub const BIT: u32 = 1_560;
  /// `varbit`.
  pub const VAR_BIT: u32 = 1_562;
  /// `numeric`.
  pub const NUMERIC: u32 = 1_700;
  /// `refcursor`.
  pub const REF_CURSOR: u32 = 1_790;
  /// `regprocedure`.
  pub const REGPROCEDURE: u32 = 2_202;
  /// `regoper`.
  pub const REGOPER: u32 = 2_203;
  /// `regoperator`.
  pub const REGOPERATOR: u32 = 2_204;
  /// `regclass`.
  pub const REGCLASS: u32 = 2_205;
  /// `regtype`.
  pub const REGTYPE: u32 = 2_206;
  /// `record`.
  pub const RECORD: u32 = 2_249;
  /// `cstring`.
  pub const CSTRING: u32 = 2_275;
  /// `any`.
  pub const ANY: u32 = 2_276;
  /// `anyarray`.
  pub const ANY_ARRAY: u32 = 2_277;
  /// `void`.
  pub const VOID: u32 = 2_278;
  /// `trigger`.
  pub const TRIGGER: u32 = 2_279;
  /// `language_handler`.
  pub const LANGUAGE_HANDLER: u32 = 2_280;
  /// `internal`.
  pub const INTERNAL: u32 = 2_281;
  /// `anyelement`.
  pub const ANY_ELEMENT: u32 = 2_283;
  /// `anynonarray`.
  pub const ANY_NON_ARRAY: u32 = 2_776;
  /// `uuid`.
  pub const UUID: u32 = 2_950;
  /// `txid_snapshot`.
  pub const TXID_SNAPSHOT: u32 = 2_970;
  /// `fdw_handler`.
  pub const FDW_HANDLER: u32 = 3_115;
  /// `pg_lsn`.
  pub const PG_LSN: u32 = 3_220;
  /// `tsm_handler`.
  pub const TSM_HANDLER: u32 = 3_310;
  /// `pg_ndistinct`.
  pub const PG_NDISTINCT: u32 = 3_361;
  /// `pg_dependencies`.
  pub const PG_DEPENDENCY: u32 = 3_402;
  /// `anyenum`.
  pub const ANY_ENUM: u32 = 3_500;
  /// `tsvector`.
  pub const TS_VECTOR: u32 = 3_614;
  /// `tsquery`.
  pub const TS_QUERY: u32 = 3_615;
  /// `gtsvector`.
  pub const GTS_VECTOR: u32 = 3_642;
  /// `regconfig`.
  pub const REGCONFIG: u32 = 3_734;
  /// `regdictionary`.
  pub const REGDICTIONARY: u32 = 3_769;
  /// `jsonb`.
  pub const JSONB: u32 = 3_802;
  /// `anyrange`.
  pub const ANY_RANGE: u32 = 3_831;
  /// `event_trigger`.
  pub const EVENT_TRIGGER: u32 = 3_838;
  /// `int4range`.
  pub const INT4_RANGE: u32 = 3_904;
  /// `numrange`.
  pub const NUM_RANGE: u32 = 3_906;
  /// `tsrange`.
  pub const TS_RANGE: u32 = 3_908;
  /// `tstzrange`.
  pub const TS_TZ_RANGE: u32 = 3_910;
  /// `daterange`.
  pub const DATE_RANGE: u32 = 3_912;
  /// `int8range`.
  pub const INT8_RANGE: u32 = 3_926;
  /// `jsonpath`.
  pub const JSONPATH: u32 = 4_072;
  /// `regnamespace`.
  pub const REGNAMESPACE: u32 = 4_089;
  /// `regrole`.
  pub const REGROLE: u32 = 4_096;
  /// `regcollation`.
  pub const REGCOLLATION: u32 = 4_191;
  /// `int4multirange`.
  pub const INT4_MULTI_RANGE: u32 = 4_451;
  /// `nummultirange`.
  pub const NUM_MULTI_RANGE: u32 = 4_532;
  /// `tsmultirange`.
  pub const TS_MULTI_RANGE: u32 = 4_533;
  /// `tstzmultirange`.
  pub const TS_TZ_MULTI_RANGE: u32 = 4_534;
  /// `datemultirange`.
  pub const DATE_MULTI_RANGE: u32 = 4_535;
  /// `int8multirange`.
  pub const INT8_MULTI_RANGE: u32 = 4_536;
  /// `pg_brin_bloom_summary`.
  pub const PG_BRIN_BLOOM_SUMMARY: u32 = 4_600;
  /// `pg_brin_minmax_multi_summary`.
  pub const PG_BRIN_MINMAX_MULTI_SUMMARY: u32 = 4_601;
  /// `pg_mcv_list`.
  pub const PG_MCV_LIST: u32 = 5_017;
  /// `pg_snapshot`.
  pub const PG_SNAPSHOT: u32 = 5_038;
  /// `xid8`.
  pub const XID8: u32 = 5_069;
  /// `anycompatible`.
  pub const ANY_COMPATIBLE: u32 = 5_077;
  /// `anycompatiblearray`.
  pub const ANY_COMPATIBLE_ARRAY: u32 = 5_078;
  /// `anycompatiblenonarray`.
  pub const ANY_COMPATIBLE_NON_ARRAY: u32 = 5_079;
  /// `anycompatiblerange`.
  pub const ANY_COMPATIBLE_RANGE: u32 = 5_080;

  /// First OID of the anydb extension range.
  pub const EXT_BASE: u32 = 0x6869_0000;
  /// Signed 8-bit integer.
  pub const INT1: u32 = Self::EXT_BASE + 1;
  /// Unsigned 8-bit integer.
  pub const UINT1: u32 = Self::EXT_BASE + 2;
  /// Unsigned 16-bit integer.
  pub const UINT2: u32 = Self::EXT_BASE + 3;
  /// Unsigned 32-bit integer.
  pub const UINT4: u32 = Self::EXT_BASE + 4;
  /// Unsigned 64-bit integer.
  pub const UINT8: u32 = Self::EXT_BASE + 5;
  /// Signed 128-bit integer.
  pub const INT128: u32 = Self::EXT_BASE + 6;
  /// Unsigned 128-bit integer.
  pub const UINT128: u32 = Self::EXT_BASE + 7;
  /// `vector` (pgvector-compatible float4 vector).
  pub const VECTOR: u32 = Self::EXT_BASE + 8;
  /// MariaDB `YEAR`.
  pub const YEAR: u32 = Self::EXT_BASE + 9;
  /// MariaDB `SET` with up to 64 members.
  pub const SET64: u32 = Self::EXT_BASE + 10;
  /// Oracle `BINARY_FLOAT`.
  pub const BINARY_FLOAT: u32 = Self::EXT_BASE + 11;
  /// Oracle `BINARY_DOUBLE`.
  pub const BINARY_DOUBLE: u32 = Self::EXT_BASE + 12;
  /// Oracle `RAW`.
  pub const RAW: u32 = Self::EXT_BASE + 13;
  /// Oracle `BLOB`.
  pub const BLOB: u32 = Self::EXT_BASE + 14;
  /// Oracle `CLOB`.
  pub const CLOB: u32 = Self::EXT_BASE + 15;

  /// First OID of the anydb extension array range.
  pub const ARRAY_EXT_BASE: u32 = Self::EXT_BASE + 0x100;
  /// `i8[]`.
  pub const INT1_ARRAY: u32 = Self::ARRAY_EXT_BASE + 1;
  /// `u8[]`.
  pub const UINT1_ARRAY: u32 = Self::ARRAY_EXT_BASE + 2;
  /// `u16[]`.
  pub const UINT2_ARRAY: u32 = Self::ARRAY_EXT_BASE + 3;
  /// `u32[]`.
  pub const UINT4_ARRAY: u32 = Self::ARRAY_EXT_BASE + 4;
  /// `u64[]`.
  pub const UINT8_ARRAY: u32 = Self::ARRAY_EXT_BASE + 5;
  /// `i128[]`.
  pub const INT128_ARRAY: u32 = Self::ARRAY_EXT_BASE + 6;
  /// `u128[]`.
  pub const UINT128_ARRAY: u32 = Self::ARRAY_EXT_BASE + 7;
  /// `vector[]`.
  pub const VECTOR_ARRAY: u32 = Self::ARRAY_EXT_BASE + 8;
  /// `year[]`.
  pub const YEAR_ARRAY: u32 = Self::ARRAY_EXT_BASE + 9;
  /// `set64[]`.
  pub const SET64_ARRAY: u32 = Self::ARRAY_EXT_BASE + 10;
  /// `binary_float[]`.
  pub const BINARY_FLOAT_ARRAY: u32 = Self::ARRAY_EXT_BASE + 11;
  /// `binary_double[]`.
  pub const BINARY_DOUBLE_ARRAY: u32 = Self::ARRAY_EXT_BASE + 12;
  /// `raw[]`.
  pub const RAW_ARRAY: u32 = Self::ARRAY_EXT_BASE + 13;
  /// `blob[]`.
  pub const BLOB_ARRAY: u32 = Self::ARRAY_EXT_BASE + 14;
  /// `clob[]`.
  pub const CLOB_ARRAY: u32 = Self::ARRAY_EXT_BASE + 15;

  /// Maps a scalar [`SqlType`] to its 1-D PostgreSQL array OID.
  pub const fn array_oid(sql_type: SqlType) -> Option<Oid> {
    Some(Oid(match sql_type {
      SqlType::Bool => 1_000,
      SqlType::Bytea => 1_001,
      SqlType::Char => 1_002,
      SqlType::Name => 1_003,
      SqlType::Int2 => 1_005,
      SqlType::Int4 => 1_007,
      SqlType::Text => 1_009,
      SqlType::Oid => 1_028,
      SqlType::Xid => 1_011,
      SqlType::Cid => 1_012,
      SqlType::Bpchar => 1_014,
      SqlType::Varchar => 1_015,
      SqlType::Int8 => 1_016,
      SqlType::Float4 => 1_021,
      SqlType::Float8 => 1_022,
      SqlType::Inet => 1_041,
      SqlType::Cidr => 651,
      SqlType::MacAddr => 1_040,
      SqlType::MacAddr8 => 775,
      SqlType::Timestamp => 1_115,
      SqlType::Date => 1_182,
      SqlType::Time => 1_183,
      SqlType::TimestampTz => 1_185,
      SqlType::Interval => 1_187,
      SqlType::Numeric => 1_231,
      SqlType::Json => 199,
      SqlType::Jsonb => 3_807,
      SqlType::Bit => 1_561,
      SqlType::VarBit => 1_563,
      SqlType::Uuid => 2_951,
      SqlType::Int1 => Self::INT1_ARRAY,
      SqlType::Uint1 => Self::UINT1_ARRAY,
      SqlType::Uint2 => Self::UINT2_ARRAY,
      SqlType::Uint4 => Self::UINT4_ARRAY,
      SqlType::Uint8 => Self::UINT8_ARRAY,
      SqlType::Int128 => Self::INT128_ARRAY,
      SqlType::Uint128 => Self::UINT128_ARRAY,
      SqlType::Vector => Self::VECTOR_ARRAY,
      SqlType::Year => Self::YEAR_ARRAY,
      SqlType::Set64 => Self::SET64_ARRAY,
      SqlType::BinaryFloat => Self::BINARY_FLOAT_ARRAY,
      SqlType::BinaryDouble => Self::BINARY_DOUBLE_ARRAY,
      SqlType::Raw => Self::RAW_ARRAY,
      SqlType::Blob => Self::BLOB_ARRAY,
      SqlType::Clob => Self::CLOB_ARRAY,
      _ => return None,
    }))
  }

  /// Reverse of [`OidMap::array_oid`].
  pub const fn element_type(array_oid: Oid) -> Option<SqlType> {
    Some(match array_oid.0 {
      1_000 => SqlType::Bool,
      1_001 => SqlType::Bytea,
      1_002 => SqlType::Char,
      1_003 => SqlType::Name,
      1_005 => SqlType::Int2,
      1_007 => SqlType::Int4,
      1_009 => SqlType::Text,
      1_028 => SqlType::Oid,
      1_011 => SqlType::Xid,
      1_012 => SqlType::Cid,
      1_014 => SqlType::Bpchar,
      1_015 => SqlType::Varchar,
      1_016 => SqlType::Int8,
      1_021 => SqlType::Float4,
      1_022 => SqlType::Float8,
      1_041 => SqlType::Inet,
      651 => SqlType::Cidr,
      1_040 => SqlType::MacAddr,
      775 => SqlType::MacAddr8,
      1_115 => SqlType::Timestamp,
      1_182 => SqlType::Date,
      1_183 => SqlType::Time,
      1_185 => SqlType::TimestampTz,
      1_187 => SqlType::Interval,
      1_231 => SqlType::Numeric,
      199 => SqlType::Json,
      3_807 => SqlType::Jsonb,
      1_561 => SqlType::Bit,
      1_563 => SqlType::VarBit,
      2_951 => SqlType::Uuid,
      Self::INT1_ARRAY => SqlType::Int1,
      Self::UINT1_ARRAY => SqlType::Uint1,
      Self::UINT2_ARRAY => SqlType::Uint2,
      Self::UINT4_ARRAY => SqlType::Uint4,
      Self::UINT8_ARRAY => SqlType::Uint8,
      Self::INT128_ARRAY => SqlType::Int128,
      Self::UINT128_ARRAY => SqlType::Uint128,
      Self::VECTOR_ARRAY => SqlType::Vector,
      Self::YEAR_ARRAY => SqlType::Year,
      Self::SET64_ARRAY => SqlType::Set64,
      Self::BINARY_FLOAT_ARRAY => SqlType::BinaryFloat,
      Self::BINARY_DOUBLE_ARRAY => SqlType::BinaryDouble,
      Self::RAW_ARRAY => SqlType::Raw,
      Self::BLOB_ARRAY => SqlType::Blob,
      Self::CLOB_ARRAY => SqlType::Clob,
      _ => return None,
    })
  }
}

/// Declares the SQL type enum and its OID/name tables from one entry list.
macro_rules! sql_type_table {
  ($( $variant:ident => $name:literal, $oid:path; )*) => {
    /// A SQL scalar type supported by anydb.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, EnumIter)]
    pub enum SqlType {
      $( #[doc = $name] $variant, )*
    }

    impl SqlType {
      /// Every type in stable `pg_type` order.
      pub fn list() -> impl Iterator<Item = Self> {
        Self::iter()
      }

      /// PostgreSQL type OID exposed on the wire.
      pub const fn oid(self) -> Oid {
        Oid(match self {
          $( Self::$variant => $oid, )*
        })
      }

      /// Reverse of [`SqlType::oid`].
      pub const fn from_oid(oid: Oid) -> Option<Self> {
        Some(match oid.0 {
          $( $oid => Self::$variant, )*
          _ => return None,
        })
      }

      /// Stable lower-case name used by catalogs and diagnostics.
      pub const fn name(self) -> &'static str {
        match self {
          $( Self::$variant => $name, )*
        }
      }
    }
  };
}

sql_type_table! {
  Bool => "bool", OidMap::BOOL;
  Bytea => "bytea", OidMap::BYTEA;
  Char => "char", OidMap::CHAR;
  Name => "name", OidMap::NAME;
  Int8 => "int8", OidMap::INT8;
  Int2 => "int2", OidMap::INT2;
  Int2Vector => "int2vector", OidMap::INT2_VECTOR;
  Int4 => "int4", OidMap::INT4;
  Regproc => "regproc", OidMap::REGPROC;
  Text => "text", OidMap::TEXT;
  Oid => "oid", OidMap::OID;
  Tid => "tid", OidMap::TID;
  Xid => "xid", OidMap::XID;
  Cid => "cid", OidMap::CID;
  OidVector => "oidvector", OidMap::OID_VECTOR;
  PgDdlCommand => "pg_ddl_command", OidMap::PG_DDL_COMMAND;
  Json => "json", OidMap::JSON;
  Xml => "xml", OidMap::XML;
  PgNodeTree => "pg_node_tree", OidMap::PG_NODE_TREE;
  Smgr => "smgr", OidMap::SMGR;
  TableAmHandler => "table_am_handler", OidMap::TABLE_AM_HANDLER;
  IndexAmHandler => "index_am_handler", OidMap::INDEX_AM_HANDLER;
  Point => "point", OidMap::POINT;
  Lseg => "lseg", OidMap::LSEG;
  Path => "path", OidMap::PATH;
  Box => "box", OidMap::BOX;
  Polygon => "polygon", OidMap::POLYGON;
  Line => "line", OidMap::LINE;
  Cidr => "cidr", OidMap::CIDR;
  Float4 => "float4", OidMap::FLOAT4;
  Float8 => "float8", OidMap::FLOAT8;
  Unknown => "unknown", OidMap::UNKNOWN;
  Circle => "circle", OidMap::CIRCLE;
  MacAddr8 => "macaddr8", OidMap::MACADDR8;
  Money => "money", OidMap::MONEY;
  MacAddr => "macaddr", OidMap::MACADDR;
  Inet => "inet", OidMap::INET;
  AclItem => "aclitem", OidMap::ACL_ITEM;
  Bpchar => "bpchar", OidMap::BPCHAR;
  Varchar => "varchar", OidMap::VARCHAR;
  Date => "date", OidMap::DATE;
  Time => "time", OidMap::TIME;
  Timestamp => "timestamp", OidMap::TIMESTAMP;
  TimestampTz => "timestamptz", OidMap::TIMESTAMP_TZ;
  Interval => "interval", OidMap::INTERVAL;
  TimeTz => "timetz", OidMap::TIME_TZ;
  Bit => "bit", OidMap::BIT;
  VarBit => "varbit", OidMap::VAR_BIT;
  Numeric => "numeric", OidMap::NUMERIC;
  RefCursor => "refcursor", OidMap::REF_CURSOR;
  Regprocedure => "regprocedure", OidMap::REGPROCEDURE;
  Regoper => "regoper", OidMap::REGOPER;
  Regoperator => "regoperator", OidMap::REGOPERATOR;
  Regclass => "regclass", OidMap::REGCLASS;
  Regtype => "regtype", OidMap::REGTYPE;
  Record => "record", OidMap::RECORD;
  Cstring => "cstring", OidMap::CSTRING;
  Any => "any", OidMap::ANY;
  AnyArray => "anyarray", OidMap::ANY_ARRAY;
  Void => "void", OidMap::VOID;
  Trigger => "trigger", OidMap::TRIGGER;
  LanguageHandler => "language_handler", OidMap::LANGUAGE_HANDLER;
  Internal => "internal", OidMap::INTERNAL;
  AnyElement => "anyelement", OidMap::ANY_ELEMENT;
  AnyNonArray => "anynonarray", OidMap::ANY_NON_ARRAY;
  Uuid => "uuid", OidMap::UUID;
  TxidSnapshot => "txid_snapshot", OidMap::TXID_SNAPSHOT;
  FdwHandler => "fdw_handler", OidMap::FDW_HANDLER;
  PgLsn => "pg_lsn", OidMap::PG_LSN;
  TsmHandler => "tsm_handler", OidMap::TSM_HANDLER;
  PgNdistinct => "pg_ndistinct", OidMap::PG_NDISTINCT;
  PgDependency => "pg_dependencies", OidMap::PG_DEPENDENCY;
  AnyEnum => "anyenum", OidMap::ANY_ENUM;
  TsVector => "tsvector", OidMap::TS_VECTOR;
  TsQuery => "tsquery", OidMap::TS_QUERY;
  GtsVector => "gtsvector", OidMap::GTS_VECTOR;
  Regconfig => "regconfig", OidMap::REGCONFIG;
  Regdictionary => "regdictionary", OidMap::REGDICTIONARY;
  Jsonb => "jsonb", OidMap::JSONB;
  AnyRange => "anyrange", OidMap::ANY_RANGE;
  EventTrigger => "event_trigger", OidMap::EVENT_TRIGGER;
  Int4Range => "int4range", OidMap::INT4_RANGE;
  NumRange => "numrange", OidMap::NUM_RANGE;
  TsRange => "tsrange", OidMap::TS_RANGE;
  TsTzRange => "tstzrange", OidMap::TS_TZ_RANGE;
  DateRange => "daterange", OidMap::DATE_RANGE;
  Int8Range => "int8range", OidMap::INT8_RANGE;
  Jsonpath => "jsonpath", OidMap::JSONPATH;
  Regnamespace => "regnamespace", OidMap::REGNAMESPACE;
  Regrole => "regrole", OidMap::REGROLE;
  Regcollation => "regcollation", OidMap::REGCOLLATION;
  Int4MultiRange => "int4multirange", OidMap::INT4_MULTI_RANGE;
  NumMultiRange => "nummultirange", OidMap::NUM_MULTI_RANGE;
  TsMultiRange => "tsmultirange", OidMap::TS_MULTI_RANGE;
  TsTzMultiRange => "tstzmultirange", OidMap::TS_TZ_MULTI_RANGE;
  DateMultiRange => "datemultirange", OidMap::DATE_MULTI_RANGE;
  Int8MultiRange => "int8multirange", OidMap::INT8_MULTI_RANGE;
  PgBrinBloomSummary => "pg_brin_bloom_summary", OidMap::PG_BRIN_BLOOM_SUMMARY;
  PgBrinMinmaxMultiSummary => "pg_brin_minmax_multi_summary", OidMap::PG_BRIN_MINMAX_MULTI_SUMMARY;
  PgMcvList => "pg_mcv_list", OidMap::PG_MCV_LIST;
  PgSnapshot => "pg_snapshot", OidMap::PG_SNAPSHOT;
  Xid8 => "xid8", OidMap::XID8;
  AnyCompatible => "anycompatible", OidMap::ANY_COMPATIBLE;
  AnyCompatibleArray => "anycompatiblearray", OidMap::ANY_COMPATIBLE_ARRAY;
  AnyCompatibleNonArray => "anycompatiblenonarray", OidMap::ANY_COMPATIBLE_NON_ARRAY;
  AnyCompatibleRange => "anycompatiblerange", OidMap::ANY_COMPATIBLE_RANGE;
  Int1 => "i8", OidMap::INT1;
  Uint1 => "u8", OidMap::UINT1;
  Uint2 => "u16", OidMap::UINT2;
  Uint4 => "u32", OidMap::UINT4;
  Uint8 => "u64", OidMap::UINT8;
  Int128 => "i128", OidMap::INT128;
  Uint128 => "u128", OidMap::UINT128;
  Vector => "vector", OidMap::VECTOR;
  Year => "year", OidMap::YEAR;
  Set64 => "set64", OidMap::SET64;
  BinaryFloat => "binary_float", OidMap::BINARY_FLOAT;
  BinaryDouble => "binary_double", OidMap::BINARY_DOUBLE;
  Raw => "raw", OidMap::RAW;
  Blob => "blob", OidMap::BLOB;
  Clob => "clob", OidMap::CLOB;
}

impl SqlType {
  /// Whether the type belongs to the anydb extension range.
  #[inline]
  pub const fn is_extension(self) -> bool {
    self.oid().0 >= OidMap::EXT_BASE
  }

  /// Whether the type carries an integer value.
  pub const fn is_integer(self) -> bool {
    matches!(
      self,
      Self::Int8
        | Self::Int2
        | Self::Int4
        | Self::Int1
        | Self::Uint1
        | Self::Uint2
        | Self::Uint4
        | Self::Uint8
        | Self::Int128
        | Self::Uint128
        | Self::Year
    )
  }

  /// Whether the type is numeric.
  pub const fn is_numeric(self) -> bool {
    matches!(
      self,
      Self::Numeric | Self::Float4 | Self::Float8 | Self::BinaryFloat | Self::BinaryDouble
    ) || self.is_integer()
  }

  /// Byte width of a type that the columnar batch can store contiguously.
  ///
  /// Variable-width and calendar types return `None` and travel through
  /// [`Datum`](crate::datum::Datum) rows instead.
  pub const fn fixed_width(self) -> Option<usize> {
    match self {
      Self::Bool | Self::Int1 | Self::Uint1 => Some(1),
      Self::Int2 | Self::Uint2 => Some(2),
      Self::Int4 | Self::Uint4 | Self::Float4 => Some(4),
      Self::Int8 | Self::Uint8 | Self::Float8 | Self::Timestamp => Some(8),
      Self::Int128 | Self::Uint128 | Self::Uuid => Some(16),
      _ => None,
    }
  }
}

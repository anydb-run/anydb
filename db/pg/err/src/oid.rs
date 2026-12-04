//! PostgreSQL type OID table.
//!
//! Stock entries follow `pg_type`. Types PostgreSQL lacks natively use a
//! fixed anydb range starting at [`OidMap::EXT_BASE`], keeping the mapping
//! deterministic across versions and hosts.

use anydb_base::{Oid, SqlType};

/// PostgreSQL type OID table.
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
}

impl OidMap {
  /// Maps a scalar [`SqlType`] to its 1-D PostgreSQL array OID.
  pub const fn array_oid(sql_type: SqlType) -> Option<Oid> {
    sql_type.array_oid()
  }

  /// Reverse of [`OidMap::array_oid`].
  pub const fn element_type(array_oid: Oid) -> Option<SqlType> {
    SqlType::element_type(array_oid)
  }
}

//! PostgreSQL type OID table.
//!
//! PG stock entries mirror PostgreSQL 19 `pg_type.dat`. Every constant
//! delegates to [`anydb_base::SqlType`], the workspace's single OID source,
//! so the two tables cannot drift apart. Types PostgreSQL lacks natively use
//! a fixed anydb range starting at [`OidMap::EXT_BASE`], keeping the mapping
//! deterministic across versions and hosts.
//!
//! MariaDB and Oracle scalar types are deliberately absent: they have no
//! `pg_type` row, and the PostgreSQL wire only reports the PG catalogue.

use anydb_base::{Oid, SqlType};

/// OID of one [`SqlType`], evaluated at compile time.
const fn oid_of(sql_type: SqlType) -> u32 {
  sql_type.oid().0
}

/// PostgreSQL type OID table.
pub struct OidMap;

impl OidMap {
  /// `bool`.
  pub const BOOL: u32 = oid_of(SqlType::Bool);
  /// `bytea`.
  pub const BYTEA: u32 = oid_of(SqlType::Bytea);
  /// `"char"`.
  pub const CHAR: u32 = oid_of(SqlType::Char);
  /// `name`.
  pub const NAME: u32 = oid_of(SqlType::Name);
  /// `int8`.
  pub const INT8: u32 = oid_of(SqlType::Int8);
  /// `int2`.
  pub const INT2: u32 = oid_of(SqlType::Int2);
  /// `int2vector`.
  pub const INT2_VECTOR: u32 = oid_of(SqlType::Int2Vector);
  /// `int4`.
  pub const INT4: u32 = oid_of(SqlType::Int4);
  /// `regproc`.
  pub const REGPROC: u32 = oid_of(SqlType::Regproc);
  /// `text`.
  pub const TEXT: u32 = oid_of(SqlType::Text);
  /// `oid`.
  pub const OID: u32 = oid_of(SqlType::Oid);
  /// `tid`.
  pub const TID: u32 = oid_of(SqlType::Tid);
  /// `xid`.
  pub const XID: u32 = oid_of(SqlType::Xid);
  /// `cid`.
  pub const CID: u32 = oid_of(SqlType::Cid);
  /// `oidvector`.
  pub const OID_VECTOR: u32 = oid_of(SqlType::OidVector);
  /// `pg_ddl_command`.
  pub const PG_DDL_COMMAND: u32 = oid_of(SqlType::PgDdlCommand);
  /// `json`.
  pub const JSON: u32 = oid_of(SqlType::Json);
  /// `xml`.
  pub const XML: u32 = oid_of(SqlType::Xml);
  /// `pg_node_tree`.
  pub const PG_NODE_TREE: u32 = oid_of(SqlType::PgNodeTree);
  /// `table_am_handler`.
  pub const TABLE_AM_HANDLER: u32 = oid_of(SqlType::TableAmHandler);
  /// `index_am_handler`.
  pub const INDEX_AM_HANDLER: u32 = oid_of(SqlType::IndexAmHandler);
  /// `point`.
  pub const POINT: u32 = oid_of(SqlType::Point);
  /// `lseg`.
  pub const LSEG: u32 = oid_of(SqlType::Lseg);
  /// `path`.
  pub const PATH: u32 = oid_of(SqlType::Path);
  /// `box`.
  pub const BOX: u32 = oid_of(SqlType::Box);
  /// `polygon`.
  pub const POLYGON: u32 = oid_of(SqlType::Polygon);
  /// `line`.
  pub const LINE: u32 = oid_of(SqlType::Line);
  /// `cidr`.
  pub const CIDR: u32 = oid_of(SqlType::Cidr);
  /// `float4`.
  pub const FLOAT4: u32 = oid_of(SqlType::Float4);
  /// `float8`.
  pub const FLOAT8: u32 = oid_of(SqlType::Float8);
  /// `unknown`.
  pub const UNKNOWN: u32 = oid_of(SqlType::Unknown);
  /// `circle`.
  pub const CIRCLE: u32 = oid_of(SqlType::Circle);
  /// `macaddr8`.
  pub const MACADDR8: u32 = oid_of(SqlType::MacAddr8);
  /// `money`.
  pub const MONEY: u32 = oid_of(SqlType::Money);
  /// `macaddr`.
  pub const MACADDR: u32 = oid_of(SqlType::MacAddr);
  /// `inet`.
  pub const INET: u32 = oid_of(SqlType::Inet);
  /// `aclitem`.
  pub const ACL_ITEM: u32 = oid_of(SqlType::AclItem);
  /// `bpchar`.
  pub const BPCHAR: u32 = oid_of(SqlType::Bpchar);
  /// `varchar`.
  pub const VARCHAR: u32 = oid_of(SqlType::Varchar);
  /// `date`.
  pub const DATE: u32 = oid_of(SqlType::Date);
  /// `time`.
  pub const TIME: u32 = oid_of(SqlType::Time);
  /// `timestamp`.
  pub const TIMESTAMP: u32 = oid_of(SqlType::Timestamp);
  /// `timestamptz`.
  pub const TIMESTAMP_TZ: u32 = oid_of(SqlType::TimestampTz);
  /// `interval`.
  pub const INTERVAL: u32 = oid_of(SqlType::Interval);
  /// `timetz`.
  pub const TIME_TZ: u32 = oid_of(SqlType::TimeTz);
  /// `bit`.
  pub const BIT: u32 = oid_of(SqlType::Bit);
  /// `varbit`.
  pub const VAR_BIT: u32 = oid_of(SqlType::VarBit);
  /// `numeric`.
  pub const NUMERIC: u32 = oid_of(SqlType::Numeric);
  /// `refcursor`.
  pub const REF_CURSOR: u32 = oid_of(SqlType::RefCursor);
  /// `regprocedure`.
  pub const REGPROCEDURE: u32 = oid_of(SqlType::Regprocedure);
  /// `regoper`.
  pub const REGOPER: u32 = oid_of(SqlType::Regoper);
  /// `regoperator`.
  pub const REGOPERATOR: u32 = oid_of(SqlType::Regoperator);
  /// `regclass`.
  pub const REGCLASS: u32 = oid_of(SqlType::Regclass);
  /// `regtype`.
  pub const REGTYPE: u32 = oid_of(SqlType::Regtype);
  /// `record`.
  pub const RECORD: u32 = oid_of(SqlType::Record);
  /// `cstring`.
  pub const CSTRING: u32 = oid_of(SqlType::Cstring);
  /// `any`.
  pub const ANY: u32 = oid_of(SqlType::Any);
  /// `anyarray`.
  pub const ANY_ARRAY: u32 = oid_of(SqlType::AnyArray);
  /// `void`.
  pub const VOID: u32 = oid_of(SqlType::Void);
  /// `trigger`.
  pub const TRIGGER: u32 = oid_of(SqlType::Trigger);
  /// `language_handler`.
  pub const LANGUAGE_HANDLER: u32 = oid_of(SqlType::LanguageHandler);
  /// `internal`.
  pub const INTERNAL: u32 = oid_of(SqlType::Internal);
  /// `anyelement`.
  pub const ANY_ELEMENT: u32 = oid_of(SqlType::AnyElement);
  /// `anynonarray`.
  pub const ANY_NON_ARRAY: u32 = oid_of(SqlType::AnyNonArray);
  /// `uuid`.
  pub const UUID: u32 = oid_of(SqlType::Uuid);
  /// `txid_snapshot`.
  pub const TXID_SNAPSHOT: u32 = oid_of(SqlType::TxidSnapshot);
  /// `fdw_handler`.
  pub const FDW_HANDLER: u32 = oid_of(SqlType::FdwHandler);
  /// `pg_lsn`.
  pub const PG_LSN: u32 = oid_of(SqlType::PgLsn);
  /// `tsm_handler`.
  pub const TSM_HANDLER: u32 = oid_of(SqlType::TsmHandler);
  /// `pg_ndistinct`.
  pub const PG_NDISTINCT: u32 = oid_of(SqlType::PgNdistinct);
  /// `pg_dependencies`.
  pub const PG_DEPENDENCY: u32 = oid_of(SqlType::PgDependency);
  /// `anyenum`.
  pub const ANY_ENUM: u32 = oid_of(SqlType::AnyEnum);
  /// `tsvector`.
  pub const TS_VECTOR: u32 = oid_of(SqlType::TsVector);
  /// `tsquery`.
  pub const TS_QUERY: u32 = oid_of(SqlType::TsQuery);
  /// `gtsvector`.
  pub const GTS_VECTOR: u32 = oid_of(SqlType::GtsVector);
  /// `regconfig`.
  pub const REGCONFIG: u32 = oid_of(SqlType::Regconfig);
  /// `regdictionary`.
  pub const REGDICTIONARY: u32 = oid_of(SqlType::Regdictionary);
  /// `jsonb`.
  pub const JSONB: u32 = oid_of(SqlType::Jsonb);
  /// `anyrange`.
  pub const ANY_RANGE: u32 = oid_of(SqlType::AnyRange);
  /// `event_trigger`.
  pub const EVENT_TRIGGER: u32 = oid_of(SqlType::EventTrigger);
  /// `int4range`.
  pub const INT4_RANGE: u32 = oid_of(SqlType::Int4Range);
  /// `numrange`.
  pub const NUM_RANGE: u32 = oid_of(SqlType::NumRange);
  /// `tsrange`.
  pub const TS_RANGE: u32 = oid_of(SqlType::TsRange);
  /// `tstzrange`.
  pub const TS_TZ_RANGE: u32 = oid_of(SqlType::TsTzRange);
  /// `daterange`.
  pub const DATE_RANGE: u32 = oid_of(SqlType::DateRange);
  /// `int8range`.
  pub const INT8_RANGE: u32 = oid_of(SqlType::Int8Range);
  /// `jsonpath`.
  pub const JSONPATH: u32 = oid_of(SqlType::Jsonpath);
  /// `regnamespace`.
  pub const REGNAMESPACE: u32 = oid_of(SqlType::Regnamespace);
  /// `regrole`.
  pub const REGROLE: u32 = oid_of(SqlType::Regrole);
  /// `regcollation`.
  pub const REGCOLLATION: u32 = oid_of(SqlType::Regcollation);
  /// `int4multirange`.
  pub const INT4_MULTI_RANGE: u32 = oid_of(SqlType::Int4MultiRange);
  /// `nummultirange`.
  pub const NUM_MULTI_RANGE: u32 = oid_of(SqlType::NumMultiRange);
  /// `tsmultirange`.
  pub const TS_MULTI_RANGE: u32 = oid_of(SqlType::TsMultiRange);
  /// `tstzmultirange`.
  pub const TS_TZ_MULTI_RANGE: u32 = oid_of(SqlType::TsTzMultiRange);
  /// `datemultirange`.
  pub const DATE_MULTI_RANGE: u32 = oid_of(SqlType::DateMultiRange);
  /// `int8multirange`.
  pub const INT8_MULTI_RANGE: u32 = oid_of(SqlType::Int8MultiRange);
  /// `anymultirange` (PostgreSQL 14, `pg_type.dat` 4537).
  pub const ANY_MULTI_RANGE: u32 = 4_537;
  /// `anycompatiblemultirange` (PostgreSQL 14, `pg_type.dat` 4538).
  pub const ANY_COMPATIBLE_MULTI_RANGE: u32 = 4_538;
  /// `pg_brin_bloom_summary`.
  pub const PG_BRIN_BLOOM_SUMMARY: u32 = oid_of(SqlType::PgBrinBloomSummary);
  /// `pg_brin_minmax_multi_summary`.
  pub const PG_BRIN_MINMAX_MULTI_SUMMARY: u32 = oid_of(SqlType::PgBrinMinmaxMultiSummary);
  /// `pg_mcv_list`.
  pub const PG_MCV_LIST: u32 = oid_of(SqlType::PgMcvList);
  /// `pg_snapshot`.
  pub const PG_SNAPSHOT: u32 = oid_of(SqlType::PgSnapshot);
  /// `xid8`.
  pub const XID8: u32 = oid_of(SqlType::Xid8);
  /// `anycompatible`.
  pub const ANY_COMPATIBLE: u32 = oid_of(SqlType::AnyCompatible);
  /// `anycompatiblearray`.
  pub const ANY_COMPATIBLE_ARRAY: u32 = oid_of(SqlType::AnyCompatibleArray);
  /// `anycompatiblenonarray`.
  pub const ANY_COMPATIBLE_NON_ARRAY: u32 = oid_of(SqlType::AnyCompatibleNonArray);
  /// `anycompatiblerange`.
  pub const ANY_COMPATIBLE_RANGE: u32 = oid_of(SqlType::AnyCompatibleRange);
  /// `oid8` (PostgreSQL 19, `pg_type.dat` 6437).
  pub const OID8: u32 = 6_437;
  /// `regdatabase` (PostgreSQL 18, `pg_type.dat` 6490).
  pub const REGDATABASE: u32 = 6_490;

  /// First OID of the anydb extension range.
  pub const EXT_BASE: u32 = SqlType::EXT_BASE;
  /// Signed 8-bit integer.
  pub const INT1: u32 = oid_of(SqlType::Int1);
  /// Unsigned 8-bit integer.
  pub const UINT1: u32 = oid_of(SqlType::Uint1);
  /// Unsigned 16-bit integer.
  pub const UINT2: u32 = oid_of(SqlType::Uint2);
  /// Unsigned 32-bit integer.
  pub const UINT4: u32 = oid_of(SqlType::Uint4);
  /// Unsigned 64-bit integer.
  pub const UINT8: u32 = oid_of(SqlType::Uint8);
  /// Signed 128-bit integer.
  pub const INT128: u32 = oid_of(SqlType::Int128);
  /// Unsigned 128-bit integer.
  pub const UINT128: u32 = oid_of(SqlType::Uint128);
  /// `vector` (pgvector-compatible float4 vector).
  pub const VECTOR: u32 = oid_of(SqlType::Vector);

  /// First OID of the anydb extension array range.
  pub const ARRAY_EXT_BASE: u32 = Self::EXT_BASE + 0x100;
  /// `i8[]`.
  pub const INT1_ARRAY: u32 = oid_of(SqlType::Int1Array);
  /// `u8[]`.
  pub const UINT1_ARRAY: u32 = oid_of(SqlType::Uint1Array);
  /// `u16[]`.
  pub const UINT2_ARRAY: u32 = oid_of(SqlType::Uint2Array);
  /// `u32[]`.
  pub const UINT4_ARRAY: u32 = oid_of(SqlType::Uint4Array);
  /// `u64[]`.
  pub const UINT8_ARRAY: u32 = oid_of(SqlType::Uint8Array);
  /// `i128[]`.
  pub const INT128_ARRAY: u32 = oid_of(SqlType::Int128Array);
  /// `u128[]`.
  pub const UINT128_ARRAY: u32 = oid_of(SqlType::Uint128Array);
  /// `vector[]`.
  pub const VECTOR_ARRAY: u32 = oid_of(SqlType::VectorArray);

  /// `_bool`.
  pub const BOOL_ARRAY: u32 = oid_of(SqlType::BoolArray);
  /// `_bytea`.
  pub const BYTEA_ARRAY: u32 = oid_of(SqlType::ByteaArray);
  /// `_char`.
  pub const CHAR_ARRAY: u32 = oid_of(SqlType::CharArray);
  /// `_name`.
  pub const NAME_ARRAY: u32 = oid_of(SqlType::NameArray);
  /// `_int2`.
  pub const INT2_ARRAY: u32 = oid_of(SqlType::Int2Array);
  /// `_int4`.
  pub const INT4_ARRAY: u32 = oid_of(SqlType::Int4Array);
  /// `_text`.
  pub const TEXT_ARRAY: u32 = oid_of(SqlType::TextArray);
  /// `_oid`.
  pub const OID_ARRAY: u32 = oid_of(SqlType::OidArray);
  /// `_xid`.
  pub const XID_ARRAY: u32 = oid_of(SqlType::XidArray);
  /// `_cid`.
  pub const CID_ARRAY: u32 = oid_of(SqlType::CidArray);
  /// `_bpchar`.
  pub const BPCHAR_ARRAY: u32 = oid_of(SqlType::BpcharArray);
  /// `_varchar`.
  pub const VARCHAR_ARRAY: u32 = oid_of(SqlType::VarcharArray);
  /// `_int8`.
  pub const INT8_ARRAY: u32 = oid_of(SqlType::Int8Array);
  /// `_float4`.
  pub const FLOAT4_ARRAY: u32 = oid_of(SqlType::Float4Array);
  /// `_float8`.
  pub const FLOAT8_ARRAY: u32 = oid_of(SqlType::Float8Array);
  /// `_inet`.
  pub const INET_ARRAY: u32 = oid_of(SqlType::InetArray);
  /// `_cidr`.
  pub const CIDR_ARRAY: u32 = oid_of(SqlType::CidrArray);
  /// `_macaddr`.
  pub const MACADDR_ARRAY: u32 = oid_of(SqlType::MacAddrArray);
  /// `_macaddr8`.
  pub const MACADDR8_ARRAY: u32 = oid_of(SqlType::MacAddr8Array);
  /// `_timestamp`.
  pub const TIMESTAMP_ARRAY: u32 = oid_of(SqlType::TimestampArray);
  /// `_date`.
  pub const DATE_ARRAY: u32 = oid_of(SqlType::DateArray);
  /// `_time`.
  pub const TIME_ARRAY: u32 = oid_of(SqlType::TimeArray);
  /// `_timestamptz`.
  pub const TIMESTAMP_TZ_ARRAY: u32 = oid_of(SqlType::TimestampTzArray);
  /// `_interval`.
  pub const INTERVAL_ARRAY: u32 = oid_of(SqlType::IntervalArray);
  /// `_numeric`.
  pub const NUMERIC_ARRAY: u32 = oid_of(SqlType::NumericArray);
  /// `_json`.
  pub const JSON_ARRAY: u32 = oid_of(SqlType::JsonArray);
  /// `_jsonb`.
  pub const JSONB_ARRAY: u32 = oid_of(SqlType::JsonbArray);
  /// `_bit`.
  pub const BIT_ARRAY: u32 = oid_of(SqlType::BitArray);
  /// `_varbit`.
  pub const VAR_BIT_ARRAY: u32 = oid_of(SqlType::VarBitArray);
  /// `_uuid`.
  pub const UUID_ARRAY: u32 = oid_of(SqlType::UuidArray);

  /// Maps a scalar [`SqlType`] to its 1-D PostgreSQL array OID.
  #[inline]
  #[must_use]
  pub const fn array_oid(sql_type: SqlType) -> Option<Oid> {
    sql_type.array_oid()
  }

  /// Reverse of [`OidMap::array_oid`].
  #[inline]
  #[must_use]
  pub const fn element_type(array_oid: Oid) -> Option<SqlType> {
    SqlType::element_type(array_oid)
  }
}

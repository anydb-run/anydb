//! Compile-time PostgreSQL 19 builtin catalog dictionaries.
//!
//! `pg_type`, `pg_proc`, `pg_operator`, `pg_am`, `pg_cast`, `pg_language`,
//! `pg_collation`, `pg_tablespace`, `pg_aggregate`, `pg_opclass`,
//! `pg_opfamily`, `pg_amop` and `pg_amproc` are static slices. Name lookups use
//! `phf`, so no dictionary row is ever built on the heap.

use anydb_pg_err::OidMap;

use crate::relation::DictKind;

/// `_int4` array type OID.
pub const INT4_ARRAY: u32 = 1_007;
/// `_name` array type OID.
pub const NAME_ARRAY: u32 = 1_003;

/// One `pg_type` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgTypeRow {
  /// `pg_type.oid`.
  pub oid: u32,
  /// `pg_type.typname`.
  pub name: &'static str,
  /// `pg_type.typlen`.
  pub len: i16,
  /// `pg_type.typtype`.
  pub typtype: char,
  /// `pg_type.typcategory`.
  pub category: char,
  /// `pg_type.typelem`: element type of an array type.
  pub elem: u32,
  /// `pg_type.typarray`: array type of an element type.
  pub array: u32,
  /// `pg_type.typrelid`.
  pub relid: u32,
  /// `pg_type.typbasetype`.
  pub basetype: u32,
  /// `pg_type.typnotnull`.
  pub notnull: bool,
  /// `pg_type.typbyval`.
  pub byval: bool,
  /// `pg_type.typalign`.
  pub align: char,
  /// Width in bytes when fixed, `-1` for variable.
  pub storage: i16,
}

const fn arr(oid: u32, name: &'static str, elem: u32, category: char) -> PgTypeRow {
  PgTypeRow {
    oid,
    name,
    len: -1,
    typtype: 'b',
    category,
    elem,
    array: 0,
    relid: 0,
    basetype: 0,
    notnull: false,
    byval: false,
    align: 'i',
    storage: -1,
  }
}

macro_rules! ty {
  ($oid:expr, $name:literal, $len:expr, $typtype:literal, $category:literal, $elem:expr, $array:expr) => {
    PgTypeRow {
      oid: $oid,
      name: $name,
      len: $len,
      typtype: $typtype,
      category: $category,
      elem: $elem,
      array: $array,
      relid: 0,
      basetype: 0,
      notnull: false,
      // Fixed-width scalars up to 8 bytes are passed by value, and `tid` (27)
      // is PostgreSQL's six-byte by-value tuple identifier.
      byval: matches!($len, 1 | 2 | 4 | 8) || $oid == 27,
      // `name` (19) and `uuid` (2950) are byte-aligned; `tid` (27) is short,
      // `macaddr` (829) is int-aligned, and variable-length types use `i`.
      align: if $len == 1 || $oid == 19 || $oid == 2_950 {
        'c'
      } else if $oid == 27 || $len == 2 {
        's'
      } else if $len == -2 {
        'c'
      } else if $len == 4 || $oid == 829 || $len < 0 {
        'i'
      } else {
        'd'
      },
      storage: $len,
    }
  };
}

macro_rules! p {
  ($oid:expr, $name:literal, $rettype:expr, $arg_li:expr, $kind:literal, $volatile:literal, $secdef:expr) => {
    PgProcRow {
      oid: $oid,
      name: $name,
      rettype: $rettype,
      arg_li: $arg_li,
      kind: $kind,
      volatile: $volatile,
      secdef: $secdef,
      src: $name,
      lang: 12,
    }
  };
}

/// Every builtin and extension type exposed by `pg_type`.
pub static TYPE_LI: &[PgTypeRow] = &[
  ty!(16, "bool", 1, 'b', 'B', 0, 1000),
  ty!(17, "bytea", -1, 'b', 'U', 0, 1001),
  ty!(18, "char", 1, 'b', 'S', 0, 1002),
  ty!(19, "name", 64, 'b', 'S', 0, 1003),
  ty!(20, "int8", 8, 'b', 'N', 0, 1016),
  ty!(21, "int2", 2, 'b', 'N', 0, 1005),
  ty!(22, "int2vector", -1, 'b', 'A', 21, 1006),
  ty!(23, "int4", 4, 'b', 'N', 0, 1007),
  ty!(24, "regproc", 4, 'b', 'N', 0, 1008),
  ty!(25, "text", -1, 'b', 'S', 0, 1009),
  ty!(26, "oid", 4, 'b', 'N', 0, 1028),
  ty!(27, "tid", 6, 'b', 'U', 0, 1010),
  ty!(28, "xid", 4, 'b', 'U', 0, 1011),
  ty!(29, "cid", 4, 'b', 'U', 0, 1012),
  ty!(30, "oidvector", -1, 'b', 'A', 26, 1013),
  ty!(114, "json", -1, 'b', 'U', 0, 199),
  ty!(142, "xml", -1, 'b', 'U', 0, 143),
  ty!(194, "pg_node_tree", -1, 'b', 'S', 0, 0),
  ty!(600, "point", 16, 'b', 'G', 0, 1017),
  ty!(650, "cidr", -1, 'b', 'I', 0, 651),
  ty!(700, "float4", 4, 'b', 'N', 0, 1021),
  ty!(701, "float8", 8, 'b', 'N', 0, 1022),
  ty!(705, "unknown", -2, 'p', 'X', 0, 0),
  ty!(718, "circle", 24, 'b', 'G', 0, 719),
  ty!(790, "money", 8, 'b', 'N', 0, 791),
  ty!(829, "macaddr", 6, 'b', 'U', 0, 1040),
  ty!(869, "inet", -1, 'b', 'I', 0, 1041),
  ty!(1033, "aclitem", 16, 'b', 'U', 0, 1034),
  ty!(1042, "bpchar", -1, 'b', 'S', 0, 1014),
  ty!(1043, "varchar", -1, 'b', 'S', 0, 1015),
  ty!(1082, "date", 4, 'b', 'D', 0, 1182),
  ty!(1083, "time", 8, 'b', 'D', 0, 1183),
  ty!(1114, "timestamp", 8, 'b', 'D', 0, 1115),
  ty!(1184, "timestamptz", 8, 'b', 'D', 0, 1185),
  ty!(1186, "interval", 16, 'b', 'T', 0, 1187),
  ty!(1266, "timetz", 12, 'b', 'D', 0, 1270),
  ty!(1560, "bit", -1, 'b', 'V', 0, 1561),
  ty!(1562, "varbit", -1, 'b', 'V', 0, 1563),
  ty!(1700, "numeric", -1, 'b', 'N', 0, 1231),
  ty!(1790, "refcursor", -1, 'b', 'U', 0, 2201),
  ty!(2202, "regprocedure", 4, 'b', 'N', 0, 2207),
  ty!(2203, "regoper", 4, 'b', 'N', 0, 2208),
  ty!(2204, "regoperator", 4, 'b', 'N', 0, 2209),
  ty!(2205, "regclass", 4, 'b', 'N', 0, 2210),
  ty!(2206, "regtype", 4, 'b', 'N', 0, 2211),
  ty!(2249, "record", -1, 'p', 'P', 0, 2287),
  ty!(2275, "cstring", -2, 'p', 'P', 0, 0),
  ty!(2276, "any", 4, 'p', 'P', 0, 0),
  ty!(2277, "anyarray", -1, 'p', 'P', 0, 0),
  ty!(2278, "void", 4, 'p', 'P', 0, 0),
  ty!(2279, "trigger", 4, 'p', 'P', 0, 0),
  ty!(2281, "internal", 8, 'p', 'P', 0, 0),
  ty!(2283, "anyelement", 4, 'p', 'P', 0, 0),
  ty!(2950, "uuid", 16, 'b', 'U', 0, 2951),
  ty!(3220, "pg_lsn", 8, 'b', 'U', 0, 3221),
  ty!(3614, "tsvector", -1, 'b', 'U', 0, 3643),
  ty!(3615, "tsquery", -1, 'b', 'U', 0, 3642),
  ty!(3734, "regconfig", 4, 'b', 'N', 0, 3735),
  ty!(3769, "regdictionary", 4, 'b', 'N', 0, 3770),
  ty!(3802, "jsonb", -1, 'b', 'U', 0, 3807),
  ty!(3904, "int4range", -1, 'r', 'R', 0, 3905),
  ty!(3906, "numrange", -1, 'r', 'R', 0, 3907),
  ty!(3908, "tsrange", -1, 'r', 'R', 0, 3909),
  ty!(3910, "tstzrange", -1, 'r', 'R', 0, 3911),
  ty!(3912, "daterange", -1, 'r', 'R', 0, 3913),
  ty!(3926, "int8range", -1, 'r', 'R', 0, 3927),
  ty!(4072, "jsonpath", -1, 'b', 'U', 0, 4073),
  ty!(4089, "regnamespace", 4, 'b', 'N', 0, 4090),
  ty!(4096, "regrole", 4, 'b', 'N', 0, 4097),
  ty!(4191, "regcollation", 4, 'b', 'N', 0, 4192),
  ty!(4451, "int4multirange", -1, 'm', 'R', 0, 6150),
  ty!(4532, "nummultirange", -1, 'm', 'R', 0, 6151),
  ty!(4533, "tsmultirange", -1, 'm', 'R', 0, 6152),
  ty!(4534, "tstzmultirange", -1, 'm', 'R', 0, 6153),
  ty!(4535, "datemultirange", -1, 'm', 'R', 0, 6155),
  ty!(4536, "int8multirange", -1, 'm', 'R', 0, 6157),
  ty!(5069, "xid8", 8, 'b', 'U', 0, 271),
  // anydb fixed-width extension types.
  ty!(OidMap::INT1, "i8", 1, 'b', 'N', 0, OidMap::INT1_ARRAY),
  ty!(OidMap::UINT1, "u8", 1, 'b', 'N', 0, OidMap::UINT1_ARRAY),
  ty!(OidMap::UINT2, "u16", 2, 'b', 'N', 0, OidMap::UINT2_ARRAY),
  ty!(OidMap::UINT4, "u32", 4, 'b', 'N', 0, OidMap::UINT4_ARRAY),
  ty!(OidMap::UINT8, "u64", 8, 'b', 'N', 0, OidMap::UINT8_ARRAY),
  ty!(
    OidMap::INT128,
    "i128",
    16,
    'b',
    'N',
    0,
    OidMap::INT128_ARRAY
  ),
  ty!(
    OidMap::UINT128,
    "u128",
    16,
    'b',
    'N',
    0,
    OidMap::UINT128_ARRAY
  ),
  ty!(
    OidMap::VECTOR,
    "vector",
    -1,
    'b',
    'U',
    0,
    OidMap::VECTOR_ARRAY
  ),
  // Array types.
  arr(1000, "_bool", 16, 'A'),
  arr(1001, "_bytea", 17, 'A'),
  arr(1002, "_char", 18, 'A'),
  arr(1003, "_name", 19, 'A'),
  arr(1005, "_int2", 21, 'A'),
  arr(1006, "_int2vector", 22, 'A'),
  arr(1007, "_int4", 23, 'A'),
  arr(1008, "_regproc", 24, 'A'),
  arr(1009, "_text", 25, 'A'),
  arr(1010, "_tid", 27, 'A'),
  arr(1011, "_xid", 28, 'A'),
  arr(1012, "_cid", 29, 'A'),
  arr(1013, "_oidvector", 30, 'A'),
  arr(1014, "_bpchar", 1042, 'A'),
  arr(1015, "_varchar", 1043, 'A'),
  arr(1016, "_int8", 20, 'A'),
  arr(1017, "_point", 600, 'A'),
  arr(1021, "_float4", 700, 'A'),
  arr(1022, "_float8", 701, 'A'),
  arr(1028, "_oid", 26, 'A'),
  arr(1034, "_aclitem", 1033, 'A'),
  arr(1040, "_macaddr", 829, 'A'),
  arr(1041, "_inet", 869, 'A'),
  arr(1115, "_timestamp", 1114, 'A'),
  arr(1182, "_date", 1082, 'A'),
  arr(1183, "_time", 1083, 'A'),
  arr(1185, "_timestamptz", 1184, 'A'),
  arr(1187, "_interval", 1186, 'A'),
  arr(1231, "_numeric", 1700, 'A'),
  arr(1270, "_timetz", 1266, 'A'),
  arr(1561, "_bit", 1560, 'A'),
  arr(1563, "_varbit", 1562, 'A'),
  arr(199, "_json", 114, 'A'),
  arr(143, "_xml", 142, 'A'),
  arr(2201, "_refcursor", 1790, 'A'),
  arr(2207, "_regprocedure", 2202, 'A'),
  arr(2208, "_regoper", 2203, 'A'),
  arr(2209, "_regoperator", 2204, 'A'),
  arr(2210, "_regclass", 2205, 'A'),
  arr(2211, "_regtype", 2206, 'A'),
  arr(2287, "_record", 2249, 'A'),
  arr(2951, "_uuid", 2950, 'A'),
  arr(3221, "_pg_lsn", 3220, 'A'),
  arr(3642, "_tsquery", 3615, 'A'),
  arr(3643, "_tsvector", 3614, 'A'),
  arr(3735, "_regconfig", 3734, 'A'),
  arr(3770, "_regdictionary", 3769, 'A'),
  arr(3807, "_jsonb", 3802, 'A'),
  arr(3905, "_int4range", 3904, 'A'),
  arr(3907, "_numrange", 3906, 'A'),
  arr(3909, "_tsrange", 3908, 'A'),
  arr(3911, "_tstzrange", 3910, 'A'),
  arr(3913, "_daterange", 3912, 'A'),
  arr(3927, "_int8range", 3926, 'A'),
  arr(4073, "_jsonpath", 4072, 'A'),
  arr(4090, "_regnamespace", 4089, 'A'),
  arr(4097, "_regrole", 4096, 'A'),
  arr(4192, "_regcollation", 4191, 'A'),
  arr(OidMap::INT1_ARRAY, "_i8", OidMap::INT1, 'A'),
  arr(OidMap::UINT1_ARRAY, "_u8", OidMap::UINT1, 'A'),
  arr(OidMap::UINT2_ARRAY, "_u16", OidMap::UINT2, 'A'),
  arr(OidMap::UINT4_ARRAY, "_u32", OidMap::UINT4, 'A'),
  arr(OidMap::UINT8_ARRAY, "_u64", OidMap::UINT8, 'A'),
  arr(OidMap::INT128_ARRAY, "_i128", OidMap::INT128, 'A'),
  arr(OidMap::UINT128_ARRAY, "_u128", OidMap::UINT128, 'A'),
  arr(OidMap::VECTOR_ARRAY, "_vector", OidMap::VECTOR, 'A'),
  arr(651, "_cidr", 650, 'A'),
  arr(719, "_circle", 718, 'A'),
  arr(791, "_money", 790, 'A'),
  arr(271, "_xid8", 5069, 'A'),
  arr(6150, "_int4multirange", 4451, 'A'),
  arr(6151, "_nummultirange", 4532, 'A'),
  arr(6152, "_tsmultirange", 4533, 'A'),
  arr(6153, "_tstzmultirange", 4534, 'A'),
  arr(6155, "_datemultirange", 4535, 'A'),
  arr(6157, "_int8multirange", 4536, 'A'),
];

/// One `pg_proc` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgProcRow {
  /// `pg_proc.oid`.
  pub oid: u32,
  /// `pg_proc.proname`.
  pub name: &'static str,
  /// `pg_proc.prorettype`.
  pub rettype: u32,
  /// `pg_proc.proargtypes`, one OID per argument.
  pub arg_li: &'static [u32],
  /// `pg_proc.prokind`: `f`, `p` or `a`.
  pub kind: char,
  /// `pg_proc.provolatile`.
  pub volatile: char,
  /// `pg_proc.prosecdef`.
  pub secdef: bool,
  /// `pg_proc.prosrc`.
  pub src: &'static str,
  /// `pg_proc.prolang`.
  pub lang: u32,
}

impl PgProcRow {
  /// Whether the function returns a set rather than one value.
  pub fn retset(&self) -> bool {
    matches!(
      self.name,
      "pg_get_keywords"
        | "pg_show_all_settings"
        | "aclexplode"
        | "unnest"
        | "generate_series"
        | "generate_subscripts"
    )
  }
}

/// Every builtin and information function exposed by `pg_proc`.
pub static PROC_LI: &[PgProcRow] = &[
  p!(11001, "version", OidMap::TEXT, &[], 'f', 's', false),
  p!(
    11002,
    "current_database",
    OidMap::NAME,
    &[],
    'f',
    's',
    false
  ),
  p!(11003, "current_schema", OidMap::NAME, &[], 'f', 's', false),
  p!(
    11004,
    "current_schemas",
    NAME_ARRAY,
    &[OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(11005, "current_tenant", OidMap::NAME, &[], 'f', 's', false),
  p!(11006, "pg_backend_pid", OidMap::INT4, &[], 'f', 's', false),
  p!(
    11007,
    "pg_is_in_recovery",
    OidMap::BOOL,
    &[],
    'f',
    's',
    false
  ),
  p!(
    11008,
    "pg_relation_is_publishable",
    OidMap::BOOL,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
  p!(
    11009,
    "pg_is_wal_replay_paused",
    OidMap::BOOL,
    &[],
    'f',
    's',
    false
  ),
  p!(
    11010,
    "pg_is_other_temp_schema",
    OidMap::BOOL,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11011,
    "pg_encoding_to_char",
    OidMap::NAME,
    &[OidMap::INT4],
    'f',
    'i',
    false
  ),
  p!(
    11012,
    "pg_get_keywords",
    OidMap::RECORD,
    &[],
    'f',
    's',
    false
  ),
  p!(
    11013,
    "pg_tablespace_location",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11014,
    "current_setting",
    OidMap::TEXT,
    &[OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11015,
    "current_setting",
    OidMap::TEXT,
    &[OidMap::TEXT, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11016,
    "set_config",
    OidMap::TEXT,
    &[OidMap::TEXT, OidMap::TEXT, OidMap::BOOL],
    'f',
    'v',
    false
  ),
  p!(
    11017,
    "pg_show_all_settings",
    OidMap::RECORD,
    &[],
    'f',
    's',
    false
  ),
  p!(
    11018,
    "pg_get_expr",
    OidMap::TEXT,
    &[OidMap::PG_NODE_TREE, OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11019,
    "pg_get_expr",
    OidMap::TEXT,
    &[OidMap::PG_NODE_TREE, OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11020,
    "pg_get_viewdef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11021,
    "pg_get_viewdef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11022,
    "pg_get_indexdef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11023,
    "pg_get_indexdef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::INT4, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11024,
    "pg_get_constraintdef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11025,
    "pg_get_constraintdef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11026,
    "pg_get_partkeydef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11027,
    "pg_get_partbounddef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11028,
    "pg_get_triggerdef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11029,
    "pg_get_triggerdef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11030,
    "pg_get_functiondef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11031,
    "pg_get_function_arguments",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11032,
    "pg_get_function_identity_arguments",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11033,
    "pg_get_function_result",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11034,
    "pg_get_ruledef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11035,
    "pg_get_ruledef",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::BOOL],
    'f',
    's',
    false
  ),
  p!(
    11036,
    "pg_get_userbyid",
    OidMap::NAME,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11037,
    "format_type",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::INT4],
    'f',
    's',
    false
  ),
  p!(
    11038,
    "quote_ident",
    OidMap::TEXT,
    &[OidMap::TEXT],
    'f',
    'i',
    false
  ),
  p!(
    11039,
    "quote_literal",
    OidMap::TEXT,
    &[OidMap::TEXT],
    'f',
    'i',
    false
  ),
  p!(
    11040,
    "pg_typeof",
    OidMap::REGTYPE,
    &[OidMap::ANY],
    'f',
    's',
    false
  ),
  p!(
    11041,
    "to_regclass",
    OidMap::REGCLASS,
    &[OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11042,
    "has_table_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11043,
    "has_database_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11044,
    "has_schema_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11045,
    "has_function_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11046,
    "has_sequence_privilege",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11047,
    "pg_has_role",
    OidMap::BOOL,
    &[OidMap::OID, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11048,
    "aclexplode",
    OidMap::RECORD,
    &[OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11049,
    "obj_description",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11050,
    "obj_description",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::NAME],
    'f',
    's',
    false
  ),
  p!(
    11051,
    "shobj_description",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::NAME],
    'f',
    's',
    false
  ),
  p!(
    11052,
    "col_description",
    OidMap::TEXT,
    &[OidMap::OID, OidMap::INT4],
    'f',
    's',
    false
  ),
  p!(
    11053,
    "pg_relation_size",
    OidMap::INT8,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
  p!(
    11054,
    "pg_table_size",
    OidMap::INT8,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
  p!(
    11055,
    "pg_total_relation_size",
    OidMap::INT8,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
  p!(
    11056,
    "pg_database_size",
    OidMap::INT8,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11057,
    "pg_tablespace_size",
    OidMap::INT8,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11058,
    "pg_size_pretty",
    OidMap::TEXT,
    &[OidMap::INT8],
    'f',
    'i',
    false
  ),
  p!(
    11059,
    "pg_blocking_pids",
    INT4_ARRAY,
    &[OidMap::INT4],
    'f',
    's',
    false
  ),
  p!(
    11060,
    "pg_cancel_backend",
    OidMap::BOOL,
    &[OidMap::INT4],
    'f',
    'v',
    false
  ),
  p!(
    11061,
    "pg_terminate_backend",
    OidMap::BOOL,
    &[OidMap::INT4],
    'f',
    'v',
    false
  ),
  p!(
    11062,
    "array_agg",
    OidMap::ANY_ARRAY,
    &[OidMap::ANY],
    'a',
    'i',
    false
  ),
  p!(
    11063,
    "array_to_string",
    OidMap::TEXT,
    &[OidMap::ANY_ARRAY, OidMap::TEXT],
    'f',
    'i',
    false
  ),
  p!(
    11064,
    "string_agg",
    OidMap::TEXT,
    &[OidMap::TEXT, OidMap::TEXT],
    'a',
    'i',
    false
  ),
  p!(
    11065,
    "string_to_array",
    1009,
    &[OidMap::TEXT, OidMap::TEXT],
    'f',
    'i',
    false
  ),
  p!(
    11066,
    "unnest",
    OidMap::ANY_ELEMENT,
    &[OidMap::ANY_ARRAY],
    'f',
    'i',
    false
  ),
  p!(
    11067,
    "generate_series",
    OidMap::INT8,
    &[OidMap::INT8, OidMap::INT8],
    'f',
    'i',
    false
  ),
  p!(
    11068,
    "generate_subscripts",
    OidMap::INT4,
    &[OidMap::ANY_ARRAY, OidMap::INT4],
    'f',
    'i',
    false
  ),
  p!(
    11069,
    "row_to_json",
    OidMap::JSON,
    &[OidMap::RECORD],
    'f',
    's',
    false
  ),
  p!(
    11070,
    "to_char",
    OidMap::TEXT,
    &[OidMap::TIMESTAMP_TZ, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11071,
    "pg_relation_filenode",
    OidMap::OID,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
  p!(
    11073,
    "pg_get_serial_sequence",
    OidMap::TEXT,
    &[OidMap::TEXT, OidMap::TEXT],
    'f',
    's',
    false
  ),
  p!(
    11074,
    "pg_get_statisticsobjdef",
    OidMap::TEXT,
    &[OidMap::OID],
    'f',
    's',
    false
  ),
  p!(
    11075,
    "pg_indexes_size",
    OidMap::INT8,
    &[OidMap::REGCLASS],
    'f',
    's',
    false
  ),
];

/// Name-to-OID index for `pg_proc`.
pub static PROC_OID: phf::Map<&'static str, u32> = phf::phf_map! {
  "version" => 11001,
  "current_database" => 11002,
  "current_schema" => 11003,
  "current_schemas" => 11004,
  "current_tenant" => 11005,
  "pg_backend_pid" => 11006,
  "pg_is_in_recovery" => 11007,
  "pg_relation_is_publishable" => 11008,
  "pg_is_wal_replay_paused" => 11009,
  "pg_is_other_temp_schema" => 11010,
  "pg_encoding_to_char" => 11011,
  "pg_get_keywords" => 11012,
  "pg_tablespace_location" => 11013,
  "current_setting" => 11014,
  "set_config" => 11016,
  "pg_show_all_settings" => 11017,
  "pg_get_expr" => 11018,
  "pg_get_viewdef" => 11020,
  "pg_get_indexdef" => 11022,
  "pg_get_constraintdef" => 11024,
  "pg_get_partkeydef" => 11026,
  "pg_get_partbounddef" => 11027,
  "pg_get_triggerdef" => 11028,
  "pg_get_functiondef" => 11030,
  "pg_get_function_arguments" => 11031,
  "pg_get_function_identity_arguments" => 11032,
  "pg_get_function_result" => 11033,
  "pg_get_ruledef" => 11034,
  "pg_get_userbyid" => 11036,
  "format_type" => 11037,
  "quote_ident" => 11038,
  "quote_literal" => 11039,
  "pg_typeof" => 11040,
  "to_regclass" => 11041,
  "has_table_privilege" => 11042,
  "has_database_privilege" => 11043,
  "has_schema_privilege" => 11044,
  "has_function_privilege" => 11045,
  "has_sequence_privilege" => 11046,
  "pg_has_role" => 11047,
  "aclexplode" => 11048,
  "obj_description" => 11049,
  "shobj_description" => 11051,
  "col_description" => 11052,
  "pg_relation_size" => 11053,
  "pg_table_size" => 11054,
  "pg_total_relation_size" => 11055,
  "pg_database_size" => 11056,
  "pg_tablespace_size" => 11057,
  "pg_size_pretty" => 11058,
  "pg_blocking_pids" => 11059,
  "pg_cancel_backend" => 11060,
  "pg_terminate_backend" => 11061,
  "array_agg" => 11062,
  "array_to_string" => 11063,
  "string_agg" => 11064,
  "string_to_array" => 11065,
  "unnest" => 11066,
  "generate_series" => 11067,
  "generate_subscripts" => 11068,
  "row_to_json" => 11069,
  "to_char" => 11070,
  "pg_relation_filenode" => 11071,
  "pg_get_serial_sequence" => 11073,
  "pg_get_statisticsobjdef" => 11074,
  "pg_indexes_size" => 11075,
};

/// One `pg_operator` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgOperatorRow {
  /// `pg_operator.oid`.
  pub oid: u32,
  /// `pg_operator.oprname`.
  pub name: &'static str,
  /// `pg_operator.oprleft`.
  pub left: u32,
  /// `pg_operator.oprright`.
  pub right: u32,
  /// `pg_operator.oprresult`.
  pub result: u32,
  /// `pg_operator.oprcanmerge`.
  pub can_merge: bool,
  /// `pg_operator.oprcanhash`.
  pub can_hash: bool,
}

const fn op(oid: u32, name: &'static str, left: u32, right: u32, result: u32) -> PgOperatorRow {
  PgOperatorRow {
    oid,
    name,
    left,
    right,
    result,
    can_merge: false,
    can_hash: false,
  }
}

const fn op_merge(
  oid: u32,
  name: &'static str,
  left: u32,
  right: u32,
  result: u32,
) -> PgOperatorRow {
  PgOperatorRow {
    can_merge: true,
    can_hash: false,
    ..op(oid, name, left, right, result)
  }
}

const fn op_merge_hash(
  oid: u32,
  name: &'static str,
  left: u32,
  right: u32,
  result: u32,
) -> PgOperatorRow {
  PgOperatorRow {
    can_merge: true,
    can_hash: true,
    ..op(oid, name, left, right, result)
  }
}

/// Common builtin operators.
pub static OPERATOR_LI: &[PgOperatorRow] = &[
  op_merge_hash(96, "=", OidMap::INT4, OidMap::INT4, OidMap::BOOL),
  op_merge(97, "<", OidMap::INT4, OidMap::INT4, OidMap::BOOL),
  op_merge_hash(98, "=", OidMap::INT2, OidMap::INT2, OidMap::BOOL),
  op(521, "+", OidMap::INT4, OidMap::INT4, OidMap::INT4),
  op(551, "-", OidMap::INT4, OidMap::INT4, OidMap::INT4),
  op(529, "*", OidMap::INT4, OidMap::INT4, OidMap::INT4),
  op(528, "/", OidMap::INT4, OidMap::INT4, OidMap::INT4),
  op_merge_hash(410, "=", OidMap::INT8, OidMap::INT8, OidMap::BOOL),
  op_merge(411, "<", OidMap::INT8, OidMap::INT8, OidMap::BOOL),
  op_merge_hash(672, "=", OidMap::TEXT, OidMap::TEXT, OidMap::BOOL),
  op_merge(664, "<", OidMap::TEXT, OidMap::TEXT, OidMap::BOOL),
  op_merge_hash(1751, "=", OidMap::OID, OidMap::OID, OidMap::BOOL),
  op_merge_hash(2357, "=", OidMap::NAME, OidMap::NAME, OidMap::BOOL),
];

/// One `pg_am` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgAmRow {
  /// `pg_am.oid`.
  pub oid: u32,
  /// `pg_am.amname`.
  pub name: &'static str,
  /// `pg_am.amhandler`.
  pub handler: u32,
  /// `pg_am.amtype`.
  pub kind: char,
}

/// Access methods exposed to clients.
pub static AM_LI: &[PgAmRow] = &[
  PgAmRow {
    oid: 2,
    name: "heap",
    handler: 3,
    kind: 't',
  },
  PgAmRow {
    oid: 403,
    name: "btree",
    handler: 330,
    kind: 'i',
  },
  PgAmRow {
    oid: 405,
    name: "hash",
    handler: 331,
    kind: 'i',
  },
  PgAmRow {
    oid: 2742,
    name: "gin",
    handler: 2743,
    kind: 'i',
  },
  PgAmRow {
    oid: 8,
    name: "hnsw",
    handler: 11080,
    kind: 'i',
  },
];

/// One `pg_cast` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgCastRow {
  /// `pg_cast.oid`.
  pub oid: u32,
  /// `pg_cast.castsource`.
  pub source: u32,
  /// `pg_cast.casttarget`.
  pub target: u32,
  /// `pg_cast.castfunc`.
  pub func: u32,
  /// `pg_cast.castcontext`: `i`, `a` or `e`.
  pub context: char,
  /// `pg_cast.castmethod`: `f`, `i` or `b`.
  pub method: char,
}

/// Common builtin casts.
pub static CAST_LI: &[PgCastRow] = &[
  PgCastRow {
    oid: 113,
    source: OidMap::INT8,
    target: OidMap::INT2,
    func: 714,
    context: 'a',
    method: 'f',
  },
  PgCastRow {
    oid: 114,
    source: OidMap::INT8,
    target: OidMap::INT4,
    func: 480,
    context: 'a',
    method: 'f',
  },
  PgCastRow {
    oid: 115,
    source: OidMap::INT2,
    target: OidMap::INT8,
    func: 714,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 116,
    source: OidMap::INT4,
    target: OidMap::INT8,
    func: 481,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 117,
    source: OidMap::INT4,
    target: OidMap::INT2,
    func: 313,
    context: 'a',
    method: 'f',
  },
  PgCastRow {
    oid: 118,
    source: OidMap::INT2,
    target: OidMap::INT4,
    func: 314,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 173,
    source: OidMap::INT4,
    target: OidMap::NUMERIC,
    func: 1740,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 178,
    source: OidMap::TEXT,
    target: OidMap::NAME,
    func: 2248,
    context: 'i',
    method: 'f',
  },
  PgCastRow {
    oid: 401,
    source: OidMap::TEXT,
    target: OidMap::VARCHAR,
    func: 401,
    context: 'i',
    method: 'b',
  },
];

/// One `pg_language` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgLanguageRow {
  /// `pg_language.oid`.
  pub oid: u32,
  /// `pg_language.lanname`.
  pub name: &'static str,
  /// `pg_language.lanispl`.
  pub is_pl: bool,
  /// `pg_language.lanpltrusted`.
  pub trusted: bool,
  /// `pg_language.lanplcallfoid`.
  pub call: u32,
}

/// Procedural languages.
pub static LANGUAGE_LI: &[PgLanguageRow] = &[
  PgLanguageRow {
    oid: 12,
    name: "internal",
    is_pl: false,
    trusted: false,
    call: 0,
  },
  PgLanguageRow {
    oid: 13,
    name: "c",
    is_pl: false,
    trusted: false,
    call: 0,
  },
  PgLanguageRow {
    oid: 14,
    name: "sql",
    is_pl: true,
    trusted: true,
    call: 0,
  },
  PgLanguageRow {
    oid: 9020,
    name: "plpgsql",
    is_pl: true,
    trusted: true,
    call: 11081,
  },
];

/// One `pg_collation` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgCollationRow {
  /// `pg_collation.oid`.
  pub oid: u32,
  /// `pg_collation.collname`.
  pub name: &'static str,
  /// `pg_collation.collprovider`.
  pub provider: char,
  /// `pg_collation.collencoding`.
  pub encoding: i32,
  /// `pg_collation.collcollate`.
  pub collate: &'static str,
  /// `pg_collation.collctype`.
  pub ctype: &'static str,
}

/// Builtin collations.
pub static COLLATION_LI: &[PgCollationRow] = &[
  PgCollationRow {
    oid: 100,
    name: "default",
    provider: 'd',
    encoding: -1,
    collate: "",
    ctype: "",
  },
  PgCollationRow {
    oid: 950,
    name: "C",
    provider: 'c',
    encoding: -1,
    collate: "C",
    ctype: "C",
  },
  PgCollationRow {
    oid: 951,
    name: "POSIX",
    provider: 'c',
    encoding: -1,
    collate: "POSIX",
    ctype: "POSIX",
  },
  PgCollationRow {
    oid: 3140,
    name: "ucs_basic",
    provider: 'c',
    encoding: 6,
    collate: "C",
    ctype: "C",
  },
];

/// One `pg_tablespace` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgTablespaceRow {
  /// `pg_tablespace.oid`.
  pub oid: u32,
  /// `pg_tablespace.spcname`.
  pub name: &'static str,
}

/// Builtin tablespaces.
pub static TABLESPACE_LI: &[PgTablespaceRow] = &[
  PgTablespaceRow {
    oid: 1663,
    name: "pg_default",
  },
  PgTablespaceRow {
    oid: 1664,
    name: "pg_global",
  },
];

/// One `pg_aggregate` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgAggregateRow {
  /// `pg_aggregate.aggfnoid`, referencing `pg_proc`.
  pub func: u32,
  /// `pg_aggregate.aggkind`.
  pub kind: char,
  /// `pg_aggregate.aggnumdirectargs`.
  pub direct_arg_cnt: i16,
  /// `pg_aggregate.aggtransfn`.
  pub transfn: u32,
  /// `pg_aggregate.aggfinalfn`.
  pub finalfn: u32,
  /// `pg_aggregate.aggtranstype`.
  pub transtype: u32,
}

/// Builtin aggregate implementations.
pub static AGGREGATE_LI: &[PgAggregateRow] = &[
  PgAggregateRow {
    func: 11062,
    kind: 'n',
    direct_arg_cnt: 0,
    transfn: 11090,
    finalfn: 11091,
    transtype: OidMap::ANY_ARRAY,
  },
  PgAggregateRow {
    func: 11064,
    kind: 'n',
    direct_arg_cnt: 0,
    transfn: 11092,
    finalfn: 0,
    transtype: OidMap::TEXT,
  },
];

/// One `pg_opclass` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgOpclassRow {
  /// `pg_opclass.oid`.
  pub oid: u32,
  /// `pg_opclass.opcmethod`.
  pub method: u32,
  /// `pg_opclass.opcname`.
  pub name: &'static str,
  /// `pg_opclass.opcintype`.
  pub intype: u32,
  /// `pg_opclass.opcdefault`.
  pub is_default: bool,
}

/// Builtin operator classes.
pub static OPCLASS_LI: &[PgOpclassRow] = &[
  PgOpclassRow {
    oid: 1978,
    method: 403,
    name: "int4_ops",
    intype: OidMap::INT4,
    is_default: true,
  },
  PgOpclassRow {
    oid: 1979,
    method: 403,
    name: "int2_ops",
    intype: OidMap::INT2,
    is_default: true,
  },
  PgOpclassRow {
    oid: 1981,
    method: 403,
    name: "int8_ops",
    intype: OidMap::INT8,
    is_default: true,
  },
  PgOpclassRow {
    oid: 3124,
    method: 403,
    name: "text_ops",
    intype: OidMap::TEXT,
    is_default: true,
  },
  PgOpclassRow {
    oid: 10003,
    method: 405,
    name: "text_ops",
    intype: OidMap::TEXT,
    is_default: true,
  },
];

/// One `pg_opfamily` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgOpfamilyRow {
  /// `pg_opfamily.oid`.
  pub oid: u32,
  /// `pg_opfamily.opfmethod`.
  pub method: u32,
  /// `pg_opfamily.opfname`.
  pub name: &'static str,
}

/// Builtin operator families.
pub static OPFAMILY_LI: &[PgOpfamilyRow] = &[
  PgOpfamilyRow {
    oid: 1976,
    method: 403,
    name: "integer_ops",
  },
  PgOpfamilyRow {
    oid: 1994,
    method: 403,
    name: "text_ops",
  },
  PgOpfamilyRow {
    oid: 1984,
    method: 403,
    name: "numeric_ops",
  },
];

/// One `pg_amop` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgAmopRow {
  /// `pg_amop.oid`.
  pub oid: u32,
  /// `pg_amop.amopfamily`.
  pub family: u32,
  /// `pg_amop.amoplefttype`.
  pub left: u32,
  /// `pg_amop.amoprighttype`.
  pub right: u32,
  /// `pg_amop.amopstrategy`.
  pub strategy: i16,
  /// `pg_amop.amoppurpose`.
  pub purpose: char,
  /// `pg_amop.amopopr`.
  pub operator: u32,
  /// `pg_amop.amopmethod`.
  pub method: u32,
}

/// Builtin access-method operators.
pub static AMOP_LI: &[PgAmopRow] = &[
  PgAmopRow {
    oid: 2001,
    family: 1976,
    left: OidMap::INT4,
    right: OidMap::INT4,
    strategy: 1,
    purpose: 's',
    operator: 97,
    method: 403,
  },
  PgAmopRow {
    oid: 2002,
    family: 1976,
    left: OidMap::INT4,
    right: OidMap::INT4,
    strategy: 3,
    purpose: 's',
    operator: 96,
    method: 403,
  },
  PgAmopRow {
    oid: 2003,
    family: 1994,
    left: OidMap::TEXT,
    right: OidMap::TEXT,
    strategy: 1,
    purpose: 's',
    operator: 664,
    method: 403,
  },
];

/// One `pg_amproc` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgAmprocRow {
  /// `pg_amproc.oid`.
  pub oid: u32,
  /// `pg_amproc.amprocfamily`.
  pub family: u32,
  /// `pg_amproc.amproclefttype`.
  pub left: u32,
  /// `pg_amproc.amprocrighttype`.
  pub right: u32,
  /// `pg_amproc.amprocnum`.
  pub num: i16,
  /// `pg_amproc.amproc`.
  pub func: u32,
}

/// Builtin support procedures.
pub static AMPROC_LI: &[PgAmprocRow] = &[
  PgAmprocRow {
    oid: 2004,
    family: 1976,
    left: OidMap::INT4,
    right: OidMap::INT4,
    num: 1,
    func: 351,
  },
  PgAmprocRow {
    oid: 2005,
    family: 1994,
    left: OidMap::TEXT,
    right: OidMap::TEXT,
    num: 1,
    func: 360,
  },
];

/// Name-to-index map for `pg_type`.
static TYPE_INDEX: phf::Map<&'static str, usize> = phf::phf_map! {
  "bool" => 0,
  "bytea" => 1,
  "char" => 2,
  "name" => 3,
  "int8" => 4,
  "int2" => 5,
  "int2vector" => 6,
  "int4" => 7,
  "regproc" => 8,
  "text" => 9,
  "oid" => 10,
  "tid" => 11,
  "xid" => 12,
  "cid" => 13,
  "oidvector" => 14,
  "json" => 15,
  "xml" => 16,
  "pg_node_tree" => 17,
  "point" => 18,
  "cidr" => 19,
  "float4" => 20,
  "float8" => 21,
  "unknown" => 22,
  "circle" => 23,
  "money" => 24,
  "macaddr" => 25,
  "inet" => 26,
  "aclitem" => 27,
  "bpchar" => 28,
  "varchar" => 29,
  "date" => 30,
  "time" => 31,
  "timestamp" => 32,
  "timestamptz" => 33,
  "interval" => 34,
  "timetz" => 35,
  "bit" => 36,
  "varbit" => 37,
  "numeric" => 38,
  "refcursor" => 39,
  "regprocedure" => 40,
  "regoper" => 41,
  "regoperator" => 42,
  "regclass" => 43,
  "regtype" => 44,
  "record" => 45,
  "cstring" => 46,
  "any" => 47,
  "anyarray" => 48,
  "void" => 49,
  "trigger" => 50,
  "internal" => 51,
  "anyelement" => 52,
  "uuid" => 53,
  "pg_lsn" => 54,
  "tsvector" => 55,
  "tsquery" => 56,
  "regconfig" => 57,
  "regdictionary" => 58,
  "jsonb" => 59,
  "int4range" => 60,
  "numrange" => 61,
  "tsrange" => 62,
  "tstzrange" => 63,
  "daterange" => 64,
  "int8range" => 65,
  "jsonpath" => 66,
  "regnamespace" => 67,
  "regrole" => 68,
  "regcollation" => 69,
  "int4multirange" => 70,
  "nummultirange" => 71,
  "tsmultirange" => 72,
  "tstzmultirange" => 73,
  "datemultirange" => 74,
  "int8multirange" => 75,
  "xid8" => 76,
  "i8" => 77,
  "u8" => 78,
  "u16" => 79,
  "u32" => 80,
  "u64" => 81,
  "i128" => 82,
  "u128" => 83,
  "vector" => 84,
  "_bool" => 85,
  "_bytea" => 86,
  "_char" => 87,
  "_name" => 88,
  "_int2" => 89,
  "_int2vector" => 90,
  "_int4" => 91,
  "_regproc" => 92,
  "_text" => 93,
  "_tid" => 94,
  "_xid" => 95,
  "_cid" => 96,
  "_oidvector" => 97,
  "_bpchar" => 98,
  "_varchar" => 99,
  "_int8" => 100,
  "_point" => 101,
  "_float4" => 102,
  "_float8" => 103,
  "_oid" => 104,
  "_aclitem" => 105,
  "_macaddr" => 106,
  "_inet" => 107,
  "_timestamp" => 108,
  "_date" => 109,
  "_time" => 110,
  "_timestamptz" => 111,
  "_interval" => 112,
  "_numeric" => 113,
  "_timetz" => 114,
  "_bit" => 115,
  "_varbit" => 116,
  "_json" => 117,
  "_xml" => 118,
  "_refcursor" => 119,
  "_regprocedure" => 120,
  "_regoper" => 121,
  "_regoperator" => 122,
  "_regclass" => 123,
  "_regtype" => 124,
  "_record" => 125,
  "_uuid" => 126,
  "_pg_lsn" => 127,
  "_tsquery" => 128,
  "_tsvector" => 129,
  "_regconfig" => 130,
  "_regdictionary" => 131,
  "_jsonb" => 132,
  "_int4range" => 133,
  "_numrange" => 134,
  "_tsrange" => 135,
  "_tstzrange" => 136,
  "_daterange" => 137,
  "_int8range" => 138,
  "_jsonpath" => 139,
  "_regnamespace" => 140,
  "_regrole" => 141,
  "_regcollation" => 142,
  "_i8" => 143,
  "_u8" => 144,
  "_u16" => 145,
  "_u32" => 146,
  "_u64" => 147,
  "_i128" => 148,
  "_u128" => 149,
  "_vector" => 150,
  "_cidr" => 151,
  "_circle" => 152,
  "_money" => 153,
  "_xid8" => 154,
  "_int4multirange" => 155,
  "_nummultirange" => 156,
  "_tsmultirange" => 157,
  "_tstzmultirange" => 158,
  "_datemultirange" => 159,
  "_int8multirange" => 160,
};

/// Looks up a type row by OID.
pub fn type_by_oid(oid: u32) -> Option<&'static PgTypeRow> {
  TYPE_LI.iter().find(|row| row.oid == oid)
}

/// Looks up a type row by name through the compile-time index map.
pub fn type_by_name(name: &str) -> Option<&'static PgTypeRow> {
  TYPE_INDEX.get(name).and_then(|index| TYPE_LI.get(*index))
}

/// Looks up a function row by OID.
pub fn proc_by_oid(oid: u32) -> Option<&'static PgProcRow> {
  PROC_LI.iter().find(|row| row.oid == oid)
}

/// Looks up the first function row with `name`.
pub fn proc_by_name(name: &str) -> Option<&'static PgProcRow> {
  PROC_OID.get(name).and_then(|oid| proc_by_oid(*oid))
}

/// Resolves the row source of a dictionary relation.
pub fn dict_row_li(kind: DictKind) -> DictRowList {
  match kind {
    DictKind::Type => DictRowList::Type(TYPE_LI),
    DictKind::Operator => DictRowList::Operator(OPERATOR_LI),
    DictKind::Proc => DictRowList::Proc(PROC_LI),
    DictKind::Am => DictRowList::Am(AM_LI),
    DictKind::Cast => DictRowList::Cast(CAST_LI),
    DictKind::Language => DictRowList::Language(LANGUAGE_LI),
    DictKind::Collation => DictRowList::Collation(COLLATION_LI),
    DictKind::TableSpace => DictRowList::TableSpace(TABLESPACE_LI),
    DictKind::Aggregate => DictRowList::Aggregate(AGGREGATE_LI),
    DictKind::Opclass => DictRowList::Opclass(OPCLASS_LI),
    DictKind::Opfamily => DictRowList::Opfamily(OPFAMILY_LI),
    DictKind::Amop => DictRowList::Amop(AMOP_LI),
    DictKind::Amproc => DictRowList::Amproc(AMPROC_LI),
  }
}

/// Typed static dictionary slice.
#[derive(Debug, Clone, Copy)]
pub enum DictRowList {
  /// `pg_type`.
  Type(&'static [PgTypeRow]),
  /// `pg_operator`.
  Operator(&'static [PgOperatorRow]),
  /// `pg_proc`.
  Proc(&'static [PgProcRow]),
  /// `pg_am`.
  Am(&'static [PgAmRow]),
  /// `pg_cast`.
  Cast(&'static [PgCastRow]),
  /// `pg_language`.
  Language(&'static [PgLanguageRow]),
  /// `pg_collation`.
  Collation(&'static [PgCollationRow]),
  /// `pg_tablespace`.
  TableSpace(&'static [PgTablespaceRow]),
  /// `pg_aggregate`.
  Aggregate(&'static [PgAggregateRow]),
  /// `pg_opclass`.
  Opclass(&'static [PgOpclassRow]),
  /// `pg_opfamily`.
  Opfamily(&'static [PgOpfamilyRow]),
  /// `pg_amop`.
  Amop(&'static [PgAmopRow]),
  /// `pg_amproc`.
  Amproc(&'static [PgAmprocRow]),
}

impl DictRowList {
  /// Whether the dictionary is empty.
  pub const fn is_empty(self) -> bool {
    self.len() == 0
  }

  /// Number of dictionary rows.
  pub const fn len(self) -> usize {
    match self {
      Self::Type(row_li) => row_li.len(),
      Self::Operator(row_li) => row_li.len(),
      Self::Proc(row_li) => row_li.len(),
      Self::Am(row_li) => row_li.len(),
      Self::Cast(row_li) => row_li.len(),
      Self::Language(row_li) => row_li.len(),
      Self::Collation(row_li) => row_li.len(),
      Self::TableSpace(row_li) => row_li.len(),
      Self::Aggregate(row_li) => row_li.len(),
      Self::Opclass(row_li) => row_li.len(),
      Self::Opfamily(row_li) => row_li.len(),
      Self::Amop(row_li) => row_li.len(),
      Self::Amproc(row_li) => row_li.len(),
    }
  }

  /// OID of the row at `index`.
  pub fn oid_at(self, index: usize) -> Option<u32> {
    match self {
      Self::Type(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Operator(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Proc(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Am(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Cast(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Language(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Collation(row_li) => row_li.get(index).map(|row| row.oid),
      Self::TableSpace(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Aggregate(row_li) => row_li.get(index).map(|row| row.func),
      Self::Opclass(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Opfamily(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Amop(row_li) => row_li.get(index).map(|row| row.oid),
      Self::Amproc(row_li) => row_li.get(index).map(|row| row.oid),
    }
  }

  /// Index of the row with `oid`.
  pub fn index_of(self, oid: u32) -> Option<usize> {
    (0..self.len()).find(|index| self.oid_at(*index) == Some(oid))
  }
}

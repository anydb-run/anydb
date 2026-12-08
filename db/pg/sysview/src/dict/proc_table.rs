use super::*;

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
        | "pg_listening_channels"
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
  adv!(11076, "pg_advisory_lock", OidMap::VOID),
  adv!(11077, "pg_try_advisory_lock", OidMap::BOOL),
  adv!(11078, "pg_advisory_unlock", OidMap::BOOL),
  p!(
    11079,
    "pg_advisory_unlock_all",
    OidMap::BOOL,
    &[],
    'f',
    'v',
    false
  ),
  adv!(11080, "pg_advisory_xact_lock", OidMap::VOID),
  adv!(11081, "pg_try_advisory_xact_lock", OidMap::BOOL),
  adv!(11082, "pg_advisory_lock_shared", OidMap::VOID),
  adv!(11083, "pg_try_advisory_lock_shared", OidMap::BOOL),
  adv!(11084, "pg_advisory_unlock_shared", OidMap::BOOL),
  adv!(11085, "pg_advisory_xact_lock_shared", OidMap::VOID),
  adv!(11086, "pg_try_advisory_xact_lock_shared", OidMap::BOOL),
  p!(
    11087,
    "pg_listening_channels",
    OidMap::TEXT,
    &[],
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
  "pg_advisory_lock" => 11076,
  "pg_try_advisory_lock" => 11077,
  "pg_advisory_unlock" => 11078,
  "pg_advisory_unlock_all" => 11079,
  "pg_advisory_xact_lock" => 11080,
  "pg_try_advisory_xact_lock" => 11081,
  "pg_advisory_lock_shared" => 11082,
  "pg_try_advisory_lock_shared" => 11083,
  "pg_advisory_unlock_shared" => 11084,
  "pg_advisory_xact_lock_shared" => 11085,
  "pg_try_advisory_xact_lock_shared" => 11086,
  "pg_listening_channels" => 11087,
};

/// Looks up a function row by OID.
pub fn proc_by_oid(oid: u32) -> Option<&'static PgProcRow> {
  PROC_LI.iter().find(|row| row.oid == oid)
}

/// Looks up the first function row with `name`.
pub fn proc_by_name(name: &str) -> Option<&'static PgProcRow> {
  PROC_OID.get(name).and_then(|oid| proc_by_oid(*oid))
}

//! Reserved keyword lookup generated from the PostgreSQL 19, MariaDB 13 and
//! IvorySQL 6 keyword sources.
//!
//! A keyword that is not `UNRESERVED` must be quoted when it is used as an
//! identifier. Every table stores lowercase ASCII, and matching folds the
//! candidate into a fixed stack buffer, so a lookup never allocates and never
//! scans a keyword twice.

use core::str::from_utf8;

use phf::phf_set;

/// Longest PostgreSQL reserved keyword.
const PG_MAX_LEN: usize = 17;
/// Longest MariaDB 13 reserved keyword.
const MARIADB_MAX_LEN: usize = 29;
/// Longest IvorySQL 6 reserved keyword.
const ORACLE_MAX_LEN: usize = 22;

static PG_QUOTED_KEYWORD: phf::Set<&'static str> = phf_set! {
  "all", "analyse", "analyze", "and", "any", "array",
  "as", "asc", "asymmetric", "authorization", "between", "bigint",
  "binary", "bit", "boolean", "both", "case", "cast",
  "char", "character", "check", "coalesce", "collate", "collation",
  "column", "concurrently", "constraint", "create", "cross", "current_catalog",
  "current_date", "current_role", "current_schema", "current_time", "current_timestamp", "current_user",
  "dec", "decimal", "default", "deferrable", "desc", "distinct",
  "do", "else", "end", "except", "exists", "extract",
  "false", "fetch", "float", "for", "foreign", "freeze",
  "from", "full", "grant", "greatest", "group", "grouping",
  "having", "ilike", "in", "initially", "inner", "inout",
  "int", "integer", "intersect", "interval", "into", "is",
  "isnull", "join", "json", "json_array", "json_arrayagg", "json_exists",
  "json_object", "json_objectagg", "json_query", "json_scalar", "json_serialize", "json_table",
  "json_value", "lateral", "leading", "least", "left", "like",
  "limit", "localtime", "localtimestamp", "merge_action", "national", "natural",
  "nchar", "none", "normalize", "not", "notnull", "null",
  "nullif", "numeric", "offset", "on", "only", "or",
  "order", "out", "outer", "overlaps", "overlay", "placing",
  "position", "precision", "primary", "real", "references", "returning",
  "right", "row", "select", "session_user", "setof", "similar",
  "smallint", "some", "substring", "symmetric", "system_user", "table",
  "tablesample", "then", "time", "timestamp", "to", "trailing",
  "treat", "trim", "true", "union", "unique", "user",
  "using", "values", "varchar", "variadic", "verbose", "when",
  "where", "window", "with", "xmlattributes", "xmlconcat", "xmlelement",
  "xmlexists", "xmlforest", "xmlnamespaces", "xmlparse", "xmlpi", "xmlroot",
  "xmlserialize", "xmltable"
};

static MARIADB_RESERVED: phf::Set<&'static str> = phf_set! {
  "add", "all", "alter", "analyze", "and", "any_value",
  "as", "asc", "asensitive", "before", "begin", "between",
  "bigint", "binary", "bit_and", "bit_or", "bit_xor", "blob",
  "body", "both", "by", "call", "cascade", "case",
  "cast", "change", "char", "check", "collate", "condition",
  "constraint", "continue", "conversion", "convert", "count", "create",
  "cross", "cume_dist", "current_date", "current_path", "current_role", "current_time",
  "current_timestamp", "current_user", "cursor", "database", "databases", "date_add",
  "date_sub", "day_hour", "day_microsecond", "day_minute", "day_second", "dec",
  "declare", "default", "delete", "delete_domain_id", "dense_rank", "deny",
  "desc", "describe", "deterministic", "distinct", "div", "do_domain_ids",
  "double", "drop", "dual", "each", "else", "elseif",
  "elsif", "empty", "enclosed", "escaped", "except", "exception",
  "exists", "extract", "false", "fetch", "first_value", "float",
  "for", "foreign", "from", "fulltext", "goto", "grant",
  "group", "group_concat", "having", "hour_microsecond", "hour_minute", "hour_second",
  "if", "ignore", "ignore_domain_ids", "ignored", "in", "index",
  "infile", "inner", "inout", "insensitive", "insert", "int",
  "int1", "int2", "int3", "intersect", "interval", "into",
  "is", "iterate", "join", "json_table", "key", "keys",
  "kill", "lag", "lead", "leading", "leave", "left",
  "like", "limit", "linear", "lines", "load", "localtimestamp",
  "locator", "lock", "long", "longblob", "longtext", "loop",
  "low_priority", "master_ssl_verify_server_cert", "match", "max", "maxvalue", "median",
  "mediumblob", "mediumtext", "mid", "min", "minus", "minute_microsecond",
  "minute_second", "mod", "modifies", "natural", "nested",
  "no_write_to_binlog", "nocopy", "not", "nth_value", "ntile", "null",
  "numeric", "offset", "old_value", "on", "optimize", "optionally",
  "or", "order", "ordinality", "others", "out", "outer",
  "outfile", "over", "package", "page_checksum", "parse_vcol_expr", "partition",
  "path", "percent_rank", "percentile_cont", "percentile_disc", "portion", "position",
  "precision", "primary", "procedure", "purge", "raise", "range",
  "rank", "read", "read_write", "reads", "real", "record",
  "recursive", "ref", "ref_system_id", "references", "regexp", "release",
  "rename", "repeat", "replace", "require", "resignal", "restrict",
  "return", "returning", "revoke", "right", "rownum", "rows",
  "rowtype", "second_microsecond", "select", "sensitive", "separator", "set",
  "show", "signal", "spatial", "specific", "sql", "sql_big_result",
  "sql_small_result", "sqlexception", "sqlstate", "sqlwarning", "ssl", "starting",
  "stats_auto_recalc", "stats_persistent", "stats_sample_pages", "std", "stddev_samp", "straight_join",
  "sum", "sysdate", "table", "terminated", "then", "tinyblob",
  "tinytext", "to", "trailing", "trigger", "trim", "true",
  "undo", "union", "unique", "unlock", "unsigned", "update",
  "usage", "use", "using", "utc_date", "utc_time", "utc_timestamp",
  "values", "var_samp", "varbinary", "varchar", "variance", "varying",
  "vector", "when", "where", "while", "with", "xor",
  "year_month", "zerofill"
};

static ORACLE_RESERVED: phf::Set<&'static str> = phf_set! {
  "all", "analyse", "analyze", "and", "any", "array",
  "as", "asc", "asymmetric", "authorization", "between", "bigint",
  "binary", "binary_double", "binary_double_infinity", "binary_double_nan", "binary_float", "binary_float_infinity",
  "binary_float_nan", "bit", "boolean", "both", "byte", "case",
  "cast", "char", "character", "check", "coalesce", "collate",
  "collation", "column", "concurrently", "constraint", "create", "cross",
  "current_catalog", "current_date", "current_role", "current_schema", "current_time", "current_timestamp",
  "current_user", "date", "dec", "decimal", "decode", "default",
  "deferrable", "desc", "distinct", "do", "else", "end",
  "except", "exists", "extract", "false", "fetch", "float",
  "for", "foreign", "freeze", "from", "full", "grant",
  "greatest", "group", "grouping", "having", "ilike", "in",
  "infinite", "initially", "inner", "inout", "int", "integer",
  "intersect", "interval", "into", "is", "isnull", "join",
  "json", "json_array", "json_arrayagg", "json_exists", "json_object", "json_objectagg",
  "json_query", "json_scalar", "json_serialize", "json_table", "json_value", "lateral",
  "leading", "least", "left", "like", "limit", "listagg",
  "localtime", "localtimestamp", "map", "merge_action", "nan", "national",
  "natural", "nchar", "nocopy", "nocycle", "none", "normalize",
  "not", "notnull", "null", "nullif", "number", "numeric",
  "nvl", "nvl2", "offset", "on", "only", "or",
  "order", "out", "outer", "overlaps", "overlay", "pgextract",
  "placing", "position", "precision", "primary", "real", "references",
  "returning", "right", "row", "select", "session_user", "setof",
  "similar", "smallint", "some", "substring", "symmetric", "sysdate",
  "system_user", "systimestamp", "table", "tablesample", "then", "time",
  "timestamp", "to", "trailing", "treat", "trim", "true",
  "union", "unique", "updatexml", "user", "userenv", "using",
  "values", "varchar", "varchar2", "variadic", "verbose", "when",
  "where", "window", "with", "xmlattributes", "xmlconcat", "xmlelement",
  "xmlexists", "xmlforest", "xmlnamespaces", "xmlparse", "xmlpi", "xmlroot",
  "xmlserialize", "xmltable"
};

/// Probes a lowercase keyword set without allocating.
///
/// The fast reject handles identifiers shorter than two bytes, longer than the
/// longest keyword and every non-ASCII identifier, then folds into a stack
/// buffer of exactly `MAX_LEN` bytes.
#[inline]
fn contains_ascii_lower<const MAX_LEN: usize>(set: &phf::Set<&'static str>, word: &str) -> bool {
  let len = word.len();
  if len < 2 || len > MAX_LEN || !word.is_ascii() {
    return false;
  }
  let mut buf = [0u8; MAX_LEN];
  buf[..len].copy_from_slice(word.as_bytes());
  buf[..len].make_ascii_lowercase();
  match from_utf8(&buf[..len]) {
    Ok(key) => set.contains(key),
    Err(_) => false,
  }
}

/// Whether `word` must be quoted when rendered as a PostgreSQL identifier.
#[inline]
pub fn is_pg_reserved(word: &str) -> bool {
  contains_ascii_lower::<PG_MAX_LEN>(&PG_QUOTED_KEYWORD, word)
}

/// Whether `word` must be quoted in a MariaDB statement.
#[inline]
pub fn is_mariadb_reserved(word: &str) -> bool {
  contains_ascii_lower::<MARIADB_MAX_LEN>(&MARIADB_RESERVED, word)
}

/// Whether `word` must be quoted in an Oracle statement.
#[inline]
pub fn is_oracle_reserved(word: &str) -> bool {
  contains_ascii_lower::<ORACLE_MAX_LEN>(&ORACLE_RESERVED, word)
}

//! SQL type name resolution.

use super::*;

pub(crate) fn resolve_exact_type_and_elem(raw: &str) -> Option<(SqlType, Option<SqlType>)> {
  let trimmed = raw.trim().trim_matches('"').to_ascii_lowercase();
  let no_mod = trimmed
    .find('(')
    .map_or(trimmed.as_str(), |pos| trimmed[..pos].trim());
  let stripped = no_mod
    .strip_prefix("public.")
    .or_else(|| no_mod.strip_prefix("pg_catalog."))
    .unwrap_or(no_mod)
    .trim_matches('"');
  if let Some(base) = stripped.strip_suffix("[]")
    && let Some(elem) = match_scalar_type_name(base)
  {
    return Some((SqlType::AnyArray, Some(elem)));
  }
  if let Some(elem_name) = stripped.strip_prefix('_')
    && let Some(elem) = match_scalar_type_name(elem_name)
  {
    return Some((SqlType::AnyArray, Some(elem)));
  }
  match_scalar_type_name(stripped).map(|exact| (exact, None))
}

pub(crate) fn resolve_drop_arg_type(raw: &str) -> Option<(SqlType, Option<SqlType>)> {
  let normalized = raw.split_whitespace().collect::<Vec<_>>().join(" ");
  let lower = normalized.to_ascii_lowercase();
  let rest = if lower.starts_with("out ") {
    return None;
  } else if let Some(tail) = lower.strip_prefix("in ") {
    tail.trim()
  } else if let Some(tail) = lower.strip_prefix("inout ") {
    tail.trim()
  } else if let Some(tail) = lower.strip_prefix("variadic ") {
    tail.trim()
  } else {
    lower.as_str()
  };
  if let Some(exact) = resolve_exact_type_and_elem(rest) {
    return Some(exact);
  }
  let after_name = rest.split_once(' ').map_or(rest, |(_, tail)| tail.trim());
  resolve_type_and_elem(after_name).ok()
}

/// Resolves one PostgreSQL type name through the canonical static map.
///
/// Unknown names are rejected with `42704`; no substring guessing or silent
/// `text` fallback is allowed because both would change a declared type.
pub(crate) fn resolve_type_and_elem(raw: &str) -> PgResult<(SqlType, Option<SqlType>)> {
  resolve_exact_type_and_elem(raw).ok_or_else(|| {
    pg_error(
      "42704",
      format!("type \"{}\" does not exist", raw.trim().trim_matches('"')),
    )
  })
}

pub(super) fn match_scalar_type_name(raw: &str) -> Option<SqlType> {
  let clean = raw
    .trim()
    .trim_matches('"')
    .strip_prefix("public.")
    .or_else(|| raw.trim().trim_matches('"').strip_prefix("pg_catalog."))
    .unwrap_or(raw.trim().trim_matches('"'))
    .trim_matches('"');
  Some(match clean {
    "i8" | "int1" => SqlType::Int1,
    "u8" | "uint1" => SqlType::Uint1,
    "i16" | "int2" | "smallint" => SqlType::Int2,
    "u16" | "uint2" => SqlType::Uint2,
    "i32" | "int" | "int4" | "integer" => SqlType::Int4,
    "u32" | "uint4" => SqlType::Uint4,
    "i64" | "int8" | "bigint" => SqlType::Int8,
    "u64" | "uint8" => SqlType::Uint8,
    "i128" | "int16" => SqlType::Int128,
    "u128" | "uint16" => SqlType::Uint128,
    "bool" | "boolean" => SqlType::Bool,
    "float4" | "real" | "f32" => SqlType::Float4,
    "float8" | "double precision" | "float" | "f64" => SqlType::Float8,
    "numeric" | "decimal" => SqlType::Numeric,
    "vector" => SqlType::Vector,
    "text" => SqlType::Text,
    "varchar" | "character varying" => SqlType::Varchar,
    "bpchar" | "char" | "character" => SqlType::Bpchar,
    "bit" => SqlType::Bit,
    "bit varying" | "varbit" => SqlType::VarBit,
    "bytea" => SqlType::Bytea,
    "uuid" => SqlType::Uuid,
    "json" => SqlType::Json,
    "jsonb" => SqlType::Jsonb,
    "date" => SqlType::Date,
    "time" | "time without time zone" => SqlType::Time,
    "timetz" | "time with time zone" => SqlType::TimeTz,
    "timestamp" | "timestamp without time zone" => SqlType::Timestamp,
    "timestamptz" | "timestamp with time zone" => SqlType::TimestampTz,
    "interval" => SqlType::Interval,
    "inet" => SqlType::Inet,
    "cidr" => SqlType::Cidr,
    "int4range" => SqlType::Int4Range,
    "numrange" => SqlType::NumRange,
    "tsrange" => SqlType::TsRange,
    "tstzrange" => SqlType::TsTzRange,
    "daterange" => SqlType::DateRange,
    "int8range" => SqlType::Int8Range,
    "int4multirange" => SqlType::Int4MultiRange,
    "nummultirange" => SqlType::NumMultiRange,
    "tsmultirange" => SqlType::TsMultiRange,
    "tstzmultirange" => SqlType::TsTzMultiRange,
    "datemultirange" => SqlType::DateMultiRange,
    "int8multirange" => SqlType::Int8MultiRange,
    "oid" => SqlType::Oid,
    "void" => SqlType::Void,
    _ => return None,
  })
}

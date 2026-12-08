//! SQL type name resolution.

use super::*;

pub(super) fn resolve_exact_type_and_elem(raw: &str) -> Option<(SqlType, Option<SqlType>)> {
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
  Some(resolve_type_and_elem(after_name))
}

pub(crate) fn resolve_type_and_elem(raw: &str) -> (SqlType, Option<SqlType>) {
  if let Some(exact) = resolve_exact_type_and_elem(raw) {
    return exact;
  }
  let trimmed = raw.trim().trim_matches('"').to_ascii_lowercase();
  let stripped = trimmed
    .strip_prefix("public.")
    .or_else(|| trimmed.strip_prefix("pg_catalog."))
    .unwrap_or(&trimmed)
    .trim_matches('"');
  let fallback = if stripped.contains("uint128") || stripped.contains("u128") {
    SqlType::Uint128
  } else if stripped.contains("int128") || stripped.contains("i128") {
    SqlType::Int128
  } else if stripped.contains("uint8") || stripped.contains("u64") {
    SqlType::Uint8
  } else if stripped.contains("uint4") || stripped.contains("u32") {
    SqlType::Uint4
  } else if stripped.contains("uint2") || stripped.contains("u16") {
    SqlType::Uint2
  } else if stripped.contains("uint1") || stripped.contains("u8") {
    SqlType::Uint1
  } else if stripped.contains("int8") || stripped.contains("bigint") {
    SqlType::Int8
  } else if stripped.contains("int4") || stripped.contains("integer") {
    SqlType::Int4
  } else if stripped.contains("int2") || stripped.contains("smallint") {
    SqlType::Int2
  } else if stripped.contains("int1") || stripped.contains("i8") {
    SqlType::Int1
  } else if stripped.contains("bool") {
    SqlType::Bool
  } else if stripped.contains("float8") || stripped.contains("double") {
    SqlType::Float8
  } else if stripped.contains("float4") || stripped.contains("real") {
    SqlType::Float4
  } else if stripped.contains("numeric") || stripped.contains("decimal") {
    SqlType::Numeric
  } else if stripped.contains("vector") {
    SqlType::Vector
  } else if stripped.contains("jsonb") {
    SqlType::Jsonb
  } else if stripped.contains("json") {
    SqlType::Json
  } else if stripped.contains("uuid") {
    SqlType::Uuid
  } else {
    SqlType::Text
  };
  (fallback, None)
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
    name if name.ends_with("range") || name.ends_with("multirange") => SqlType::Text,
    "oid" => SqlType::Oid,
    "void" => SqlType::Void,
    _ => return None,
  })
}

//! Rendered PostgreSQL type-name resolution.

use anydb_base::SqlType;

/// Resolves a rendered type name to a SQL type.
pub fn resolve_type_text(text: &str) -> Option<SqlType> {
  resolve_type(text)
}

fn resolve_type(text: &str) -> Option<SqlType> {
  resolve_type_and_elem(text).map(|(ty, elem)| elem.map_or(ty, SqlType::array_of))
}

/// Resolves a rendered type name to its scalar type and optional array element.
pub fn resolve_type_and_elem(text: &str) -> Option<(SqlType, Option<SqlType>)> {
  let trimmed = text.trim().trim_matches('"').to_ascii_lowercase();
  let stripped = trimmed
    .strip_prefix("public.")
    .or_else(|| trimmed.strip_prefix("pg_catalog."))
    .unwrap_or(&trimmed)
    .trim_matches('"');
  if let Some(base) = stripped.strip_suffix("[]") {
    let base_ty = resolve_scalar_type(base)?;
    return Some(match base_ty {
      SqlType::AclItem => (SqlType::Text, None),
      other => (SqlType::AnyArray, Some(other)),
    });
  }
  if let Some(elem_name) = stripped.strip_prefix('_')
    && let Some(elem_ty) = resolve_scalar_type(elem_name)
  {
    return Some((SqlType::AnyArray, Some(elem_ty)));
  }
  resolve_scalar_type(stripped).map(|ty| (ty, None))
}

fn resolve_scalar_type(text: &str) -> Option<SqlType> {
  let text = text.trim().trim_matches('"');
  Some(match text {
    "timestamp with time zone" | "timestamptz" => SqlType::TimestampTz,
    "timestamp without time zone" | "timestamp" => SqlType::Timestamp,
    "time with time zone" | "timetz" => SqlType::TimeTz,
    "time without time zone" | "time" => SqlType::Time,
    "double precision" | "float8" | "f64" | "float" => SqlType::Float8,
    "character varying" | "varchar" => SqlType::Varchar,
    "character" | "char" => SqlType::Char,
    "bit varying" => SqlType::VarBit,
    "i8" | "int1" => SqlType::Int1,
    "u8" | "uint1" => SqlType::Uint1,
    "u16" | "uint2" => SqlType::Uint2,
    "u32" | "uint4" => SqlType::Uint4,
    "u64" | "uint8" => SqlType::Uint8,
    "i128" | "int16" => SqlType::Int128,
    "u128" | "uint16" => SqlType::Uint128,
    "i16" | "smallint" | "int2" | "smallserial" | "serial2" => SqlType::Int2,
    "i32" | "int" | "integer" | "int4" | "serial" | "serial4" => SqlType::Int4,
    "i64" | "bigint" | "int8" | "bigserial" | "serial8" => SqlType::Int8,
    "f32" | "real" | "float4" => SqlType::Float4,
    "boolean" | "bool" => SqlType::Bool,
    "decimal" | "numeric" => SqlType::Numeric,
    "vector" => SqlType::Vector,
    "regclass" => SqlType::Regclass,
    "regtype" => SqlType::Regtype,
    "regproc" => SqlType::Regproc,
    "regprocedure" => SqlType::Regprocedure,
    "regnamespace" => SqlType::Regnamespace,
    "regrole" => SqlType::Regrole,
    "regconfig" => SqlType::Regconfig,
    "oidvector" => SqlType::OidVector,
    "int2vector" => SqlType::Int2Vector,
    "aclitem" => SqlType::AclItem,
    "text" => SqlType::Text,
    "bytea" => SqlType::Bytea,
    "uuid" => SqlType::Uuid,
    other => SqlType::list().find(|ty| ty.name() == other)?,
  })
}

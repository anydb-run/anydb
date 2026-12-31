//! Table-level key column resolution for `CREATE TABLE`.

use core::num::NonZeroU32;

use anydb_base::{
  CompactI128, CompactU128, DatabaseId, Hash16, Hash32, JsonbDoc, OwnedBit, SqlArray, SqlDecimal,
  SqlInterval,
};
use anydb_catalog::ReplicaIdentity;
use anydb_exec::encode_pk_handle_for_col_li;
use hipstr::LocalHipByt;
use ihash::HashMap;

use super::super::prelude::*;

/// Target constraint category used for key-column diagnostics.
#[derive(Clone, Copy)]
pub(in super::super) enum TableKeyKind {
  PrimaryKey,
  Unique,
  ForeignKey,
  NotNull,
}

/// Unique constraint specification collected during `CREATE TABLE` binding.
pub(in super::super) struct UniqueSpec {
  pub(in super::super) key_li: Vec<ColId>,
  pub(in super::super) explicit_name: Option<String>,
  pub(in super::super) nulls_not_distinct: bool,
}

/// Extracts the bare identifier slice from an AST name node without allocating.
pub(in super::super) fn node_name_str<'a>(arena: &'a AstArena<'_>, id: NodeId) -> Option<&'a str> {
  match arena.node(id) {
    Node::Ident(ident) => Some(ident.name.as_str()),
    Node::Name { part_li, .. } | Node::RoutineName { part_li, .. } => arena
      .list_slice(*part_li)
      .iter()
      .rev()
      .find_map(|part| match arena.node(*part) {
        Node::Ident(ident) => Some(ident.name.as_str()),
        _ => None,
      }),
    _ => None,
  }
}

/// Resolves a table-constraint column list against the complete column map in
/// declaration order, rejecting missing or duplicate columns instead of
/// silently dropping them.
pub(in super::super) fn resolve_table_key_col_li(
  arena: &AstArena<'_>,
  col_node_li: NodeList,
  col_by_name: &HashMap<String, ColId>,
  kind: TableKeyKind,
) -> PgResult<Vec<ColId>> {
  let slice = arena.list_slice(col_node_li);
  let mut key_li = Vec::with_capacity(slice.len());
  for &cid in slice {
    let Some(name) = node_name_str(arena, cid) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid column reference"));
    };
    let Some(&col_id) = col_by_name.get(name) else {
      let msg = match kind {
        TableKeyKind::ForeignKey => {
          format!("column \"{name}\" referenced in foreign key constraint does not exist")
        }
        TableKeyKind::PrimaryKey | TableKeyKind::Unique | TableKeyKind::NotNull => {
          format!("column \"{name}\" named in key does not exist")
        }
      };
      return Err(pg_error(SQLSTATE_UNDEFINED_COLUMN, msg));
    };
    if key_li.contains(&col_id) {
      let msg = match kind {
        TableKeyKind::PrimaryKey => {
          format!("column \"{name}\" appears twice in primary key constraint")
        }
        TableKeyKind::Unique => format!("column \"{name}\" appears twice in unique constraint"),
        TableKeyKind::ForeignKey => {
          format!("column \"{name}\" appears twice in foreign key constraint")
        }
        TableKeyKind::NotNull => format!("column \"{name}\" specified more than once"),
      };
      return Err(pg_error(SQLSTATE_DUPLICATE_COLUMN, msg));
    }
    key_li.push(col_id);
  }
  if key_li.is_empty() {
    let msg = match kind {
      TableKeyKind::PrimaryKey => "PRIMARY KEY constraint requires at least one column",
      TableKeyKind::Unique => "UNIQUE constraint requires at least one column",
      TableKeyKind::ForeignKey => "FOREIGN KEY constraint requires at least one column",
      TableKeyKind::NotNull => "NOT NULL constraint requires a column name",
    };
    return Err(pg_error(SQLSTATE_SYNTAX_ERROR, msg));
  }
  Ok(key_li)
}

/// Whether an index or unique constraint can encode `ty` as a key column.
pub(in super::super) fn index_key_supported(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Bytea
      | SqlType::Char
      | SqlType::Name
      | SqlType::Int8
      | SqlType::Int2
      | SqlType::Text
      | SqlType::Oid
      | SqlType::Xid
      | SqlType::Cid
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::Money
      | SqlType::Inet
      | SqlType::Cidr
      | SqlType::Bpchar
      | SqlType::Varchar
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Numeric
      | SqlType::Uuid
      | SqlType::Jsonb
      | SqlType::Int1
      | SqlType::Int4
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Vector
      | SqlType::MacAddr
      | SqlType::MacAddr8
      | SqlType::Hash16
      | SqlType::Hash32
      | SqlType::Bit
      | SqlType::VarBit
      | SqlType::Year
      | SqlType::Set64
      | SqlType::BinaryFloat
      | SqlType::BinaryDouble
      | SqlType::Raw
      | SqlType::Blob
      | SqlType::Clob
      | SqlType::AnyRange
      | SqlType::Int4Range
      | SqlType::Int8Range
      | SqlType::NumRange
      | SqlType::TsRange
      | SqlType::TsTzRange
      | SqlType::DateRange
      | SqlType::Int4MultiRange
      | SqlType::Int8MultiRange
      | SqlType::NumMultiRange
      | SqlType::TsMultiRange
      | SqlType::TsTzMultiRange
      | SqlType::DateMultiRange
  )
}

/// Diagnostic for a unique index whose key type has no encoding.
pub(in super::super) fn unsupported_unique_key(ty: SqlType) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    format!(
      "cannot cast data type \"{}\" to a unique index key",
      ty.name()
    ),
  )
}

/// Validates one index key column type against the shared key encoder.
pub(in super::super) fn validate_index_key_type(ty: SqlType, unique: bool) -> PgResult<()> {
  if index_key_supported(ty) {
    return Ok(());
  }
  if unique {
    return Err(unsupported_unique_key(ty));
  }
  Err(pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    format!("index key type {} has no encoding", ty.name()),
  ))
}

/// Diagnostic for a primary key whose type has no row-handle encoding.
fn unsupported_primary_key(ty: SqlType) -> Box<PgDiag> {
  pg_error(
    SQLSTATE_FEATURE_NOT_SUPPORTED,
    format!("primary key type \"{}\" is not supported", ty.name()),
  )
}

/// Builds one non-null sample value carrying the canonical representation of `ty`.
fn pk_probe_sample(ty: SqlType) -> Option<OwnedDatum> {
  Some(match ty {
    SqlType::Bool => OwnedDatum::Bool(true),
    SqlType::Int1 => OwnedDatum::Int1(1),
    SqlType::Int2 => OwnedDatum::Int2(1),
    SqlType::Year => OwnedDatum::Int2(1),
    SqlType::Int4 => OwnedDatum::Int4(1),
    SqlType::Int8 => OwnedDatum::Int8(1),
    SqlType::Uint1 => OwnedDatum::Uint1(1),
    SqlType::Uint2 => OwnedDatum::Uint2(1),
    SqlType::Uint4 => OwnedDatum::Uint4(1),
    SqlType::Xid => OwnedDatum::Uint4(1),
    SqlType::Cid => OwnedDatum::Uint4(1),
    SqlType::Uint8 => OwnedDatum::Uint8(1),
    SqlType::Set64 => OwnedDatum::Uint8(1),
    SqlType::Int128 => OwnedDatum::Int128(CompactI128::new(1)),
    SqlType::Uint128 => OwnedDatum::Uint128(CompactU128::new(1)),
    SqlType::Float4 | SqlType::BinaryFloat => OwnedDatum::Float4(1.0),
    SqlType::Float8 | SqlType::BinaryDouble => OwnedDatum::Float8(1.0),
    SqlType::Numeric | SqlType::Money => OwnedDatum::Numeric(SqlDecimal::small(1, 0)),
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Clob => OwnedDatum::Text(LocalHipStr::from("a")),
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => {
      OwnedDatum::Bytea(LocalHipByt::from(&b"a"[..]))
    }
    SqlType::Uuid => OwnedDatum::Uuid("00000000-0000-0000-0000-000000000000".parse().ok()?),
    SqlType::Hash16 => OwnedDatum::Hash16(Hash16::ZERO),
    SqlType::Hash32 => OwnedDatum::Hash32(Box::new(Hash32::ZERO)),
    SqlType::Inet | SqlType::Cidr => OwnedDatum::Inet("127.0.0.1/32".parse().ok()?),
    SqlType::MacAddr => OwnedDatum::MacAddr([0x02, 0x00, 0x00, 0x00, 0x00, 0x01]),
    SqlType::MacAddr8 => OwnedDatum::MacAddr8([0x02, 0x00, 0x00, 0xff, 0xfe, 0x00, 0x00, 0x01]),
    SqlType::Bit | SqlType::VarBit => OwnedDatum::Bit(OwnedBit::from_bits(1, &[0x80]).ok()?),
    SqlType::Jsonb => OwnedDatum::Jsonb(JsonbDoc::from_json_str("1").ok()?),
    SqlType::Date => OwnedDatum::Date(0),
    SqlType::Time => OwnedDatum::Time(0),
    SqlType::Timestamp | SqlType::TimestampTz => OwnedDatum::timestamp_micros(0)?,
    SqlType::Oid => OwnedDatum::Oid(1),
    SqlType::Vector => OwnedDatum::Vector(vec![1.0]),
    SqlType::Interval => OwnedDatum::Interval(SqlInterval::default()),
    SqlType::TimeTz => OwnedDatum::TimeTz(0, 0),
    ty if ty.is_array() || ty == SqlType::AnyArray => {
      OwnedDatum::Array(SqlArray::empty(SqlType::Text))
    }
    _ => return None,
  })
}

/// Builds the lightweight probe descriptor used to exercise the real PK encoder.
fn probe_pk_table(col_li: &[(SqlType, Option<SqlType>)]) -> TableMeta {
  let column_li: Vec<ColumnMeta> = col_li
    .iter()
    .enumerate()
    .map(|(idx, &(pg_type, elem_type))| {
      let col_id = ColId::new(u32::try_from(idx + 1).unwrap_or(u32::MAX));
      let mut col = ColumnMeta::new(col_id, "c", pg_type);
      col.not_null = true;
      if let Some(elem) = elem_type {
        col = col.with_elem_type(elem);
      }
      col
    })
    .collect();
  let pk_col_li: Vec<ColId> = column_li.iter().map(|col| col.col_id).collect();
  let pk = ConstraintMeta {
    name: LocalHipStr::from("pk"),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    convalidated: true,
    conperiod: false,
    col_li: pk_col_li,
    expr_raw: None,
  };
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("probe"),
    pg_oid: 1,
    phys_table_id: 0,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: vec![pk],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

/// Runs the real primary-key handle encoder over one column-type probe tuple.
fn probe_pk_encode(col_li: &[(SqlType, Option<SqlType>)]) -> Result<(), SqlType> {
  let mut sample_li = Vec::with_capacity(col_li.len());
  for &(ty, _) in col_li {
    let Some(sample) = pk_probe_sample(ty) else {
      return Err(ty);
    };
    sample_li.push(sample);
  }
  let meta = probe_pk_table(col_li);
  let pk_col_li: Vec<ColId> = meta.column_li.iter().map(|col| col.col_id).collect();
  let val_li: Vec<&OwnedDatum> = sample_li.iter().collect();
  encode_pk_handle_for_col_li(&meta, &pk_col_li, &val_li)
    .map(|_| ())
    .map_err(|_| col_li.first().map_or(SqlType::Unknown, |(ty, _)| *ty))
}

/// Validates primary-key column types against the real row-handle encoder.
pub(in super::super) fn validate_pk_col_types(
  col_li: &[(SqlType, Option<SqlType>)],
) -> PgResult<()> {
  if col_li.is_empty() {
    return Ok(());
  }
  let full = probe_pk_encode(col_li);
  if col_li.len() == 1 {
    return full.map_err(unsupported_primary_key);
  }
  for idx in 0..col_li.len() {
    probe_pk_encode(&col_li[idx..=idx]).map_err(unsupported_primary_key)?;
    let companion = if idx + 1 < col_li.len() {
      idx + 1
    } else {
      idx - 1
    };
    let pair = [col_li[idx], col_li[companion]];
    probe_pk_encode(&pair).map_err(unsupported_primary_key)?;
  }
  full.map_err(unsupported_primary_key)
}

/// Validates the declared key columns of one table against the PK encoder.
pub(in super::super) fn validate_pk_cols_supported(
  column_li: &[ColumnMeta],
  pk_col_li: &[ColId],
) -> PgResult<()> {
  let mut col_ty_li = Vec::with_capacity(pk_col_li.len());
  for &cid in pk_col_li {
    let col = column_li
      .iter()
      .find(|col| col.col_id == cid && !col.dropped)
      .ok_or_else(|| unsupported_primary_key(SqlType::Unknown))?;
    col_ty_li.push((col.pg_type, col.elem_type));
  }
  validate_pk_col_types(&col_ty_li)
}

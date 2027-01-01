use anydb_base::{OwnedDatum, SqlArray, SqlArrayBuilder};
use anydb_catalog::ForeignKeyMeta;
use anydb_spi_type::SqlType;

use super::*;
use crate::deparse::index_expr_text;

pub(super) fn spec_attribute_row_li(spec: &RelationSpec) -> Vec<Row> {
  spec
    .col_li
    .iter()
    .enumerate()
    .map(|(idx, column)| {
      let wire_oid = OidMap::oid(column.sql_type).0;
      let type_row = type_by_oid(wire_oid);
      let attlen = type_row.map_or(-1, |row| row.len);
      let attbyval = type_row.is_some_and(|row| row.byval);
      let attalign = type_row.map_or('i', |row| row.align);
      vec![
        datum::oid(spec.oid),
        datum::text(column.name),
        datum::oid(wire_oid),
        datum::int(-1),
        datum::int(i64::from(attlen)),
        datum::int((idx + 1) as i64),
        datum::int(0),
        datum::int(-1),
        datum::int(-1),
        datum::boolean(attbyval),
        datum::text(String::from(attalign)),
        datum::text("p"),
        datum::text(""),
        datum::boolean(column.not_null),
        datum::boolean(false),
        datum::boolean(false),
        datum::text(""),
        datum::text(""),
        datum::boolean(false),
        datum::boolean(true),
        datum::int(0),
        datum::oid(collation_oid(column.sql_type)),
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
        datum::oid(1_249),
        datum::int(0),
      ]
    })
    .collect()
}

/// Synthesizes a virtual primary-key index entry when `table.meta.index_li` omits it.
pub(crate) fn synthesized_pk_index(
  table: &TableSnapshot,
  oid_map: &DerivedOidMap,
) -> Option<IndexMeta> {
  let pk = missing_pk_constraint(table)?;
  let pk_oid = oid_map
    .pk_index(table.meta.org_id, table.meta.db_id, table.meta.pg_oid)
    .unwrap_or(0);
  let mut idx = IndexMeta::new(
    IndexId::new(u64::from(pk_oid)),
    pk.name.as_str(),
    pk_oid,
    pk.col_li.clone(),
  );
  idx.unique = true;
  Some(idx)
}

/// Whether `index` backs the primary-key constraint of `table`.
pub(super) fn is_pk_index(table: &TableMeta, index: &IndexMeta) -> bool {
  table
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .is_some_and(|pk| index.name.as_str() == pk.name.as_str())
}

/// Indexes exposed for a table, synthesizing a virtual PK index entry if `index_li` omits it.
pub(crate) fn effective_index_li(
  table: &TableSnapshot,
  oid_map: &DerivedOidMap,
) -> Vec<(IndexMeta, bool)> {
  let pk_name = table
    .meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map(|pk| pk.name.as_str());
  // The primary-key index shares the constraint name. A separate unique index
  // over the same columns is a distinct relation in PostgreSQL and must not be
  // mistaken for the primary key.
  let mut out: Vec<(IndexMeta, bool)> = table
    .meta
    .index_li
    .iter()
    .map(|idx| (idx.clone(), pk_name == Some(idx.name.as_str())))
    .collect();
  if let Some(idx) = synthesized_pk_index(table, oid_map) {
    out.push((idx, true));
  }
  out
}

pub(super) fn index_row_entry(
  table: &TableMeta,
  index: &IndexMeta,
  is_primary: bool,
  inner: usize,
) -> Result<(Row, usize)> {
  let key_cnt = index.key_col_li.len();
  // `indkey`, `indcollation`, `indclass` and `indoption` are zero-based
  // catalog vectors; emitting real array datums lets `unnest` and
  // `generate_subscripts` observe PostgreSQL's subscripts.
  let indkey = build_vector(
    SqlType::Int2,
    int2_item_li(
      index
        .key_col_li
        .iter()
        .chain(index.include_col_li.iter())
        .map(|col| col.get()),
    )?,
  )?;
  let indcollation = build_vector(
    SqlType::Oid,
    (0..key_cnt).map(|_| OwnedDatum::Oid(0)).collect(),
  )?;
  let indclass = build_vector(
    SqlType::Oid,
    (0..key_cnt).map(|_| OwnedDatum::Oid(0)).collect(),
  )?;
  let indoption = build_vector(
    SqlType::Int2,
    (0..key_cnt).map(|_| OwnedDatum::Int2(0)).collect(),
  )?;
  // Both stored predicate forms render through `index_expr_text`; corrupt
  // predicate bytes fail closed instead of collapsing to NULL.
  let indpred = match index.pred_raw.as_deref() {
    Some(raw) => datum::text(index_expr_text(table, raw)?),
    None => OwnedDatum::Null,
  };
  Ok((
    vec![
      datum::oid(index.pg_oid),
      datum::oid(table.pg_oid),
      datum::int((index.key_col_li.len() + index.include_col_li.len()) as i64),
      datum::int(index.key_col_li.len() as i64),
      datum::boolean(index.unique),
      datum::boolean(index.nulls_not_distinct),
      datum::boolean(is_primary),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(index.state.is_public()),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(true),
      datum::boolean(false),
      indkey,
      indcollation,
      indclass,
      indoption,
      OwnedDatum::Null,
      indpred,
    ],
    inner + 1,
  ))
}

pub(super) fn index_row(
  table: &TableMeta,
  index_li: &[(IndexMeta, bool)],
  inner: usize,
) -> Result<Option<(Row, usize)>> {
  let Some((index, is_primary)) = index_li.get(inner) else {
    return Ok(None);
  };
  index_row_entry(table, index, *is_primary, inner).map(Some)
}

pub(super) fn constraint_row<S: MetaSource>(
  row_ctx: &TableRowCtx<'_, S>,
  table: &TableSnapshot,
  inner: usize,
) -> Result<Option<(Row, usize)>> {
  let Some(constraint) = table.meta.constraint_li.get(inner) else {
    return Ok(None);
  };
  // `conkey`/`confkey` are real `int2[]` datums so array functions and the
  // wire encoder both observe the declared type.
  let col_value = int2_array_datum(&constraint.col_li)?;
  let fk = table
    .meta
    .foreign_key_li
    .iter()
    .find(|key| key.pg_oid == constraint.pg_oid.get());
  let parent_oid = fk.and_then(|key| key.parent_oid);
  let referenced =
    fk.and_then(|key| fk_parent(row_ctx.ctx, row_ctx.source, row_ctx.scope, table, key));
  let conindid = if matches!(
    constraint.kind,
    ConstraintKind::PrimaryKey | ConstraintKind::Unique
  ) {
    table
      .meta
      .index_li
      .iter()
      .find(|idx| idx.name.as_str() == constraint.name.as_str())
      .map(|idx| idx.pg_oid)
      .or_else(|| {
        (constraint.kind == ConstraintKind::PrimaryKey)
          .then(|| {
            row_ctx
              .oid_map
              .pk_index(table.meta.org_id, table.meta.db_id, table.meta.pg_oid)
          })
          .flatten()
      })
      .unwrap_or(0)
  } else if constraint.kind == ConstraintKind::ForeignKey {
    match row_ctx.source.fk_conindid(
      table.meta.org_id,
      table.meta.db_id,
      table.meta.table_id,
      constraint.pg_oid.get(),
    ) {
      Some((idx_oid, is_pk)) => {
        if idx_oid != 0 {
          idx_oid
        } else if is_pk {
          referenced
            .as_ref()
            .map_or(0, |parent| fk_pk_index_oid(parent, row_ctx.oid_map))
        } else {
          0
        }
      }
      None => 0,
    }
  } else {
    0
  };
  let (condeferrable, condeferred) = fk.map_or((false, false), |key| {
    (key.deferrable, key.initially_deferred)
  });
  let confrelid = referenced.as_ref().map_or(0, |parent| parent.meta.pg_oid);
  let confkey_value = match fk {
    Some(key) => int2_array_datum(&key.ref_col_li)?,
    None => OwnedDatum::Null,
  };
  let confupdtype = fk.map_or(FkAction::NoAction, |fk| fk.on_update).as_char();
  let confdeltype = fk.map_or(FkAction::NoAction, |fk| fk.on_delete).as_char();
  let confmatchtype = fk_match_char(fk.map_or(FkMatch::Simple, |fk| fk.match_type));
  let expr = constraint
    .expr_raw
    .as_deref()
    .map(|raw| String::from_utf8_lossy(raw).into_owned());
  Ok(Some((
    vec![
      datum::oid(constraint.pg_oid.get()),
      datum::text(constraint.name.as_str()),
      datum::oid(schema_pg_oid(table.meta.schema_id)),
      datum::text(String::from(constraint.kind.as_char())),
      datum::boolean(condeferrable),
      datum::boolean(condeferred),
      datum::boolean(constraint.convalidated),
      datum::oid(table.meta.pg_oid),
      datum::oid(0),
      datum::oid(conindid),
      datum::oid(parent_oid.map_or(0, |oid| oid.get())),
      datum::oid(confrelid),
      datum::text(String::from(confupdtype)),
      datum::text(String::from(confdeltype)),
      datum::text(String::from(confmatchtype)),
      datum::boolean(parent_oid.is_none()),
      datum::int(i64::from(parent_oid.is_some())),
      datum::boolean(false),
      // A table-level `CHECK` constrains no particular column, so PostgreSQL
      // stores `NULL` in `conkey`, not the empty array `{}`.
      if constraint.col_li.is_empty() {
        OwnedDatum::Null
      } else {
        col_value
      },
      confkey_value,
      datum::text(""),
      datum::text(""),
      datum::text(""),
      datum::text(""),
      datum::text(""),
      expr.map_or(OwnedDatum::Null, |value| datum::text(value.as_str())),
      datum::boolean(constraint.conenforced),
      datum::boolean(constraint.conperiod),
      datum::oid(2_606),
      datum::int(0),
    ],
    inner + 1,
  )))
}

/// OID of the referenced primary-key index reported for one foreign key.
///
/// The bound candidate index is persisted with the constraint, but a primary
/// key without a materialized index uses the derived primary-key index OID;
/// both paths resolve through the same effective index list as `pg_index`.
fn fk_pk_index_oid(parent: &TableSnapshot, oid_map: &DerivedOidMap) -> u32 {
  parent
    .meta
    .index_li
    .iter()
    .find(|index| is_pk_index(&parent.meta, index))
    .map(|index| index.pg_oid)
    .or_else(|| synthesized_pk_index(parent, oid_map).map(|index| index.pg_oid))
    .unwrap_or(0)
}

/// PostgreSQL `confmatchtype` character of one foreign key match type.
fn fk_match_char(kind: FkMatch) -> char {
  match kind {
    FkMatch::Full => 'f',
    FkMatch::Partial => 'p',
    FkMatch::Simple => 's',
  }
}

pub(super) fn fk_parent<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  scope: Scope,
  table: &TableSnapshot,
  key: &ForeignKeyMeta,
) -> Option<TableSnapshot> {
  // The declaration normally still names the referenced relation; verify the
  // object id so a renamed or replaced relation is never mistaken for it.
  let by_name = table
    .fk_li
    .iter()
    .find(|fk| fk.name == key.name)
    .and_then(|fk| source.table_by_name(scope.org, scope.db, key.ref_schema_id, &fk.ref_table))
    .filter(|parent| parent.meta.table_id == key.ref_table_id);
  if by_name.is_some() {
    return by_name;
  }
  // A renamed referenced relation has a stale stored name; resolve it via
  // the cached `table_id -> pg_oid` map in O(1) instead of rescanning tables.
  let table_oid_map = cached_db_table_oid_map(ctx, source, scope.org, scope.db);
  let pg_oid = table_oid_map.get(&key.ref_table_id.get()).copied()?;
  source
    .table_by_oid(scope.org, scope.db, pg_oid)
    .filter(|parent| parent.meta.table_id == key.ref_table_id)
}

/// Builds one `int2[]` datum from column ids.
fn int2_array_datum(col_li: &[ColId]) -> Result<OwnedDatum> {
  let item_li = int2_item_li(col_li.iter().map(|col| col.get()))?;
  Ok(OwnedDatum::Array(SqlArray::from_owned_slice(
    SqlType::Int2,
    &item_li,
  )?))
}

/// Converts raw column ids into `int2` array items.
///
/// A PostgreSQL relation cannot exceed 1600 columns, so every catalog column
/// id is an `int2` attribute number.
fn int2_item_li(value_li: impl Iterator<Item = u32>) -> Result<Vec<OwnedDatum>> {
  value_li
    .map(|value| {
      i16::try_from(value)
        .map(OwnedDatum::Int2)
        .map_err(|_| Error::Base(anydb_base::Error::NumericOutOfRange("int2")))
    })
    .collect()
}

/// Builds one zero-based catalog vector, matching `int2vector`/`oidvector`.
pub(super) fn build_vector(elem_ty: SqlType, item_li: Vec<OwnedDatum>) -> Result<OwnedDatum> {
  let len = i32::try_from(item_li.len()).map_err(|_| {
    Error::Base(anydb_base::Error::LimitExceeded(
      "vector element count overflow",
    ))
  })?;
  let mut builder = SqlArrayBuilder::with_dim_li(elem_ty, &[len], &[0], false, 0)?;
  for item in item_li {
    builder.push_datum(item.as_datum())?;
  }
  Ok(OwnedDatum::Array(builder.finish()?))
}

pub(super) fn attrdef_row(
  table: &TableSnapshot,
  inner: usize,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let mut slot = inner;
  while let Some(column) = table.meta.column_li.get(slot) {
    slot += 1;
    if column.dropped || !column.state.is_public() {
      continue;
    }
    let Some(default_val) = &column.default_val else {
      continue;
    };
    return Some((
      vec![
        datum::oid(
          oid_map
            .attr(
              table.meta.org_id,
              table.meta.db_id,
              table.meta.pg_oid,
              column.col_id.get(),
            )
            .unwrap_or(0),
        ),
        datum::oid(table.meta.pg_oid),
        datum::int(i64::from(column.col_id.get())),
        datum::text(attrdef_sql_text(default_val, column.attgenerated)),
      ],
      slot,
    ));
  }
  None
}

pub(super) fn attrdef_sql_text(value: &OwnedDatum, generated: GeneratedKind) -> String {
  match (value, generated) {
    (OwnedDatum::Text(expr), GeneratedKind::Stored | GeneratedKind::Virtual) => {
      expr.as_str().to_owned()
    }
    // The column descriptor stores the default exactly as the parser saw it
    // (`now()`, `nextval('s')`, `'active'`), so it is already SQL text and
    // must not be quoted a second time.
    (OwnedDatum::Text(raw), GeneratedKind::None) => raw.as_str().to_owned(),
    (OwnedDatum::Bool(v), _) => v.to_string(),
    (OwnedDatum::Int1(v), _) => v.to_string(),
    (OwnedDatum::Int2(v), _) => v.to_string(),
    (OwnedDatum::Int4(v), _) => v.to_string(),
    (OwnedDatum::Int8(v), _) => v.to_string(),
    (OwnedDatum::Int128(v), _) => v.to_string(),
    (OwnedDatum::Uint1(v), _) => v.to_string(),
    (OwnedDatum::Uint2(v), _) => v.to_string(),
    (OwnedDatum::Uint4(v), _) => v.to_string(),
    (OwnedDatum::Uint8(v), _) => v.to_string(),
    (OwnedDatum::Uint128(v), _) => v.to_string(),
    (OwnedDatum::Oid(v), _) => v.to_string(),
    (OwnedDatum::Float4(v), _) => v.to_string(),
    (OwnedDatum::Float8(v), _) => v.to_string(),
    (OwnedDatum::Numeric(v), _) => v.to_string(),
    (OwnedDatum::Null, _) => String::from("NULL"),
    _ => datum::to_text(value).unwrap_or_else(|| String::from("NULL")),
  }
}

pub(super) fn stat_table_row(schema: &str, meta: &TableMeta) -> Row {
  vec![
    datum::oid(meta.pg_oid),
    datum::text(schema),
    datum::text(meta.name.as_str()),
    datum::int(0),
    OwnedDatum::Null,
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
  ]
}

pub(super) fn statio_table_row(schema: &str, meta: &TableMeta) -> Row {
  vec![
    datum::oid(meta.pg_oid),
    datum::text(schema),
    datum::text(meta.name.as_str()),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
    datum::int(0),
  ]
}

pub(super) fn info_table_row<S: MetaSource>(
  scan: &VirtualSysTableScan<'_, S>,
  kind: InfoKind,
  scope: Scope,
  table: &TableSnapshot,
  inner: usize,
) -> Option<(Row, usize)> {
  let schema = scan.schema_name(scope, table.meta.schema_id);
  match kind {
    InfoKind::Table => (inner == 0).then(|| {
      (
        vec![
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text("BASE TABLE"),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          datum::text("YES"),
          datum::text("NO"),
          OwnedDatum::Null,
        ],
        1,
      )
    }),
    InfoKind::Column => {
      let (column, next_inner) = active_col_from(table, inner)?;
      let ordinal = i64::from(column.col_id.get());
      Some((
        vec![
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(column.name.as_str()),
          datum::int(ordinal),
          OwnedDatum::Null,
          datum::text(if column.not_null { "NO" } else { "YES" }),
          datum::text(info_schema_data_type(column.pg_type)),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text("pg_catalog"),
          datum::text(column.pg_type.name()),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          datum::text(ordinal.to_string()),
          datum::text("NO"),
          datum::text("NO"),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          datum::text(if matches!(column.attgenerated, GeneratedKind::None) {
            "NEVER"
          } else {
            "ALWAYS"
          }),
          OwnedDatum::Null,
          datum::text("YES"),
        ],
        next_inner,
      ))
    }
    InfoKind::TableConstraint => {
      let constraint = table.meta.constraint_li.get(inner)?;
      Some((
        vec![
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema.clone()),
          datum::text(constraint.name.as_str()),
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(constraint_kind_name(constraint.kind)),
          datum::text("NO"),
          datum::text("NO"),
          datum::text(if constraint.conenforced { "YES" } else { "NO" }),
        ],
        inner + 1,
      ))
    }
    InfoKind::KeyColumnUsage => {
      for (slot, constraint) in table.meta.constraint_li.iter().enumerate().skip(inner) {
        if !matches!(
          constraint.kind,
          ConstraintKind::PrimaryKey
            | ConstraintKind::Unique
            | ConstraintKind::ForeignKey
            | ConstraintKind::Exclusion
        ) {
          continue;
        }
        let Some(&col_id) = constraint.col_li.first() else {
          continue;
        };
        let row = vec![
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema.clone()),
          datum::text(constraint.name.as_str()),
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(
            table
              .meta
              .column(col_id)
              .map_or_else(String::new, |col| col.name.to_string()),
          ),
          datum::int(1),
          OwnedDatum::Null,
        ];
        return Some((row, slot + 1));
      }
      None
    }
    InfoKind::CheckConstraint => {
      for (slot, constraint) in table.meta.constraint_li.iter().enumerate().skip(inner) {
        if !matches!(constraint.kind, ConstraintKind::Check) {
          continue;
        }
        let clause = constraint
          .expr_raw
          .as_deref()
          .map(|raw| String::from_utf8_lossy(raw).into_owned())
          .unwrap_or_default();
        let row = vec![
          datum::text(scan.ctx.session.db_name.clone()),
          datum::text(schema),
          datum::text(constraint.name.as_str()),
          datum::text(clause),
        ];
        return Some((row, slot + 1));
      }
      None
    }
    InfoKind::View => None,
    _ => None,
  }
}

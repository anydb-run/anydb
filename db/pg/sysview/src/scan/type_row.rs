use super::{
  class_row::*,
  composite_row::{default_tree, mode_array, name_array, oid_array},
  *,
};
use crate::{deparse::pg_get_indexdef, oid::derived_rel_type};

/// One user-defined enum type, and optionally its array type, as `pg_type` rows.
pub(super) fn enum_type_row(item: &EnumTypeMeta, array: bool) -> Row {
  let oid = if array { item.array_oid } else { item.pg_oid };
  let typname = if array {
    format!("_{}", item.name.as_str())
  } else {
    item.name.as_str().to_owned()
  };
  vec![
    datum::oid(oid),
    datum::text(typname),
    datum::oid(schema_pg_oid(item.schema_id)),
    datum::int(10),
    // A user enum is a 4-byte pass-by-value type; only its array type is
    // variable-length and pass-by-reference.
    datum::int(if array { -1 } else { 4 }),
    datum::boolean(!array),
    datum::text(if array { "b" } else { "e" }),
    datum::text(if array { "A" } else { "E" }),
    datum::boolean(false),
    datum::boolean(true),
    datum::text(","),
    datum::oid(0),
    datum::oid(if array { item.pg_oid } else { 0 }),
    datum::oid(if array { 0 } else { item.array_oid }),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::text("i"),
    datum::text("p"),
    datum::boolean(false),
    datum::oid(0),
    datum::int(-1),
    datum::int(0),
    datum::oid(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

/// Appends user-defined enum rows to the static `pg_type` dictionary.
pub(super) fn enum_type_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut out = Vec::new();
  for scope in scope_li {
    let mut index = 0;
    while let Some(item) = source.enum_at(scope.org, scope.db, index) {
      out.push(enum_type_row(&item, false));
      out.push(enum_type_row(&item, true));
      index += 1;
    }
  }
  out
}

/// One `pg_enum` row.
pub(super) fn enum_label_row(label: &anydb_catalog::EnumLabelMeta, item: &EnumTypeMeta) -> Row {
  vec![
    datum::oid(label.pg_oid),
    datum::oid(item.pg_oid),
    datum::float(f64::from(label.sort_order)),
    datum::text(label.name.as_str()),
  ]
}

/// Every visible `pg_enum` row.
pub(super) fn enum_label_row_li<S: MetaSource>(source: &S, scope_li: &[Scope]) -> Vec<Row> {
  let mut out = Vec::new();
  for scope in scope_li {
    let mut index = 0;
    while let Some(item) = source.enum_at(scope.org, scope.db, index) {
      out.extend(
        item
          .label_li
          .iter()
          .map(|label| enum_label_row(label, &item)),
      );
      index += 1;
    }
  }
  out
}

pub(super) fn operator_row(row: &dict::PgOperatorRow) -> Row {
  vec![
    datum::oid(row.oid),
    datum::text(row.name),
    datum::oid(11),
    datum::int(10),
    datum::text("b"),
    datum::boolean(row.can_merge),
    datum::boolean(row.can_hash),
    datum::oid(row.left),
    datum::oid(row.right),
    datum::oid(row.result),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
  ]
}

pub(super) fn proc_row(row: &dict::PgProcRow) -> Result<Row> {
  Ok(vec![
    datum::oid(row.oid),
    datum::text(row.name),
    datum::oid(11),
    datum::int(10),
    datum::oid(row.lang),
    datum::float(1.0),
    datum::float(0.0),
    datum::oid(0),
    datum::oid(0),
    datum::text(String::from(row.kind)),
    datum::boolean(row.secdef),
    datum::boolean(false),
    datum::boolean(true),
    datum::boolean(row.retset()),
    datum::text(String::from(row.volatile)),
    datum::text("s"),
    datum::int(row.arg_li.len() as i64),
    datum::int(i64::from(row.narg_defaults)),
    datum::oid(row.rettype),
    oid_array(row.arg_li, 0)?,
    all_arg_array(row.all_arg_li)?,
    mode_array(row.arg_mode_li)?,
    if row.arg_name_li.is_empty() {
      OwnedDatum::Null
    } else {
      OwnedDatum::Array(SqlArray::from_text_slice(row.arg_name_li)?)
    },
    row.default_node.map_or(OwnedDatum::Null, datum::text),
    OwnedDatum::Null,
    datum::text(row.src),
    OwnedDatum::Null,
    OwnedDatum::Null,
    name_array(&config_string_li(row.config_li))?,
    OwnedDatum::Null,
  ])
}

pub(super) fn routine_row(row: &RoutineMeta) -> Result<Row> {
  let namespace_oid = if row.namespace_oid == 0 {
    2_200
  } else {
    row.namespace_oid
  };
  Ok(vec![
    datum::oid(row.oid),
    datum::text(row.name.as_str()),
    datum::oid(namespace_oid),
    datum::oid(10),
    datum::oid(row.lang),
    datum::float(1.0),
    datum::float(0.0),
    datum::oid(0),
    datum::oid(0),
    datum::text(String::from(row.kind)),
    datum::boolean(row.secdef),
    datum::boolean(false),
    datum::boolean(row.strict),
    datum::boolean(row.retset),
    datum::text(String::from(row.volatile)),
    datum::text("s"),
    datum::int(row.arg_ty_li.len() as i64),
    datum::int(i64::from(row.narg_defaults)),
    datum::oid(row.rettype),
    oid_array(&row.arg_ty_li, 0)?,
    if row.all_arg_ty_li.is_empty() {
      OwnedDatum::Null
    } else {
      oid_array(&row.all_arg_ty_li, 1)?
    },
    mode_array(&row.arg_mode_li)?,
    name_array(&row.arg_name_li)?,
    default_tree(&row.arg_default_li),
    OwnedDatum::Null,
    datum::text(row.src.as_str()),
    OwnedDatum::Null,
    OwnedDatum::Null,
    name_array(&row.config_li)?,
    OwnedDatum::Null,
  ])
}

pub(super) struct TableRowCtx<'a, S: MetaSource> {
  pub(super) kind: CatalogKind,
  pub(super) ctx: &'a SysContext,
  pub(super) source: &'a S,
  pub(super) scope: Scope,
  pub(super) oid_map: &'a DerivedOidMap,
  pub(super) index_li: &'a [(IndexMeta, bool)],
  pub(super) triggers: Option<&'a [TriggerMeta]>,
}

/// Whether a table-backed catalog renders index rows.
pub(super) const fn needs_index_li(kind: CatalogKind) -> bool {
  matches!(
    kind,
    CatalogKind::Index
      | CatalogKind::IndexView
      | CatalogKind::StatAllIndex
      | CatalogKind::StatioAllIndex
  )
}

pub(super) fn table_row_as<S: MetaSource>(
  row_ctx: &TableRowCtx<'_, S>,
  table: &TableSnapshot,
  inner: usize,
  schema: &str,
) -> Result<Option<(Row, usize)>> {
  match row_ctx.kind {
    CatalogKind::Class => {
      if inner != 0 {
        return Ok(None);
      }
      let rel_type = derived_rel_type(table.meta.pg_oid);
      Ok(Some((
        class_row(row_ctx.source, row_ctx.scope.org, table, rel_type)?,
        1,
      )))
    }
    CatalogKind::Attribute => Ok(attribute_row(row_ctx.source, row_ctx.scope, table, inner)),
    CatalogKind::Index => index_row(&table.meta, row_ctx.index_li, inner),
    CatalogKind::IndexView => {
      let Some((index, _)) = row_ctx.index_li.get(inner) else {
        return Ok(None);
      };
      let def = pg_get_indexdef(schema, &table.meta, index, 0, false)?;
      Ok(Some((
        vec![
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(index.name.as_str()),
          OwnedDatum::Null,
          datum::text(def),
        ],
        inner + 1,
      )))
    }
    CatalogKind::Constraint => constraint_row(row_ctx, table, inner),
    CatalogKind::AttrDef => Ok(attrdef_row(table, inner, row_ctx.oid_map)),
    CatalogKind::TableView => Ok((inner == 0).then(|| {
      (
        vec![
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(oid_state::role_name_by_id(
            row_ctx.source,
            row_ctx.scope.org,
            table.meta.owner,
          )),
          OwnedDatum::Null,
          datum::boolean(
            !table.meta.index_li.is_empty()
              || table
                .meta
                .constraint_li
                .iter()
                .any(|constraint| constraint.kind == ConstraintKind::PrimaryKey),
          ),
          datum::boolean(false),
          datum::boolean(false),
          datum::boolean(table.meta.rls),
        ],
        1,
      )
    })),
    CatalogKind::Policy => Ok(policy_row(
      row_ctx.source,
      table,
      inner,
      &row_ctx.scope,
      row_ctx.oid_map,
    )),
    CatalogKind::PolicyView => Ok(policy_view_row(table, inner, schema)),
    CatalogKind::Trigger => trigger_row(row_ctx, table, inner),
    CatalogKind::StatAllTable | CatalogKind::StatUserTable => {
      Ok((inner == 0).then(|| (stat_table_row(schema, &table.meta), 1)))
    }
    CatalogKind::StatioAllTable => {
      Ok((inner == 0).then(|| (statio_table_row(schema, &table.meta), 1)))
    }
    CatalogKind::StatAllIndex => Ok(row_ctx.index_li.get(inner).map(|(index, _)| {
      (
        vec![
          datum::oid(table.meta.pg_oid),
          datum::oid(index.pg_oid),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(index.name.as_str()),
          datum::int(0),
          OwnedDatum::Null,
          datum::int(0),
          datum::int(0),
        ],
        inner + 1,
      )
    })),
    CatalogKind::StatioAllIndex => Ok(row_ctx.index_li.get(inner).map(|(index, _)| {
      (
        vec![
          datum::oid(table.meta.pg_oid),
          datum::oid(index.pg_oid),
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(index.name.as_str()),
          datum::int(0),
          datum::int(0),
        ],
        inner + 1,
      )
    })),
    CatalogKind::StatioAllSequence | CatalogKind::StatView => Ok(None),
    _ => Ok(None),
  }
}

pub(super) fn sequence_oid(sequence: &SequenceMeta) -> u32 {
  sequence.pg_oid.get()
}

pub(super) fn lookup_non_table_class_by_oid<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> Result<Option<Row>> {
  for scope in scope_li {
    if let Some(view) = source.view_by_oid(scope.org, scope.db, oid) {
      let rel_type = derived_rel_type(view.view_id);
      return view_class_row(source, *scope, &view, rel_type).map(Some);
    }
  }
  for scope in scope_li {
    let mut scope_oid_map: Option<Rc<DerivedOidMap>> = None;
    let mut index = 0;
    while let Some(table) = source.table_at(scope.org, scope.db, index) {
      if let Some(idx) = table.meta.index_li.iter().find(|idx| idx.pg_oid == oid) {
        return Ok(Some(index_class_row(source, scope.org, &table.meta, idx)));
      }
      if missing_pk_constraint(&table).is_some() {
        let oid_map =
          scope_oid_map.get_or_insert_with(|| cached_db_oid_map(ctx, source, scope.org, scope.db));
        if let Some(idx) = synthesized_pk_index(&table, oid_map)
          && idx.pg_oid == oid
        {
          return Ok(Some(index_class_row(source, scope.org, &table.meta, &idx)));
        }
      }
      index += 1;
    }
  }
  for scope in scope_li {
    let mut index = 0;
    while let Some(sequence) = source.sequence_at(scope.org, scope.db, index) {
      if sequence_oid(&sequence) == oid {
        return sequence_class_row(source, *scope, &sequence, oid).map(Some);
      }
      index += 1;
    }
  }
  Ok(
    RELATION_LI
      .iter()
      .find(|spec| spec.oid == oid)
      .map(system_class_row),
  )
}

pub(super) fn lookup_non_table_class_by_name<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  schema_id: SchemaId,
  name: &str,
) -> Result<Option<Row>> {
  for scope in scope_li {
    let mut index = 0;
    while let Some(view) = source.view_at(scope.org, scope.db, index) {
      if view.schema_id == schema_id && view.name.as_str() == name {
        let rel_type = derived_rel_type(view.view_id);
        return view_class_row(source, *scope, &view, rel_type).map(Some);
      }
      index += 1;
    }
  }
  for scope in scope_li {
    let mut scope_oid_map: Option<Rc<DerivedOidMap>> = None;
    let mut index = 0;
    while let Some(table) = source.table_at(scope.org, scope.db, index) {
      if table.meta.schema_id == schema_id {
        if let Some(idx) = table
          .meta
          .index_li
          .iter()
          .find(|idx| idx.name.as_str() == name)
        {
          return Ok(Some(index_class_row(source, scope.org, &table.meta, idx)));
        }
        if missing_pk_constraint(&table).is_some() {
          let oid_map = scope_oid_map
            .get_or_insert_with(|| cached_db_oid_map(ctx, source, scope.org, scope.db));
          if let Some(idx) = synthesized_pk_index(&table, oid_map)
            && idx.name.as_str() == name
          {
            return Ok(Some(index_class_row(source, scope.org, &table.meta, &idx)));
          }
        }
      }
      index += 1;
    }
  }
  for scope in scope_li {
    let mut index = 0;
    while let Some(sequence) = source.sequence_at(scope.org, scope.db, index) {
      if sequence.schema_id == schema_id && sequence.name.as_str() == name {
        let oid = sequence_oid(&sequence);
        return sequence_class_row(source, *scope, &sequence, oid).map(Some);
      }
      index += 1;
    }
  }
  let Some(system_schema) = (match schema_id.get() {
    0 => Some(PG_CATALOG),
    u64::MAX => Some(INFORMATION_SCHEMA),
    val if val == ANYDB_SCHEMA_ID.get() => Some(ANYDB_SCHEMA),
    val if val == CRON_SCHEMA_ID.get() => Some(CRON_SCHEMA),
    _ => None,
  }) else {
    return Ok(None);
  };
  Ok(relation_in(system_schema, name).map(system_class_row))
}

impl<S: MetaSource> VirtualSysTableScan<'_, S> {
  /// Advances one streaming `pg_class` scan without eager OID pre-scans.
  pub(super) fn step_class(&self, cursor: &mut ClassCursor) -> Result<Option<Row>> {
    loop {
      if cursor.phase == 3 {
        let Some(spec) = RELATION_LI.get(cursor.index) else {
          return Ok(None);
        };
        cursor.index += 1;
        return Ok(Some(system_class_row(spec)));
      }
      let Some(pos) = self.scope_li.get(cursor.scope).copied() else {
        cursor.phase = 3;
        cursor.index = 0;
        cursor.table = None;
        cursor.inner = 0;
        continue;
      };
      match cursor.phase {
        0 => {
          if let Some(table) = cursor.table.take() {
            if let Some(idx) = table.meta.index_li.get(cursor.inner) {
              let row = index_class_row(self.source, pos.org, &table.meta, idx);
              cursor.inner += 1;
              cursor.table = Some(table);
              return Ok(Some(row));
            }
            if missing_pk_constraint(&table).is_some() {
              let oid_map = self.oid_map_for(pos);
              if let Some(idx) = synthesized_pk_index(&table, &oid_map) {
                let row = index_class_row(self.source, pos.org, &table.meta, &idx);
                cursor.index += 1;
                cursor.inner = 0;
                return Ok(Some(row));
              }
            }
            cursor.index += 1;
            cursor.inner = 0;
            continue;
          }
          if let Some(table) = self.source.table_at(pos.org, pos.db, cursor.index) {
            let rel_type = derived_rel_type(table.meta.pg_oid);
            let row = class_row(self.source, pos.org, &table, rel_type)?;
            if !table.meta.index_li.is_empty() || missing_pk_constraint(&table).is_some() {
              cursor.table = Some(Box::new(table));
              cursor.inner = 0;
            } else {
              cursor.index += 1;
              cursor.inner = 0;
            }
            return Ok(Some(row));
          }
          cursor.phase = 1;
          cursor.index = 0;
        }
        1 => {
          if let Some(view) = self.source.view_at(pos.org, pos.db, cursor.index) {
            let rel_type = derived_rel_type(view.view_id);
            let row = view_class_row(self.source, pos, &view, rel_type)?;
            cursor.index += 1;
            return Ok(Some(row));
          }
          cursor.phase = 2;
          cursor.index = 0;
        }
        _ => {
          if let Some(sequence) = self.source.sequence_at(pos.org, pos.db, cursor.index) {
            let oid = sequence_oid(&sequence);
            let row = sequence_class_row(self.source, pos, &sequence, oid)?;
            cursor.index += 1;
            return Ok(Some(row));
          }
          cursor.scope += 1;
          cursor.phase = 0;
          cursor.index = 0;
        }
      }
    }
  }
}

/// Builds the `pg_class` row of one built-in virtual relation.
fn system_class_row(spec: &RelationSpec) -> Row {
  build_class_row(ClassEntry {
    oid: spec.oid,
    name: spec.name,
    schema_id: if spec.schema == PG_CATALOG {
      SchemaId::new(0)
    } else if spec.schema == INFORMATION_SCHEMA {
      SchemaId::new(u64::MAX)
    } else if spec.schema == CRON_SCHEMA {
      CRON_SCHEMA_ID
    } else {
      ANYDB_SCHEMA_ID
    },
    rel_type: 0,
    relowner: 10,
    relam: if matches!(spec.kind, RelKind::Table) {
      2
    } else {
      0
    },
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: match spec.kind {
      RelKind::Table => "r",
      RelKind::View => "v",
    },
    relnatts: spec.col_li.len(),
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'd',
    relacl: OwnedDatum::Null,
  })
}

pub(super) fn active_col_from(
  table: &TableSnapshot,
  start: usize,
) -> Option<(&anydb_catalog::ColumnMeta, usize)> {
  let mut slot = start;
  while let Some(column) = table.meta.column_li.get(slot) {
    slot += 1;
    if !column.dropped && column.state.is_public() {
      return Some((column, slot));
    }
  }
  None
}

pub(super) fn attribute_row<S: MetaSource>(
  source: &S,
  scope: Scope,
  table: &TableSnapshot,
  inner: usize,
) -> Option<(Row, usize)> {
  let (column, next_inner) = active_col_from(table, inner)?;
  let generated = match column.attgenerated {
    GeneratedKind::None => String::new(),
    other => String::from(other.as_char()),
  };
  let array_oid = column.enum_type_oid.and_then(|oid| {
    source
      .enum_by_oid(scope.org, scope.db, oid)
      .map(|item| item.array_oid)
  });
  let wire_oid = OidMap::catalog_type_oid(
    column.pg_type,
    column.elem_type,
    column.enum_type_oid,
    array_oid,
  )
  .0;
  let type_row = type_by_oid(wire_oid);
  let attlen = type_row.map_or(-1, |row| row.len);
  let attbyval = type_row.is_some_and(|row| row.byval);
  let attalign = type_row.map_or('i', |row| row.align);
  // `SERIAL` shares the auto-id list with true identity columns but stores a
  // `nextval` default, so only the latter report `attidentity`.
  let is_identity = table.auto_id_col_li.contains(&column.col_id)
    && !column
      .default_val
      .as_ref()
      .and_then(datum::to_text)
      .is_some_and(|text| text.contains("nextval"));
  Some((
    vec![
      datum::oid(table.meta.pg_oid),
      datum::text(column.name.as_str()),
      datum::oid(wire_oid),
      datum::int(-1),
      datum::int(i64::from(attlen)),
      datum::int(i64::from(column.col_id.get())),
      datum::int(0),
      datum::int(-1),
      datum::int(i64::from(column.typmod)),
      datum::boolean(attbyval),
      datum::text(String::from(attalign)),
      datum::text("p"),
      datum::text(""),
      datum::boolean(column.not_null),
      datum::boolean(column.default_val.is_some()),
      datum::boolean(column.missing_val.is_some()),
      datum::text(if is_identity { "d" } else { "" }),
      datum::text(generated),
      datum::boolean(column.dropped),
      datum::boolean(true),
      datum::int(0),
      datum::oid(collation_oid(column.pg_type)),
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
      datum::oid(1_249),
      datum::int(0),
    ],
    next_inner,
  ))
}

/// `proallargtypes` cell: a one-based array when at least one non-`IN` argument
/// exists, otherwise SQL NULL like PostgreSQL.
fn all_arg_array(all_arg_li: &[u32]) -> Result<OwnedDatum> {
  if all_arg_li.is_empty() {
    Ok(OwnedDatum::Null)
  } else {
    oid_array(all_arg_li, 1)
  }
}

/// Owns a `proconfig` list so it can be packed by [`name_array`].
fn config_string_li(config_li: &[&str]) -> Vec<String> {
  config_li.iter().map(|item| (*item).to_owned()).collect()
}

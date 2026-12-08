use super::*;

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
    while let Some(item) = source.enum_at(scope.tenant, scope.db, index) {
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
    while let Some(item) = source.enum_at(scope.tenant, scope.db, index) {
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

pub(super) fn proc_row(row: &dict::PgProcRow) -> Row {
  let mut arg_text = String::new();
  for (slot, oid) in row.arg_li.iter().enumerate() {
    if slot != 0 {
      arg_text.push(' ');
    }
    let _ = write!(arg_text, "{oid}");
  }
  vec![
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
    datum::int(0),
    datum::oid(row.rettype),
    datum::text(arg_text),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(row.src),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

pub(super) fn format_pg_text_array(item_li: &[String]) -> OwnedDatum {
  if item_li.is_empty() || item_li.iter().all(String::is_empty) {
    return OwnedDatum::Null;
  }
  let mut out = String::from("{");
  for (slot, item) in item_li.iter().enumerate() {
    if slot != 0 {
      out.push(',');
    }
    let needs_quote = item.is_empty()
      || item
        .chars()
        .any(|ch| ch.is_ascii_whitespace() || matches!(ch, ',' | '{' | '}' | '"' | '\\'));
    if needs_quote {
      out.push('"');
      for ch in item.chars() {
        if ch == '"' || ch == '\\' {
          out.push('\\');
        }
        out.push(ch);
      }
      out.push('"');
    } else {
      out.push_str(item);
    }
  }
  out.push('}');
  datum::text(out)
}

pub(super) fn routine_row(row: &RoutineMeta) -> Row {
  let mut arg_text = String::new();
  for (slot, oid) in row.arg_ty_li.iter().enumerate() {
    if slot != 0 {
      arg_text.push(' ');
    }
    let _ = write!(arg_text, "{oid}");
  }
  let namespace_oid = if row.namespace_oid == 0 {
    2_200
  } else {
    row.namespace_oid
  };
  let arg_name_text = format_pg_text_array(&row.arg_name_li);
  vec![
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
    datum::boolean(false),
    datum::boolean(false),
    datum::boolean(row.strict),
    datum::boolean(row.retset),
    datum::text(String::from(row.volatile)),
    datum::text("s"),
    datum::int(row.arg_ty_li.len() as i64),
    datum::int(0),
    datum::oid(row.rettype),
    datum::text(arg_text),
    OwnedDatum::Null,
    OwnedDatum::Null,
    arg_name_text,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(row.src.as_str()),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

pub(super) struct TableRowCtx<'a, S: MetaSource> {
  pub(super) kind: CatalogKind,
  pub(super) source: &'a S,
  pub(super) scope: Scope,
  pub(super) ctx: &'a SysContext,
  pub(super) oid_map: &'a DerivedOidMap,
}

/// Dispatches one table-derived row and its next inner cursor.
pub(super) fn table_row<S: MetaSource>(
  scan: &VirtualSysTableScan<'_, S>,
  kind: CatalogKind,
  scope: Scope,
  table: &TableSnapshot,
  inner: usize,
) -> Option<(Row, usize)> {
  let schema = scan.schema_name(scope, table.meta.schema_id);
  let row_ctx = TableRowCtx {
    kind,
    source: scan.source,
    scope,
    ctx: scan.ctx,
    oid_map: &scan.oid_map,
  };
  table_row_as(&row_ctx, table, inner, &schema)
}

pub(super) fn table_row_as<S: MetaSource>(
  row_ctx: &TableRowCtx<'_, S>,
  table: &TableSnapshot,
  inner: usize,
  schema: &str,
) -> Option<(Row, usize)> {
  match row_ctx.kind {
    CatalogKind::Class => {
      (inner == 0).then(|| (class_row(row_ctx.source, row_ctx.scope.tenant, table), 1))
    }
    CatalogKind::Attribute => attribute_row(row_ctx.source, row_ctx.scope, table, inner),
    CatalogKind::Index => index_row(table, inner, row_ctx.oid_map),
    CatalogKind::IndexView => {
      let idx_li = effective_index_li(table, row_ctx.oid_map);
      idx_li.get(inner).map(|(index, _)| {
        let def =
          anydb_pg_gen::pg_get_indexdef(schema, &table.meta, index, 0, false).unwrap_or_default();
        (
          vec![
            datum::text(schema),
            datum::text(table.meta.name.as_str()),
            datum::text(index.name.as_str()),
            OwnedDatum::Null,
            datum::text(def),
          ],
          inner + 1,
        )
      })
    }
    CatalogKind::Constraint => {
      constraint_row(row_ctx.source, row_ctx.scope, table, inner, row_ctx.oid_map)
    }
    CatalogKind::AttrDef => attrdef_row(table, inner, row_ctx.oid_map),
    CatalogKind::TableView => (inner == 0).then(|| {
      (
        vec![
          datum::text(schema),
          datum::text(table.meta.name.as_str()),
          datum::text(row_ctx.ctx.session.user_name.clone()),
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
    }),
    CatalogKind::Policy => policy_row(
      row_ctx.source,
      table,
      inner,
      &row_ctx.scope,
      row_ctx.oid_map,
    ),
    CatalogKind::PolicyView => policy_view_row(table, inner, schema),
    CatalogKind::Trigger => trigger_row(row_ctx, table, inner),
    CatalogKind::StatAllTable | CatalogKind::StatUserTable => {
      (inner == 0).then(|| (stat_table_row(schema, &table.meta), 1))
    }
    CatalogKind::StatioAllTable => (inner == 0).then(|| (statio_table_row(schema, &table.meta), 1)),
    CatalogKind::StatAllIndex => {
      effective_index_li(table, row_ctx.oid_map)
        .get(inner)
        .map(|(index, _)| {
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
        })
    }
    CatalogKind::StatioAllIndex => {
      effective_index_li(table, row_ctx.oid_map)
        .get(inner)
        .map(|(index, _)| {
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
        })
    }
    CatalogKind::StatioAllSequence | CatalogKind::StatView => None,
    _ => None,
  }
}

pub(super) struct ClassEntry<'a> {
  pub(super) oid: u32,
  pub(super) name: &'a str,
  pub(super) schema_id: SchemaId,
  pub(super) relowner: u32,
  pub(super) relam: u32,
  pub(super) relfilenode: i64,
  pub(super) relallfrozen: i64,
  pub(super) relhasindex: bool,
  pub(super) relpersistence: &'static str,
  pub(super) relkind: &'static str,
  pub(super) relnatts: usize,
  pub(super) relchecks: usize,
  pub(super) relrowsecurity: bool,
  pub(super) relforcerowsecurity: bool,
  pub(super) relreplident: char,
}

pub(super) fn build_class_row(entry: ClassEntry<'_>) -> Row {
  vec![
    datum::oid(entry.oid),
    datum::text(entry.name),
    datum::oid(schema_pg_oid(entry.schema_id)),
    datum::oid(0),
    datum::oid(0),
    datum::oid(entry.relowner),
    datum::oid(entry.relam),
    datum::int(entry.relfilenode),
    datum::oid(0),
    datum::int(0),
    datum::float(-1.0),
    datum::int(0),
    datum::int(entry.relallfrozen),
    datum::oid(0),
    datum::boolean(entry.relhasindex),
    datum::boolean(false),
    datum::text(entry.relpersistence),
    datum::text(entry.relkind),
    datum::int(entry.relnatts as i64),
    datum::int(entry.relchecks as i64),
    datum::boolean(false),
    datum::boolean(false),
    datum::boolean(false),
    datum::boolean(entry.relrowsecurity),
    datum::boolean(entry.relforcerowsecurity),
    datum::boolean(true),
    datum::text(String::from(entry.relreplident)),
    datum::boolean(false),
    datum::oid(0),
    datum::int(0),
    datum::int(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::oid(1_259),
    datum::int(0),
  ]
}

pub(super) fn class_row<S: MetaSource>(source: &S, tenant: TenantId, table: &TableSnapshot) -> Row {
  let meta = &table.meta;
  let live_col_cnt = meta.column_li.iter().filter(|col| !col.dropped).count();
  let check_cnt = meta
    .constraint_li
    .iter()
    .filter(|constraint| matches!(constraint.kind, ConstraintKind::Check))
    .count();
  build_class_row(ClassEntry {
    oid: meta.pg_oid,
    name: meta.name.as_str(),
    schema_id: meta.schema_id,
    relowner: oid_state::role_pg_oid(source, tenant, meta.owner),
    relam: 2,
    relfilenode: meta.phys_table_id,
    relallfrozen: meta.relallfrozen,
    relhasindex: !meta.index_li.is_empty()
      || meta
        .constraint_li
        .iter()
        .any(|constraint| constraint.kind == ConstraintKind::PrimaryKey),
    relpersistence: if meta.temporary {
      "t"
    } else if meta.unlogged {
      "u"
    } else {
      "p"
    },
    relkind: "r",
    relnatts: live_col_cnt,
    relchecks: check_cnt,
    relrowsecurity: table.meta.rls,
    relforcerowsecurity: table.meta.force_rls,
    relreplident: meta.replica_identity.as_char(),
  })
}

pub(super) fn index_class_row<S: MetaSource>(
  source: &S,
  tenant: TenantId,
  table: &TableMeta,
  index: &IndexMeta,
) -> Row {
  build_class_row(ClassEntry {
    oid: index.pg_oid,
    name: index.name.as_str(),
    schema_id: table.schema_id,
    relowner: oid_state::role_pg_oid(source, tenant, table.owner),
    relam: 403,
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: "i",
    relnatts: index.key_col_li.len() + index.include_col_li.len(),
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'n',
  })
}

pub(super) fn view_class_row<S: MetaSource>(source: &S, scope: Scope, view: &ViewMeta) -> Row {
  build_class_row(ClassEntry {
    oid: view.view_id,
    name: view.name.as_str(),
    schema_id: view.schema_id,
    relowner: oid_state::owner_pg_oid(source, scope, view.schema_id),
    relam: 0,
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: "v",
    relnatts: view.col_li.len(),
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'n',
  })
}

pub(super) fn sequence_class_row<S: MetaSource>(
  source: &S,
  scope: Scope,
  sequence: &SequenceMeta,
  oid: u32,
) -> Row {
  build_class_row(ClassEntry {
    oid,
    name: sequence.name.as_str(),
    schema_id: sequence.schema_id,
    relowner: oid_state::owner_pg_oid(source, scope, sequence.schema_id),
    relam: 0,
    relfilenode: 0,
    relallfrozen: 0,
    relhasindex: false,
    relpersistence: "p",
    relkind: "S",
    relnatts: 3,
    relchecks: 0,
    relrowsecurity: false,
    relforcerowsecurity: false,
    relreplident: 'n',
  })
}

pub(super) fn sequence_oid(
  sequence: &SequenceMeta,
  scope: Scope,
  index: usize,
  oid_map: &DerivedOidMap,
) -> u32 {
  if sequence.pg_oid > 0 {
    sequence.pg_oid
  } else {
    oid_map
      .sequence(scope.tenant, scope.db, sequence.schema_id, index as u32)
      .unwrap_or(0)
  }
}

pub(super) fn lookup_non_table_class_by_oid<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> Option<Row> {
  for scope in scope_li {
    if let Some(view) = source.view_by_oid(scope.tenant, scope.db, oid) {
      return Some(view_class_row(source, *scope, &view));
    }
  }
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, index) {
      if let Some((idx, _)) = effective_index_li(&table, &oid_map)
        .into_iter()
        .find(|(idx, _)| idx.pg_oid == oid)
      {
        return Some(index_class_row(source, scope.tenant, &table.meta, &idx));
      }
      index += 1;
    }
  }
  for scope in scope_li {
    let mut index = 0;
    while let Some(sequence) = source.sequence_at(scope.tenant, scope.db, index) {
      if sequence_oid(&sequence, *scope, index, &oid_map) == oid {
        return Some(sequence_class_row(source, *scope, &sequence, oid));
      }
      index += 1;
    }
  }
  RELATION_LI
    .iter()
    .find(|spec| spec.oid == oid)
    .map(system_class_row)
}

pub(super) fn lookup_non_table_class_by_name<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  schema_id: SchemaId,
  name: &str,
) -> Option<Row> {
  for scope in scope_li {
    let mut index = 0;
    while let Some(view) = source.view_at(scope.tenant, scope.db, index) {
      if view.schema_id == schema_id && view.name.as_str() == name {
        return Some(view_class_row(source, *scope, &view));
      }
      index += 1;
    }
  }
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, index) {
      if table.meta.schema_id == schema_id
        && let Some((idx, _)) = effective_index_li(&table, &oid_map)
          .into_iter()
          .find(|(idx, _)| idx.name.as_str() == name)
      {
        return Some(index_class_row(source, scope.tenant, &table.meta, &idx));
      }
      index += 1;
    }
  }
  for scope in scope_li {
    let mut index = 0;
    while let Some(sequence) = source.sequence_at(scope.tenant, scope.db, index) {
      if sequence.schema_id == schema_id && sequence.name.as_str() == name {
        let oid = sequence_oid(&sequence, *scope, index, &oid_map);
        return Some(sequence_class_row(source, *scope, &sequence, oid));
      }
      index += 1;
    }
  }
  let system_schema = match schema_id.get() {
    0 => Some(PG_CATALOG),
    u64::MAX => Some(INFORMATION_SCHEMA),
    _ => None,
  }?;
  relation_in(system_schema, name).map(system_class_row)
}

pub(super) fn class_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let oid_map = snapshot_oid_map(source, ctx);
  let mut out = Vec::new();
  for scope in scope_li {
    let mut table_idx = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_idx) {
      out.push(class_row(source, scope.tenant, &table));
      for (idx, _) in effective_index_li(&table, &oid_map) {
        out.push(index_class_row(source, scope.tenant, &table.meta, &idx));
      }
      table_idx += 1;
    }
    let mut view_idx = 0;
    while let Some(view) = source.view_at(scope.tenant, scope.db, view_idx) {
      out.push(view_class_row(source, *scope, &view));
      view_idx += 1;
    }
    let mut seq_idx = 0;
    while let Some(sequence) = source.sequence_at(scope.tenant, scope.db, seq_idx) {
      let oid = sequence_oid(&sequence, *scope, seq_idx, &oid_map);
      out.push(sequence_class_row(source, *scope, &sequence, oid));
      seq_idx += 1;
    }
  }
  // PostgreSQL exposes the system catalogs themselves through `pg_class`;
  // introspection queries (including pgAdmin's constraint joins) look up
  // `pg_catalog.pg_constraint` and friends by name.
  for spec in RELATION_LI {
    out.push(system_class_row(spec));
  }
  out
}

/// Builds the `pg_class` row of one built-in virtual relation.
fn system_class_row(spec: &RelationSpec) -> Row {
  build_class_row(ClassEntry {
    oid: spec.oid,
    name: spec.name,
    schema_id: if spec.schema == PG_CATALOG {
      SchemaId::new(0)
    } else {
      SchemaId::new(u64::MAX)
    },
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
  })
}

pub(super) fn active_col_from(
  table: &TableSnapshot,
  start: usize,
) -> Option<(&anydb_catalog::ColumnMeta, usize)> {
  let mut slot = start;
  while let Some(column) = table.meta.column_li.get(slot) {
    slot += 1;
    if !column.dropped {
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
      .enum_by_oid(scope.tenant, scope.db, oid)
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
      datum::boolean(false),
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

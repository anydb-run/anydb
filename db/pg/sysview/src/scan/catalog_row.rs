use super::*;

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

/// Indexes exposed for a table, synthesizing a virtual PK index entry if `index_li` omits it.
pub(crate) fn effective_index_li(
  table: &TableSnapshot,
  oid_map: &DerivedOidMap,
) -> Vec<(IndexMeta, bool)> {
  let pk = table
    .meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey);
  let matches_pk = |idx: &IndexMeta| {
    pk.is_some_and(|pk| {
      idx.name.as_str() == pk.name.as_str()
        || (idx.unique && !pk.col_li.is_empty() && idx.key_col_li == pk.col_li)
    })
  };
  let mut out: Vec<(IndexMeta, bool)> = table
    .meta
    .index_li
    .iter()
    .map(|idx| (idx.clone(), matches_pk(idx)))
    .collect();
  if let Some(pk) = pk
    && !out.iter().any(|(_, is_pk)| *is_pk)
  {
    let pk_oid = oid_map
      .pk_index(table.meta.tenant_id, table.meta.db_id, table.meta.pg_oid)
      .unwrap_or(0);
    let mut idx = IndexMeta::new(
      IndexId::new(u64::from(pk_oid)),
      pk.name.as_str(),
      pk_oid,
      pk.col_li.clone(),
    );
    idx.unique = true;
    out.push((idx, true));
  }
  out
}

pub(super) fn index_row(
  table: &TableSnapshot,
  inner: usize,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let idx_li = effective_index_li(table, oid_map);
  let (index, is_primary) = idx_li.get(inner)?;
  let mut key_text = String::new();
  for (slot, col) in index
    .key_col_li
    .iter()
    .chain(index.include_col_li.iter())
    .enumerate()
  {
    if slot != 0 {
      key_text.push(' ');
    }
    let _ = write!(key_text, "{}", col.get());
  }
  Some((
    vec![
      datum::oid(index.pg_oid),
      datum::oid(table.meta.pg_oid),
      datum::int((index.key_col_li.len() + index.include_col_li.len()) as i64),
      datum::int(index.key_col_li.len() as i64),
      datum::boolean(index.unique),
      datum::boolean(index.nulls_not_distinct),
      datum::boolean(*is_primary),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(index.state.is_public()),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(true),
      datum::boolean(false),
      datum::text(key_text),
      datum::text("0"),
      datum::text("0"),
      datum::text("0"),
      OwnedDatum::Null,
      OwnedDatum::Null,
    ],
    inner + 1,
  ))
}

pub(super) fn constraint_row<S: MetaSource>(
  source: &S,
  scope: Scope,
  table: &TableSnapshot,
  inner: usize,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let constraint = table.meta.constraint_li.get(inner)?;
  // `conkey`/`confkey` are `int2[]`, whose text form is `{1,2}`; the previous
  // space-separated form made every driver fail to parse the array.
  let col_text = int2_array_text(&constraint.col_li);
  let conindid = if matches!(
    constraint.kind,
    ConstraintKind::PrimaryKey | ConstraintKind::Unique
  ) {
    table
      .meta
      .index_li
      .iter()
      .find(|idx| {
        idx.name.as_str() == constraint.name.as_str()
          || (idx.unique && !constraint.col_li.is_empty() && idx.key_col_li == constraint.col_li)
      })
      .map(|idx| idx.pg_oid)
      .or_else(|| {
        (constraint.kind == ConstraintKind::PrimaryKey)
          .then(|| oid_map.pk_index(table.meta.tenant_id, table.meta.db_id, table.meta.pg_oid))
          .flatten()
      })
      .unwrap_or(0)
  } else {
    0
  };
  let (confrelid, confkey_text) = if constraint.kind == ConstraintKind::ForeignKey {
    resolve_fk_target(source, scope, table, constraint)
  } else {
    (0, String::new())
  };
  let expr = constraint
    .expr_raw
    .as_deref()
    .map(|raw| String::from_utf8_lossy(raw).into_owned());
  Some((
    vec![
      datum::oid(
        oid_map
          .constraint(scope.tenant, scope.db, table.meta.pg_oid, inner as u32)
          .unwrap_or(0),
      ),
      datum::text(constraint.name.as_str()),
      datum::oid(schema_pg_oid(table.meta.schema_id)),
      datum::text(String::from(constraint.kind.as_char())),
      datum::boolean(false),
      datum::boolean(false),
      datum::boolean(true),
      datum::oid(table.meta.pg_oid),
      datum::oid(0),
      datum::oid(conindid),
      datum::oid(0),
      datum::oid(confrelid),
      datum::text("a"),
      datum::text("a"),
      datum::text("s"),
      datum::boolean(true),
      datum::int(0),
      datum::boolean(false),
      // A table-level `CHECK` constrains no particular column, so PostgreSQL
      // stores `NULL` in `conkey`, not the empty array `{}`.
      if constraint.col_li.is_empty() {
        OwnedDatum::Null
      } else {
        datum::text(col_text)
      },
      if confkey_text.is_empty() {
        OwnedDatum::Null
      } else {
        datum::text(confkey_text)
      },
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
  ))
}

pub(super) fn resolve_fk_target<S: MetaSource>(
  source: &S,
  scope: Scope,
  table: &TableSnapshot,
  constraint: &ConstraintMeta,
) -> (u32, String) {
  let Some(fk) = table.fk_li.iter().find(|fk| {
    fk.name.as_str() == constraint.name.as_str()
      || (!constraint.col_li.is_empty() && fk.col_li == constraint.col_li)
  }) else {
    return (0, String::new());
  };
  let ref_schema_id = match &fk.ref_schema {
    Some(name) => {
      let mut found = None;
      let mut idx = 0;
      while let Some(schema) = source.schema_at(scope.tenant, scope.db, idx) {
        if schema.name.as_str().eq_ignore_ascii_case(name.as_str()) {
          found = Some(schema.schema_id);
          break;
        }
        idx += 1;
      }
      found.unwrap_or(table.meta.schema_id)
    }
    None => table.meta.schema_id,
  };
  let Some(ref_table) =
    source.table_by_name(scope.tenant, scope.db, ref_schema_id, fk.ref_table.as_str())
  else {
    return (0, String::new());
  };
  let ref_col_li: Vec<ColId> = fk
    .ref_col_name_li
    .iter()
    .filter_map(|col_name| {
      ref_table
        .meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.as_str() == col_name.as_str())
        .map(|col| col.col_id)
    })
    .collect();
  (ref_table.meta.pg_oid, int2_array_text(&ref_col_li))
}

/// Renders column ids in the PostgreSQL `int2[]` text form `{1,2}`.
fn int2_array_text(col_li: &[ColId]) -> String {
  let mut out = String::from("{");
  for (slot, col) in col_li.iter().enumerate() {
    if slot != 0 {
      out.push(',');
    }
    let _ = write!(out, "{}", col.get());
  }
  out.push('}');
  out
}

pub(super) fn attrdef_row(
  table: &TableSnapshot,
  inner: usize,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let mut slot = inner;
  while let Some(column) = table.meta.column_li.get(slot) {
    slot += 1;
    if column.dropped {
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
              table.meta.tenant_id,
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

pub(super) fn policy_cmd_char(command: PolicyCommand) -> &'static str {
  match command {
    PolicyCommand::All => "*",
    PolicyCommand::Select => "r",
    PolicyCommand::Insert => "a",
    PolicyCommand::Update => "w",
    PolicyCommand::Delete => "d",
  }
}

pub(super) fn policy_cmd_name(command: PolicyCommand) -> &'static str {
  match command {
    PolicyCommand::All => "ALL",
    PolicyCommand::Select => "SELECT",
    PolicyCommand::Insert => "INSERT",
    PolicyCommand::Update => "UPDATE",
    PolicyCommand::Delete => "DELETE",
  }
}

pub(super) fn policy_role_text<S: MetaSource>(
  source: &S,
  scope: &Scope,
  policy: &anydb_plan::PolicyMeta,
) -> String {
  if policy.role_li.is_empty() {
    return String::from("0");
  }
  let mut out = String::new();
  for role in &policy.role_li {
    let role_oid = role_pg_oid_by_name(source, *scope, role.as_str());
    if !out.is_empty() {
      out.push(' ');
    }
    let _ = write!(out, "{role_oid}");
  }
  out
}

/// OID of one tenant role by name, or `0` for `PUBLIC`.
pub(super) fn role_pg_oid_by_name<S: MetaSource>(source: &S, scope: Scope, name: &str) -> u32 {
  let mut index = 0;
  while let Some(role) = source.role_at(scope.tenant, index) {
    if role.name.as_str().eq_ignore_ascii_case(name) {
      return role.pg_oid;
    }
    index += 1;
  }
  0
}

/// PostgreSQL array notation used by `pg_policies.roles`.
pub(super) fn policy_view_role_text(policy: &anydb_plan::PolicyMeta) -> String {
  let mut out = String::from("{");
  if policy.role_li.is_empty() {
    out.push_str("public");
  } else {
    for (index, role) in policy.role_li.iter().enumerate() {
      if index != 0 {
        out.push(',');
      }
      out.push_str(role.as_str());
    }
  }
  out.push('}');
  out
}

pub(super) fn policy_row<S: MetaSource>(
  source: &S,
  table: &TableSnapshot,
  inner: usize,
  scope: &Scope,
  oid_map: &DerivedOidMap,
) -> Option<(Row, usize)> {
  let policy = table.policy_li.get(inner)?;
  Some((
    vec![
      datum::oid(
        oid_map
          .policy(scope.tenant, scope.db, table.meta.pg_oid, inner as u32)
          .unwrap_or(0),
      ),
      datum::text(policy.name.as_str()),
      datum::oid(table.meta.pg_oid),
      datum::text(policy_cmd_char(policy.command)),
      datum::boolean(policy.permissive),
      datum::text(policy_role_text(source, scope, policy)),
      policy
        .using_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
      policy
        .check_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
    ],
    inner + 1,
  ))
}

pub(super) fn policy_view_row(
  table: &TableSnapshot,
  inner: usize,
  schema: &str,
) -> Option<(Row, usize)> {
  let policy = table.policy_li.get(inner)?;
  Some((
    vec![
      datum::text(schema),
      datum::text(table.meta.name.as_str()),
      datum::text(policy.name.as_str()),
      datum::text(if policy.permissive {
        "PERMISSIVE"
      } else {
        "RESTRICTIVE"
      }),
      datum::text(policy_view_role_text(policy)),
      datum::text(policy_cmd_name(policy.command)),
      policy
        .using_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
      policy
        .check_expr
        .as_ref()
        .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
    ],
    inner + 1,
  ))
}

/// `pg_trigger` rows for one table: internal foreign-key triggers first, then
/// user-defined triggers in definition order.
pub(super) fn trigger_row<S: MetaSource>(
  row_ctx: &TableRowCtx<'_, S>,
  table: &TableSnapshot,
  inner: usize,
) -> Option<(Row, usize)> {
  let fk_cnt = table.fk_li.len();
  if inner < fk_cnt {
    let fk = &table.fk_li[inner];
    return Some((
      vec![
        datum::oid(
          row_ctx
            .oid_map
            .trigger(
              row_ctx.scope.tenant,
              row_ctx.scope.db,
              table.meta.pg_oid,
              inner as u32,
            )
            .unwrap_or(0),
        ),
        datum::oid(table.meta.pg_oid),
        datum::oid(0),
        datum::text(format!("RI_ConstraintTrigger_{}", fk.name.as_str())),
        datum::oid(0),
        datum::int(29),
        datum::text("O"),
        datum::boolean(true),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::boolean(false),
        datum::boolean(false),
        datum::int(0),
        datum::text("0"),
        datum::text(String::new()),
        OwnedDatum::Null,
        OwnedDatum::Null,
        OwnedDatum::Null,
      ],
      inner + 1,
    ));
  }
  let slot = inner - fk_cnt;
  let trigger = row_ctx
    .source
    .trigger_li_for_table(row_ctx.scope.tenant, row_ctx.scope.db, table.meta.pg_oid)
    .into_iter()
    .nth(slot)?;
  Some((user_trigger_row(&trigger), inner + 1))
}

/// One user-defined `pg_trigger` row.
pub(super) fn user_trigger_row(trigger: &TriggerMeta) -> Row {
  vec![
    datum::oid(trigger.oid),
    datum::oid(trigger.table_oid),
    datum::oid(0),
    datum::text(trigger.name.as_str()),
    datum::oid(trigger.function_oid),
    datum::int(i64::from(trigger.tgtype())),
    datum::text(String::from(trigger.enabled)),
    datum::boolean(false),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::boolean(false),
    datum::boolean(false),
    datum::int(trigger.arg_li.len() as i64),
    datum::text("0"),
    datum::text(trigger.arg_li.join(" ")),
    trigger
      .when_expr
      .as_ref()
      .map_or(OwnedDatum::Null, |text| datum::text(text.as_str())),
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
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

use anydb_base::SqlArray;

use super::*;

/// Point lookup of one column default by its own derived OID.
pub(super) fn attrdef_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      for slot in 0..table.meta.column_li.len() {
        let column = &table.meta.column_li[slot];
        if !column.dropped
          && column.default_val.is_some()
          && oid_map.attr(
            scope.tenant,
            scope.db,
            table.meta.pg_oid,
            column.col_id.get(),
          ) == Some(oid)
          && let Some((row, _)) = attrdef_row(&table, slot, &oid_map)
        {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      }
      table_index += 1;
    }
  }
  State::Done
}

/// Point lookup of one row-security policy by its own derived OID.
pub(super) fn policy_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      for slot in 0..table.policy_li.len() {
        if oid_map.policy(scope.tenant, scope.db, table.meta.pg_oid, slot as u32) == Some(oid)
          && let Some((row, _)) = policy_row(source, &table, slot, scope, &oid_map)
        {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      }
      table_index += 1;
    }
  }
  State::Done
}

/// Point lookup of one user or foreign-key trigger by its own OID.
pub(super) fn trigger_oid_state<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
  oid: u32,
) -> State {
  let oid_map = snapshot_oid_map(source, ctx);
  for scope in scope_li {
    if let Some(trigger) = source
      .trigger_li(scope.tenant, scope.db)
      .into_iter()
      .find(|trigger| trigger.oid == oid)
    {
      return State::Buffer {
        row_li: vec![user_trigger_row(&trigger)],
        next: 0,
      };
    }
    let mut table_index = 0;
    while let Some(table) = source.table_at(scope.tenant, scope.db, table_index) {
      let row_ctx = TableRowCtx {
        kind: CatalogKind::Trigger,
        source,
        scope: *scope,
        ctx,
        oid_map: &oid_map,
      };
      for slot in 0..table.fk_li.len() {
        if oid_map.trigger(scope.tenant, scope.db, table.meta.pg_oid, slot as u32) == Some(oid)
          && let Some((row, _)) = trigger_row(&row_ctx, &table, slot)
        {
          return State::Buffer {
            row_li: vec![row],
            next: 0,
          };
        }
      }
      table_index += 1;
    }
  }
  State::Done
}

pub(super) fn point_table_state<S: MetaSource>(
  kind: CatalogKind,
  table: TableSnapshot,
  source: &S,
  ctx: &SysContext,
) -> State {
  let scope = Scope {
    tenant: table.meta.tenant_id,
    db: table.meta.db_id,
  };
  let schema = source
    .schema_by_id(scope.tenant, scope.db, table.meta.schema_id)
    .map_or_else(|| String::from("public"), |schema| schema.name.to_string());
  let oid_map = if needs_derived_oid(kind) {
    snapshot_oid_map(source, ctx)
  } else {
    DerivedOidMap::default()
  };
  let row_ctx = TableRowCtx {
    kind,
    source,
    scope,
    ctx,
    oid_map: &oid_map,
  };
  let mut row_li = Vec::new();
  let mut inner = 0;
  while let Some((row, next_inner)) = table_row_as(&row_ctx, &table, inner, &schema) {
    row_li.push(row);
    inner = next_inner;
  }
  State::Buffer { row_li, next: 0 }
}

pub(super) fn schema_id_from_pg_oid(oid: u32) -> Option<SchemaId> {
  match oid {
    11 => Some(SchemaId::new(0)),
    2_200 => Some(SchemaId::new(1)),
    13_207 => Some(SchemaId::new(u64::MAX)),
    other if other >= 16_384 => Some(SchemaId::new(2 + u64::from(other.saturating_sub(16_384)))),
    _ => None,
  }
}

// --- row builders ----------------------------------------------------------

pub(super) fn schema_name_for<S: MetaSource>(
  source: &S,
  scope: Scope,
  schema_id: SchemaId,
) -> String {
  source
    .schema_by_id(scope.tenant, scope.db, schema_id)
    .map(|schema| schema.name.to_string())
    .unwrap_or_else(|| {
      String::from(if schema_id.get() == 0 {
        PG_CATALOG
      } else {
        "public"
      })
    })
}

pub(super) fn view_row_for<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope: Scope,
  view: &ViewMeta,
) -> Row {
  let schema = schema_name_for(source, scope, view.schema_id);
  let definition = source
    .view_definition(scope.tenant, scope.db, view.view_id)
    .unwrap_or_default();
  match kind {
    CatalogKind::View => vec![
      datum::text(schema),
      datum::text(view.name.as_str()),
      datum::text(ctx.session.user_name.clone()),
      datum::text(definition),
    ],
    CatalogKind::MatView => vec![
      datum::text(schema),
      datum::text(view.name.as_str()),
      datum::text(ctx.session.user_name.clone()),
      OwnedDatum::Null,
      datum::boolean(false),
      datum::boolean(true),
      datum::text(definition),
    ],
    _ => Vec::new(),
  }
}

pub(super) fn sequence_row_for<S: MetaSource>(
  kind: CatalogKind,
  source: &S,
  ctx: &SysContext,
  scope: Scope,
  sequence: &SequenceMeta,
  oid: u32,
) -> Row {
  let schema = schema_name_for(source, scope, sequence.schema_id);
  match kind {
    CatalogKind::Sequence => vec![
      datum::oid(oid),
      datum::oid(OidMap::INT8),
      datum::int(1),
      datum::int(1),
      datum::int(i64::MAX),
      datum::int(1),
      datum::int(1),
      datum::boolean(false),
    ],
    CatalogKind::SequenceView => vec![
      datum::text(schema),
      datum::text(sequence.name.as_str()),
      datum::text(ctx.session.user_name.clone()),
      datum::text("bigint"),
      datum::int(1),
      datum::int(1),
      datum::int(i64::MAX),
      datum::int(1),
      datum::boolean(false),
      datum::int(1),
      OwnedDatum::Null,
    ],
    _ => Vec::new(),
  }
}

/// Synthesizes role rows from the tenant role catalog.
///
/// When the source carries no role metadata the scanner falls back to the
/// session's own role, which keeps offline snapshots and existing tests
/// working unchanged.
pub(super) fn role_row_li<S: MetaSource>(
  kind: CatalogKind,
  rel_name: &str,
  ctx: &SysContext,
  lookup: &Lookup,
  source: &S,
  scope_li: &[Scope],
) -> Vec<Row> {
  if matches!(kind, CatalogKind::AuthMember) {
    return auth_member_row_li(source, ctx, scope_li, lookup);
  }
  // `pg_authid` exposes password verifiers, so PostgreSQL restricts it to
  // superusers; other roles see an empty relation.
  if kind == CatalogKind::AuthId && !ctx.session.is_superuser {
    return Vec::new();
  }
  // `pg_user` exposes login roles only; `pg_roles` and `pg_authid` list every
  // role of the tenant.
  let login_only = kind == CatalogKind::Role && rel_name == "pg_user";
  let mut row_li = Vec::new();
  let mut has_meta = false;
  for tenant in role_tenant_li(ctx, source, scope_li) {
    if source.role_at(tenant, 0).is_none() {
      continue;
    }
    has_meta = true;
    if let Some(oid) = lookup.oid {
      if let Some(role) = source.role_by_oid(tenant, oid)
        && (!login_only || role.can_login)
      {
        row_li.push(role_row_for(kind, rel_name, &role));
      }
      continue;
    }
    let mut index = 0;
    while let Some(role) = source.role_at(tenant, index) {
      if !login_only || role.can_login {
        row_li.push(role_row_for(kind, rel_name, &role));
      }
      index += 1;
    }
  }
  // Fall back to the session role only when the source carries no role
  // metadata at all; a missing OID must stay empty rather than fabricate one.
  if has_meta {
    row_li
  } else {
    session_role_row_li(kind, rel_name, ctx, lookup)
  }
}

/// Tenants whose roles this session may list.
///
/// A cluster superuser enumerates every tenant even when it has no database
/// row yet; other scopes only see their own tenant.
pub(super) fn role_tenant_li<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  scope_li: &[Scope],
) -> Vec<TenantId> {
  if !matches!(ctx.session.scope, RoleScope::ClusterSuperuser) {
    return vec![ctx.session.tenant_id];
  }
  let mut tenant_li = Vec::new();
  let mut index = 0;
  while let Some(tenant) = source.tenant_at(index) {
    tenant_li.push(tenant);
    index += 1;
  }
  for scope in scope_li {
    if !tenant_li.contains(&scope.tenant) {
      tenant_li.push(scope.tenant);
    }
  }
  tenant_li
}

/// Builds one `pg_roles`, `pg_user` or `pg_authid` row from role metadata.
pub(super) fn role_row_for(kind: CatalogKind, rel_name: &str, role: &TenantRole) -> Row {
  let is_super = matches!(role.scope, RoleScope::ClusterSuperuser);
  let conn_limit = i64::from(role.conn_limit);
  let valid_until = role.valid_until_us.map_or(OwnedDatum::Null, |value| {
    OwnedDatum::Int8(i64::try_from(value).unwrap_or(i64::MAX))
  });
  match (kind, rel_name) {
    (CatalogKind::Role, "pg_user") => vec![
      datum::text(role.name.as_str()),
      datum::oid(role.pg_oid),
      datum::boolean(role.can_create_db),
      datum::boolean(is_super),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      OwnedDatum::Null,
      valid_until,
      OwnedDatum::Null,
    ],
    (CatalogKind::Role, _) => vec![
      datum::oid(role.pg_oid),
      datum::text(role.name.as_str()),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      datum::int(conn_limit),
      OwnedDatum::Null,
      valid_until,
      datum::boolean(role.bypass_rls),
      OwnedDatum::Null,
    ],
    (CatalogKind::AuthId, _) => vec![
      datum::oid(role.pg_oid),
      datum::text(role.name.as_str()),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(role.can_create_role),
      datum::boolean(role.can_create_db),
      datum::boolean(role.can_login),
      datum::boolean(role.can_replicate),
      datum::boolean(role.bypass_rls),
      datum::int(conn_limit),
      OwnedDatum::Null,
      valid_until,
    ],
    _ => Vec::new(),
  }
}

/// Synthesizes the one role row the session is allowed to see when the source
/// carries no role metadata.
pub(super) fn session_role_row_li(
  kind: CatalogKind,
  rel_name: &str,
  ctx: &SysContext,
  lookup: &Lookup,
) -> Vec<Row> {
  let role_id = ctx.session.role_id.get() as u32;
  if let Some(oid) = lookup.oid
    && oid != role_id
  {
    return Vec::new();
  }
  let user = ctx.session.user_name.clone();
  let is_super = ctx.session.is_superuser;
  match (kind, rel_name) {
    (CatalogKind::Role, "pg_user") => vec![vec![
      datum::text(user),
      datum::oid(role_id),
      datum::boolean(false),
      datum::boolean(is_super),
      datum::boolean(false),
      datum::boolean(is_super || ctx.session.bypass_rls),
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null,
    ]],
    (CatalogKind::Role, _) => vec![vec![
      datum::oid(role_id),
      datum::text(user),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(false),
      datum::int(-1),
      OwnedDatum::Null,
      OwnedDatum::Null,
      datum::boolean(is_super || ctx.session.bypass_rls),
      OwnedDatum::Null,
    ]],
    (CatalogKind::AuthId, _) => vec![vec![
      datum::oid(role_id),
      datum::text(user),
      datum::boolean(is_super),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(false),
      datum::boolean(true),
      datum::boolean(false),
      datum::boolean(is_super || ctx.session.bypass_rls),
      datum::int(-1),
      OwnedDatum::Null,
      OwnedDatum::Null,
    ]],
    _ => Vec::new(),
  }
}

/// Projects the timeout ceilings of each visible database and role into
/// `pg_db_role_setting` rows.
///
/// A database-level setting carries the database OID with `setrole = 0`; a
/// role-level setting carries the role OID with `setdatabase = 0`. A reset
/// field (zero) produces no entry, matching "inherit the parent limit".
pub(super) fn db_role_setting_row_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[Scope],
) -> Vec<Row> {
  let mut row_li = Vec::new();
  let mut tenant_li = Vec::new();
  for scope in scope_li {
    if tenant_li.contains(&scope.tenant) {
      continue;
    }
    tenant_li.push(scope.tenant);
    let mut db_index = 0;
    while let Some(db) = source.database_at(scope.tenant, db_index) {
      if ctx.session.admits(scope.tenant, db.db_id)
        && let Some(setting_li) = ceiling_setting_li(&db.timeout_ceiling)
      {
        row_li.push(vec![
          datum::oid(db.pg_oid),
          datum::oid(0),
          text_array(&setting_li),
        ]);
      }
      db_index += 1;
    }
  }
  for tenant in role_tenant_li(ctx, source, scope_li) {
    let mut role_index = 0;
    while let Some(role) = source.role_at(tenant, role_index) {
      if let Some(setting_li) = ceiling_setting_li(&role.timeout_ceiling) {
        row_li.push(vec![
          datum::oid(0),
          datum::oid(role.pg_oid),
          text_array(&setting_li),
        ]);
      }
      role_index += 1;
    }
  }
  row_li
}

/// Renders the non-zero fields of one ceiling as a `pg_db_role_setting`
/// configuration list.
pub(super) fn ceiling_setting_li(ceiling: &TimeoutCeiling) -> Option<Vec<String>> {
  let mut setting_li = Vec::new();
  for (name, value) in [
    ("statement_timeout", ceiling.statement_ms),
    ("transaction_timeout", ceiling.transaction_ms),
    (
      "idle_in_transaction_session_timeout",
      ceiling.idle_in_txn_ms,
    ),
    ("lock_timeout", ceiling.lock_ms),
    ("idle_session_timeout", ceiling.idle_session_ms),
  ] {
    if value > 0 {
      setting_li.push(format!("{name}={value}"));
    }
  }
  (!setting_li.is_empty()).then_some(setting_li)
}

/// Packs one text list into a PostgreSQL `text[]` cell.
fn text_array(item_li: &[String]) -> OwnedDatum {
  let ref_li: Vec<&str> = item_li.iter().map(String::as_str).collect();
  SqlArray::from_text_slice(&ref_li).map_or(OwnedDatum::Null, OwnedDatum::Array)
}

/// PostgreSQL OID of one catalog role, falling back to the role identifier.
pub(super) fn role_pg_oid<S: MetaSource>(
  source: &S,
  tenant: TenantId,
  role_id: anydb_base::RoleId,
) -> u32 {
  let mut index = 0;
  while let Some(role) = source.role_at(tenant, index) {
    if role.role_id == role_id {
      return role.pg_oid;
    }
    index += 1;
  }
  role_id.get() as u32
}

pub(super) fn database_row<S: MetaSource>(
  source: &S,
  scope: Scope,
  db: &anydb_catalog::DatabaseMeta,
) -> Row {
  vec![
    datum::oid(db.pg_oid),
    datum::text(db.name.as_str()),
    datum::oid(role_pg_oid(source, scope.tenant, db.owner_role_id)),
    datum::int(i64::from(db.encoding)),
    datum::text(String::from(db.datlocprovider)),
    datum::boolean(db.is_template),
    datum::boolean(db.allow_connections),
    datum::boolean(false),
    datum::int(if db.max_conn == 0 {
      -1
    } else {
      i64::from(db.max_conn)
    }),
    datum::int(0),
    datum::int(0),
    datum::oid(1_663),
    datum::text(db.collate.as_str()),
    datum::text(db.ctype.as_str()),
    datum::text(db.datlocale.as_str()),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

pub(super) fn namespace_row<S: MetaSource>(source: &S, scope: Scope, schema: &SchemaMeta) -> Row {
  vec![
    datum::oid(schema_pg_oid(schema.schema_id)),
    datum::text(schema.name.as_str()),
    datum::oid(role_pg_oid(source, scope.tenant, schema.owner_role_id)),
    OwnedDatum::Null,
  ]
}

pub(super) fn setting_row(name: &str, value: &str) -> Row {
  vec![
    datum::text(name),
    datum::text(value),
    OwnedDatum::Null,
    datum::text("Client Connection Defaults"),
    datum::text(name),
    OwnedDatum::Null,
    datum::text("user"),
    datum::text("string"),
    datum::text("default"),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::text(value),
    datum::text(value),
    OwnedDatum::Null,
    OwnedDatum::Null,
    datum::boolean(false),
  ]
}

pub(super) fn dict_row(row_li: DictRowList, index: usize) -> Option<Row> {
  match row_li {
    DictRowList::Type(row_li) => row_li.get(index).map(type_row),
    DictRowList::Operator(row_li) => row_li.get(index).map(operator_row),
    DictRowList::Proc(row_li) => row_li.get(index).map(proc_row),
    DictRowList::Am(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::oid(row.handler),
        datum::text(String::from(row.kind)),
      ]
    }),
    DictRowList::Cast(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.source),
        datum::oid(row.target),
        datum::oid(row.func),
        datum::text(String::from(row.context)),
        datum::text(String::from(row.method)),
      ]
    }),
    DictRowList::Language(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::int(10),
        datum::boolean(row.is_pl),
        datum::boolean(row.trusted),
        datum::oid(row.call),
        datum::oid(0),
        datum::oid(0),
        OwnedDatum::Null,
      ]
    }),
    DictRowList::Collation(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::oid(11),
        datum::int(10),
        datum::text(String::from(row.provider)),
        datum::boolean(true),
        datum::int(i64::from(row.encoding)),
        datum::text(row.collate),
        datum::text(row.ctype),
        datum::text(row.collate),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ]
    }),
    DictRowList::TableSpace(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::text(row.name),
        datum::int(10),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ]
    }),
    DictRowList::Aggregate(row_li) => row_li.get(index).map(|row| {
      let out = vec![
        datum::oid(row.func),
        datum::text(String::from(row.kind)),
        datum::int(i64::from(row.direct_arg_cnt)),
        datum::oid(row.transfn),
        datum::oid(row.finalfn),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::oid(0),
        datum::boolean(false),
        datum::boolean(false),
        datum::text("r"),
        datum::text("r"),
        datum::oid(0),
        datum::oid(row.transtype),
        datum::int(0),
        datum::oid(0),
        datum::int(0),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ];
      out
    }),
    DictRowList::Opclass(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.method),
        datum::text(row.name),
        datum::oid(row.namespace),
        datum::int(10),
        datum::oid(0),
        datum::oid(row.intype),
        datum::boolean(row.is_default),
        datum::oid(0),
      ]
    }),
    DictRowList::Opfamily(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.method),
        datum::text(row.name),
        datum::oid(11),
        datum::int(10),
      ]
    }),
    DictRowList::Amop(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.family),
        datum::oid(row.left),
        datum::oid(row.right),
        datum::int(i64::from(row.strategy)),
        datum::text(String::from(row.purpose)),
        datum::oid(row.operator),
        datum::oid(row.method),
        datum::oid(0),
      ]
    }),
    DictRowList::Amproc(row_li) => row_li.get(index).map(|row| {
      vec![
        datum::oid(row.oid),
        datum::oid(row.family),
        datum::oid(row.left),
        datum::oid(row.right),
        datum::int(i64::from(row.num)),
        datum::oid(row.func),
      ]
    }),
  }
}

pub(super) fn type_row(row: &dict::PgTypeRow) -> Row {
  let nsp_oid = if row.oid >= OidMap::EXT_BASE {
    2_200
  } else {
    11
  };
  vec![
    datum::oid(row.oid),
    datum::text(row.name),
    datum::oid(nsp_oid),
    datum::int(10),
    datum::int(i64::from(row.len)),
    datum::boolean(row.byval),
    datum::text(String::from(row.typtype)),
    datum::text(String::from(row.category)),
    datum::boolean(false),
    datum::boolean(true),
    datum::text(","),
    datum::oid(row.relid),
    datum::oid(row.elem),
    datum::oid(row.array),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::oid(0),
    datum::text(String::from(row.align)),
    datum::text(if row.storage < 0 { "x" } else { "p" }),
    datum::boolean(row.notnull),
    datum::oid(row.basetype),
    datum::int(-1),
    datum::int(0),
    datum::oid(0),
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Null,
  ]
}

/// Static `pg_type` dictionary rows materialized into generic rows.
pub(super) fn static_type_row_li() -> Vec<Row> {
  let list = dict::dict_row_li(DictKind::Type);
  let mut out = Vec::with_capacity(list.len());
  for index in 0..list.len() {
    if let Some(row) = dict_row(list, index) {
      out.push(row);
    }
  }
  out
}

/// Resolves the `relowner` of a view or sequence through its schema owner,
/// falling back to the database owner when the schema row is unavailable.
pub(super) fn owner_pg_oid<S: MetaSource>(source: &S, scope: Scope, schema_id: SchemaId) -> u32 {
  let role_id = source
    .schema_by_id(scope.tenant, scope.db, schema_id)
    .map(|schema| schema.owner_role_id)
    .or_else(|| {
      source
        .database_by_id(scope.tenant, scope.db)
        .map(|database| database.owner_role_id)
    });
  role_id.map_or(10, |role_id| {
    oid_state::role_pg_oid(source, scope.tenant, role_id)
  })
}

//! Four-level namespace, Mode A injection, system columns and DDL binding.

use anydb_base::{
  ColId, DatabaseId, LockStrength, LockWait, PrivFlag, RoleId, SQLSTATE_AMBIGUOUS_COLUMN,
  SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_UNDEFINED_COLUMN,
  SQLSTATE_UNDEFINED_DATABASE, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_TABLE, SchemaId,
  ScopeId, SqlType, TableId, TenantId,
};
use anydb_catalog::ConstraintKind;
use anydb_pg_binder::{SchemaSnapshotExt, bind_sql};
use anydb_plan::{
  BindContext, CatalogView, ConflictAction, Error, ForeignKey, MergeActionPlan, OFFLINE_DB_NAME,
  PlanId, PlanIr, PlanNode, RoleContext, SchemaSnapshot, TableSnapshot,
  test_support::{SharedTableSpec, shared_table},
};
use anydb_sql_dialect::PgDialect;
use anydb_sysview::virtual_relation;
use hipstr::LocalHipStr;

fn ctx() -> BindContext<PgDialect> {
  BindContext::<PgDialect>::new(
    TenantId::new(1),
    DatabaseId::new(1),
    OFFLINE_DB_NAME,
    "alice",
  )
}

fn role() -> RoleContext {
  RoleContext::role(RoleId::new(1))
}

fn bind(schema: &SchemaSnapshot, sql: &str) -> Result<PlanIr, Error> {
  bind_sql(schema, ctx(), role(), sql)
}

fn bind_with(
  schema: &SchemaSnapshot,
  ctx: BindContext<PgDialect>,
  sql: &str,
) -> Result<PlanIr, Error> {
  bind_sql(schema, ctx, role(), sql)
}

fn schema() -> Result<SchemaSnapshot, Error> {
  SchemaSnapshot::from_ddl(
    "CREATE SCHEMA s1;\
     CREATE SCHEMA s2;\
     CREATE SCHEMA alice;\
     CREATE TABLE s1.t (id int8, note text);\
     CREATE TABLE s2.t (id int8, note text);\
     CREATE TABLE public.t (id int8, note text);\
     CREATE TABLE alice.u (id int8);\
     CREATE TABLE vec (id int8, emb vector);\
     CREATE TABLE plain (id int8 UNIQUE, name text);\
     CREATE UNIQUE INDEX plain_lower_name ON plain (lower(name));\
     CREATE TABLE idt (id int8 GENERATED ALWAYS AS IDENTITY, v int8 UNIQUE);\
     CREATE TABLE excl (excluded int8, k int8 UNIQUE);\
     CREATE TABLE excluded (key int8 UNIQUE, data int8);",
  )
}

fn table_id(schema: &SchemaSnapshot, schema_name: &str, name: &str) -> Option<TableId> {
  schema
    .schema_li()
    .iter()
    .find(|item| item.name.as_str() == schema_name)
    .and_then(|item| schema.table_by_name(item.schema_id, name))
    .map(|table| table.meta.table_id)
}

fn find_scan(plan: &PlanIr, id: PlanId) -> Option<&anydb_plan::ScanNode> {
  match plan.node(id)? {
    PlanNode::Scan(scan) => Some(scan),
    PlanNode::Project { input, .. }
    | PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => find_scan(plan, *input),
    PlanNode::Aggregate(agg) => find_scan(plan, agg.input),
    PlanNode::Window(window) => find_scan(plan, window.input),
    _ => None,
  }
}

fn find_window(plan: &PlanIr, id: PlanId) -> Option<&anydb_plan::WindowNode> {
  match plan.node(id)? {
    PlanNode::Window(window) => Some(window),
    PlanNode::Project { input, .. }
    | PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => find_window(plan, *input),
    PlanNode::Aggregate(agg) => find_window(plan, agg.input),
    _ => None,
  }
}

#[test]
fn search_path_picks_the_requested_schema() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind_with(
    &schema,
    ctx().with_search_path(&["s2", "public"]),
    "SELECT id FROM t",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert_eq!(
    scan.table_id,
    table_id(&schema, "s2", "t").unwrap_or_default()
  );

  let plan = bind_with(
    &schema,
    ctx().with_search_path(&["s1", "public"]),
    "SELECT id FROM t",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert_eq!(
    scan.table_id,
    table_id(&schema, "s1", "t").unwrap_or_default()
  );
  Ok(())
}

#[test]
fn user_placeholder_expands_to_the_user_schema() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind_with(
    &schema,
    ctx().with_search_path(&["$user", "public"]),
    "SELECT id FROM u",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert_eq!(
    scan.table_id,
    table_id(&schema, "alice", "u").unwrap_or_default()
  );
  Ok(())
}

#[test]
fn two_part_names_and_system_catalogs_resolve() -> Result<(), Error> {
  let schema = schema()?;
  assert!(bind(&schema, "SELECT id FROM public.t").is_ok());
  assert!(bind(&schema, "SELECT relname FROM pg_catalog.pg_class").is_ok());
  assert!(bind(&schema, "SELECT table_name FROM information_schema.tables").is_ok());
  Ok(())
}

#[test]
fn role_setting_and_database_limit_columns_bind() -> Result<(), Error> {
  let schema = schema()?;
  bind(
    &schema,
    "SELECT setdatabase, setrole, setconfig FROM pg_db_role_setting",
  )?;
  bind(&schema, "SELECT datconnlimit FROM pg_database")?;

  // The executor addresses virtual-catalog columns by slot, so the virtual
  // definitions must keep the exact `relation.rs` order and types.
  let database =
    virtual_relation("pg_catalog", "pg_database").ok_or(Error::InvalidParameter("pg_database"))?;
  let database_col_li: Vec<_> = database.active_col_li().collect();
  assert_eq!(
    database_col_li.get(8).map(|col| col.name.as_str()),
    Some("datconnlimit")
  );

  let setting = virtual_relation("pg_catalog", "pg_db_role_setting")
    .ok_or(Error::InvalidParameter("pg_db_role_setting"))?;
  let setting_col_li: Vec<_> = setting.active_col_li().collect();
  let name_li: Vec<_> = setting_col_li.iter().map(|col| col.name.as_str()).collect();
  assert_eq!(name_li, ["setdatabase", "setrole", "setconfig"]);
  assert_eq!(
    setting_col_li.last().map(|col| col.pg_type),
    Some(SqlType::Text)
  );
  Ok(())
}

#[test]
fn same_database_qualification_is_allowed() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT id FROM anydb.public.t")?;
  assert!(find_scan(&plan, plan.root()).is_some());
  Ok(())
}

#[test]
fn cross_database_reads_require_opt_in() -> Result<(), Error> {
  let schema = schema()?;
  let err = bind(&schema, "SELECT id FROM other.public.t").err();
  let err = err.ok_or(Error::InvalidParameter("expected 0A000"))?;
  assert_eq!(err.sqlstate(), SQLSTATE_FEATURE_NOT_SUPPORTED);

  let err = bind_with(
    &schema,
    ctx().with_cross_db(true),
    "SELECT id FROM other.public.t",
  )
  .err()
  .ok_or(Error::InvalidParameter("expected 3D000"))?;
  assert_eq!(err.sqlstate(), SQLSTATE_UNDEFINED_DATABASE);
  Ok(())
}

#[test]
fn implicit_system_columns_are_exposed() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT tableoid, xmin, ctid FROM plain")?;
  assert_eq!(plan.output_li().len(), 3);
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Oid);
  assert_eq!(plan.output_li()[1].sql_type, SqlType::Xid);
  assert_eq!(plan.output_li()[2].sql_type, SqlType::Tid);
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert_eq!(scan.sys_col_li.len(), 3);
  Ok(())
}

fn mode_a_schema() -> Result<SchemaSnapshot, Error> {
  let tenant = TenantId::new(1);
  let db = DatabaseId::new(1);
  let schema_id = SchemaId::new(1);
  let mut snapshot = SchemaSnapshot::from_ddl("")?;
  let shared = shared_table(SharedTableSpec {
    tenant_id: tenant,
    db_id: db,
    schema_id,
    table_id: TableId::new(100),
    name: "shared",
    scope_id: ScopeId::new(7),
    phys_table_id: 1_024,
    col_li: &[("id", SqlType::Int8), ("v", SqlType::Int8)],
  });
  let mut child = shared_table(SharedTableSpec {
    tenant_id: tenant,
    db_id: db,
    schema_id,
    table_id: TableId::new(101),
    name: "child",
    scope_id: ScopeId::new(8),
    phys_table_id: 1_025,
    col_li: &[("id", SqlType::Int8), ("sid", SqlType::Int8)],
  });
  child.fk_li.push(ForeignKey {
    name: LocalHipStr::from(String::from("child_sid_fkey")),
    col_li: vec![ColId::new(2)],
    ref_table: LocalHipStr::from(String::from("shared")),
    ref_schema: None,
    ref_col_name_li: vec![LocalHipStr::from(String::from("id"))],
  });
  snapshot.with_table(shared);
  snapshot.with_table(child);
  Ok(snapshot)
}

#[test]
fn mode_a_scope_is_bound_on_reads_and_writes() -> Result<(), Error> {
  let schema = mode_a_schema()?;

  let plan = bind(&schema, "SELECT id FROM shared")?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert_eq!(scan.scope_id, Some(ScopeId::new(7)));
  assert_eq!(plan.source_li()[0].scope_id, Some(ScopeId::new(7)));

  let plan = bind(&schema, "INSERT INTO child (id, sid) VALUES (1, 2)")?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::Internal("expected INSERT"));
  };
  assert_eq!(insert.scope_id, Some(ScopeId::new(8)));
  let fk = plan
    .as_ref()
    .fk_scan_li
    .first()
    .ok_or(Error::InvalidPlan("missing FK scan"))?;
  assert_eq!(fk.scope_id, Some(ScopeId::new(7)));
  assert_eq!(fk.table_id, TableId::new(100));

  let plan = bind(&schema, "UPDATE child SET sid = 3 WHERE id = 1")?;
  let Some(PlanNode::Update(update)) = plan.node(plan.root()) else {
    return Err(Error::Internal("expected UPDATE"));
  };
  assert_eq!(update.scope_id, Some(ScopeId::new(8)));
  assert!(update.fk_li.end > update.fk_li.start);

  let plan = bind(&schema, "DELETE FROM child WHERE id = 1")?;
  let Some(PlanNode::Delete(delete)) = plan.node(plan.root()) else {
    return Err(Error::Internal("expected DELETE"));
  };
  assert_eq!(delete.scope_id, Some(ScopeId::new(8)));
  assert!(delete.fk_li.end > delete.fk_li.start);
  Ok(())
}

#[test]
fn mode_b_tables_leave_scope_empty() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT id FROM plain")?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert_eq!(scan.scope_id, None);
  Ok(())
}

#[test]
fn sqlstates_are_reported() -> Result<(), Error> {
  let schema = schema()?;
  let err = bind(&schema, "SELECT missing FROM plain").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_UNDEFINED_COLUMN)
  );
  let err = bind(&schema, "SELECT id FROM absent").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_UNDEFINED_TABLE)
  );
  let err = bind(&schema, "SELECT id FROM plain, plain").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_AMBIGUOUS_COLUMN)
  );
  let err = bind(&schema, "SELECT no_such_func(id) FROM plain").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_UNDEFINED_FUNCTION)
  );
  Ok(())
}

#[test]
fn row_security_is_applied_unless_bypassed() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE docs (id int8 NOT NULL, tenant text NOT NULL);\
     CREATE POLICY docs_read ON docs USING (id > 0);\
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;",
  )?;
  // Non-owner role is subject to RLS when ENABLE ROW LEVEL SECURITY is set.
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    "SELECT id FROM docs",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert!(scan.filter.is_some());

  // Table owner bypasses RLS unless FORCE ROW LEVEL SECURITY is enabled.
  let owner_plan = bind(&schema, "SELECT id FROM docs")?;
  let owner_scan = find_scan(&owner_plan, owner_plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert!(owner_scan.filter.is_none());

  let forced = SchemaSnapshot::from_ddl(
    "CREATE TABLE docs (id int8 NOT NULL, tenant text NOT NULL);\
     CREATE POLICY docs_read ON docs USING (id > 0);\
     ALTER TABLE docs ENABLE ROW LEVEL SECURITY;\
     ALTER TABLE docs FORCE ROW LEVEL SECURITY;",
  )?;
  let forced_plan = bind(&forced, "SELECT id FROM docs")?;
  let forced_scan = find_scan(&forced_plan, forced_plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert!(forced_scan.filter.is_some());

  let mut bypass = RoleContext::role(RoleId::new(2));
  bypass.bypass_rls = true;
  let bypass_plan = bind_sql(&forced, ctx(), bypass, "SELECT id FROM docs")?;
  let bypass_scan = find_scan(&bypass_plan, bypass_plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert!(bypass_scan.filter.is_none());

  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::superuser(RoleId::new(1)),
    "SELECT id FROM docs",
  )?;
  let scan = find_scan(&plan, plan.root()).ok_or(Error::UndefinedTable {
    name: String::from("scan"),
  })?;
  assert!(scan.filter.is_none());
  Ok(())
}

#[test]
fn recursive_cte_and_lateral_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
     SELECT n FROM r",
  )?;
  assert_eq!(plan.output_li().len(), 1);

  let plan = bind(
    &schema,
    "SELECT p.id, x.id FROM plain p, LATERAL (SELECT id FROM plain q WHERE q.id = p.id) x",
  )?;
  assert_eq!(plan.output_li().len(), 2);
  Ok(())
}

#[test]
fn window_frames_and_aggregates_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "SELECT id, row_number() OVER (PARTITION BY name ORDER BY id \
       ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM plain",
  )?;
  assert_eq!(plan.output_li().len(), 2);
  assert!(find_window(&plan, plan.root()).is_some());
  Ok(())
}

#[test]
fn on_conflict_returning_and_merge_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO plain (id, name) VALUES (1, 'a') \
     ON CONFLICT (id) DO UPDATE SET name = excluded.name RETURNING id",
  )?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Insert(_))));

  let plan = bind(
    &schema,
    "MERGE INTO plain p USING (SELECT 1 AS id) s ON p.id = s.id \
     WHEN MATCHED THEN UPDATE SET name = 'x' \
     WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, 'y')",
  )?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Merge(_))));
  Ok(())
}

#[test]
fn on_conflict_select_pg19_binds() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO plain (id, name) VALUES (1, 'a') \
     ON CONFLICT (id) DO SELECT FOR UPDATE WHERE plain.id > 0 \
     RETURNING WITH (OLD AS old, NEW AS new) old.id, new.name",
  )?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::Unsupported("expected INSERT"));
  };
  let conflict = insert
    .on_conflict
    .as_ref()
    .ok_or(Error::Unsupported("missing conflict"))?;
  assert!(matches!(
    conflict.action,
    ConflictAction::Select {
      lock_mode: Some(LockStrength::Update),
      ..
    }
  ));
  assert!(conflict.required_priv.contains(PrivFlag::UPDATE));
  let old_new = insert
    .returning_old_new
    .as_ref()
    .ok_or(Error::Unsupported("missing RETURNING aliases"))?;
  assert_eq!(old_new.old_alias, "old");
  assert_eq!(old_new.new_alias, "new");
  assert_eq!(plan.output_li().len(), 2);

  let sql = "INSERT INTO plain (id) VALUES (1) \
             ON CONFLICT (id) DO SELECT RETURNING excluded.id";
  let error = bind(&schema, sql).expect_err(sql);
  assert!(matches!(error, Error::ExcludedInReturning));
  let diag = error.to_diag();
  assert_eq!(diag.sqlstate, "42P01");
  assert!(diag.detail.is_some(), "excluded detail must be present");

  let sql = "INSERT INTO plain (id, name) VALUES (1, 'a') \
             ON CONFLICT (name) DO SELECT RETURNING *";
  assert_eq!(bind(&schema, sql).expect_err(sql).sqlstate(), "42P10");

  let sql = "INSERT INTO plain (id, name) VALUES (1, 'a') \
             ON CONFLICT (name) DO NOTHING";
  assert_eq!(bind(&schema, sql).expect_err(sql).sqlstate(), "42P10");

  // Expression arbiters infer expression indexes instead of dropping them.
  let sql = "INSERT INTO plain (id, name) VALUES (1, 'a') \
             ON CONFLICT (lower(name)) DO UPDATE SET name = excluded.name";
  let result = bind(&schema, sql);
  assert!(result.is_ok(), "{sql}: {:?}", result.err());

  for sql in [
    "INSERT INTO plain (id) VALUES (1) ON CONFLICT (id) DO SELECT RETURNING excluded.*",
    "INSERT INTO plain (id) VALUES (1) ON CONFLICT (id) DO SELECT RETURNING excluded",
  ] {
    let error = bind(&schema, sql).expect_err(sql);
    assert!(matches!(error, Error::ExcludedInReturning), "{sql}");
  }

  let plan = bind(
    &schema,
    "INSERT INTO idt (v) VALUES (1) ON CONFLICT (v) DO NOTHING",
  )?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::Unsupported("expected INSERT"));
  };
  assert_eq!(insert.deferred_auto_id_li.len(), 1);
  assert_eq!(insert.deferred_auto_id_li[0].col_id, ColId::new(1));
  Ok(())
}

#[test]
fn returning_allows_excluded_column_without_conflict() {
  let schema = schema().expect("schema");
  for sql in [
    "INSERT INTO excl (excluded) VALUES (1) RETURNING excluded",
    "UPDATE excl SET excluded = excluded + 1 RETURNING excluded",
    "DELETE FROM excl WHERE excluded = 1 RETURNING excluded",
  ] {
    let plan = bind(&schema, sql);
    assert!(plan.is_ok(), "{sql}: {:?}", plan.err());
    assert_eq!(plan.expect("plan").output_li().len(), 1, "{sql}");
  }
}

#[test]
fn returning_excluded_relation_with_conflict_binds() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO excluded (key, data) VALUES (1, 1) \
     ON CONFLICT (key) DO UPDATE SET data = 3 RETURNING excluded.*",
  )?;
  assert_eq!(plan.output_li().len(), 2);
  Ok(())
}

#[test]
fn returning_subquery_owns_excluded_namespace() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO plain (id) VALUES (1) ON CONFLICT (id) DO SELECT \
     RETURNING (SELECT excluded.data FROM excluded)",
  )?;
  assert_eq!(plan.output_li().len(), 1);

  let sql = "INSERT INTO plain (id) VALUES (1) ON CONFLICT (id) DO SELECT RETURNING excluded.id";
  let error = bind(&schema, sql).expect_err(sql);
  assert!(matches!(error, Error::ExcludedInReturning), "{sql}");
  assert_eq!(error.to_diag().sqlstate, "42P01");
  Ok(())
}

#[test]
fn default_values_defers_identity_column() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "INSERT INTO idt DEFAULT VALUES ON CONFLICT (v) DO NOTHING",
  )?;
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return Err(Error::Unsupported("expected INSERT"));
  };
  assert_eq!(insert.deferred_auto_id_li.len(), 1);
  assert_eq!(insert.deferred_auto_id_li[0].col_id, ColId::new(1));
  Ok(())
}

#[test]
fn copy_and_ddl_and_explain_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "COPY plain (id, name) FROM STDIN")?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Copy(_))));
  let plan = bind(&schema, "CREATE TENANT acme")?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Ddl(_))));
  let plan = bind(&schema, "CREATE PUBLICATION pub FOR TABLE plain")?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Ddl(_))));
  let plan = bind(
    &schema,
    "CREATE SUBSCRIPTION sub CONNECTION 'host=x' PUBLICATION pub",
  )?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Ddl(_))));
  let plan = bind(&schema, "EXPLAIN (ANALYZE true) SELECT id FROM plain")?;
  assert!(matches!(plan.node(plan.root()), Some(PlanNode::Explain(_))));
  Ok(())
}

#[test]
fn table_function_with_ordinality_binds() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT * FROM unnest('a') WITH ORDINALITY")?;
  assert!(plan.output_li().len() >= 2);
  Ok(())
}

#[test]
fn casts_to_regclass_and_vector_operators_bind() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT CAST('plain' AS regclass)")?;
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Regclass);
  let plan = bind(&schema, "SELECT id FROM vec ORDER BY emb <-> $1")?;
  assert_eq!(plan.output_li().len(), 1);
  Ok(())
}

#[test]
fn type_mismatch_uses_datatype_sqlstate() -> Result<(), Error> {
  let schema = schema()?;
  let err = bind(&schema, "SELECT id + name FROM plain").err();
  assert_eq!(
    err.map(|error| error.sqlstate()),
    Some(SQLSTATE_DATATYPE_MISMATCH)
  );
  Ok(())
}

#[test]
fn merge_uses_source_alias_and_casts_insert_values() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE m (id int8 PRIMARY KEY, v int8);")?;
  let plan = bind(
    &schema,
    "MERGE INTO m p USING (SELECT 7 AS id) s ON p.id = s.id \
     WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, 3)",
  )?;
  let Some(PlanNode::Merge(merge)) = plan.node(plan.root()) else {
    return Err(Error::Internal("expected MERGE"));
  };
  let when = plan
    .as_ref()
    .merge_when_li
    .first()
    .ok_or(Error::InvalidPlan("missing MERGE clause"))?;
  let MergeActionPlan::Insert { value_li, .. } = &when.action else {
    return Err(Error::InvalidPlan("expected MERGE INSERT"));
  };
  assert_eq!(value_li.end - value_li.start, 2);
  for index in value_li.start..value_li.end {
    let expr = *plan
      .as_ref()
      .expr_ref_li
      .get(index as usize)
      .ok_or(Error::InvalidPlan("missing MERGE value"))?;
    assert_eq!(plan.expr_ty(expr).sql_type, SqlType::Int8);
  }
  assert_eq!(merge.table_id, TableId::new(1));
  Ok(())
}

#[test]
fn table_snapshot_supports_mode_a_helpers() -> Result<(), Error> {
  let snapshot = mode_a_schema()?;
  let table: &TableSnapshot =
    snapshot
      .table_by_name(SchemaId::new(1), "shared")
      .ok_or(Error::UndefinedTable {
        name: String::from("shared"),
      })?;
  assert_eq!(table.scope_id(), Some(ScopeId::new(7)));
  assert_eq!(table.active_col_li().count(), 2);
  Ok(())
}

#[test]
fn three_part_name_validates_database_before_system_schema() -> Result<(), Error> {
  let schema = schema()?;
  let ctx = ctx().with_cross_db(true);
  let error = bind_with(&schema, ctx, "SELECT * FROM missing.pg_catalog.pg_class")
    .expect_err("unknown database");
  assert_eq!(error.sqlstate(), SQLSTATE_UNDEFINED_DATABASE);

  let error = bind(&schema, "SELECT * FROM missing.pg_catalog.pg_class")
    .expect_err("cross-database read denied");
  assert_eq!(error.sqlstate(), SQLSTATE_FEATURE_NOT_SUPPORTED);
  Ok(())
}

#[test]
fn returning_without_with_does_not_expose_old_or_new() -> Result<(), Error> {
  let schema = schema()?;
  assert!(
    bind(&schema, "UPDATE plain SET name = 'b' RETURNING old.name").is_err(),
    "`old` only exists under RETURNING WITH (OLD AS ...)"
  );
  assert!(
    bind(
      &schema,
      "INSERT INTO plain (id, name) VALUES (1, 'a') RETURNING new.name"
    )
    .is_err(),
    "`new` only exists under RETURNING WITH (NEW AS ...)"
  );
  let plan = bind(
    &schema,
    "UPDATE plain SET name = 'b' RETURNING WITH (OLD AS o, NEW AS n) o.name, n.name",
  )?;
  assert_eq!(plan.output_li().len(), 2);
  Ok(())
}

#[test]
fn merge_applies_row_security_using_and_check() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE secured (id int8, name text);\
     CREATE TABLE plain (id int8, name text);\
     CREATE POLICY secured_rw ON secured USING (id > 0) WITH CHECK (id > 0);\
     ALTER TABLE secured ENABLE ROW LEVEL SECURITY;",
  )?;
  let plan = bind_sql(
    &schema,
    ctx(),
    RoleContext::role(RoleId::new(2)),
    "MERGE INTO secured t USING plain s ON t.id = s.id \
     WHEN MATCHED THEN UPDATE SET name = s.name \
     WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, s.name)",
  )?;
  let Some(PlanNode::Merge(merge)) = plan.node(plan.root()) else {
    return Err(Error::InvalidPlan("expected MERGE"));
  };
  assert!(
    merge.using_filter.is_some(),
    "MERGE must filter target rows through the policy USING predicate"
  );
  let mut check_cnt = 0;
  for index in merge.when_li.start..merge.when_li.end {
    let when = plan
      .as_ref()
      .merge_when_li
      .get(index as usize)
      .ok_or(Error::InvalidPlan("missing MERGE clause"))?;
    if when.check.is_some() {
      check_cnt += 1;
    }
  }
  assert_eq!(check_cnt, 2, "UPDATE and INSERT both carry WITH CHECK");
  Ok(())
}

#[test]
fn window_over_aggregate_uses_post_aggregate_width() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(
    &schema,
    "SELECT id, count(*) OVER () FROM plain GROUP BY id",
  )?;
  let window = find_window(&plan, plan.root()).ok_or(Error::InvalidPlan("missing window"))?;
  assert_eq!(
    window.input_col_len, 1,
    "only the grouping column feeds the window"
  );
  Ok(())
}

#[test]
fn row_locking_clause_is_preserved_for_base_tables() -> Result<(), Error> {
  let schema = schema()?;
  let plan = bind(&schema, "SELECT id FROM plain FOR UPDATE SKIP LOCKED")?;
  let lock = plan
    .as_ref()
    .lock_li
    .first()
    .ok_or(Error::InvalidPlan("missing row lock"))?;
  assert_eq!(lock.strength, LockStrength::Update);
  assert_eq!(lock.wait, LockWait::SkipLocked);
  assert!(matches!(plan.node(lock.plan), Some(PlanNode::Scan(_))));
  Ok(())
}

#[test]
fn not_null_columns_emit_first_class_constraints() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl("CREATE TABLE nn (a int8 NOT NULL, b int8);")?;
  let table = schema
    .table_by_name(SchemaId::new(1), "nn")
    .ok_or(Error::UndefinedTable {
      name: String::from("nn"),
    })?;
  let not_null_li: Vec<_> = table
    .meta
    .constraint_li
    .iter()
    .filter(|constraint| constraint.kind == ConstraintKind::NotNull)
    .collect();
  assert_eq!(not_null_li.len(), 1);
  assert_eq!(not_null_li[0].col_li, vec![ColId::new(1)]);
  Ok(())
}

#[test]
fn database_by_id_compares_the_logical_identifier() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl_for_db("CREATE TABLE x (id int8);", DatabaseId::new(7))?;
  assert!(schema.database_by_id(DatabaseId::new(7)).is_some());
  assert!(schema.database_by_id(DatabaseId::new(8)).is_none());
  Ok(())
}

//! Multi-database clamps and catalog row alignment.

use core::num::NonZeroU32;

use anydb_base::{
  AuthCredential, ColId, DatabaseId, EngineKind, OwnedDatum, RoleId, RoleScope, SchemaId, ScopeId,
  SqlType, TableId, TenantId, TierPolicy, TimeoutCeiling,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, DatabaseMeta, ReplicaIdentity, TableMeta,
};
use anydb_plan::{SchemaMeta, TableSnapshot, ViewColumn, ViewMeta};
use anydb_sysview::{
  INT4_ARRAY, Lookup, SessionAuth, SnapshotSource, SysContext, UsageBucket, UsageCounter,
  UsageSnapshot, VirtualSysTableScan, proc_by_name, proc_by_oid, relation, relation_in,
  type_by_name,
};
use anydb_tenant::TenantRole;
use hipstr::LocalHipStr;

#[path = "common/role_fixture.rs"]
mod role_fixture;

use role_fixture::role;

trait DatumExt {
  fn as_text(&self) -> Option<&str>;
}

impl DatumExt for OwnedDatum {
  fn as_text(&self) -> Option<&str> {
    match self {
      OwnedDatum::Text(value) => Some(value.as_str()),
      _ => None,
    }
  }
}

/// Whether one `text[]` cell contains `needle`.
fn array_contains(value: &OwnedDatum, needle: &str) -> bool {
  match value {
    OwnedDatum::Array(array) => {
      let view = array.as_ref();
      (0..view.len()).any(|index| view.get_str(index) == Some(needle))
    }
    _ => false,
  }
}

fn __numeric(value: &str) -> OwnedDatum {
  use anydb_base::SqlDecimal;
  OwnedDatum::Numeric(SqlDecimal::finite(value.parse().expect("numeric")))
}

fn hip(text: &str) -> LocalHipStr<'static> {
  LocalHipStr::from(text)
}

fn db_meta(id: u64, name: &str, owner: u64) -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: id as u32,
    db_id: DatabaseId::new(id),
    owner_role_id: RoleId::new(owner),
    name: hip(name),
    datlocale: hip("C"),
    datlocprovider: 'c',
    encoding: 6,
    collate: hip("C"),
    ctype: hip("C"),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
  }
}

fn schema_meta(db: u64, id: u64) -> SchemaMeta {
  SchemaMeta {
    schema_id: SchemaId::new(id),
    db_id: DatabaseId::new(db),
    name: hip("public"),
    owner_role_id: RoleId::new(1),
  }
}

fn table_meta(
  db: u64,
  table_id: u64,
  name: &str,
  column_li: Vec<ColumnMeta>,
  constraint_li: Vec<ConstraintMeta>,
) -> TableSnapshot {
  TableSnapshot::from_meta(TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(db),
    schema_id: SchemaId::new(db),
    table_id: TableId::new(table_id),
    name: hip(name),
    pg_oid: 16_400 + table_id as u32,
    phys_table_id: 1024 + table_id as i64,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li,
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  })
}

fn view_meta(db: u64, view_id: u32, name: &str) -> ViewMeta {
  ViewMeta {
    view_id,
    schema_id: SchemaId::new(db),
    name: hip(name),
    col_li: vec![ViewColumn {
      name: hip("id"),
      sql_type: SqlType::Int8,
      nullable: true,
    }],
  }
}

fn multi_db_source() -> SnapshotSource {
  let tenant = TenantId::new(1);
  SnapshotSource::new(
    tenant,
    vec![db_meta(1, "alpha", 7), db_meta(2, "beta", 8)],
    vec![schema_meta(1, 1), schema_meta(2, 2)],
    vec![
      table_meta(
        1,
        1,
        "orders",
        vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
        Vec::new(),
      ),
      table_meta(
        2,
        2,
        "customers",
        vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
        Vec::new(),
      ),
    ],
    vec![view_meta(1, 101, "v_alpha"), view_meta(2, 102, "v_beta")],
    Vec::new(),
  )
}

fn tenant_admin_ctx(source: &SnapshotSource) -> SysContext {
  let session = SessionAuth::database_scoped(
    TenantId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "tenant_a",
    "alice",
  )
  .with_scope(RoleScope::TenantAdmin);
  let now = 1_700_000_000;
  let _ = source;
  SysContext::new(session, now, 4242)
}

/// `pg_authid` is readable only with superuser authority.
fn superuser_ctx(source: &SnapshotSource) -> SysContext {
  let session = SessionAuth::database_scoped(
    TenantId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "tenant_a",
    "alice",
  )
  .with_scope(RoleScope::ClusterSuperuser)
  .with_superuser(true);
  let _ = source;
  SysContext::new(session, 1_700_000_000, 4242)
}

fn row_li_for(
  schema: &str,
  name: &str,
  source: &SnapshotSource,
  ctx: &SysContext,
) -> Vec<Vec<OwnedDatum>> {
  let spec = relation_in(schema, name).expect("relation");
  VirtualSysTableScan::new(spec, source, ctx, Lookup::none()).collect()
}

fn column(schema: &str, name: &str, column: &str) -> usize {
  relation_in(schema, name)
    .and_then(|spec| spec.column_index(column))
    .expect("column")
}

#[test]
fn tenant_admin_enumerates_every_visible_database() {
  let source = multi_db_source();
  let ctx = tenant_admin_ctx(&source);
  let view_li = row_li_for("pg_catalog", "pg_views", &source, &ctx);
  assert_eq!(view_li.len(), 2);
  let name = column("pg_catalog", "pg_views", "viewname");
  assert_eq!(view_li[0][name].as_text(), Some("v_alpha"));
  assert_eq!(view_li[1][name].as_text(), Some("v_beta"));
}

#[test]
fn information_schema_is_clamped_to_the_session_database() {
  let source = multi_db_source();
  let ctx = tenant_admin_ctx(&source);
  let table_li = row_li_for("information_schema", "tables", &source, &ctx);
  assert_eq!(
    table_li.len(),
    2,
    "base table and view of the session database"
  );
  let name_li: Vec<&str> = table_li
    .iter()
    .filter_map(|row| row[column("information_schema", "tables", "table_name")].as_text())
    .collect();
  assert!(name_li.contains(&"orders"));
  assert!(name_li.contains(&"v_alpha"));
  assert!(!name_li.contains(&"v_beta"));
}

#[test]
fn tenant_usage_aggregates_databases_of_one_tenant() {
  let source = multi_db_source();
  let now = 1_700_000_000;
  let mut ctx = tenant_admin_ctx(&source);
  ctx.usage = UsageSnapshot {
    current_li: vec![
      UsageCounter {
        tenant_id: TenantId::new(1),
        db_id: DatabaseId::new(1),
        storage_byte: 1_000_000,
        index_byte: 2_000,
        storage_byte_sec: 500,
        cpu_ms: 3_600_000.0,
        last_rollup_ts: now - 10,
        query_cnt: 5,
        ..UsageCounter::default()
      },
      UsageCounter {
        tenant_id: TenantId::new(1),
        db_id: DatabaseId::new(2),
        storage_byte: 2_000_000,
        index_byte: 4_000,
        storage_byte_sec: 700,
        cpu_ms: 1_800_000.0,
        last_rollup_ts: now - 10,
        query_cnt: 7,
        ..UsageCounter::default()
      },
    ],
    ..UsageSnapshot::default()
  };
  let row_li = row_li_for("pg_catalog", "pg_stat_tenant_usage", &source, &ctx);
  assert_eq!(row_li.len(), 1, "one row per tenant");
  let row = &row_li[0];
  assert_eq!(
    row[column("pg_catalog", "pg_stat_tenant_usage", "db_cnt")],
    OwnedDatum::Int8(2)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_tenant_usage", "table_cnt")],
    OwnedDatum::Int8(2)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_tenant_usage", "tenant_name")].as_text(),
    Some("tenant_a")
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_tenant_usage", "storage_bytes")],
    OwnedDatum::Int8(3_000_000)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_stat_tenant_usage", "query_cnt")],
    OwnedDatum::Int8(12)
  );
}

#[test]
fn database_usage_and_stat_database_use_own_database_name() {
  let source = multi_db_source();
  let ctx = tenant_admin_ctx(&source);
  let usage = row_li_for("pg_catalog", "pg_stat_database_usage", &source, &ctx);
  assert_eq!(usage.len(), 2);
  let name = column("pg_catalog", "pg_stat_database_usage", "db_name");
  assert_eq!(usage[0][name].as_text(), Some("alpha"));
  assert_eq!(usage[1][name].as_text(), Some("beta"));

  let stat = row_li_for("pg_catalog", "pg_stat_database", &source, &ctx);
  assert_eq!(stat.len(), 2);
  let datname = column("pg_catalog", "pg_stat_database", "datname");
  assert_eq!(stat[0][datname].as_text(), Some("alpha"));
  assert_eq!(stat[1][datname].as_text(), Some("beta"));
}

#[test]
fn hourly_and_daily_view_stream_every_visible_bucket() {
  let source = multi_db_source();
  let now: i64 = 1_700_000_000;
  let day = now.div_euclid(86_400) * 86_400;
  let mut ctx = tenant_admin_ctx(&source);
  ctx.usage = UsageSnapshot {
    bucket_li: vec![
      UsageBucket {
        tenant_id: TenantId::new(1),
        db_id: DatabaseId::new(1),
        bucket_start: day,
        storage_byte_sec: 11,
        cpu_ms: 1.0,
        ..UsageBucket::default()
      },
      UsageBucket {
        tenant_id: TenantId::new(1),
        db_id: DatabaseId::new(1),
        bucket_start: day + 3_600,
        storage_byte_sec: 12,
        cpu_ms: 2.0,
        ..UsageBucket::default()
      },
      UsageBucket {
        tenant_id: TenantId::new(1),
        db_id: DatabaseId::new(2),
        bucket_start: day,
        storage_byte_sec: 21,
        cpu_ms: 3.0,
        ..UsageBucket::default()
      },
      UsageBucket {
        tenant_id: TenantId::new(1),
        db_id: DatabaseId::new(2),
        bucket_start: day + 3_600,
        storage_byte_sec: 22,
        cpu_ms: 4.0,
        ..UsageBucket::default()
      },
    ],
    ..UsageSnapshot::default()
  };
  let hourly = row_li_for("pg_catalog", "pg_billing_usage_hourly", &source, &ctx);
  assert_eq!(hourly.len(), 4, "all hourly buckets, not just the first");
  let daily = row_li_for("pg_catalog", "pg_billing_usage_daily", &source, &ctx);
  assert_eq!(daily.len(), 2, "one daily aggregate per database");
  let byte_sec = column("pg_catalog", "pg_billing_usage_daily", "storage_byte_sec");
  assert_eq!(daily[0][byte_sec], __numeric("23"));
  assert_eq!(daily[1][byte_sec], __numeric("43"));
}

#[test]
fn current_view_uses_lazy_carry_forward_byte_seconds() {
  let source = multi_db_source();
  let now = 1_700_000_000;
  let mut ctx = tenant_admin_ctx(&source);
  ctx.usage = UsageSnapshot {
    current_li: vec![UsageCounter {
      tenant_id: TenantId::new(1),
      db_id: DatabaseId::new(1),
      storage_byte: 1_000_000,
      storage_byte_sec: 500,
      last_rollup_ts: now - 10,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  let row_li = row_li_for("pg_catalog", "pg_billing_current", &source, &ctx);
  let gb_month = column("pg_catalog", "pg_billing_current", "storage_gb_month");
  let expected = (500_u128 + 1_000_000_u128 * 10) as f64 / 2_592_000_000_000_000.0;
  let OwnedDatum::Float8(actual) = row_li[0][gb_month] else {
    panic!("expected float");
  };
  assert!((actual - expected).abs() < 1e-18, "{actual} vs {expected}");
}

fn constraint(name: &str, kind: ConstraintKind, col_li: Vec<ColId>) -> ConstraintMeta {
  ConstraintMeta {
    name: hip(name),
    pg_oid: NonZeroU32::MIN,
    kind,
    conenforced: true,
    conperiod: false,
    col_li,
    expr_raw: Some(Vec::from(&b"id > 0"[..])),
  }
}

#[test]
fn check_and_key_column_usage_skip_non_matching_constraint() {
  let table = table_meta(
    1,
    9,
    "t",
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    vec![
      constraint("t_unique", ConstraintKind::Unique, Vec::new()),
      constraint("t_check", ConstraintKind::Check, Vec::new()),
    ],
  );
  let source = SnapshotSource::new(
    TenantId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = tenant_admin_ctx(&source);
  let check_li = row_li_for("information_schema", "check_constraints", &source, &ctx);
  assert_eq!(
    check_li.len(),
    1,
    "the later check constraint must be reached"
  );
  let name = column("information_schema", "check_constraints", "constraint_name");
  assert_eq!(check_li[0][name].as_text(), Some("t_check"));

  let table = table_meta(
    1,
    10,
    "u",
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    vec![
      constraint("u_unique", ConstraintKind::Unique, Vec::new()),
      constraint("u_pkey", ConstraintKind::PrimaryKey, vec![ColId::new(1)]),
    ],
  );
  let source = SnapshotSource::new(
    TenantId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = tenant_admin_ctx(&source);
  let usage_li = row_li_for("information_schema", "key_column_usage", &source, &ctx);
  assert_eq!(
    usage_li.len(),
    1,
    "the later key constraint must be reached"
  );
}

#[test]
fn pg_class_user_relation_is_not_shared() {
  let mut table = table_meta(
    1,
    11,
    "t",
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    Vec::new(),
  );
  table.meta.scope_id = Some(ScopeId::new(3));
  let source = SnapshotSource::new(
    TenantId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = tenant_admin_ctx(&source);
  let row_li = row_li_for("pg_catalog", "pg_class", &source, &ctx);
  let shared = column("pg_catalog", "pg_class", "relisshared");
  assert_eq!(row_li[0][shared], OwnedDatum::Bool(false));
}

#[test]
fn attribute_and_attrdef_row_align_attnum_and_adbin() {
  let mut name_col = ColumnMeta::new(ColId::new(1), "name", SqlType::Text);
  name_col.default_val = Some(OwnedDatum::Int4(1));
  let table = table_meta(1, 12, "t", vec![name_col], Vec::new());
  let source = SnapshotSource::new(
    TenantId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = tenant_admin_ctx(&source);
  let attr = row_li_for("pg_catalog", "pg_attribute", &source, &ctx);
  assert_eq!(
    attr[0][column("pg_catalog", "pg_attribute", "attlen")],
    OwnedDatum::Int2(-1)
  );
  assert_eq!(
    attr[0][column("pg_catalog", "pg_attribute", "attnum")],
    OwnedDatum::Int2(1)
  );

  let attrdef = row_li_for("pg_catalog", "pg_attrdef", &source, &ctx);
  assert_eq!(attrdef.len(), 1);
  let adbin = column("pg_catalog", "pg_attrdef", "adbin");
  assert!(!attrdef[0][adbin].is_null());
}

#[test]
fn information_schema_columns_dtd_identifier_is_one_based() {
  let table = table_meta(
    1,
    13,
    "t",
    vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    Vec::new(),
  );
  let source = SnapshotSource::new(
    TenantId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = tenant_admin_ctx(&source);
  let row_li = row_li_for("information_schema", "columns", &source, &ctx);
  let dtd = column("information_schema", "columns", "dtd_identifier");
  assert_eq!(row_li[0][dtd].as_text(), Some("1"));
  assert_eq!(row_li[1][dtd].as_text(), Some("2"));
}

#[test]
fn database_row_uses_catalog_owner() {
  let source = multi_db_source().with_role_li(vec![role(7, 7, "owner7"), role(8, 8, "owner8")]);
  let ctx = tenant_admin_ctx(&source);
  let row_li = row_li_for("pg_catalog", "pg_database", &source, &ctx);
  let datdba = column("pg_catalog", "pg_database", "datdba");
  assert_eq!(row_li[0][datdba], OwnedDatum::Oid(7));
  assert_eq!(row_li[1][datdba], OwnedDatum::Oid(8));
}

#[test]
fn dictionary_lookup_cover_set_returning_function() {
  assert!(proc_by_name("pg_relation_filenode").is_some());
  assert!(proc_by_name("pg_get_serial_sequence").is_some());
  assert!(proc_by_name("pg_get_statisticsobjdef").is_some());
  assert!(proc_by_name("pg_indexes_size").is_some());
  for name in ["bool", "text", "vector", "_int4", "_regcollation"] {
    assert_eq!(
      type_by_name(name).map(|row| row.name),
      Some(name),
      "type map index for {name}"
    );
  }
  // Array-returning functions are not set-returning in PostgreSQL.
  let row = proc_by_oid(11_059).expect("pg_blocking_pids");
  assert!(!row.retset());
  assert_eq!(row.rettype, INT4_ARRAY);
  let row = proc_by_oid(11_004).expect("current_schemas");
  assert!(!row.retset());
}

#[test]
fn role_relations_expose_the_session_role() {
  let source = multi_db_source().with_role_li(vec![role(10, 1_010, "alice")]);
  let ctx = superuser_ctx(&source);
  let role_li = row_li_for("pg_catalog", "pg_roles", &source, &ctx);
  assert_eq!(role_li.len(), 1);
  assert_eq!(
    role_li[0][column("pg_catalog", "pg_roles", "rolname")].as_text(),
    Some("alice")
  );
  let user_li = row_li_for("pg_catalog", "pg_user", &source, &ctx);
  assert_eq!(user_li.len(), 1);
  assert_eq!(
    user_li[0][column("pg_catalog", "pg_user", "usename")].as_text(),
    Some("alice")
  );
  assert_eq!(
    row_li_for("pg_catalog", "pg_authid", &source, &ctx).len(),
    1
  );
  assert!(row_li_for("pg_catalog", "pg_auth_members", &source, &ctx).is_empty());
}

#[test]
fn pg_constraint_convalidated_and_conenforced_are_independent() {
  let mut check = constraint("t_check", ConstraintKind::Check, Vec::new());
  check.conenforced = false;
  let table = table_meta(
    1,
    14,
    "t",
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    vec![check],
  );
  let source = SnapshotSource::new(
    TenantId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = tenant_admin_ctx(&source);
  let row_li = row_li_for("pg_catalog", "pg_constraint", &source, &ctx);
  assert_eq!(
    row_li[0][column("pg_catalog", "pg_constraint", "convalidated")],
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    row_li[0][column("pg_catalog", "pg_constraint", "conenforced")],
    OwnedDatum::Bool(false)
  );
}

#[test]
fn role_metadata_drives_pg_roles_and_db_role_setting() {
  let tenant = TenantId::new(1);
  let mut db = db_meta(1, "alpha", 7);
  db.timeout_ceiling = TimeoutCeiling {
    statement_ms: 4_000,
    lock_ms: 500,
    ..TimeoutCeiling::default()
  };
  db.max_conn = 20;
  let source = SnapshotSource::new(
    tenant,
    vec![db],
    vec![schema_meta(1, 1)],
    Vec::new(),
    Vec::new(),
    Vec::new(),
  )
  .with_role_li(vec![
    TenantRole {
      role_id: RoleId::new(10),
      tenant_id: tenant,
      pg_oid: 1_010,
      name: "alice".into(),
      scope: RoleScope::TenantAdmin,
      allowed_db_id: None,
      can_login: true,
      can_create_db: true,
      can_create_role: true,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      engine: EngineKind::Pg,
      credential: AuthCredential::None,
      timeout_ceiling: TimeoutCeiling {
        statement_ms: 2_000,
        ..TimeoutCeiling::default()
      },
    },
    TenantRole {
      role_id: RoleId::new(11),
      tenant_id: tenant,
      pg_oid: 1_011,
      name: "bob".into(),
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: Some(DatabaseId::new(1)),
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: true,
      can_replicate: false,
      conn_limit: 5,
      valid_until_us: None,
      engine: EngineKind::Pg,
      credential: AuthCredential::None,
      timeout_ceiling: TimeoutCeiling::default(),
    },
  ]);
  let ctx = superuser_ctx(&source);

  // Both tenant-scoped roles appear, with their attributes and connection cap.
  let role_li = row_li_for("pg_catalog", "pg_roles", &source, &ctx);
  assert_eq!(role_li.len(), 2);
  assert_eq!(
    role_li[0][column("pg_catalog", "pg_roles", "rolname")].as_text(),
    Some("alice")
  );
  assert_eq!(
    role_li[0][column("pg_catalog", "pg_roles", "rolsuper")],
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    role_li[1][column("pg_catalog", "pg_roles", "rolconnlimit")],
    OwnedDatum::Int4(5)
  );
  assert_eq!(
    role_li[1][column("pg_catalog", "pg_roles", "rolbypassrls")],
    OwnedDatum::Bool(true)
  );
  assert_eq!(row_li_for("pg_catalog", "pg_user", &source, &ctx).len(), 2);
  assert_eq!(
    row_li_for("pg_catalog", "pg_authid", &source, &ctx).len(),
    2
  );

  // `pg_database.datconnlimit` reflects the database connection cap.
  let db_li = row_li_for("pg_catalog", "pg_database", &source, &ctx);
  assert_eq!(
    db_li[0][column("pg_catalog", "pg_database", "datconnlimit")],
    OwnedDatum::Int4(20)
  );

  // The database ceiling and both role ceilings project into settings rows.
  let setting_li = row_li_for("pg_catalog", "pg_db_role_setting", &source, &ctx);
  assert_eq!(setting_li.len(), 2);
  let setdatabase = column("pg_catalog", "pg_db_role_setting", "setdatabase");
  let setrole = column("pg_catalog", "pg_db_role_setting", "setrole");
  let setconfig = column("pg_catalog", "pg_db_role_setting", "setconfig");
  assert!(setting_li.iter().any(|row| {
    row[setdatabase] == OwnedDatum::Oid(1)
      && row[setrole] == OwnedDatum::Oid(0)
      && array_contains(&row[setconfig], "statement_timeout=4000")
  }));
  assert!(setting_li.iter().any(|row| {
    row[setdatabase] == OwnedDatum::Oid(0)
      && row[setrole] == OwnedDatum::Oid(1_010)
      && array_contains(&row[setconfig], "statement_timeout=2000")
  }));
}

#[test]
fn role_oid_lookup_misses_do_not_fabricate_rows() {
  let tenant = TenantId::new(1);
  let source = multi_db_source().with_role_li(vec![TenantRole {
    role_id: RoleId::new(10),
    tenant_id: tenant,
    pg_oid: 1_010,
    name: "alice".into(),
    scope: RoleScope::TenantAdmin,
    allowed_db_id: None,
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    engine: EngineKind::Pg,
    credential: AuthCredential::None,
    timeout_ceiling: TimeoutCeiling::default(),
  }]);
  let ctx = tenant_admin_ctx(&source);
  let spec = relation("pg_roles").expect("pg_roles");

  // Metadata exists, so an unknown OID yields no row instead of the session
  // role using its role id as a fabricated OID.
  assert!(
    VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(9_999))
      .collect()
      .is_empty()
  );
  let row_li = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(1_010)).collect();
  assert_eq!(row_li.len(), 1);
  assert_eq!(
    row_li[0][column("pg_catalog", "pg_roles", "rolname")].as_text(),
    Some("alice")
  );
}

#[test]
fn pg_proc_exposes_set_returning_and_array_return_type() {
  let source = multi_db_source();
  let ctx = tenant_admin_ctx(&source);
  let spec = relation("pg_proc").expect("pg_proc");

  // `pg_blocking_pids` returns `int4[]` but is not set-returning.
  let row_li = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(11_059)).collect();
  assert_eq!(row_li.len(), 1);
  let row = &row_li[0];
  assert_eq!(
    row[column("pg_catalog", "pg_proc", "proretset")],
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_proc", "prorettype")],
    OwnedDatum::Oid(1_007)
  );

  // A genuine set-returning function still reports `proretset = true`.
  let row_li = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(11_067)).collect();
  assert_eq!(row_li.len(), 1);
  assert_eq!(
    row_li[0][column("pg_catalog", "pg_proc", "proretset")],
    OwnedDatum::Bool(true)
  );
}

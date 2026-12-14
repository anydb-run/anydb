use anydb_base::{DatabaseId, PrivFlag, RoleId, SchemaId, TenantId};
use anydb_mariadb_sysview::{
  BILLING_VIEW_BEGIN, BILLING_VIEW_END, CHARSET_SPEC_LI, COLLATION_SPEC_LI, DictCatalog,
  DictProgram, DictProgramKind, DictSession, DictValue, ENGINE_SPEC_LI, Error, MariaDbSysView,
  SYSTEM_SCHEMA_ID, canonical_view, relation_by_id,
};

#[test]
fn system_view_bounds_come_from_the_shared_dialect() {
  assert_eq!(BILLING_VIEW_BEGIN, anydb_sql_dialect::BILLING_VIEW_BEGIN);
  assert_eq!(BILLING_VIEW_END, anydb_sql_dialect::BILLING_VIEW_END);
  assert_eq!(
    MariaDbSysView::is_readonly_system_id(anydb_sql_dialect::SYSTEM_ID_BEGIN),
    anydb_sql_dialect::is_readonly_system_id(anydb_sql_dialect::SYSTEM_ID_BEGIN)
  );
}

#[test]
fn system_schemas_are_classified_case_insensitively() {
  for schema in ["information_schema", "mysql", "performance_schema"] {
    assert!(MariaDbSysView::is_system_schema(schema));
  }
  assert!(MariaDbSysView::is_system_relation(
    "information_schema",
    "tables"
  ));
  assert!(MariaDbSysView::is_system_relation("mysql", "user"));
  assert!(MariaDbSysView::is_system_relation(
    "performance_schema",
    "threads"
  ));
  // A relation name from another system schema is not reserved inside this
  // one; the pair has to exist in the named schema.
  assert!(!MariaDbSysView::is_system_relation("mysql", "tables"));
  assert!(!MariaDbSysView::is_system_relation(
    "information_schema",
    "user"
  ));
  assert!(!MariaDbSysView::is_system_schema("app"));
  assert_eq!(
    MariaDbSysView::system_schema_id(),
    SchemaId::new(SYSTEM_SCHEMA_ID)
  );
  assert_eq!(MariaDbSysView::system_schema_name(), "information_schema");
  assert_eq!(MariaDbSysView::implicit_system_schema(), None);
}

#[test]
fn database_usage_view_belongs_to_the_database_scope_range() {
  let view = relation_by_id(0x8800).expect("database usage view");
  assert_eq!(view.name, "anydb_database_usage");
  assert!(MariaDbSysView::is_billing_view(0x8800));
  assert!(!MariaDbSysView::is_tenant_scope_view(0x8800));
  assert!(MariaDbSysView::is_tenant_scope_view(BILLING_VIEW_BEGIN));
}

#[test]
fn billing_and_readonly_ranges_do_not_overlap() {
  assert!(MariaDbSysView::is_billing_view(BILLING_VIEW_BEGIN));
  assert!(!MariaDbSysView::is_billing_view(BILLING_VIEW_END + 1));
  assert!(MariaDbSysView::is_tenant_scope_view(BILLING_VIEW_BEGIN));
  assert!(!MariaDbSysView::is_tenant_scope_view(BILLING_VIEW_END));
  assert!(MariaDbSysView::is_readonly_system_id(1));
  assert!(!MariaDbSysView::is_readonly_system_id(0));
  assert!(!MariaDbSysView::is_typeof_fn("typeof"));
}

#[test]
fn canonical_view_resolves_known_names_only() {
  assert_eq!(canonical_view("TABLES").ok(), Some("tables"));
  assert!(matches!(
    canonical_view("missing"),
    Err(Error::UnknownView(name)) if name == "missing"
  ));
}

#[test]
fn charset_and_collation_registries_stay_consistent() {
  for charset in CHARSET_SPEC_LI {
    assert!(
      COLLATION_SPEC_LI
        .iter()
        .any(|coll| coll.charset == charset.name),
      "charset {} has no collation",
      charset.name
    );
    let default_coll = COLLATION_SPEC_LI
      .iter()
      .find(|coll| coll.name == charset.default_collation)
      .unwrap_or_else(|| {
        panic!(
          "charset {} missing default collation {}",
          charset.name, charset.default_collation
        )
      });
    assert_eq!(default_coll.charset, charset.name);
    assert!(default_coll.is_default);
  }
  let mut seen_name_li = Vec::new();
  let mut seen_id_li = Vec::new();
  for coll in COLLATION_SPEC_LI {
    assert!(
      !seen_name_li.contains(&coll.name),
      "duplicate collation {}",
      coll.name
    );
    seen_name_li.push(coll.name);
    assert!(
      !seen_id_li.contains(&coll.id),
      "duplicate collation id {}",
      coll.id
    );
    seen_id_li.push(coll.id);
    assert!(
      CHARSET_SPEC_LI
        .iter()
        .any(|charset| charset.name == coll.charset),
      "collation {} references unknown charset {}",
      coll.name,
      coll.charset
    );
  }
  assert!(ENGINE_SPEC_LI.iter().any(|engine| engine.name == "InnoDB"));
}

/// Builds one routine entry for the render probes below.
fn program(kind: DictProgramKind, db: &str, name: &str, raw: &str) -> DictProgram {
  DictProgram {
    tenant: 1,
    kind,
    db: db.to_owned(),
    name: name.to_owned(),
    raw: raw.to_owned(),
    table: String::new(),
    definer: String::from("alice@%"),
    created_ms: 1_700_000_123_456,
  }
}

/// Builds one trigger entry for the render probes below.
fn trigger(db: &str, name: &str, raw: &str, table: &str) -> DictProgram {
  DictProgram {
    tenant: 1,
    kind: DictProgramKind::Trigger,
    db: db.to_owned(),
    name: name.to_owned(),
    raw: raw.to_owned(),
    table: table.to_owned(),
    definer: String::from("alice@%"),
    created_ms: 1_700_000_123_456,
  }
}

/// Builds one administrative session over the `appdb` database.
fn session() -> DictSession<'static> {
  DictSession {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    db_name: "appdb",
    user: "alice",
    host: "127.0.0.1",
    role_id: RoleId::new(7),
    priv_flag: PrivFlag::NONE,
    is_admin: true,
    connection_id: 1,
    var_li: &[],
  }
}

/// Slices one rendered cell as text.
fn cell_text(row: &[DictValue], col: usize) -> String {
  row
    .get(col)
    .and_then(|value| match value {
      DictValue::Text(text) => Some(text.clone()),
      DictValue::Int(int) => Some(int.to_string()),
      DictValue::Uint(int) => Some(int.to_string()),
      DictValue::Bool(flag) => Some(u8::from(*flag).to_string()),
      DictValue::Null => None,
    })
    .unwrap_or_default()
}

#[test]
fn routine_body_and_return_scan_from_raw_text() {
  let procedure = program(
    DictProgramKind::Procedure,
    "appdb",
    "report",
    "CREATE PROCEDURE report(IN a INT, OUT b VARCHAR(20)) BEGIN SELECT a; END",
  );
  assert_eq!(procedure.body(), "BEGIN SELECT a; END");
  let param_li = procedure.param_li();
  assert_eq!(param_li.len(), 2);
  assert_eq!(param_li[0].mode, "IN");
  assert_eq!(param_li[0].name, "a");
  assert_eq!(param_li[0].data_type, "int");
  assert_eq!(param_li[0].dtd, "int");
  assert_eq!(param_li[1].mode, "OUT");
  assert_eq!(param_li[1].name, "b");
  assert_eq!(param_li[1].dtd, "varchar(20)");
  assert_eq!(param_li[1].char_len, Some(20));
  assert!(param_li[1].with_charset);
  assert_eq!(procedure.return_param(), None);

  let function = program(
    DictProgramKind::Function,
    "appdb",
    "scale",
    "CREATE FUNCTION scale(x DECIMAL(10,2)) RETURNS BIGINT UNSIGNED LANGUAGE SQL RETURN 0; END",
  );
  assert_eq!(
    function.return_param().map(|param| param.dtd),
    Some(String::from("bigint unsigned"))
  );
  assert_eq!(
    function
      .return_param()
      .and_then(|param| param.num_precision),
    Some(19)
  );
  let param_li = function.param_li();
  assert_eq!(param_li.len(), 1);
  assert_eq!(param_li[0].dtd, "decimal(10,2)");
  assert_eq!(param_li[0].num_precision, Some(10));
  assert_eq!(param_li[0].num_scale, Some(2));

  let definer_form = program(
    DictProgramKind::Procedure,
    "appdb",
    "wrapped",
    "CREATE DEFINER=`alice`@`host` PROCEDURE `wrapped`() BEGIN SELECT 1; END",
  );
  assert_eq!(definer_form.body(), "BEGIN SELECT 1; END");
  assert_eq!(definer_form.param_li().len(), 0);
}

#[test]
fn trigger_parts_scan_from_raw_text() {
  let entry = trigger(
    "appdb",
    "guard",
    "CREATE TRIGGER guard BEFORE INSERT ON appdb.trg FOR EACH ROW BEGIN SELECT 1; END",
    "appdb.trg",
  );
  assert_eq!(entry.event(), "INSERT");
  assert_eq!(entry.timing(), "BEFORE");
  assert_eq!(entry.body(), "BEGIN SELECT 1; END");
  assert_eq!(entry.table_name(), "trg");
  assert_eq!(entry.table_db(), "appdb");
  let bare = trigger(
    "appdb",
    "guard",
    "CREATE TRIGGER guard AFTER UPDATE ON trg FOR EACH ROW SET NEW.id = 1",
    "trg",
  );
  assert_eq!(bare.event(), "UPDATE");
  assert_eq!(bare.timing(), "AFTER");
  assert_eq!(bare.table_db(), "appdb");
}

#[test]
fn created_text_renders_datetime_and_legacy_stays_empty() {
  let entry = trigger(
    "appdb",
    "guard",
    "CREATE TRIGGER guard INSERT ON trg",
    "trg",
  );
  assert_eq!(entry.created_text(), "2023-11-14 22:15:23.456");
  let legacy = DictProgram {
    created_ms: 0,
    ..trigger(
      "appdb",
      "guard",
      "CREATE TRIGGER guard INSERT ON trg",
      "trg",
    )
  };
  assert_eq!(legacy.created_text(), "");
}

#[test]
fn routines_and_parameters_render_directory_rows() {
  let session = session();
  let program_li = [
    program(
      DictProgramKind::Procedure,
      "appdb",
      "report",
      "CREATE PROCEDURE report(IN a INT) BEGIN SELECT a; END",
    ),
    program(
      DictProgramKind::Function,
      "appdb",
      "doubler",
      "CREATE FUNCTION doubler(x INT) RETURNS INT BEGIN RETURN x * 2; END",
    ),
  ];
  let row_li = anydb_mariadb_sysview::relation("information_schema", "routines")
    .map(|view| view.col_li.len())
    .unwrap_or_default();
  assert_eq!(row_li, 23);
  let rendered = DictCatalog::new(&[], &[], &[], &[], &[], &program_li).row_li(
    "information_schema",
    "routines",
    &session,
  );
  assert!(rendered.is_ok());
  let rows = rendered.unwrap_or_default();
  assert_eq!(rows.len(), 2);
  assert_eq!(cell_text(&rows[0], 0), "doubler");
  assert_eq!(cell_text(&rows[0], 4), "FUNCTION");
  assert_eq!(cell_text(&rows[0], 10), "SQL");
  assert!(cell_text(&rows[0], 11).contains("RETURN x * 2"));
  assert_eq!(cell_text(&rows[0], 14), "DEFINER");
  assert_eq!(cell_text(&rows[0], 18), "utf8mb4");
  assert_eq!(cell_text(&rows[0], 20), "utf8mb4_general_ci");
  assert_eq!(cell_text(&rows[0], 21), "2023-11-14 22:15:23.456");
  assert_eq!(cell_text(&rows[1], 0), "report");
  assert_eq!(cell_text(&rows[1], 4), "PROCEDURE");

  let rendered = DictCatalog::new(&[], &[], &[], &[], &[], &program_li).row_li(
    "information_schema",
    "parameters",
    &session,
  );
  let rows = rendered.unwrap_or_default();
  // The function return row (position 0) precedes its single parameter.
  assert_eq!(rows.len(), 3);
  assert_eq!(cell_text(&rows[0], 3), "0");
  assert_eq!(cell_text(&rows[0], 6), "int");
  assert_eq!(cell_text(&rows[0], 15), "FUNCTION");
  assert_eq!(cell_text(&rows[1], 3), "1");
  assert_eq!(cell_text(&rows[1], 4), "IN");
  assert_eq!(cell_text(&rows[1], 5), "x");
  assert_eq!(cell_text(&rows[1], 6), "int");
  assert_eq!(cell_text(&rows[1], 15), "FUNCTION");
  assert_eq!(cell_text(&rows[2], 3), "1");
  assert_eq!(cell_text(&rows[2], 4), "IN");
  assert_eq!(cell_text(&rows[2], 5), "a");
  assert_eq!(cell_text(&rows[2], 6), "int");
  assert_eq!(cell_text(&rows[2], 15), "PROCEDURE");
}

#[test]
fn triggers_render_and_clamp_to_the_caller_scope() {
  // A schema-qualified `ON appdb.trg` reference still renders the bare table
  // name in `EVENT_OBJECT_TABLE`, matching `SHOW TRIGGERS`.
  let entry = trigger(
    "appdb",
    "guard",
    "CREATE TRIGGER guard BEFORE INSERT ON appdb.trg FOR EACH ROW BEGIN SELECT 1; END",
    "appdb.trg",
  );
  let program_li = [entry];
  let mut session = session();
  let rows = DictCatalog::new(&[], &[], &[], &[], &[], &program_li)
    .row_li("information_schema", "triggers", &session)
    .unwrap_or_default();
  assert_eq!(rows.len(), 1);
  assert_eq!(cell_text(&rows[0], 1), "appdb");
  assert_eq!(cell_text(&rows[0], 3), "INSERT");
  assert_eq!(cell_text(&rows[0], 5), "appdb");
  assert_eq!(cell_text(&rows[0], 6), "trg");
  assert_eq!(cell_text(&rows[0], 9), "BEGIN SELECT 1; END");
  assert_eq!(cell_text(&rows[0], 10), "ROW");
  assert_eq!(cell_text(&rows[0], 11), "BEFORE");
  assert_eq!(cell_text(&rows[0], 17), "2023-11-14 22:15:23.456");

  // A non-administrative caller of another database sees no rows.
  session.is_admin = false;
  session.db_name = "other";
  let rows = DictCatalog::new(&[], &[], &[], &[], &[], &program_li)
    .row_li("information_schema", "triggers", &session)
    .unwrap_or_default();
  assert_eq!(rows.len(), 0);
}

#[test]
fn events_view_keeps_its_empty_boundary() {
  // The engine has no `CREATE EVENT` surface, so the view renders its column
  // layout with zero rows whatever the directory carries.
  let session = session();
  let program_li = [program(
    DictProgramKind::Procedure,
    "appdb",
    "report",
    "CREATE PROCEDURE report() BEGIN SELECT 1; END",
  )];
  let rows = DictCatalog::new(&[], &[], &[], &[], &[], &program_li)
    .row_li("information_schema", "events", &session)
    .unwrap_or_default();
  assert_eq!(rows.len(), 0);
  let col_cnt = anydb_mariadb_sysview::relation("information_schema", "events")
    .map(|view| view.col_li.len())
    .unwrap_or_default();
  assert_eq!(col_cnt, 24);
}

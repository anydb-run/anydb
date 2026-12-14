//! Routine, trigger and event directory alignment between `SHOW` and
//! `information_schema` (r4g3b).

use std::rc::Rc;

use anydb_base::{RoleScope, SchemaId, TenantId, TimeoutBudget};
use anydb_catalog::{Catalog, MetaObject, wire as cat_wire};
use anydb_mariadb_proto::{AuthPlugin, ErrPacket};
use anydb_mariadb_server::MariaDbServer;
use hipstr::LocalHipStr;

use crate::support::{
  client::{Client, LoginOpt, result_row},
  harness,
  snapshot::{DATABASE, Identity, PASSWORD, TENANT_ID, USER, snapshot_for},
};

/// Builds one admin login option over the default database.
fn opt() -> LoginOpt<'static> {
  LoginOpt {
    user: USER,
    db: DATABASE,
    password: PASSWORD,
    claim: None,
    claim_name: None,
    tenant_attr: Some("acme"),
    is_tls: false,
  }
}

/// Builds one login option for an explicit tenant account.
fn opt_for(user: &'static str, tenant: &'static str, db: &'static str) -> LoginOpt<'static> {
  LoginOpt {
    user,
    db,
    password: PASSWORD,
    claim: None,
    claim_name: None,
    tenant_attr: Some(tenant),
    is_tls: false,
  }
}

/// Native errno of one error frame list.
fn errno(frame_li: &[Vec<u8>]) -> Option<u16> {
  frame_li
    .first()
    .filter(|frame| frame.first() == Some(&0xff))
    .map(|frame| ErrPacket::decode(frame).expect("error packet").code)
}

/// Text of one cell of a text result set.
fn cell(frame_li: &[Vec<u8>], row: usize, col: usize) -> String {
  let row_li = result_row(frame_li.to_vec(), false);
  row_li
    .get(row)
    .and_then(|row| row.get(col))
    .and_then(|value| value.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

/// Every cell of one column as text.
fn col(frame_li: &[Vec<u8>], idx: usize) -> Vec<String> {
  result_row(frame_li.to_vec(), false)
    .into_iter()
    .map(|row| {
      row
        .get(idx)
        .and_then(|value| value.as_deref())
        .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
    })
    .collect()
}

/// Row count of one text result set.
fn row_cnt(frame_li: &[Vec<u8>]) -> usize {
  result_row(frame_li.to_vec(), false).len()
}

/// Spawns an administrator-backed listener and logs in over the default db.
async fn spawn_admin() -> (harness::ServerHandle, Client) {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let server =
    harness::spawn(harness::auth_admin(&identity), harness::active_cfg()).expect("server");
  let mut client = Client::dial(server.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  (server, client)
}

#[hio::test]
async fn routine_show_and_information_schema_align() {
  let (server, mut client) = spawn_admin().await;
  client
    .query("CREATE PROCEDURE report(IN a INT) BEGIN SELECT a; END")
    .await
    .expect("create procedure");
  client
    .query("CREATE FUNCTION doubler(x INT) RETURNS INT BEGIN RETURN x * 2; END")
    .await
    .expect("create function");

  // `SHOW PROCEDURE STATUS` renders one 11-column directory row.
  let show = client
    .query("SHOW PROCEDURE STATUS")
    .await
    .expect("show procedure status");
  assert_eq!(row_cnt(&show), 1);
  assert_eq!(cell(&show, 0, 0), "appdb");
  assert_eq!(cell(&show, 0, 1), "report");
  assert_eq!(cell(&show, 0, 2), "PROCEDURE");
  assert!(
    cell(&show, 0, 3).starts_with("alice@"),
    "definer account rendered"
  );
  assert!(!cell(&show, 0, 4).is_empty(), "Modified is rendered");
  assert!(!cell(&show, 0, 5).is_empty(), "Created is rendered");
  assert_eq!(cell(&show, 0, 6), "DEFINER");
  assert_eq!(cell(&show, 0, 8), "utf8mb4");
  assert_eq!(cell(&show, 0, 9), "utf8mb4_general_ci");
  assert_eq!(cell(&show, 0, 10), "utf8mb4_general_ci");

  let show_fn = client
    .query("SHOW FUNCTION STATUS")
    .await
    .expect("show function status");
  assert_eq!(row_cnt(&show_fn), 1);
  assert_eq!(cell(&show_fn, 0, 1), "doubler");
  assert_eq!(cell(&show_fn, 0, 2), "FUNCTION");

  // `LIKE` narrows by routine name.
  assert_eq!(
    col(
      &client
        .query("SHOW PROCEDURE STATUS LIKE 'rep%'")
        .await
        .expect("like hit"),
      1
    ),
    vec![String::from("report")]
  );
  assert_eq!(
    row_cnt(
      &client
        .query("SHOW PROCEDURE STATUS LIKE 'zz%'")
        .await
        .expect("like miss")
    ),
    0
  );

  // `information_schema.ROUTINES` shares the same directory truth.
  let routines = client
    .query(
      "SELECT SPECIFIC_NAME, ROUTINE_SCHEMA, ROUTINE_TYPE, ROUTINE_BODY, ROUTINE_DEFINITION, \
       IS_DETERMINISTIC, SQL_DATA_ACCESS, SECURITY_TYPE, DEFINER, ROUTINE_COMMENT, \
       CHARACTER_SET_CLIENT, COLLATION_CONNECTION, DATABASE_COLLATION, CREATED, LAST_ALTERED \
       FROM information_schema.routines WHERE ROUTINE_SCHEMA = 'appdb' ORDER BY SPECIFIC_NAME",
    )
    .await
    .expect("routines");
  assert_eq!(row_cnt(&routines), 2);
  assert_eq!(cell(&routines, 0, 0), "doubler");
  assert_eq!(cell(&routines, 0, 2), "FUNCTION");
  assert_eq!(cell(&routines, 0, 3), "SQL");
  assert!(cell(&routines, 0, 4).contains("RETURN x * 2"), "body text");
  assert_eq!(cell(&routines, 0, 5), "NO");
  assert_eq!(cell(&routines, 0, 6), "CONTAINS SQL");
  assert_eq!(cell(&routines, 0, 7), "DEFINER");
  assert!(
    cell(&routines, 0, 8).starts_with("alice@"),
    "definer account rendered"
  );
  assert_eq!(cell(&routines, 0, 9), "");
  assert_eq!(cell(&routines, 0, 10), "utf8mb4");
  assert_eq!(cell(&routines, 0, 11), "utf8mb4_general_ci");
  assert_eq!(cell(&routines, 0, 12), "utf8mb4_general_ci");
  assert!(!cell(&routines, 0, 13).is_empty(), "CREATED rendered");
  assert_eq!(
    cell(&routines, 0, 13),
    cell(&routines, 0, 14),
    "LAST_ALTERED mirrors CREATED"
  );
  assert_eq!(cell(&routines, 1, 0), "report");
  assert_eq!(cell(&routines, 1, 2), "PROCEDURE");
  assert!(cell(&routines, 1, 4).contains("SELECT a"), "body text");

  // Function return type lands in `DTD_IDENTIFIER`.
  let dtd = client
    .query(
      "SELECT DTD_IDENTIFIER FROM information_schema.routines \
       WHERE SPECIFIC_NAME = 'doubler'",
    )
    .await
    .expect("dtd");
  assert_eq!(cell(&dtd, 0, 0), "int");

  // Drop removes both surfaces.
  client
    .query("DROP PROCEDURE report")
    .await
    .expect("drop procedure");
  client
    .query("DROP FUNCTION doubler")
    .await
    .expect("drop function");
  assert_eq!(
    row_cnt(
      &client
        .query("SHOW PROCEDURE STATUS")
        .await
        .expect("empty status")
    ),
    0
  );
  let left = client
    .query(
      "SELECT SPECIFIC_NAME FROM information_schema.routines \
       WHERE ROUTINE_SCHEMA = 'appdb'",
    )
    .await
    .expect("empty routines");
  assert_eq!(row_cnt(&left), 0);
  server.stop.trigger();
}

#[hio::test]
async fn routine_parameters_render_in_information_schema() {
  let (server, mut client) = spawn_admin().await;
  client
    .query("CREATE PROCEDURE move(IN a INT, OUT b VARCHAR(20)) BEGIN SELECT a; END")
    .await
    .expect("create procedure");
  client
    .query("CREATE FUNCTION scale(x DECIMAL(10,2)) RETURNS BIGINT BEGIN RETURN 0; END")
    .await
    .expect("create function");

  let param_li = client
    .query(
      "SELECT ORDINAL_POSITION, PARAMETER_MODE, PARAMETER_NAME, DATA_TYPE, \
       NUMERIC_PRECISION, NUMERIC_SCALE, DTD_IDENTIFIER, ROUTINE_TYPE \
       FROM information_schema.parameters WHERE SPECIFIC_NAME = 'move' \
       ORDER BY ORDINAL_POSITION",
    )
    .await
    .expect("procedure parameters");
  assert_eq!(row_cnt(&param_li), 2);
  assert_eq!(cell(&param_li, 0, 0), "1");
  assert_eq!(cell(&param_li, 0, 1), "IN");
  assert_eq!(cell(&param_li, 0, 2), "a");
  assert_eq!(cell(&param_li, 0, 3), "int");
  assert_eq!(cell(&param_li, 0, 6), "int");
  assert_eq!(cell(&param_li, 0, 7), "PROCEDURE");
  assert_eq!(cell(&param_li, 1, 0), "2");
  assert_eq!(cell(&param_li, 1, 1), "OUT");
  assert_eq!(cell(&param_li, 1, 2), "b");
  assert_eq!(cell(&param_li, 1, 3), "varchar");
  assert_eq!(cell(&param_li, 1, 6), "varchar(20)");

  let fn_param_li = client
    .query(
      "SELECT ORDINAL_POSITION, PARAMETER_MODE, PARAMETER_NAME, DATA_TYPE, \
       NUMERIC_PRECISION, NUMERIC_SCALE, DTD_IDENTIFIER, ROUTINE_TYPE \
       FROM information_schema.parameters WHERE SPECIFIC_NAME = 'scale' \
       ORDER BY ORDINAL_POSITION",
    )
    .await
    .expect("function parameters");
  // The return value is position 0 with a `NULL` name and mode.
  assert_eq!(row_cnt(&fn_param_li), 2);
  assert_eq!(cell(&fn_param_li, 0, 0), "0");
  assert_eq!(cell(&fn_param_li, 0, 1), "");
  assert_eq!(cell(&fn_param_li, 0, 2), "");
  assert_eq!(cell(&fn_param_li, 0, 3), "bigint");
  assert_eq!(cell(&fn_param_li, 0, 7), "FUNCTION");
  assert_eq!(cell(&fn_param_li, 1, 0), "1");
  assert_eq!(cell(&fn_param_li, 1, 1), "IN");
  assert_eq!(cell(&fn_param_li, 1, 3), "decimal");
  assert_eq!(cell(&fn_param_li, 1, 4), "10");
  assert_eq!(cell(&fn_param_li, 1, 5), "2");
  server.stop.trigger();
}

#[hio::test]
async fn trigger_show_and_information_schema_align() {
  let (server, mut client) = spawn_admin().await;
  client
    .query("CREATE TABLE trg (id INT PRIMARY KEY)")
    .await
    .expect("create table");
  client
    .query("CREATE TRIGGER trg_guard BEFORE INSERT ON trg FOR EACH ROW BEGIN SELECT 1; END")
    .await
    .expect("create trigger");

  let show = client.query("SHOW TRIGGERS").await.expect("show triggers");
  assert_eq!(row_cnt(&show), 1);
  assert_eq!(cell(&show, 0, 0), "trg_guard");
  assert_eq!(cell(&show, 0, 1), "INSERT");
  assert_eq!(cell(&show, 0, 2), "trg");
  assert!(cell(&show, 0, 3).contains("SELECT 1"), "statement rendered");
  assert_eq!(cell(&show, 0, 4), "BEFORE");
  assert!(!cell(&show, 0, 5).is_empty(), "Created rendered");
  assert!(
    cell(&show, 0, 7).starts_with("alice@"),
    "definer account rendered"
  );
  assert_eq!(cell(&show, 0, 8), "utf8mb4");
  assert_eq!(cell(&show, 0, 10), "utf8mb4_general_ci");

  // `LIKE` narrows by table name.
  assert_eq!(
    col(
      &client
        .query("SHOW TRIGGERS LIKE 'trg'")
        .await
        .expect("like hit"),
      2
    ),
    vec![String::from("trg")]
  );
  assert_eq!(
    row_cnt(
      &client
        .query("SHOW TRIGGERS LIKE 'zz'")
        .await
        .expect("like miss")
    ),
    0
  );

  let triggers = client
    .query(
      "SELECT TRIGGER_SCHEMA, TRIGGER_NAME, EVENT_MANIPULATION, EVENT_OBJECT_TABLE, \
       ACTION_ORDER, ACTION_STATEMENT, ACTION_ORIENTATION, ACTION_TIMING, SQL_MODE, \
       DEFINER, CHARACTER_SET_CLIENT, COLLATION_CONNECTION, DATABASE_COLLATION, CREATED \
       FROM information_schema.triggers",
    )
    .await
    .expect("triggers view");
  assert_eq!(row_cnt(&triggers), 1);
  assert_eq!(cell(&triggers, 0, 0), "appdb");
  assert_eq!(cell(&triggers, 0, 1), "trg_guard");
  assert_eq!(cell(&triggers, 0, 2), "INSERT");
  assert_eq!(cell(&triggers, 0, 3), "trg");
  assert_eq!(cell(&triggers, 0, 4), "0");
  assert!(
    cell(&triggers, 0, 5).contains("SELECT 1"),
    "action statement"
  );
  assert_eq!(cell(&triggers, 0, 6), "ROW");
  assert_eq!(cell(&triggers, 0, 7), "BEFORE");
  assert!(
    cell(&triggers, 0, 9).starts_with("alice@"),
    "definer account rendered"
  );
  assert_eq!(cell(&triggers, 0, 10), "utf8mb4");
  assert_eq!(cell(&triggers, 0, 11), "utf8mb4_general_ci");
  assert_eq!(cell(&triggers, 0, 12), "utf8mb4_general_ci");
  assert!(!cell(&triggers, 0, 13).is_empty(), "CREATED rendered");

  client
    .query("DROP TRIGGER trg_guard")
    .await
    .expect("drop trigger");
  assert_eq!(
    row_cnt(&client.query("SHOW TRIGGERS").await.expect("empty triggers")),
    0
  );
  let left = client
    .query("SELECT TRIGGER_NAME FROM information_schema.triggers")
    .await
    .expect("empty triggers view");
  assert_eq!(row_cnt(&left), 0);
  server.stop.trigger();
}

#[hio::test]
async fn events_directory_stays_empty() {
  // `CREATE EVENT` does not exist in this engine, so both event surfaces
  // answer with their column layout and zero rows.
  let (server, mut client) = spawn_admin().await;
  assert_eq!(
    row_cnt(&client.query("SHOW EVENTS").await.expect("show events")),
    0
  );
  let cnt = client
    .query("SELECT EVENT_NAME FROM information_schema.events")
    .await
    .expect("events view");
  assert_eq!(row_cnt(&cnt), 0);
  server.stop.trigger();
}

#[hio::test]
async fn legacy_routine_payload_still_lists_and_calls() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let eng = harness::engine();
  let auth = harness::auth_admin(&identity);
  let server = MariaDbServer::from_shared(Rc::new(auth)).with_engine(eng.clone());
  let handle = harness::spawn_server(server, harness::active_cfg()).expect("server");
  let mut client = Client::dial(handle.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  // Materialize the test database, then seed one legacy `PRG1` payload.
  client.query("SELECT 1").await.expect("select");
  let db = eng
    .database(TenantId::new(TENANT_ID), DATABASE)
    .expect("test database");
  let raw = String::from("CREATE PROCEDURE legacy_proc() BEGIN SELECT 41; END");
  let mut w = cat_wire::Writer::new(b"PRG1");
  w.u8(1);
  w.text("legacy_proc")
    .and_then(|()| w.opt_raw(Some(raw.as_bytes())))
    .and_then(|()| w.text(""))
    .expect("encode legacy definition");
  let meta = MetaObject {
    tenant_id: TenantId::new(TENANT_ID),
    db_id: db.db_id,
    schema_id: SchemaId::new(db.db_id.get()),
    object_id: 9_001,
    name: LocalHipStr::from("legacy_proc"),
    pg_oid: 9_001,
    version: 1,
    payload: w.buf,
  };
  let cat = Catalog::new(eng.backend().clone()).expect("catalog");
  cat
    .put_extension(
      &meta,
      TimeoutBudget {
        stmt_deadline: None,
        txn_deadline: None,
        lock_deadline: None,
      },
    )
    .await
    .expect("seed legacy payload");

  // `SHOW PROCEDURE STATUS` decodes the legacy payload; the creation
  // timestamp stays empty because `PRG1` carried none.
  let show = client
    .query("SHOW PROCEDURE STATUS LIKE 'legacy%'")
    .await
    .expect("show legacy");
  assert_eq!(row_cnt(&show), 1);
  assert_eq!(cell(&show, 0, 1), "legacy_proc");
  assert_eq!(cell(&show, 0, 2), "PROCEDURE");
  assert_eq!(cell(&show, 0, 5), "", "PRG1 carried no creation time");

  // `CALL` re-parses the legacy definition through the same decoder.
  let row_li = client
    .query_row("CALL legacy_proc()")
    .await
    .expect("call legacy");
  assert_eq!(row_li.len(), 1);
  assert_eq!(row_li[0][0].as_deref(), Some(b"41".as_slice()));

  // A fresh routine upgrades to `PRG2` and keeps its creation time.
  client
    .query("CREATE PROCEDURE fresh_proc() BEGIN SELECT 42; END")
    .await
    .expect("create fresh");
  let show_fresh = client
    .query("SHOW PROCEDURE STATUS LIKE 'fresh%'")
    .await
    .expect("show fresh");
  assert_eq!(row_cnt(&show_fresh), 1);
  assert!(
    !cell(&show_fresh, 0, 5).is_empty(),
    "PRG2 records creation time"
  );

  // The legacy row survives a fresh write beside it (no payload migration).
  let both = client
    .query("SHOW PROCEDURE STATUS")
    .await
    .expect("show both");
  assert_eq!(row_cnt(&both), 2);
  assert_eq!(
    errno(
      &client
        .query("DROP PROCEDURE legacy_proc")
        .await
        .expect("drop")
    ),
    None
  );
  assert_eq!(
    errno(
      &client
        .query("DROP PROCEDURE fresh_proc")
        .await
        .expect("drop")
    ),
    None
  );
  handle.stop.trigger();
}

#[hio::test]
async fn two_tenant_directories_coexist_in_the_snapshot() {
  let identity_a = Identity::new(AuthPlugin::MysqlNativePassword);
  let identity_b = Identity::new(AuthPlugin::MysqlNativePassword);
  let auth = harness::auth_plane();
  auth.install_snapshot(snapshot_for(
    &identity_a,
    1,
    "acme",
    "alice",
    7,
    RoleScope::TenantAdmin,
  ));
  auth.install_snapshot(snapshot_for(
    &identity_b,
    2,
    "beta",
    "bob",
    8,
    RoleScope::TenantAdmin,
  ));
  let server = MariaDbServer::from_shared(Rc::new(auth)).with_engine(harness::engine());
  let handle = harness::spawn_server(server, harness::active_cfg()).expect("server");

  let mut client_a = Client::dial(handle.addr).await.expect("dial");
  client_a
    .login(&identity_a, &opt_for("alice", "acme", "appdb"))
    .await
    .expect("login acme");
  let mut client_b = Client::dial(handle.addr).await.expect("dial");
  client_b
    .login(&identity_b, &opt_for("bob", "beta", "betadb"))
    .await
    .expect("login beta");

  client_a
    .query("CREATE PROCEDURE alpha_proc() BEGIN SELECT 1; END")
    .await
    .expect("create procedure acme");
  client_b
    .query("CREATE PROCEDURE beta_proc() BEGIN SELECT 1; END")
    .await
    .expect("create procedure beta");

  // The publish triggered by tenant `beta` lists every served tenant, so the
  // `acme` row survives instead of being wiped by the whole-snapshot replace.
  let name_a = client_a
    .query("SELECT ROUTINE_NAME FROM information_schema.routines")
    .await
    .expect("routines acme");
  assert_eq!(col(&name_a, 0), vec![String::from("alpha_proc")]);
  let name_b = client_b
    .query("SELECT ROUTINE_NAME FROM information_schema.routines")
    .await
    .expect("routines beta");
  assert_eq!(col(&name_b, 0), vec![String::from("beta_proc")]);

  // The `SHOW` surface keeps the same per-tenant clamp.
  let show_a = client_a
    .query("SHOW PROCEDURE STATUS")
    .await
    .expect("show acme");
  assert_eq!(row_cnt(&show_a), 1);
  assert_eq!(cell(&show_a, 0, 0), "appdb");
  assert_eq!(cell(&show_a, 0, 1), "alpha_proc");
  let show_b = client_b
    .query("SHOW PROCEDURE STATUS")
    .await
    .expect("show beta");
  assert_eq!(row_cnt(&show_b), 1);
  assert_eq!(cell(&show_b, 0, 0), "betadb");
  assert_eq!(cell(&show_b, 0, 1), "beta_proc");

  client_a
    .query("DROP PROCEDURE alpha_proc")
    .await
    .expect("drop acme");
  // The drop publish keeps the other tenant's row visible.
  let name_b = client_b
    .query("SELECT ROUTINE_NAME FROM information_schema.routines")
    .await
    .expect("routines beta after drop");
  assert_eq!(col(&name_b, 0), vec![String::from("beta_proc")]);
  handle.stop.trigger();
}

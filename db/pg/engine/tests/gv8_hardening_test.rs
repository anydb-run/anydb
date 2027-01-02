//! Targeted Wave B4 hardening regression tests (`GV8_02`, `GV8_06`, `GV8_07`, `GV8_08`, `GV8_10`, `GV8_11`).

use core::str::from_utf8;
use std::rc::Rc;

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_pg_server::notify::Notification;
use anydb_plugin_core::PluginFuncDef;
use anydb_spi_plugin::PluginScope;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::{
  DatabaseId, EngineId, InetAddr, OwnedDatum as SpiOwnedDatum, SqlType, TenantId,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), String>;
type TestSession = EmbedSqlSession<ScopedMemKvStore, support::TestPlane>;

async fn exec_rows(sess: &mut TestSession, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
  let abort = AbortSource::new();
  let mut out = sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{sql} failed: {} ({})", diag.message, diag.sqlstate))?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(Vec::new());
  };
  batch
    .row_li
    .into_iter()
    .map(|row| {
      row
        .iter()
        .map(|cell| {
          cell
            .map(|raw| {
              from_utf8(raw)
                .map(str::to_owned)
                .map_err(|err| format!("utf8 cell: {err}"))
            })
            .transpose()
        })
        .collect::<Result<Vec<Option<String>>, String>>()
    })
    .collect()
}

async fn exec_ok(sess: &mut TestSession, sql: &str) -> TestResult {
  exec_rows(sess, sql).await.map(|_| ())
}

async fn exec_err_sqlstate(sess: &mut TestSession, sql: &str) -> Result<String, String> {
  let abort = AbortSource::new();
  match sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected SQL error for: {sql}")),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

#[test]
fn gv8_02_role_lookup_requires_exact_case_without_scan_fallback() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed("gv8_02_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| format!("seed: {e:?}"))?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db.clone(), role.clone())
        .map_err(|e| format!("admin auth lookup failed: {e}"))?
        .identity,
    );
    exec_ok(&mut sess, r#"CREATE ROLE "Alice" LOGIN PASSWORD 'secret'"#).await?;
    exec_ok(&mut sess, r#"GRANT CONNECT ON DATABASE main_db TO "Alice""#).await?;
    // Populate SysOrg hot cache before verifying peek_sys exact-case lookup.
    let _ = exec_rows(&mut sess, "SELECT count(*) FROM pg_roles").await?;

    let org_auth = PgOrgAuth::new(Rc::clone(&engine), Some("gv8_02_org"));
    let abort = AbortSource::new();
    let token = abort.token();
    let wrong_case = org_auth
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "alice",
          database_name: "main_db",
          tenant_hint: Some("gv8_02_org"),
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        None,
        &token,
      )
      .await;
    assert!(
      wrong_case.is_err(),
      "role lookup must not fall back to ASCII case folding"
    );

    let exact_case = org_auth
      .resolve_auth(
        &EngineLoginReq {
          engine_id: EngineId::PG,
          principal_name: "Alice",
          database_name: "main_db",
          tenant_hint: Some("gv8_02_org"),
          sni_host: None,
          is_tls: false,
          default_tenant: None,
        },
        None,
        &token,
      )
      .await
      .map_err(|err| format!("exact-case login failed: {err:?}"))?;
    assert_eq!(exact_case.identity.principal_name.as_ref(), "Alice");
    Ok(())
  }))
}

#[test]
fn gv8_06_database_ddl_consumes_structured_ast_options() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed("gv8_06_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| format!("seed: {e:?}"))?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .map_err(|e| format!("admin auth lookup failed: {e}"))?
        .identity,
    );

    exec_ok(
      &mut sess,
      "CREATE DATABASE owner WITH ALLOW_CONNECTIONS = false",
    )
    .await?;
    let rows = exec_rows(
      &mut sess,
      "SELECT datallowconn::text FROM pg_database WHERE datname = 'owner'",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some(String::from("false"))]]);

    exec_ok(
      &mut sess,
      "ALTER DATABASE owner SET statement_timeout = '1500ms'",
    )
    .await?;
    assert_eq!(
      exec_err_sqlstate(
        &mut sess,
        "ALTER DATABASE owner SET statement_timeout = 'not_a_duration'",
      )
      .await?,
      "22023"
    );

    exec_ok(&mut sess, "CREATE DATABASE tpl_def WITH TEMPLATE DEFAULT").await?;
    for unsupported_sql in [
      "ALTER DATABASE tpl_def SET work_mem = '64MB'",
      "ALTER DATABASE tpl_def SET search_path = s1, s2",
      "ALTER DATABASE tpl_def RESET search_path",
      "ALTER DATABASE tpl_def SET statement_timeout FROM CURRENT",
    ] {
      assert_eq!(
        exec_err_sqlstate(&mut sess, unsupported_sql).await?,
        "0A000",
        "expected feature_not_supported for: {unsupported_sql}"
      );
    }

    exec_ok(&mut sess, "CREATE DATABASE with_force_named").await?;
    exec_ok(&mut sess, "DROP DATABASE with_force_named").await?;
    exec_ok(&mut sess, "DROP DATABASE tpl_def (FORCE)").await?;
    exec_ok(&mut sess, "DROP DATABASE owner WITH (FORCE TRUE)").await?;
    Ok(())
  }))
}

#[test]
fn gv8_07_and_gv8_08_and_gv8_11_dml_validation_and_savepoints() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed("gv8_dml_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| format!("seed: {e:?}"))?;
    let scope_tid = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    let scope_did = DatabaseId::new(db.db_id.get());
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .map_err(|e| format!("admin auth lookup failed: {e}"))?
        .identity,
    );

    exec_ok(
      &mut sess,
      "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');\
       CREATE TABLE enum_tbl (id int PRIMARY KEY, m mood, ms mood[]);\
       INSERT INTO enum_tbl VALUES (1, 'ok', ARRAY['sad', NULL]::mood[]);\
       INSERT INTO enum_tbl VALUES (2, NULL, NULL);",
    )
    .await?;
    assert_eq!(
      exec_err_sqlstate(
        &mut sess,
        "INSERT INTO enum_tbl VALUES (3, 'angry', NULL)"
      )
      .await?,
      "22P02"
    );
    assert_eq!(
      exec_err_sqlstate(
        &mut sess,
        "INSERT INTO enum_tbl VALUES (4, 'ok', ARRAY['sad', 'angry']::mood[])",
      )
      .await?,
      "22P02"
    );
    assert_eq!(
      exec_err_sqlstate(&mut sess, "UPDATE enum_tbl SET m = 'angry' WHERE id = 1").await?,
      "22P02"
    );

    exec_ok(
      &mut sess,
      "CREATE FUNCTION udf_roundtrip(n numeric, net inet) RETURNS text LANGUAGE sql AS $$ SELECT n::text || ':' || net::text $$",
    )
    .await?;
    let udf_rows = exec_rows(
      &mut sess,
      "SELECT udf_roundtrip(12.50::numeric, '10.0.0.1/24'::inet)",
    )
    .await?;
    assert_eq!(udf_rows.len(), 1);

    // GV8_07 negative: out-of-range/invalid SPI datums from plugin host must fail closed, not return NULL.
    {
      let mut reg = engine.probe().plugin_reg.borrow_mut();
      let scope = PluginScope::new(scope_tid, scope_did);
      reg.register_func_in(
        scope,
        PluginFuncDef::scalar(
          "bad_spi_ts",
          Vec::new(),
          SqlType::Timestamp,
          Rc::new(|_, _| Ok(SpiOwnedDatum::Timestamp(i64::MAX))),
        ),
      );
      reg.register_func_in(
        scope,
        PluginFuncDef::scalar(
          "bad_spi_inet",
          Vec::new(),
          SqlType::Inet,
          Rc::new(|_, _| {
            Ok(SpiOwnedDatum::Inet(InetAddr::V4 {
              addr: [10, 0, 0, 1],
              prefix: 33,
            }))
          }),
        ),
      );
    }
    assert!(
      exec_err_sqlstate(&mut sess, "SELECT bad_spi_ts()").await.is_ok(),
      "out-of-range SPI timestamp must fail closed"
    );
    assert!(
      exec_err_sqlstate(&mut sess, "SELECT bad_spi_inet()").await.is_ok(),
      "invalid SPI inet prefix must fail closed"
    );

    exec_ok(
      &mut sess,
      "CREATE TABLE fk_parent (id int PRIMARY KEY);\
       CREATE TABLE fk_child (id int PRIMARY KEY, pid int REFERENCES fk_parent(id));\
       INSERT INTO fk_parent VALUES (1), (2);",
    )
    .await?;
    exec_ok(&mut sess, "BEGIN").await?;
    exec_ok(&mut sess, "INSERT INTO fk_child VALUES (10, 1)").await?;
    exec_ok(&mut sess, "SAVEPOINT sp1").await?;
    exec_ok(&mut sess, "INSERT INTO fk_child VALUES (11, 2)").await?;
    exec_ok(&mut sess, "DELETE FROM fk_child WHERE id = 11").await?;
    exec_ok(&mut sess, "INSERT INTO fk_child VALUES (12, 2)").await?;
    exec_ok(&mut sess, "ROLLBACK TO SAVEPOINT sp1").await?;
    exec_ok(&mut sess, "DELETE FROM fk_parent WHERE id = 2").await?;
    exec_ok(&mut sess, "COMMIT").await?;
    let fk_rows = exec_rows(&mut sess, "SELECT id FROM fk_child ORDER BY id").await?;
    assert_eq!(fk_rows, vec![vec![Some(String::from("10"))]]);
    Ok(())
  }))
}

#[test]
fn gv8_10_tier2_listen_and_pending_budgets_and_reverse_index() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, _role) = engine
      .seed("gv8_10_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| format!("seed: {e:?}"))?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let sid = engine.tier2.new_session();

    for i in 0..1024 {
      engine
        .tier2
        .listen(sid, org_id, db_id, &format!("ch_{i}"))?;
    }
    assert!(
      engine
        .tier2
        .listen(sid, org_id, db_id, "ch_overflow")
        .is_err(),
      "1025th LISTEN subscription must fail closed"
    );

    let note = Notification::new("ch_0", "hello").map_err(|e| e.to_string())?;
    let batch: Vec<_> = (0..4500).map(|_| note.clone()).collect();
    engine.tier2.deliver_from(42, org_id, db_id, &batch);
    assert!(
      engine.tier2.take_pending_overflow(sid),
      "delivering beyond pending queue count cap must record overflow"
    );
    assert!(!engine.tier2.take_pending_overflow(sid));
    let pending = engine.tier2.take_pending(sid);
    assert_eq!(pending.len(), 4096);

    let big_note = Notification::new("ch_1", &"a".repeat(2048)).map_err(|e| e.to_string())?;
    let mut big_batch: Vec<_> = (0..2200).map(|_| big_note.clone()).collect();
    // Trailing tiny message after byte-cap overflow must NOT bypass FIFO into the queue.
    let tiny_note = Notification::new("ch_1", "z").map_err(|e| e.to_string())?;
    big_batch.push(tiny_note);
    engine.tier2.deliver_from(43, org_id, db_id, &big_batch);
    assert!(
      engine.tier2.take_pending_overflow(sid),
      "delivering beyond 4 MiB byte cap must record overflow"
    );
    let big_pending = engine.tier2.take_pending(sid);
    assert!(big_pending.len() <= 2048);
    assert!(
      big_pending
        .iter()
        .all(|(_, _, payload)| payload.as_str() != "z"),
      "smaller trailing notification after overflow must not bypass dropped items"
    );

    // Verify wire/session consumers observe overflow via take_notification_overflow / try_take_notification_li.
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, _role)
        .map_err(|e| format!("admin auth lookup failed: {e}"))?
        .identity,
    );
    exec_ok(&mut sess, "LISTEN live_ch").await?;
    let live_note = Notification::new("live_ch", "x").map_err(|e| e.to_string())?;
    let overflow_batch: Vec<_> = (0..4200).map(|_| live_note.clone()).collect();
    engine
      .tier2
      .deliver_from(99, org_id, db_id, &overflow_batch);
    assert!(SqlSessionSpi::take_notification_overflow(&mut sess));
    assert!(!SqlSessionSpi::take_notification_overflow(&mut sess));
    let _ = sess.take_notification_li();
    engine
      .tier2
      .deliver_from(100, org_id, db_id, &overflow_batch);
    let err = sess
      .try_take_notification_li()
      .expect_err("try_take_notification_li must fail closed on overflow");
    assert_eq!(err.sqlstate, "54000");

    engine.tier2.unlisten(sid, org_id, db_id, Some("ch_0"))?;
    engine.tier2.deliver_from(44, org_id, db_id, &[note]);
    assert!(engine.tier2.take_pending(sid).is_empty());

    engine.tier2.drop_db_state(org_id, db_id);
    assert!(
      engine
        .tier2
        .listening_channel_li(sid, org_id, db_id)
        .is_empty()
    );
    engine.tier2.drop_session(sid);
    Ok(())
  }))
}

#[test]
fn gv7_91_set_constraints_follows_search_path() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (org, db, role) = engine
      .seed("gv7_91_org", "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| format!("seed: {e:?}"))?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)
        .map_err(|e| format!("admin auth lookup failed: {e}"))?
        .identity,
    );
    exec_ok(
      &mut sess,
      "CREATE SCHEMA s_first;\
       CREATE SCHEMA s_second;\
       CREATE TABLE s_first.t_imm (id int);\
       CREATE TABLE s_second.t_def (id int);\
       CREATE FUNCTION noop_chk() RETURNS trigger AS $$ BEGIN RETURN NULL; END; $$ LANGUAGE plpgsql;\
       CREATE CONSTRAINT TRIGGER chk_dup AFTER INSERT ON s_first.t_imm \
         NOT DEFERRABLE FOR EACH ROW EXECUTE FUNCTION noop_chk();\
       CREATE CONSTRAINT TRIGGER chk_dup AFTER INSERT ON s_second.t_def \
         DEFERRABLE INITIALLY IMMEDIATE FOR EACH ROW EXECUTE FUNCTION noop_chk();",
    )
    .await?;
    exec_ok(&mut sess, "SET search_path TO s_first, s_second").await?;
    exec_ok(&mut sess, "BEGIN").await?;
    assert_eq!(
      exec_err_sqlstate(&mut sess, "SET CONSTRAINTS chk_dup DEFERRED").await?,
      "55000"
    );
    exec_ok(&mut sess, "ROLLBACK").await?;

    exec_ok(&mut sess, "SET search_path TO s_second, s_first").await?;
    exec_ok(&mut sess, "BEGIN").await?;
    exec_ok(&mut sess, "SET CONSTRAINTS chk_dup DEFERRED").await?;
    exec_ok(&mut sess, "ROLLBACK").await?;
    Ok(())
  }))
}

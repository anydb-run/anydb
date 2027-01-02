//! Regression tests for atomic compound `ALTER VIEW` / `ALTER MATERIALIZED VIEW` (`RENAME TO` + `OWNER TO`).

use std::rc::Rc;

use anydb_pg_engine::EmbedSqlSession;
use hio::MockRuntime;
use pl_sql::exec_all;

use super::gv6_ddl_auth_test::{err_sqlstate, query_rows, setup_engine};
use crate::{auth::login, statement as pl_sql, support::MockSession};

type TestResult = Result<(), String>;

async fn assert_rel_state(
  admin: &mut MockSession,
  schema: &str,
  names_sql: &str,
  want_li: Vec<Vec<String>>,
) -> TestResult {
  let sql = format!(
    "SELECT c.relname, r.rolname \
     FROM pg_class c \
     JOIN pg_namespace n ON n.oid = c.relnamespace \
     JOIN pg_roles r ON r.oid = c.relowner \
     WHERE n.nspname = '{schema}' AND c.relname IN ({names_sql}) \
     ORDER BY c.relname"
  );
  assert_eq!(query_rows(admin, &sql).await?, want_li);
  Ok(())
}

#[test]
fn gv6_124_compound_alter_view_is_atomic_across_rename_and_owner() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (engine, mut admin, org_auth) = setup_engine("gv6_124_atomic_org", "main_db").await?;
    exec_all(
      &mut admin,
      "CREATE ROLE alice LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE ROLE bob LOGIN PASSWORD 'p' NOSUPERUSER;\
       CREATE SCHEMA s_alice AUTHORIZATION alice;\
       GRANT CONNECT ON DATABASE main_db TO alice, bob;\
       GRANT USAGE ON SCHEMA s_alice TO bob;",
    )
    .await?;

    let mut alice = EmbedSqlSession::new(
      Rc::clone(&engine),
      login(&org_auth, "gv6_124_atomic_org", "alice", "main_db").await?,
    );
    exec_all(
      &mut alice,
      "CREATE TABLE s_alice.taken_tbl (id int8);\
       CREATE VIEW s_alice.v_alice AS SELECT 1 AS x;\
       CREATE MATERIALIZED VIEW s_alice.mv_alice AS SELECT 2 AS y;",
    )
    .await?;

    // 1. `RENAME TO v_partial, OWNER TO bob` fails `42501` and must NOT commit the rename.
    for sql in [
      "ALTER VIEW s_alice.v_alice RENAME TO v_partial, OWNER TO bob",
      "ALTER TABLE s_alice.v_alice RENAME TO v_partial, OWNER TO bob",
      "ALTER MATERIALIZED VIEW s_alice.mv_alice RENAME TO mv_partial, OWNER TO bob",
    ] {
      assert_eq!(err_sqlstate(&mut alice, sql).await?, "42501", "{sql}");
    }
    assert_rel_state(
      &mut admin,
      "s_alice",
      "'v_alice', 'v_partial', 'v_moved'",
      vec![vec![String::from("v_alice"), String::from("alice")]],
    )
    .await?;
    assert_rel_state(
      &mut admin,
      "s_alice",
      "'mv_alice', 'mv_partial', 'mv_moved'",
      vec![vec![String::from("mv_alice"), String::from("alice")]],
    )
    .await?;
    assert_eq!(
      err_sqlstate(&mut alice, "SELECT x FROM s_alice.v_partial").await?,
      "42P01"
    );

    // 2. Grant `bob` `CREATE` on `s_alice` and `bob` membership to `alice`, then run
    //    `OWNER TO bob, RENAME TO taken_tbl` -> must fail `42P07` and leave owner `alice`.
    exec_all(
      &mut admin,
      "GRANT CREATE ON SCHEMA s_alice TO bob;\
       GRANT bob TO alice;",
    )
    .await?;
    for (as_alice, sql) in [
      (
        true,
        "ALTER VIEW s_alice.v_alice OWNER TO bob, RENAME TO taken_tbl",
      ),
      (
        false,
        "ALTER VIEW s_alice.v_alice OWNER TO bob, RENAME TO taken_tbl",
      ),
      (
        false,
        "ALTER MATERIALIZED VIEW s_alice.mv_alice OWNER TO bob, RENAME TO taken_tbl",
      ),
    ] {
      let sess = if as_alice { &mut alice } else { &mut admin };
      assert_eq!(err_sqlstate(sess, sql).await?, "42P07", "{sql}");
    }
    assert_rel_state(
      &mut admin,
      "s_alice",
      "'v_alice', 'taken_tbl'",
      vec![
        vec![String::from("taken_tbl"), String::from("alice")],
        vec![String::from("v_alice"), String::from("alice")],
      ],
    )
    .await?;
    assert_rel_state(
      &mut admin,
      "s_alice",
      "'mv_alice', 'taken_tbl'",
      vec![
        vec![String::from("mv_alice"), String::from("alice")],
        vec![String::from("taken_tbl"), String::from("alice")],
      ],
    )
    .await?;

    // 3. Valid compound `RENAME TO ..., OWNER TO bob` commits both atomically.
    exec_all(
      &mut alice,
      "ALTER VIEW s_alice.v_alice RENAME TO v_moved, OWNER TO bob;\
       ALTER MATERIALIZED VIEW s_alice.mv_alice RENAME TO mv_moved, OWNER TO bob;",
    )
    .await?;
    assert_rel_state(
      &mut admin,
      "s_alice",
      "'v_alice', 'v_moved'",
      vec![vec![String::from("v_moved"), String::from("bob")]],
    )
    .await?;
    assert_rel_state(
      &mut admin,
      "s_alice",
      "'mv_alice', 'mv_moved'",
      vec![vec![String::from("mv_moved"), String::from("bob")]],
    )
    .await?;
    assert_eq!(
      query_rows(&mut admin, "SELECT x FROM s_alice.v_moved").await?,
      vec![vec![String::from("1")]]
    );
    Ok(())
  }))
}

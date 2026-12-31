//! GV3_26 regression tests: explicit SQL and PL savepoints keep `mail.*`
//! replay savepoints balanced and clear cross-transaction replay state.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, PgModule, QueryOutcome, auth::try_auth_lookup,
};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{TEST_MAIL_TABLE_LI, seed_mock_tenant_row};
use simple::{exec, try_exec};

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn setup_engine() -> Result<Rc<support::MockEngine>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok(engine)
}

#[test]
fn gv3_26_mail_explicit_and_pl_savepoints_clear_replay_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org, db, role) = engine
      .seed(
        "gv3_26_mail_org",
        "gv3_26_mail_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)?.identity,
    );
    exec(&mut sess, "SELECT anydb.mail_enable()").await?;

    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "SAVEPOINT gv3_26_m_outer").await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('gv3-26-keep.example', 'recv_only', 'starter')::text",
    )
    .await?;
    exec(&mut sess, "SAVEPOINT gv3_26_m_inner").await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('gv3-26-drop.example', 'recv_only', 'starter')::text",
    )
    .await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT gv3_26_m_inner").await?;
    exec(&mut sess, "RELEASE SAVEPOINT gv3_26_m_inner").await?;
    exec(&mut sess, "RELEASE SAVEPOINT gv3_26_m_outer").await?;
    exec(&mut sess, "COMMIT").await?;

    let kept = exec(
      &mut sess,
      "SELECT domain_norm FROM anydb.mail_domain WHERE domain_norm IN ('gv3-26-keep.example', 'gv3-26-drop.example') ORDER BY domain_norm",
    )
    .await?;
    assert_eq!(kept.row_li.len(), 1);
    assert_eq!(cell(&kept, 0, 0), "gv3-26-keep.example");

    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "SAVEPOINT gv3_26_m_left").await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('gv3-26-left.example', 'recv_only', 'starter')::text",
    )
    .await?;
    exec(&mut sess, "COMMIT").await?;

    exec(
      &mut sess,
      "CREATE PROCEDURE p_gv3_26_mail_commit() LANGUAGE plpgsql AS $$
       BEGIN
         PERFORM anydb.mail_domain_bind('gv3-26-pl-keep.example', 'recv_only', 'starter');
         BEGIN
           PERFORM anydb.mail_domain_bind('gv3-26-pl-rb.example', 'recv_only', 'starter');
           RAISE EXCEPTION 'gv3_26_mail_inner_abort';
         EXCEPTION WHEN OTHERS THEN
           NULL;
         END;
         COMMIT;
         PERFORM anydb.mail_domain_bind('gv3-26-pl-after.example', 'recv_only', 'starter');
         COMMIT;
       END;
       $$;",
    )
    .await?;
    exec(&mut sess, "CALL p_gv3_26_mail_commit()").await?;

    let committed = exec(
      &mut sess,
      "SELECT domain_norm FROM anydb.mail_domain WHERE domain_norm IN ('gv3-26-pl-keep.example', 'gv3-26-pl-rb.example', 'gv3-26-pl-after.example') ORDER BY domain_norm",
    )
    .await?;
    assert_eq!(committed.row_li.len(), 2);
    assert_eq!(cell(&committed, 0, 0), "gv3-26-pl-after.example");
    assert_eq!(cell(&committed, 1, 0), "gv3-26-pl-keep.example");

    exec(
      &mut sess,
      "CREATE PROCEDURE p_gv3_26_mail_rollback() LANGUAGE plpgsql AS $$
       BEGIN
         PERFORM anydb.mail_domain_bind('gv3-26-pl-rb-keep.example', 'recv_only', 'starter');
         COMMIT;
         PERFORM anydb.mail_domain_bind('gv3-26-pl-rb-drop.example', 'recv_only', 'starter');
         ROLLBACK;
         PERFORM anydb.mail_domain_bind('gv3-26-pl-rb-after.example', 'recv_only', 'starter');
         COMMIT;
       END;
       $$;",
    )
    .await?;
    exec(&mut sess, "CALL p_gv3_26_mail_rollback()").await?;

    let rolled = exec(
      &mut sess,
      "SELECT domain_norm FROM anydb.mail_domain WHERE domain_norm IN ('gv3-26-pl-rb-keep.example', 'gv3-26-pl-rb-drop.example', 'gv3-26-pl-rb-after.example') ORDER BY domain_norm",
    )
    .await?;
    assert_eq!(rolled.row_li.len(), 2);
    assert_eq!(cell(&rolled, 0, 0), "gv3-26-pl-rb-after.example");
    assert_eq!(cell(&rolled, 1, 0), "gv3-26-pl-rb-keep.example");

    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('gv3-26-pl-post.example', 'recv_only', 'starter')::text",
    )
    .await?;
    let post = exec(
      &mut sess,
      "SELECT domain_norm FROM anydb.mail_domain WHERE domain_norm IN ('gv3-26-left.example', 'gv3-26-pl-post.example') ORDER BY domain_norm",
    )
    .await?;
    assert_eq!(post.row_li.len(), 2);
    assert_eq!(cell(&post, 0, 0), "gv3-26-left.example");
    assert_eq!(cell(&post, 1, 0), "gv3-26-pl-post.example");

    let invalid = try_exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('gv3_26_invalid.example', 'recv_only', 'starter')::text",
    )
    .await
    .expect_err("underscore domain label must be rejected");
    assert_eq!(invalid.sqlstate, "22023");
    let invalid_rows = exec(
      &mut sess,
      "SELECT domain_norm FROM anydb.mail_domain WHERE domain_norm IN ('gv3_26_invalid.example', 'gv3-26-invalid.example') ORDER BY domain_norm",
    )
    .await?;
    assert!(invalid_rows.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

//! Foreign-key adoption and validation when an existing table becomes a partition.

use std::{error, rc::Rc};

use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;

use crate::{
  auth::login,
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
};

type TestResult = Result<(), Box<dyn error::Error>>;

const ATTACH: &str = "ALTER TABLE c ATTACH PARTITION leaf FOR VALUES FROM (0) TO (10)";
const DETACH: &str = "ALTER TABLE c DETACH PARTITION leaf";
const ROOT: &str = "
  CREATE TABLE p(id INT PRIMARY KEY);
  CREATE TABLE c(id INT, pid INT, CONSTRAINT rel FOREIGN KEY(pid) REFERENCES p ON DELETE CASCADE)
    PARTITION BY RANGE(id)";
const CHILD_FK: &str = "SELECT oid, conname, conparentid, convalidated FROM pg_constraint
   WHERE conrelid='leaf'::regclass AND contype='f'";

#[test]
fn attach_checks_history_before_copying_and_preserves_mismatched_local_fk() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut s, org, db) = new_session().await?;
    run(&mut s, ROOT).await?;
    run(
      &mut s,
      "
      INSERT INTO p VALUES (7);
      CREATE TABLE leaf(pid INT, id INT, CONSTRAINT rel FOREIGN KEY(pid) REFERENCES p)
    ",
    )
    .await?;
    s.set_foreign_key_checks(false);
    run(&mut s, "INSERT INTO leaf VALUES (8,1)").await?;
    s.set_foreign_key_checks(true);
    assert_eq!(run_err(&mut s, ATTACH).await?.sqlstate, "23503");
    let local = run(&mut s, CHILD_FK).await?;
    assert_eq!(local.row_li.len(), 1);
    assert_eq!(cell(&local, 0, 2), "0");
    run(
      &mut s,
      "INSERT INTO p VALUES(8); INSERT INTO leaf VALUES(8,2)",
    )
    .await?;
    let before = engine.committed_usage(org, db);
    run(&mut s, ATTACH).await?;
    let after = engine.committed_usage(org, db);
    assert_eq!(after.read_row_cnt - before.read_row_cnt, 3);
    assert_eq!(run(&mut s, CHILD_FK).await?.row_li.len(), 2);
    assert_eq!(
      run_err(&mut s, "INSERT INTO leaf VALUES(99,3)")
        .await?
        .sqlstate,
      "23503"
    );
    run(&mut s, "ALTER TABLE c DROP CONSTRAINT rel").await?;
    let after = run(&mut s, CHILD_FK).await?;
    assert_eq!(after.row_li.len(), 1);
    assert_eq!(cell(&after, 0, 0), cell(&local, 0, 0));
    assert_eq!(
      run_err(&mut s, "DELETE FROM p WHERE id=8").await?.sqlstate,
      "23503"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn attach_reuses_equivalent_fk_once_and_rechecks_on_reattach() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, _, _) = new_session().await?;
    run(&mut s, ROOT).await?;
    run(&mut s, "
      INSERT INTO p VALUES(1);
      CREATE TABLE leaf(id INT, pid INT);
      ALTER TABLE leaf ADD CONSTRAINT local_fk FOREIGN KEY(pid) REFERENCES p ON DELETE CASCADE NOT VALID;
      INSERT INTO leaf VALUES (1,1)
    ").await?;
    let original = run(&mut s, CHILD_FK).await?;
    run(&mut s, ATTACH).await?;
    assert_eq!(run_err(&mut s, ATTACH).await?.sqlstate, "42809");
    let row = run(&mut s, CHILD_FK).await?;
    assert_eq!(row.row_li.len(), 1);
    assert_eq!(cell(&row, 0, 0), cell(&original, 0, 0));
    assert_eq!(cell(&row, 0, 1), "local_fk");
    assert_ne!(cell(&row, 0, 2), "0");
    assert_eq!(cell(&row, 0, 3), "t");
    run(&mut s, DETACH).await?;
    s.set_foreign_key_checks(false);
    run(&mut s, "INSERT INTO leaf VALUES(2,2)").await?;
    s.set_foreign_key_checks(true);
    assert_eq!(run_err(&mut s, ATTACH).await?.sqlstate, "23503");
    run(&mut s, "INSERT INTO p VALUES(2); ALTER TABLE c RENAME CONSTRAINT rel TO renamed").await?;
    run(&mut s, ATTACH).await?;
    assert_eq!(run(&mut s, CHILD_FK).await?.row_li.len(), 1);
    run(&mut s, "DELETE FROM p WHERE id=2").await?;
    assert_eq!(cell(&run(&mut s, "SELECT count(*) FROM leaf").await?, 0, 0), "1");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn attach_unchecked_requires_explicit_validation() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    run(&mut s, ROOT).await?;
    run(
      &mut s,
      "CREATE TABLE leaf(id INT, pid INT); INSERT INTO leaf VALUES(1,9)",
    )
    .await?;
    s.set_foreign_key_checks(false);
    run(&mut s, ATTACH).await?;
    s.set_foreign_key_checks(true);
    let pending = "SELECT count(*) FROM pg_constraint WHERE contype='f' AND NOT convalidated";
    assert_eq!(cell(&run(&mut s, pending).await?, 0, 0), "2");
    let validate = "ALTER TABLE c VALIDATE CONSTRAINT rel";
    assert_eq!(run_err(&mut s, validate).await?.sqlstate, "23503");
    assert_eq!(
      run_err(&mut s, "INSERT INTO leaf VALUES(2,9)")
        .await?
        .sqlstate,
      "23503"
    );
    run(&mut s, "INSERT INTO p VALUES(9)").await?;
    run(&mut s, validate).await?;
    assert_eq!(cell(&run(&mut s, pending).await?, 0, 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn attach_refuses_incompatible_columns_and_existing_partition_tree() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    run(&mut s, ROOT).await?;
    for (ddl, state) in [
      ("CREATE TABLE leaf(id INT, wrong INT)", "42804"),
      ("CREATE TABLE leaf(id INT, pid TEXT)", "42804"),
      (
        "CREATE TABLE leaf(id INT, pid INT GENERATED ALWAYS AS (id + 1) STORED)",
        "42804",
      ),
      (
        "CREATE TABLE leaf(id INT GENERATED ALWAYS AS IDENTITY, pid INT)",
        "55000",
      ),
      ("CREATE TABLE leaf(id INT, pid INT, extra INT)", "42804"),
      (
        "CREATE TABLE leaf(id INT, pid INT) PARTITION BY RANGE(id)",
        "0A000",
      ),
    ] {
      run(&mut s, ddl).await?;
      assert_eq!(run_err(&mut s, ATTACH).await?.sqlstate, state);
      run(&mut s, "DROP TABLE leaf").await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn attach_requires_child_ownership_with_checks_disabled() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut admin, ..) = new_session().await?;
    run(
      &mut admin,
      "
      CREATE ROLE fk_owner LOGIN PASSWORD 'p' NOSUPERUSER;
      GRANT CONNECT ON DATABASE acme_db TO fk_owner;
      GRANT USAGE, CREATE ON SCHEMA public TO fk_owner;
      CREATE TABLE leaf(id INT, pid INT);
      GRANT ALL ON leaf TO fk_owner
    ",
    )
    .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
    let identity = login(&auth, "acme", "fk_owner", "acme_db").await?;
    let mut user = EmbedSqlSession::new(engine, identity);
    user.set_foreign_key_checks(false);
    run(&mut user, ROOT).await?;
    assert_eq!(run_err(&mut user, ATTACH).await?.sqlstate, "42501");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn attach_not_valid_defers_history_but_checks_future_writes() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    run(
      &mut s,
      "
      CREATE TABLE p(id INT PRIMARY KEY);
      CREATE TABLE c(id INT, pid INT) PARTITION BY RANGE(id);
      ALTER TABLE c ADD CONSTRAINT rel FOREIGN KEY(pid) REFERENCES p NOT VALID;
      CREATE TABLE leaf(id INT, pid INT);
      INSERT INTO leaf VALUES(1,9)
    ",
    )
    .await?;
    run(&mut s, ATTACH).await?;
    assert_eq!(cell(&run(&mut s, CHILD_FK).await?, 0, 3), "f");
    assert_eq!(
      run_err(&mut s, "INSERT INTO leaf VALUES(2,9)")
        .await?
        .sqlstate,
      "23503"
    );
    assert_eq!(
      run_err(&mut s, "ALTER TABLE c VALIDATE CONSTRAINT rel")
        .await?
        .sqlstate,
      "23503"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn attach_rejects_unchecked_ancestor_downgrade_and_pre_route_self_reference() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    run(&mut s, ROOT).await?;
    run(
      &mut s,
      "
      CREATE TABLE mid PARTITION OF c FOR VALUES FROM (0) TO (20) PARTITION BY RANGE(id);
      CREATE TABLE leaf(id INT, pid INT);
      INSERT INTO leaf VALUES(1,1)
    ",
    )
    .await?;
    let attach_mid = "ALTER TABLE mid ATTACH PARTITION leaf FOR VALUES FROM (0) TO (10)";
    s.set_foreign_key_checks(false);
    assert_eq!(run_err(&mut s, attach_mid).await?.sqlstate, "0A000");
    s.set_foreign_key_checks(true);
    run(
      &mut s,
      "
      CREATE TABLE tree(id INT PRIMARY KEY, pid INT REFERENCES tree(id)) PARTITION BY RANGE(id)
    ",
    )
    .await?;
    let attach_tree = "ALTER TABLE tree ATTACH PARTITION leaf FOR VALUES FROM (0) TO (10)";
    assert_eq!(run_err(&mut s, attach_tree).await?.sqlstate, "0A000");
    assert!(run(&mut s, CHILD_FK).await?.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn attach_and_detach_take_access_exclusive_on_the_named_partition() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (engine, mut ddl, ..) = new_session().await?;
    let mut holder = EmbedSqlSession::new(engine, ddl.auth().clone());
    run(&mut ddl, ROOT).await?;
    run(
      &mut ddl,
      r#"
      CREATE SCHEMA parts;
      CREATE TABLE parts."Candidate"(id INT, pid INT);
      SET lock_timeout = '50ms'
    "#,
    )
    .await?;
    for sql in [
      r#"ALTER TABLE c ATTACH PARTITION parts."Candidate" FOR VALUES FROM (0) TO (10)"#,
      r#"ALTER TABLE c DETACH PARTITION parts."Candidate""#,
    ] {
      // ACCESS SHARE conflicts only with ACCESS EXCLUSIVE. Lock no other table.
      run(
        &mut holder,
        r#"BEGIN; LOCK TABLE ONLY parts."Candidate" IN ACCESS SHARE MODE"#,
      )
      .await?;
      assert_eq!(run_err(&mut ddl, sql).await?.sqlstate, "55P03", "{sql}");
      run(&mut holder, "COMMIT").await?;
      run(&mut ddl, sql).await?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

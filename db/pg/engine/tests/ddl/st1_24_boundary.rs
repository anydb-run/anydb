//! An ALTER operating on a private table must not use an independent catalog commit.

use std::{error, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_catalog::{SchemaVerState, obj_key, schema_diff_key, schema_ver_key};
use anydb_ddl::GcQueue;
use anydb_pg_engine::{EmbedSqlSession, PgOrgAuth};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_store::{index_range, row_range};
use hio::MockRuntime;

use crate::{
  auth::login,
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  dir_meta,
};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const WIDEN: &str = "ALTER TABLE w ALTER COLUMN a TYPE bigint";
const RENAME: &str = "ALTER TABLE w RENAME TO leaked";
const MOVE: &str = "ALTER TABLE w SET SCHEMA landing";
const NOOP: &str = "ALTER TABLE w ADD COLUMN IF NOT EXISTS b integer";
const CALL_NOOP: &str = "CALL ignore_column()";
const CALL_BOTH: &str = "CALL widen_and_ignore()";
const CALL_REVERSE: &str = "CALL ignore_then_widen()";
const CALL_OTHER: &str = "CALL ignore_other_column()";
const OTHER_NOOP: &str = "ALTER TABLE t ADD COLUMN IF NOT EXISTS b integer";
const OTHER_DROP: &str =
  "ALTER TABLE t ADD COLUMN IF NOT EXISTS b integer, DROP COLUMN IF EXISTS absent";
const OTHER_CONSTRAINT: &str =
  "ALTER TABLE t DROP CONSTRAINT IF EXISTS absent, ADD COLUMN IF NOT EXISTS b integer";
const CALL_COMMENT: &str = "CALL ignore_commented()";
const CALL_DROP: &str = "CALL ignore_missing()";
const CALL_DUPLICATE: &str = "CALL duplicate_column()";
const INDEX_QUERY: &str = "SELECT a FROM w WHERE b=7";
const TYPE_QUERY: &str = "SELECT format_type(atttypid,atttypmod) FROM pg_attribute \
  WHERE attrelid='public.w'::regclass AND attname='a'";

#[derive(Clone, Copy)]
enum Expected {
  Reject,
  Duplicate,
  NoopRollback,
  NoopCommit,
}

struct BoundaryOutcome {
  epoch_delta: u64,
  reader_col_type: String,
  visible_val: Option<String>,
  err_sqlstate: Option<&'static str>,
}

impl BoundaryOutcome {
  fn state(&self) -> (u64, &str, Option<&str>) {
    (
      self.epoch_delta,
      &self.reader_col_type,
      self.visible_val.as_deref(),
    )
  }
}

fn verify(prior: Option<&str>, sql: &str, expected: Expected) -> TestResult<BoundaryOutcome> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for setup in [
      "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)",
      "CREATE INDEX w_b ON w(b)",
      "INSERT INTO w VALUES (1,-3,5)",
    ] {
      run(&mut session, setup).await?;
    }
    if matches!(
      sql,
      CALL_OTHER | OTHER_NOOP | OTHER_DROP | OTHER_CONSTRAINT | CALL_DROP
    ) {
      run(
        &mut session,
        "CREATE TABLE t(id bigint PRIMARY KEY, b integer)",
      )
      .await?;
    }
    let routine = match sql {
      CALL_NOOP => Some(("ignore_column", NOOP.to_owned())),
      CALL_BOTH => Some(("widen_and_ignore", format!("{WIDEN}; {NOOP}"))),
      CALL_REVERSE => Some(("ignore_then_widen", format!("{NOOP}; {WIDEN}"))),
      CALL_OTHER => Some(("ignore_other_column", OTHER_NOOP.to_owned())),
      CALL_COMMENT => Some((
        "ignore_commented",
        "EXECUTE 'ALTER TABLE w ADD COLUMN IF/* outer /* inner */ */NOT\u{b}EXISTS b integer'"
          .to_owned(),
      )),
      CALL_DROP => Some((
        "ignore_missing",
        "EXECUTE 'ALTER TABLE t DROP COLUMN IF/* gap */EXISTS absent, \
         DROP CONSTRAINT IF -- gap\n\u{b}EXISTS absent'"
          .to_owned(),
      )),
      CALL_DUPLICATE => Some((
        "duplicate_column",
        "EXECUTE 'ALTER TABLE w ADD COLUMN /* IF NOT EXISTS */ b integer'".to_owned(),
      )),
      _ => None,
    };
    if let Some((name, body)) = routine {
      let definition =
        format!("CREATE PROCEDURE {name}() LANGUAGE plpgsql AS $$ BEGIN {body}; END; $$");
      run(&mut session, &definition).await?;
    }
    if sql == MOVE {
      run(&mut session, "CREATE SCHEMA landing").await?;
    }
    let volatile = sql.contains("nextval");
    if volatile {
      run(&mut session, "CREATE SEQUENCE w_seq START 1").await?;
    }
    // Warm both the catalog and an indexed query before the writer takes its lock.
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("acme"));
    let identity = login(&auth, "acme", "alice", "acme_db").await?;
    let mut reader = EmbedSqlSession::new(Rc::clone(&engine), identity);
    assert_eq!(cell(&run(&mut reader, TYPE_QUERY).await?, 0, 0), "integer");
    assert!(run(&mut reader, INDEX_QUERY).await?.row_li.is_empty());
    let base = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let idx = base
      .index_li
      .iter()
      .find(|idx| idx.name.as_str() == "w_b")
      .ok_or("missing w_b")?;
    let obj = obj_key(
      org.get(),
      db.get(),
      base.schema_id.get(),
      base.table_id.get(),
    );
    let ver = schema_ver_key(org.get(), db.get());
    let kv = engine.kv_backend();
    let descriptor = kv
      .get_versioned(&obj, None, None)
      .await?
      .ok_or("missing descriptor")?;
    let version = kv
      .get_versioned(&ver, None, None)
      .await?
      .ok_or("missing schema")?;
    let next = SchemaVerState::decode(Some(&version.val))?
      .db_ver
      .ok_or("missing version")?
      .version
      + 1;
    let diff = schema_diff_key(org.get(), db.get(), next);
    let epoch = engine.db_epoch(org, db);
    let (start, end) = row_range(base.phys_table_id).to_kv_bounds();
    let rows = KeyRange::forward(start, end, 3);
    let (start, end) =
      index_range(base.phys_table_id, i64::try_from(idx.index_id.get())?).to_kv_bounds();
    let keys = KeyRange::forward(start, end, 3);
    let before = kv.scan(&rows, None, None).await?;
    let index = kv.scan(&keys, None, None).await?;
    assert_eq!(before.len(), 1);
    assert_eq!(index.len(), 1);
    let row = kv
      .get_versioned(&before[0].key, None, None)
      .await?
      .ok_or("missing row")?;
    let entry = kv
      .get_versioned(&index[0].key, None, None)
      .await?
      .ok_or("missing index key")?;

    // Probe committed storage before each ALTER, after the statement and after rollback.
    let unchanged = async || -> TestResult {
      assert_eq!(engine.db_epoch(org, db), epoch, "{sql}");
      assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&base));
      assert!(dir_meta(&engine, org, db, "leaked").is_none());
      assert_eq!(
        kv.get_versioned(&obj, None, None).await?.as_ref(),
        Some(&descriptor)
      );
      assert_eq!(
        kv.get_versioned(&ver, None, None).await?.as_ref(),
        Some(&version)
      );
      assert!(kv.get(&diff, None, None).await?.is_none());
      assert_eq!(kv.scan(&rows, None, None).await?, before);
      assert_eq!(kv.scan(&keys, None, None).await?, index);
      assert_eq!(
        kv.get_versioned(&before[0].key, None, None).await?.as_ref(),
        Some(&row)
      );
      assert_eq!(
        kv.get_versioned(&index[0].key, None, None).await?.as_ref(),
        Some(&entry)
      );
      assert!(
        GcQueue::new()
          .pending_li(&kv, TimeoutBudget::empty())
          .await?
          .is_empty()
      );
      Ok(())
    };
    run(&mut session, "BEGIN").await?;
    if let Some(prior) = prior {
      run(&mut session, prior).await?;
    }
    unchanged().await?;
    let err_sqlstate = match expected {
      Expected::Reject => {
        let state = run_err(&mut session, sql).await?.sqlstate;
        assert_eq!(state, "0A000", "{sql}");
        Some(state)
      }
      Expected::Duplicate => {
        let state = run_err(&mut session, sql).await?.sqlstate;
        assert_eq!(state, "42701", "{sql}");
        Some(state)
      }
      Expected::NoopRollback | Expected::NoopCommit => {
        run(&mut session, sql).await?;
        assert_eq!(cell(&run(&mut session, TYPE_QUERY).await?, 0, 0), "bigint");
        run(&mut session, "INSERT INTO w VALUES (2,4294967297,7)").await?;
        None
      }
    };
    unchanged().await?;
    // Catalog reads do not need the writer's exclusive table lock.
    assert_eq!(cell(&run(&mut reader, TYPE_QUERY).await?, 0, 0), "integer");
    if matches!(expected, Expected::NoopCommit) {
      run(&mut session, "COMMIT").await?;
      let after_epoch = engine.db_epoch(org, db);
      assert_eq!(after_epoch, epoch + 1);
      let changed = kv
        .get_versioned(&ver, None, None)
        .await?
        .ok_or("lost schema")?;
      // An ignored ADD must not publish a second schema change.
      assert_eq!(
        SchemaVerState::decode(Some(&changed.val))?
          .db_ver
          .ok_or("missing new version")?
          .version,
        next
      );
      let published = kv
        .get_versioned(&obj, None, None)
        .await?
        .ok_or("lost descriptor")?;
      assert_eq!(published.version, changed.version);
      assert_eq!(
        kv.get_versioned(&before[0].key, None, None)
          .await?
          .ok_or("lost row")?
          .version,
        published.version
      );
      let reader_col_type = cell(&run(&mut reader, TYPE_QUERY).await?, 0, 0);
      assert_eq!(reader_col_type, "bigint");
      let visible = run(&mut reader, INDEX_QUERY).await?;
      assert_eq!(visible.row_li.len(), 1);
      let visible_a = cell(&visible, 0, 0);
      assert_eq!(visible_a, "4294967297");
      let out = run(&mut session, INDEX_QUERY).await?;
      assert_eq!(out.row_li.len(), 1);
      assert_eq!(cell(&out, 0, 0), "4294967297");
      return Ok(BoundaryOutcome {
        epoch_delta: after_epoch - epoch,
        reader_col_type,
        visible_val: Some(visible_a),
        err_sqlstate,
      });
    }
    run(&mut session, "ROLLBACK").await?;
    unchanged().await?;
    let reader_col_type = cell(&run(&mut reader, TYPE_QUERY).await?, 0, 0);
    assert_eq!(reader_col_type, "integer");
    assert!(run(&mut reader, INDEX_QUERY).await?.row_li.is_empty());
    assert_eq!(cell(&run(&mut session, TYPE_QUERY).await?, 0, 0), "integer");
    let out = run(&mut session, "SELECT a,b FROM public.w ORDER BY id").await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell(&out, 0, 0), "-3");
    assert_eq!(cell(&out, 0, 1), "5");
    if volatile {
      let seq = run(&mut session, "SELECT nextval('w_seq')").await?;
      assert_eq!(cell(&seq, 0, 0), "1");
    }
    Ok(BoundaryOutcome {
      epoch_delta: engine.db_epoch(org, db) - epoch,
      reader_col_type,
      visible_val: None,
      err_sqlstate,
    })
  }))
}

#[test]
fn st1_24_boundary_rejects_drop_before_or_after_type() -> TestResult {
  for sql in [
    "ALTER TABLE w ALTER COLUMN a TYPE bigint, DROP COLUMN b",
    "ALTER TABLE w DROP COLUMN b, ALTER COLUMN a TYPE bigint",
  ] {
    let out = verify(None, sql, Expected::Reject)?;
    assert_eq!(out.err_sqlstate, Some("0A000"));
    assert_eq!(out.state(), (0, "integer", None));
  }
  Ok(())
}

#[test]
fn st1_24_boundary_rejects_online_add_before_or_after_type() -> TestResult {
  for sql in [
    "ALTER TABLE w ALTER COLUMN a TYPE bigint, ADD COLUMN n bigint DEFAULT nextval('w_seq')",
    "ALTER TABLE w ADD COLUMN n bigint DEFAULT nextval('w_seq'), ALTER COLUMN a TYPE bigint",
  ] {
    let out = verify(None, sql, Expected::Reject)?;
    assert_eq!(out.err_sqlstate, Some("0A000"));
    assert_eq!(out.state(), (0, "integer", None));
  }
  Ok(())
}

#[test]
fn st1_24_boundary_rejects_independent_publication_after_widening() -> TestResult {
  for sql in [
    RENAME,
    MOVE,
    "ALTER TABLE w DROP COLUMN b",
    "ALTER TABLE w ADD COLUMN u integer UNIQUE",
    "ALTER TABLE w ADD COLUMN n bigint DEFAULT nextval('w_seq')",
  ] {
    let out = verify(Some(WIDEN), sql, Expected::Reject)?;
    assert_eq!(out.err_sqlstate, Some("0A000"));
    assert_eq!(out.state(), (0, "integer", None));
  }
  Ok(())
}

#[test]
fn st1_24_boundary_rejects_rename_after_private_index() -> TestResult {
  let out = verify(Some("CREATE INDEX w_a ON w(a)"), RENAME, Expected::Reject)?;
  assert_eq!(out.err_sqlstate, Some("0A000"));
  assert_eq!(out.state(), (0, "integer", None));
  Ok(())
}

#[test]
fn st1_24_boundary_existing_column_noop_rollback() -> TestResult {
  let out = verify(Some(WIDEN), NOOP, Expected::NoopRollback)?;
  assert_eq!(out.state(), (0, "integer", None));
  Ok(())
}

#[test]
fn st1_24_boundary_existing_column_noop_commit() -> TestResult {
  let out = verify(Some(WIDEN), NOOP, Expected::NoopCommit)?;
  assert_eq!(out.state(), (1, "bigint", Some("4294967297")));
  Ok(())
}

#[test]
fn st1_24_routine_noop_inherits_private_column_without_publication() -> TestResult {
  let out = verify(Some(WIDEN), CALL_NOOP, Expected::NoopRollback)?;
  assert_eq!(out.state(), (0, "integer", None));
  Ok(())
}

#[test]
fn st1_24_routine_widen_then_noop_publishes_once() -> TestResult {
  let out = verify(None, CALL_BOTH, Expected::NoopCommit)?;
  assert_eq!(out.state(), (1, "bigint", Some("4294967297")));
  Ok(())
}

#[test]
fn st1_24_routine_noop_before_widen_publishes_once() -> TestResult {
  let out = verify(None, CALL_REVERSE, Expected::NoopCommit)?;
  assert_eq!(out.state(), (1, "bigint", Some("4294967297")));
  Ok(())
}

#[test]
fn st1_24_other_table_noop_leaves_private_type_unpublished() -> TestResult {
  let rolled_back = verify(Some(WIDEN), CALL_OTHER, Expected::NoopRollback)?;
  assert_eq!(rolled_back.state(), (0, "integer", None));
  let committed = verify(Some(WIDEN), OTHER_NOOP, Expected::NoopCommit)?;
  assert_eq!(committed.state(), (1, "bigint", Some("4294967297")));
  Ok(())
}

#[test]
fn st1_24_other_table_ignored_add_and_missing_column_do_not_publish() -> TestResult {
  let out = verify(Some(WIDEN), OTHER_DROP, Expected::NoopCommit)?;
  assert_eq!(out.state(), (1, "bigint", Some("4294967297")));
  Ok(())
}

#[test]
fn st1_24_other_table_missing_constraint_and_ignored_add_do_not_publish() -> TestResult {
  let out = verify(Some(WIDEN), OTHER_CONSTRAINT, Expected::NoopRollback)?;
  assert_eq!(out.state(), (0, "integer", None));
  Ok(())
}

#[test]
fn st1_24_dynamic_ignored_add_accepts_nested_comments() -> TestResult {
  let out = verify(Some(WIDEN), CALL_COMMENT, Expected::NoopCommit)?;
  assert_eq!(out.state(), (1, "bigint", Some("4294967297")));
  Ok(())
}

#[test]
fn st1_24_dynamic_ignored_drop_accepts_comments() -> TestResult {
  let out = verify(Some(WIDEN), CALL_DROP, Expected::NoopRollback)?;
  assert_eq!(out.state(), (0, "integer", None));
  Ok(())
}

#[test]
fn st1_24_dynamic_comment_cannot_suppress_duplicate_column_error() -> TestResult {
  let out = verify(Some(WIDEN), CALL_DUPLICATE, Expected::Duplicate)?;
  assert_eq!(out.err_sqlstate, Some("42701"));
  assert_eq!(out.state(), (0, "integer", None));
  Ok(())
}

#[test]
fn st1_24_ignored_add_does_not_hide_real_action() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      "CREATE TABLE w(id bigint PRIMARY KEY, b integer)",
    )
    .await?;
    let epoch = engine.db_epoch(org, db);
    run(
      &mut session,
      "ALTER TABLE w ADD COLUMN IF NOT EXISTS b integer, ADD COLUMN c integer",
    )
    .await?;
    assert_eq!(engine.db_epoch(org, db), epoch + 1);
    run(&mut session, "INSERT INTO w VALUES (1,5,7)").await?;
    assert_eq!(
      cell(&run(&mut session, "SELECT c FROM w").await?, 0, 0),
      "7"
    );
    let epoch = engine.db_epoch(org, db);
    run(
      &mut session,
      "ALTER TABLE w DROP COLUMN IF EXISTS absent, ADD COLUMN d integer DEFAULT 11, \
       DROP CONSTRAINT IF EXISTS absent",
    )
    .await?;
    assert_eq!(engine.db_epoch(org, db), epoch + 1);
    assert_eq!(
      cell(&run(&mut session, "SELECT d FROM w").await?, 0, 0),
      "11"
    );
    Ok(())
  }))
}

#[test]
fn st1_26_missing_column_preserves_quoted_data_and_catalog() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE t(id int PRIMARY KEY, "B" int)"#,
    )
    .await?;
    run(&mut session, "INSERT INTO t VALUES (1,42)").await?;
    let base = dir_meta(&engine, org, db, "t").ok_or("missing table")?;
    let epoch = engine.db_epoch(org, db);
    for sql in [
      "ALTER TABLE t DROP COLUMN IF EXISTS b",
      r#"ALTER TABLE t DROP COLUMN IF EXISTS B, ADD COLUMN IF NOT EXISTS "B" int PRIMARY KEY"#,
    ] {
      run(&mut session, sql).await?;
      assert_eq!(engine.db_epoch(org, db), epoch);
      assert_eq!(dir_meta(&engine, org, db, "t").as_ref(), Some(&base));
      assert_eq!(
        cell(&run(&mut session, r#"SELECT "B" FROM t"#).await?, 0, 0),
        "42"
      );
    }
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t DROP COLUMN b")
        .await?
        .sqlstate,
      "42703"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "t").as_ref(), Some(&base));
    Ok(())
  }))
}

#[test]
fn st1_26_drop_only_the_named_column_and_its_check() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE t(id int PRIMARY KEY, "B" int, b int,
         CONSTRAINT keep_upper CHECK ("B" > 0), CONSTRAINT drop_lower CHECK (b > 0))"#,
    )
    .await?;
    run(&mut session, "INSERT INTO t VALUES (1,42,13)").await?;
    run(&mut session, "ALTER TABLE t DROP COLUMN B").await?;
    let meta = dir_meta(&engine, org, db, "t").ok_or("missing table")?;
    assert!(
      meta
        .constraint_li
        .iter()
        .any(|con| con.name.as_str() == "keep_upper")
    );
    assert!(
      !meta
        .constraint_li
        .iter()
        .any(|con| con.name.as_str() == "drop_lower")
    );
    assert_eq!(
      cell(&run(&mut session, r#"SELECT "B" FROM t"#).await?, 0, 0),
      "42"
    );

    run(
      &mut session,
      r#"CREATE TABLE u(id int PRIMARY KEY, b int, "B" int)"#,
    )
    .await?;
    run(&mut session, "INSERT INTO u VALUES (1,13,42)").await?;
    run(&mut session, r#"ALTER TABLE u DROP COLUMN "B""#).await?;
    let remaining = dir_meta(&engine, org, db, "u").ok_or("missing table")?;
    assert!(
      remaining
        .column_li
        .iter()
        .any(|col| !col.dropped && col.name.as_str() == "b")
    );
    assert!(
      !remaining
        .column_li
        .iter()
        .any(|col| !col.dropped && col.name.as_str() == "B")
    );
    assert_eq!(
      cell(&run(&mut session, "SELECT b FROM u").await?, 0, 0),
      "13"
    );
    Ok(())
  }))
}

#[test]
fn st1_26_constraint_drop_preserves_quoted_unique_index_until_named() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE t(id int PRIMARY KEY, v int, CONSTRAINT "Uq" UNIQUE (v))"#,
    )
    .await?;
    run(&mut session, "INSERT INTO t VALUES (1,42)").await?;
    let base = dir_meta(&engine, org, db, "t").ok_or("missing table")?;
    let epoch = engine.db_epoch(org, db);
    run(&mut session, "ALTER TABLE t DROP CONSTRAINT IF EXISTS UQ").await?;
    assert_eq!(
      run_err(&mut session, "ALTER TABLE t DROP CONSTRAINT uq")
        .await?
        .sqlstate,
      "42704"
    );
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "t").as_ref(), Some(&base));
    let insert = "INSERT INTO t VALUES (2,42)";
    assert_eq!(run_err(&mut session, insert).await?.sqlstate, "23505");
    run(&mut session, r#"ALTER TABLE t DROP CONSTRAINT "Uq""#).await?;
    run(&mut session, insert).await?;
    assert_eq!(
      cell(&run(&mut session, "SELECT count(*) FROM t").await?, 0, 0),
      "2"
    );
    Ok(())
  }))
}

#[test]
fn st1_26_generated_dependency_requires_the_exact_source_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE t(id int PRIMARY KEY, "B" int, v int GENERATED ALWAYS AS ("B" + 1) STORED)"#,
    )
    .await?;
    let base = dir_meta(&engine, org, db, "t").ok_or("missing table")?;
    let epoch = engine.db_epoch(org, db);
    run(&mut session, "ALTER TABLE t DROP COLUMN IF EXISTS b").await?;
    for (sql, state) in [
      ("ALTER TABLE t DROP COLUMN b", "42703"),
      (r#"ALTER TABLE t DROP COLUMN IF EXISTS "B""#, "2BP01"),
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, state);
    }
    assert_eq!(engine.db_epoch(org, db), epoch);
    assert_eq!(dir_meta(&engine, org, db, "t").as_ref(), Some(&base));
    Ok(())
  }))
}

#[test]
fn st1_26_bare_session_user_is_not_a_column_dependency() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE t(id int PRIMARY KEY, "session_user" text,
         CONSTRAINT keep_session CHECK (SESSION_USER IS NOT NULL AND id > 0),
         CONSTRAINT quoted_user CHECK ("session_user" IS NOT NULL),
         CONSTRAINT qualified_user CHECK (t.session_user IS NOT NULL))"#,
    )
    .await?;
    run(&mut session, "INSERT INTO t VALUES (1,'row-user')").await?;
    let out = run(
      &mut session,
      r#"SELECT session_user, "session_user", t.session_user FROM t"#,
    )
    .await?;
    assert_eq!(cell(&out, 0, 0), "alice");
    assert_eq!(cell(&out, 0, 1), "row-user");
    assert_eq!(cell(&out, 0, 2), "row-user");
    run(&mut session, r#"ALTER TABLE t DROP COLUMN "session_user""#).await?;
    let meta = dir_meta(&engine, org, db, "t").ok_or("missing table")?;
    let has = |name: &str| {
      meta
        .constraint_li
        .iter()
        .any(|con| con.name.as_str() == name)
    };
    assert!(has("keep_session"));
    assert!(!has("quoted_user"));
    assert!(!has("qualified_user"));
    assert_eq!(
      run_err(&mut session, "INSERT INTO t(id) VALUES (-2)")
        .await?
        .sqlstate,
      "23514"
    );
    run(&mut session, "INSERT INTO t(id) VALUES (2)").await?;
    Ok(())
  }))
}

#[test]
fn st1_26_generated_value_and_check_survive_dropping_case_sibling() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    run(
      &mut session,
      r#"CREATE TABLE g(id int PRIMARY KEY, "B" int, b int,
         v int GENERATED ALWAYS AS ("B" + 1) STORED,
         CONSTRAINT positive_upper CHECK ("B" > 0))"#,
    )
    .await?;
    run(&mut session, r#"INSERT INTO g(id,"B",b) VALUES (1,41,7)"#).await?;
    let query = "SELECT v FROM g ORDER BY id";
    assert_eq!(cell(&run(&mut session, query).await?, 0, 0), "42");
    run(&mut session, "ALTER TABLE g DROP COLUMN b").await?;
    assert_eq!(
      run_err(&mut session, r#"INSERT INTO g(id,"B") VALUES (2,-1)"#)
        .await?
        .sqlstate,
      "23514"
    );
    run(&mut session, r#"INSERT INTO g(id,"B") VALUES (2,12)"#).await?;
    let out = run(&mut session, query).await?;
    assert_eq!(cell(&out, 0, 0), "42");
    assert_eq!(cell(&out, 1, 0), "13");
    assert_eq!(
      run_err(&mut session, r#"ALTER TABLE g DROP COLUMN "B""#)
        .await?
        .sqlstate,
      "2BP01"
    );
    Ok(())
  }))
}

#[test]
fn st1_26_fk_on_case_sibling_does_not_pin_the_primary_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    for sql in [
      r#"CREATE TABLE p("B" int PRIMARY KEY, b int UNIQUE)"#,
      "CREATE TABLE c(id int PRIMARY KEY, v int REFERENCES p(b))",
      "ALTER TABLE p DROP CONSTRAINT p_pkey",
      "INSERT INTO p VALUES (11,42)",
      "INSERT INTO c VALUES (1,42)",
    ] {
      run(&mut session, sql).await?;
    }
    assert_eq!(
      run_err(&mut session, "INSERT INTO c VALUES (2,11)")
        .await?
        .sqlstate,
      "23503"
    );
    assert_eq!(
      run_err(&mut session, "DELETE FROM p").await?.sqlstate,
      "23503"
    );
    Ok(())
  }))
}

#[test]
fn st1_26_fk_validates_existing_rows_and_protects_the_exact_primary_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    for sql in [
      r#"CREATE TABLE p(b int UNIQUE, "B" int PRIMARY KEY)"#,
      "CREATE TABLE c(id int PRIMARY KEY, v int)",
      "INSERT INTO p VALUES (11,42)",
      "INSERT INTO c VALUES (1,42)",
      r#"ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (v) REFERENCES p("B")"#,
    ] {
      run(&mut session, sql).await?;
    }
    for sql in [
      "ALTER TABLE p DROP CONSTRAINT p_pkey",
      r#"ALTER TABLE p DROP COLUMN "B""#,
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "2BP01");
    }
    run(&mut session, "INSERT INTO c VALUES (2,42)").await?;
    assert_eq!(
      run_err(&mut session, "INSERT INTO c VALUES (3,11)")
        .await?
        .sqlstate,
      "23503"
    );
    Ok(())
  }))
}

#[test]
fn st1_26_fk_missing_reference_does_not_bind_a_quoted_sibling() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_, mut session, ..) = new_session().await?;
    run(&mut session, r#"CREATE TABLE p("B" int PRIMARY KEY)"#).await?;
    run(&mut session, "CREATE TABLE c(v int)").await?;
    let missing = "ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (v) REFERENCES p(B)";
    assert_eq!(run_err(&mut session, missing).await?.sqlstate, "42703");
    run(
      &mut session,
      r#"ALTER TABLE c ADD CONSTRAINT fk FOREIGN KEY (v) REFERENCES p("B")"#,
    )
    .await?;
    assert_eq!(
      run_err(&mut session, "ALTER TABLE p DROP CONSTRAINT p_pkey")
        .await?
        .sqlstate,
      "2BP01"
    );
    Ok(())
  }))
}

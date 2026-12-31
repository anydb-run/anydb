//! Regression coverage for card `fd1_15`: `TRUNCATE ... RESTART IDENTITY`
//! rewinds an owned sequence to its declared start instead of its minimum.

use anydb_base::{SchemaId, TimeoutBudget};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::{Fixture, build};
use crate::{
  pl_sql::{cell_str, exec_all},
  support::MockSession,
};

type TestResult = Result<(), String>;
type SeqState = (i64, i64, i64, i64, bool);

/// `(start, min_value, increment, current_val, called)` of one public sequence.
fn seq_state(f: &Fixture, name: &str) -> Result<SeqState, String> {
  let dir = f.engine.probe().dir.borrow();
  let entry = dir
    .sequence_in(f.org_id, f.db_id, SchemaId::new(1), name)
    .ok_or_else(|| format!("{name} missing"))?;
  Ok((
    entry.meta.start,
    entry.meta.min_value,
    entry.meta.increment,
    entry.current_val,
    entry.called,
  ))
}

async fn nextval(session: &mut MockSession, name: &str) -> Result<String, String> {
  cell_str(session, &format!("SELECT nextval('{name}')"))
    .await?
    .ok_or_else(|| format!("missing nextval value for {name}"))
}

async fn reload(f: &Fixture) -> Result<(), String> {
  f.engine.mark_db_stale(f.org_id, f.db_id, 0, None);
  f.engine
    .ensure_db_loaded(f.org_id, f.db_id, TimeoutBudget::empty())
    .await
    .map(|_| ())
    .map_err(|err| err.to_string())
}

#[test]
fn truncate_restart_identity_rewinds_the_owned_sequence_to_its_start() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE TABLE tr_t (id bigint);\
       CREATE SEQUENCE tr_s MINVALUE 1 START WITH 10 INCREMENT BY 1;\
       ALTER SEQUENCE tr_s OWNED BY tr_t.id;",
    )
    .await?;
    let (start, min_value, increment, _, called) = seq_state(&f, "tr_s")?;
    assert_eq!(start, 10, "the declared start must stay 10");
    assert_eq!(min_value, 1, "the declared minimum must stay 1");
    assert_eq!(increment, 1, "the declared increment must stay 1");
    assert!(!called, "a fresh sequence must not be called yet");

    assert_eq!(nextval(&mut f.admin, "tr_s").await?, "10");
    assert_eq!(nextval(&mut f.admin, "tr_s").await?, "11");

    // Control sample: `ALTER SEQUENCE ... RESTART` without an explicit value.
    exec_all(&mut f.admin, "ALTER SEQUENCE tr_s RESTART").await?;
    let control = nextval(&mut f.admin, "tr_s").await?;
    assert_eq!(control, "10", "the restart control sample must start at 10");
    assert_eq!(nextval(&mut f.admin, "tr_s").await?, "11");
    assert_eq!(nextval(&mut f.admin, "tr_s").await?, "12");

    exec_all(&mut f.admin, "TRUNCATE tr_t RESTART IDENTITY").await?;
    let (start, min_value, increment, cursor, called) = seq_state(&f, "tr_s")?;
    assert_eq!(
      (start, min_value, increment),
      (10, 1, 1),
      "the reset must keep the declaration"
    );
    assert_eq!(
      cursor, 10,
      "the persistent cursor must use the declared start instead of the minimum"
    );
    assert!(!called, "the reset cursor must clear the called flag");

    // A cold reload keeps the reset cursor and its declaration.
    reload(&f).await?;
    let (start, min_value, increment, cursor, called) = seq_state(&f, "tr_s")?;
    assert_eq!((start, min_value, increment), (10, 1, 1));
    assert_eq!(cursor, 10, "the reset cursor must survive a reload");
    assert!(!called, "the reset must survive a reload");

    // The first value after the reload equals the control sample.
    assert_eq!(
      nextval(&mut f.admin, "tr_s").await?,
      control,
      "both restart paths must start at the same value"
    );
    assert_eq!(nextval(&mut f.admin, "tr_s").await?, "11");
    assert_eq!(nextval(&mut f.admin, "tr_s").await?, "12");

    // Further allocations keep increasing across another reload.
    reload(&f).await?;
    let next: i64 = nextval(&mut f.admin, "tr_s")
      .await?
      .parse()
      .map_err(|err| format!("bad nextval: {err}"))?;
    assert!(next > 12, "the reload rewound the sequence to {next}");
    Ok(())
  }))
}

#[test]
fn truncate_restart_identity_tracks_the_start_and_other_sequences() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let mut f = build().await?;
    exec_all(
      &mut f.admin,
      "CREATE TABLE keep_t (id bigint);\
       CREATE SEQUENCE keep_s MINVALUE 1 START WITH 10 INCREMENT BY 1;\
       ALTER SEQUENCE keep_s OWNED BY keep_t.id;\
       CREATE SEQUENCE free_s MINVALUE 1 START WITH 30;\
       CREATE TABLE ser_t (id serial PRIMARY KEY, v text);\
       INSERT INTO ser_t (v) VALUES ('a');",
    )
    .await?;
    assert_eq!(nextval(&mut f.admin, "keep_s").await?, "10");
    assert_eq!(nextval(&mut f.admin, "keep_s").await?, "11");
    assert_eq!(nextval(&mut f.admin, "free_s").await?, "30");

    // A plain truncate keeps the owned cursor and its called flag.
    exec_all(&mut f.admin, "TRUNCATE keep_t").await?;
    assert_eq!(
      seq_state(&f, "keep_s")?.3,
      11,
      "CONTINUE IDENTITY must keep the cursor"
    );
    assert!(
      seq_state(&f, "keep_s")?.4,
      "CONTINUE IDENTITY must keep the called flag"
    );
    assert_eq!(nextval(&mut f.admin, "keep_s").await?, "12");

    // An updated declared start feeds the restart target.
    exec_all(&mut f.admin, "ALTER SEQUENCE keep_s START WITH 20").await?;
    exec_all(&mut f.admin, "TRUNCATE keep_t RESTART IDENTITY").await?;
    assert_eq!(
      seq_state(&f, "keep_s")?.0,
      20,
      "ALTER SEQUENCE START WITH must update the declaration"
    );
    assert_eq!(
      seq_state(&f, "keep_s")?.3,
      20,
      "the reset must use the updated start"
    );
    assert!(
      !seq_state(&f, "keep_s")?.4,
      "the reset must clear the called flag"
    );
    assert_eq!(nextval(&mut f.admin, "keep_s").await?, "20");
    assert_eq!(nextval(&mut f.admin, "keep_s").await?, "21");

    // A sequence without an owner is untouched by the same statement.
    assert_eq!(
      seq_state(&f, "free_s")?.3,
      30,
      "an unowned sequence must keep its cursor"
    );
    assert_eq!(nextval(&mut f.admin, "free_s").await?, "31");
    let free_cursor = seq_state(&f, "free_s")?;

    // The default serial sample restarts at its minimum.
    exec_all(&mut f.admin, "TRUNCATE ser_t RESTART IDENTITY").await?;
    exec_all(&mut f.admin, "INSERT INTO ser_t (v) VALUES ('b')").await?;
    assert_eq!(
      cell_str(&mut f.admin, "SELECT id FROM ser_t")
        .await?
        .as_deref(),
      Some("1"),
      "a serial sequence whose start equals its minimum must restart at 1"
    );

    // A statement cancelled before the reset leaves every cursor untouched.
    let cursor_before = seq_state(&f, "keep_s")?;
    let abort = AbortSource::new();
    abort.abort();
    let diag = f
      .admin
      .execute_simple(
        "TRUNCATE keep_t RESTART IDENTITY",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .err()
      .ok_or("a cancelled truncate must not succeed")?;
    assert_eq!(diag.sqlstate, "57014", "{}", diag.message);
    assert_eq!(
      seq_state(&f, "keep_s")?,
      cursor_before,
      "a cancelled truncate must not reset an owned sequence"
    );
    assert_eq!(
      seq_state(&f, "free_s")?,
      free_cursor,
      "a cancelled truncate must not touch an unowned sequence"
    );
    Ok(())
  }))
}

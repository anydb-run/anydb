//! Default trim removes only spaces and keeps fixed-width trailing whitespace.

use std::{error, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn new_session()
-> Result<EmbedSqlSession<ScopedMemKvStore, support::TestPlane>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("la529", "la529_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)?.identity.clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

async fn exec_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
  text: &str,
) -> Result<RowList, Box<PgDiag>> {
  let abort = AbortSource::new();
  let out_li = session
    .execute_simple(text, TimeoutBudget::new(None, None, None), &abort.token())
    .await?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect());
      }
    }
  }
  Ok(row_li)
}

async fn run_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  exec_sql(session, text)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

fn assert_row_texts(row: &[Option<Vec<u8>>], expected: &[&str]) {
  assert_eq!(row.len(), expected.len());
  for (index, value) in expected.iter().enumerate() {
    assert_eq!(
      cell_text(row, index).as_deref(),
      Some(*value),
      "column {index}"
    );
  }
}

#[test]
fn default_trim_removes_only_spaces_and_bpchar_keeps_trailing_tabs() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE la529_text (id int PRIMARY KEY, c text)",
    )
    .await?;
    run_sql(
      &mut s,
      "INSERT INTO la529_text VALUES
        (1, '  x  '),
        (2, 'x' || chr(9)),
        (3, 'x' || chr(10)),
        (4, 'x' || chr(160))",
    )
    .await?;

    let rows = run_sql(
      &mut s,
      "SELECT btrim(c), ltrim(c), rtrim(c), trim(c)
       FROM la529_text WHERE id = 1",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_row_texts(&rows[0], &["x", "x  ", "  x", "x"]);

    for (id, value) in [(2, "x\t"), (3, "x\n"), (4, "x\u{a0}")] {
      let sql =
        format!("SELECT btrim(c), ltrim(c), rtrim(c), trim(c) FROM la529_text WHERE id = {id}");
      let rows = run_sql(&mut s, &sql).await?;
      assert_eq!(rows.len(), 1);
      assert_row_texts(&rows[0], &[value, value, value, value]);
    }

    let rows = run_sql(
      &mut s,
      "SELECT rtrim(c), rtrim(c, chr(9)) FROM la529_text WHERE id = 2",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_row_texts(&rows[0], &["x\t", "x"]);

    run_sql(
      &mut s,
      "CREATE TABLE la529_fixed (id int PRIMARY KEY, c char(2))",
    )
    .await?;
    run_sql(
      &mut s,
      "INSERT INTO la529_fixed VALUES
        (1, 'x'),
        (2, 'x' || chr(9)),
        (3, 'x' || chr(10)),
        (4, 'x' || chr(160))",
    )
    .await?;
    let rows = run_sql(
      &mut s,
      "SELECT id FROM la529_fixed WHERE c = 'x' ORDER BY id",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_row_texts(&rows[0], &["1"]);

    run_sql(
      &mut s,
      "CREATE TABLE la529_left (id int PRIMARY KEY, c char(2))",
    )
    .await?;
    run_sql(
      &mut s,
      "CREATE TABLE la529_right (id int PRIMARY KEY, c char(2))",
    )
    .await?;
    run_sql(
      &mut s,
      "INSERT INTO la529_left VALUES
        (1, 'x'), (2, 'x' || chr(9)), (3, 'x' || chr(10)), (4, 'x' || chr(160))",
    )
    .await?;
    run_sql(
      &mut s,
      "INSERT INTO la529_right VALUES
        (10, 'x'), (11, 'x' || chr(9)), (12, 'x' || chr(10)), (13, 'x' || chr(160))",
    )
    .await?;
    let rows = run_sql(
      &mut s,
      "SELECT a.id, b.id FROM la529_left a JOIN la529_right b ON a.c = b.c
       ORDER BY a.id, b.id",
    )
    .await?;
    assert_eq!(rows.len(), 4);
    for (offset, row) in rows.iter().enumerate() {
      assert_eq!(cell_text(row, 0), Some((offset + 1).to_string()));
      assert_eq!(cell_text(row, 1), Some((offset + 10).to_string()));
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

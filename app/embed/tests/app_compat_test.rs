//! Generic compatibility fixes required by the Miniflux E2E adapter.
//!
//! One embedded instance is process-wide, so the whole suite shares one
//! session and runs its sections sequentially.

use std::{error, str::from_utf8};

use anydb::{AnyDbConfig, AnyDbInstance, QueryOutcome, SessionHandle};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn exec(
  session: &mut SessionHandle,
  sql: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  session.execute(sql).await.map_err(diag)
}

async fn exec_all(
  session: &mut SessionHandle,
  sql_li: &[&str],
) -> Result<(), Box<dyn error::Error>> {
  for sql in sql_li {
    exec(session, sql).await?;
  }
  Ok(())
}

async fn first_col(
  session: &mut SessionHandle,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let out = exec(session, sql).await?;
  Ok(
    out
      .row_li
      .iter()
      .filter_map(|row| row.first())
      .map(|cell| {
        cell.as_deref().map_or_else(String::new, |raw| {
          from_utf8(raw).unwrap_or_default().to_owned()
        })
      })
      .collect(),
  )
}

async fn scalar(session: &mut SessionHandle, sql: &str) -> Result<String, Box<dyn error::Error>> {
  let out = exec(session, sql).await?;
  Ok(
    out
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_deref())
      .map_or_else(String::new, |raw| {
        from_utf8(raw).unwrap_or_default().to_owned()
      }),
  )
}

#[test]
fn miniflux_compat_suite() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    // ALTER TABLE ... RENAME TO followed by ADD COLUMN ... DEFAULT.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_rename (id int8, label text)",
        "ALTER TABLE app_rename RENAME TO app_rename2",
        "ALTER TABLE app_rename2 ADD COLUMN extra text NOT NULL DEFAULT 'x'",
      ],
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "INSERT INTO app_rename2 (id, label) VALUES (1, 'a') RETURNING extra",
      )
      .await?,
      "x"
    );

    // RENAME [COLUMN] old TO new and ALTER COLUMN SET DEFAULT / SET NOT NULL.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_column (id int8, old_name text DEFAULT 'a')",
        "INSERT INTO app_column (id) VALUES (1)",
        "ALTER TABLE app_column RENAME old_name TO new_name",
        "ALTER TABLE app_column ALTER COLUMN new_name SET DEFAULT 'b'",
        "ALTER TABLE app_column ALTER COLUMN new_name SET NOT NULL",
      ],
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT new_name FROM app_column WHERE id = 1").await?,
      "a"
    );
    assert_eq!(
      scalar(
        &mut session,
        "INSERT INTO app_column (id) VALUES (2) RETURNING new_name",
      )
      .await?,
      "b"
    );

    // A numeric column default must be stored with the column type.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_numeric (id int8, amount numeric DEFAULT 1)",
        "INSERT INTO app_numeric (id) VALUES (1)",
      ],
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT amount::text FROM app_numeric WHERE id = 1"
      )
      .await?,
      "1"
    );

    // `substring(text FOR count)` and `extract(epoch FROM interval)`.
    assert_eq!(
      scalar(&mut session, "SELECT substring('abcdef' for 3)").await?,
      "abc"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT (extract(epoch from now() - now()) = 0)::text",
      )
      .await?,
      "true"
    );

    // `encode`, `sha256` and `convert_to`/`convert_from`.
    assert_eq!(
      scalar(
        &mut session,
        "SELECT encode(sha256(convert_to('abc', 'UTF8')), 'hex')",
      )
      .await?,
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT convert_from(convert_to('中文', 'UTF8'), 'UTF8')",
      )
      .await?,
      "中文"
    );
    assert_eq!(
      scalar(
        &mut session,
        "SELECT encode(decode('00ff', 'hex'), 'base64')"
      )
      .await?,
      "AP8="
    );

    // SQL cursors opened with DECLARE and consumed with FETCH.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_cursor (id int8)",
        "INSERT INTO app_cursor VALUES (1), (2), (3)",
        "BEGIN",
        "DECLARE app_cur CURSOR FOR SELECT id FROM app_cursor ORDER BY id",
      ],
    )
    .await?;
    assert_eq!(scalar(&mut session, "FETCH NEXT FROM app_cur").await?, "1");
    assert_eq!(scalar(&mut session, "FETCH NEXT FROM app_cur").await?, "2");
    exec_all(&mut session, &["CLOSE app_cur", "COMMIT"]).await?;

    // Data-modifying CTEs feeding INSERT ... SELECT and a counting SELECT.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_cte_src (id int8 primary key, label text, keep bool)",
        "CREATE TABLE app_cte_dst (id int8 primary key, label text)",
        "INSERT INTO app_cte_src VALUES (1, 'one', false), (2, 'two', true), (3, 'three', false)",
      ],
    )
    .await?;
    exec(
      &mut session,
      "WITH moved AS (DELETE FROM app_cte_src WHERE keep IS FALSE RETURNING id, label) \
       INSERT INTO app_cte_dst (id, label) SELECT id, label FROM moved ON CONFLICT (id) DO NOTHING",
    )
    .await?;
    assert_eq!(
      scalar(&mut session, "SELECT count(*) FROM app_cte_dst").await?,
      "2"
    );
    assert_eq!(
      scalar(
        &mut session,
        "WITH updated AS (UPDATE app_cte_dst SET label = upper(label) RETURNING id) \
         SELECT count(*) FROM updated",
      )
      .await?,
      "2"
    );

    // `USING` after `ALTER COLUMN ... TYPE` is case-insensitive, and the
    // trailing expression must not be folded into the target type. Each
    // expression names a different scalar type than the `text` target, so a
    // case-sensitive split would misclassify the column.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_using (id int8, label text)",
        "ALTER TABLE app_using ALTER COLUMN id TYPE text USING (id::bigint)::text",
        "ALTER TABLE app_using ALTER COLUMN label SET DATA TYPE text USING (label::int4)::text",
      ],
    )
    .await?;
    for column in ["id", "label"] {
      let sql = format!(
        "SELECT data_type FROM information_schema.columns \
         WHERE table_name = 'app_using' AND column_name = '{column}'"
      );
      assert_eq!(scalar(&mut session, &sql).await?, "text");
    }
    exec(
      &mut session,
      "ALTER TABLE app_using ALTER COLUMN id SET DATA TYPE text Using (id::int8)::text",
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT data_type FROM information_schema.columns \
         WHERE table_name = 'app_using' AND column_name = 'id'",
      )
      .await?,
      "text"
    );

    // PostgreSQL 19 `extract(hour from interval)` keeps the hour carry.
    for (sql, want) in [
      (
        "SELECT (extract(hour from interval '2 days 03:00:00') = 3)::text",
        "true",
      ),
      (
        "SELECT (extract(hour from interval '27 hours') = 27)::text",
        "true",
      ),
      (
        "SELECT (extract(hour from timestamp '2026-01-03 03:00:00' \
         - timestamp '2026-01-01 00:00:00') = 3)::text",
        "true",
      ),
    ] {
      assert_eq!(scalar(&mut session, sql).await?, want);
    }

    // `now()` is fixed for every row of one statement.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_now (id int8)",
        "INSERT INTO app_now VALUES (1), (2), (3), (4)",
      ],
    )
    .await?;
    assert_eq!(
      scalar(
        &mut session,
        "SELECT count(DISTINCT ts) FROM (SELECT now() AS ts FROM app_now) t",
      )
      .await?,
      "1"
    );

    // Multi-row `INSERT`/`UPDATE ... RETURNING now()` reuses one timestamp.
    exec_all(
      &mut session,
      &[
        "CREATE TABLE app_now_multi (id int8)",
        "INSERT INTO app_now_multi (id) VALUES (1), (2), (3)",
      ],
    )
    .await?;
    for sql in [
      "INSERT INTO app_now_multi (id) VALUES (4), (5), (6) RETURNING now()",
      "UPDATE app_now_multi SET id = id + 10 WHERE id <= 3 RETURNING now()",
    ] {
      let ts_li = first_col(&mut session, sql).await?;
      assert_eq!(ts_li.len(), 3);
      assert!(ts_li.iter().all(|ts| ts == &ts_li[0]));
    }
    for sql in [
      "WITH ins AS (INSERT INTO app_now_multi (id) VALUES (7), (8), (9) \
       RETURNING now() AS ts) SELECT count(DISTINCT ts) FROM ins",
      "WITH upd AS (UPDATE app_now_multi SET id = id + 100 \
       RETURNING now() AS ts) SELECT count(DISTINCT ts) FROM upd",
    ] {
      assert_eq!(scalar(&mut session, sql).await?, "1");
    }

    Ok(())
  }))
}

//! Streaming `COPY TO STDOUT` / `COPY FROM STDIN` regression coverage.
//!
//! The cases cover leaf-partition scans, `TEXT`/RFC 4180 `CSV` encoding and the
//! single-transaction `COPY FROM` path.

use std::{error, rc::Rc, thread::Builder};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::auth_lookup};
use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

fn on_worker<F>(f: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  Builder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(f)
    .map_err(|err| -> Box<dyn error::Error> { err.to_string().into() })?
    .join()
    .map_err(|_| -> Box<dyn error::Error> { "test worker panicked".into() })?
    .map_err(|err| -> Box<dyn error::Error> { err.into() })
}

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn new_session() -> Result<EmbedSqlSession, Box<dyn error::Error>> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(tenant, database, role).identity.clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

async fn run(session: &mut EmbedSqlSession, sql: &str) -> Result<(), Box<dyn error::Error>> {
  session
    .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
    .await
    .map_err(diag)?;
  Ok(())
}

/// Collects every `COPY TO STDOUT` text frame.
async fn copy_out(
  session: &mut EmbedSqlSession,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new();
  let token = abort.token();
  let out = session
    .execute_simple(sql, budget, &token)
    .await
    .map_err(diag)?;
  let binary = match out.as_slice() {
    [ExecOutput::CopyOut(start)] => start.binary,
    _ => return Err("COPY TO output expected".into()),
  };
  if binary {
    return Err("text COPY output expected".into());
  }
  drop(out);
  let mut frame_li = Vec::new();
  while let Some(chunk) = session.next_copy_out(budget, &token).await.map_err(diag)? {
    frame_li.push(String::from_utf8_lossy(&chunk).into_owned());
  }
  Ok(frame_li)
}

/// Collects every `COPY TO STDOUT` binary frame.
async fn copy_out_binary(
  session: &mut EmbedSqlSession,
  sql: &str,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new();
  let token = abort.token();
  let out = session
    .execute_simple(sql, budget, &token)
    .await
    .map_err(diag)?;
  let binary = match out.as_slice() {
    [ExecOutput::CopyOut(start)] => start.binary,
    _ => return Err("COPY TO output expected".into()),
  };
  if !binary {
    return Err("binary COPY output expected".into());
  }
  drop(out);
  let mut stream = Vec::new();
  while let Some(chunk) = session.next_copy_out(budget, &token).await.map_err(diag)? {
    stream.extend_from_slice(&chunk);
  }
  Ok(stream)
}

#[test]
fn binary_copy_to_emits_one_pgcopy_stream() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_bin (id int, tag text)").await?;
      run(
        &mut session,
        "INSERT INTO cp_bin VALUES (1, 'a'), (2, NULL)",
      )
      .await?;
      let stream = copy_out_binary(&mut session, "COPY cp_bin TO STDOUT (FORMAT binary)").await?;
      assert_eq!(&stream[..11], b"PGCOPY\n\xff\r\n\0");
      assert!(stream.ends_with(&(-1_i16).to_be_bytes()));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn partitioned_table_copy_to_text_scans_every_leaf() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(
        &mut session,
        "CREATE TABLE cp_p (id int, tag text) PARTITION BY RANGE (id); \
         CREATE TABLE cp_p_a PARTITION OF cp_p FOR VALUES FROM (0) TO (10); \
         CREATE TABLE cp_p_b PARTITION OF cp_p FOR VALUES FROM (10) TO (20)",
      )
      .await?;
      run(&mut session, "INSERT INTO cp_p VALUES (1, 'a'), (11, 'b')").await?;
      let frame_li = copy_out(&mut session, "COPY cp_p TO STDOUT").await?;
      assert_eq!(frame_li.len(), 2);
      let body = frame_li.concat();
      assert!(body.contains("1\ta\n"));
      assert!(body.contains("11\tb\n"));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_query_to_stdout_streams_the_result() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_q (id int, tag text)").await?;
      run(&mut session, "INSERT INTO cp_q VALUES (1, 'a'), (2, 'b')").await?;
      let frame_li = copy_out(
        &mut session,
        "COPY (SELECT id, tag FROM cp_q ORDER BY id) TO STDOUT",
      )
      .await?;
      assert_eq!(frame_li.concat(), String::from("1\ta\n2\tb\n"));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_to_csv_uses_rfc_4180_quoting() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      run(&mut session, "CREATE TABLE cp_csv (id int, tag text)").await?;
      run(
        &mut session,
        "INSERT INTO cp_csv VALUES (1, 'plain'), (2, 'a,b'), (3, 'say \"hi\"'), (4, 'x\ny')",
      )
      .await?;
      let frame_li = copy_out(&mut session, "COPY cp_csv TO STDOUT WITH (FORMAT csv)").await?;
      let body = frame_li.concat();
      assert!(body.contains("1,plain\n"));
      assert!(body.contains("2,\"a,b\"\n"));
      assert!(body.contains("3,\"say \"\"hi\"\"\"\n"));
      assert!(body.contains("4,\"x\ny\"\n"));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_from_stdin_rolls_back_the_whole_batch() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      run(
        &mut session,
        "CREATE TABLE cp_atomic (id int PRIMARY KEY, v text)",
      )
      .await?;

      session
        .execute_simple(
          "COPY cp_atomic FROM STDIN",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      session
        .copy_in_data(b"1\ta\n2\tb\n2\tc\n", budget, &AbortSource::new().token())
        .await
        .map_err(diag)?;
      let err = session
        .copy_in_finish(budget, &AbortSource::new().token())
        .await
        .expect_err("the duplicate key aborts the whole batch");
      assert_eq!(err.sqlstate, "23505");

      let out = session
        .execute_simple(
          "SELECT count(*) FROM cp_atomic",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[0][0], Some(b"0".as_slice()));

      session
        .execute_simple(
          "COPY cp_atomic FROM STDIN",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      session
        .copy_in_data(b"1\ta\n2\tb\n3\tc\n", budget, &AbortSource::new().token())
        .await
        .map_err(diag)?;
      assert_eq!(
        session
          .copy_in_finish(budget, &AbortSource::new().token())
          .await
          .map_err(diag)?,
        3
      );
      let out = session
        .execute_simple(
          "SELECT id, v FROM cp_atomic ORDER BY id",
          budget,
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[2][0], Some(b"3".as_slice()));
      assert_eq!(batch.row_li[2][1], Some(b"c".as_slice()));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_rejects_multibyte_delimiter_and_unknown_format() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      run(&mut session, "CREATE TABLE cp_delim (id int)").await?;

      let err = session
        .execute_simple(
          "COPY cp_delim FROM STDIN (DELIMITER '中')",
          budget,
          &AbortSource::new().token(),
        )
        .await;
      let err = err.expect_err("a multi-byte delimiter must be rejected");
      assert_eq!(err.sqlstate, "22023");

      let err = session
        .execute_simple(
          "COPY cp_delim FROM STDIN (FORMAT bogus)",
          budget,
          &AbortSource::new().token(),
        )
        .await;
      let err = err.expect_err("an unknown format must be rejected");
      assert_eq!(err.sqlstate, "0A000");
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_to_rejects_multibyte_delimiter() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      run(&mut session, "CREATE TABLE cp_delim_to (id int)").await?;
      let err = session
        .execute_simple(
          "COPY cp_delim_to TO STDOUT (DELIMITER '中文')",
          budget,
          &AbortSource::new().token(),
        )
        .await;
      let err = err.expect_err("a multi-byte delimiter must be rejected");
      assert_eq!(err.sqlstate, "22023");
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

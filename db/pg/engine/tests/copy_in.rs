//! `COPY FROM STDIN`, `pg_sleep`/`pg_notify` and parameter-cast wire paths.

mod support;
use std::{error, rc::Rc, thread::Builder};

use anydb_base::{Oid, TimeoutBudget, TimeoutCeiling};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, auth::auth_lookup};
use anydb_pg_proto::{BindReq, CopyOutStep, ExecOutput, FormatCode, SqlSessionSpi};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Runs one engine scenario on a worker with enough stack for the planner and
/// executor futures. The test harness defaults to 2 MiB, which the COPY path
/// exceeds once the session re-enters parse/bind/execute.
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

async fn new_session() -> Result<EmbedSqlSession<MockTiKvClient>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org, database, role).identity.clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

fn copy_header() -> Vec<u8> {
  let mut buf = Vec::with_capacity(19);
  buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
  buf.extend_from_slice(&0_u32.to_be_bytes());
  buf.extend_from_slice(&0_u32.to_be_bytes());
  buf
}

fn push_binary_row(buf: &mut Vec<u8>, id: i32, value: Option<&str>) {
  buf.extend_from_slice(&2_i16.to_be_bytes());
  buf.extend_from_slice(&4_i32.to_be_bytes());
  buf.extend_from_slice(&id.to_be_bytes());
  match value {
    Some(text) => {
      buf.extend_from_slice(&i32::try_from(text.len()).unwrap().to_be_bytes());
      buf.extend_from_slice(text.as_bytes());
    }
    None => buf.extend_from_slice(&(-1_i32).to_be_bytes()),
  }
}

#[test]
fn copy_in_text_and_binary_streams() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();

      session
        .execute_simple("create table cp (id int, txt text)", budget, &abort.token())
        .await
        .map_err(diag)?;
      let out = session
        .execute_simple("copy cp from stdin", budget, &abort.token())
        .await
        .map_err(diag)?;
      assert!(matches!(
        out.as_slice(),
        [ExecOutput::CopyIn {
          binary: false,
          col_format_li
        }] if col_format_li.len() == 2
      ));
      session
        .copy_in_data(
          b"1\thello\\tworld\n2\t\\N\n",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let row_cnt = session
        .copy_in_finish(budget, &abort.token())
        .await
        .map_err(diag)?;
      assert_eq!(row_cnt, 2);

      session
        .execute_simple(
          "create table cpb (id int, txt text)",
          budget,
          &abort.token(),
        )
        .await
        .map_err(diag)?;
      let out = session
        .execute_simple(
          "copy cpb from stdin (format binary)",
          budget,
          &abort.token(),
        )
        .await
        .map_err(diag)?;
      assert!(matches!(
        out.as_slice(),
        [ExecOutput::CopyIn { binary: true, .. }]
      ));
      let mut stream = copy_header();
      push_binary_row(&mut stream, 7, Some("bin"));
      push_binary_row(&mut stream, 8, None);
      stream.extend_from_slice(&(-1_i16).to_be_bytes());
      let split = stream.len() / 2;
      session
        .copy_in_data(
          &stream[..split],
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      session
        .copy_in_data(
          &stream[split..],
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      assert_eq!(
        session
          .copy_in_finish(budget, &abort.token())
          .await
          .map_err(diag)?,
        2
      );

      let out = session
        .execute_simple(
          "select id, txt from cpb order by id",
          budget,
          &abort.token(),
        )
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li.len(), 2);
      assert_eq!(batch.row_li[0][0], Some(b"7".as_slice()));
      assert_eq!(batch.row_li[0][1], Some(b"bin".as_slice()));
      assert_eq!(batch.row_li[1][0], Some(b"8".as_slice()));
      assert_eq!(batch.row_li[1][1], None);

      let out = session
        .execute_simple("select id, txt from cp order by id", budget, &abort.token())
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[0][1], Some(b"hello\tworld".as_slice()));
      assert_eq!(batch.row_li[1][1], None);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_in_rejects_malformed_row() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();
      session
        .execute_simple(
          "create table bad_copy (id int, txt text)",
          budget,
          &abort.token(),
        )
        .await
        .map_err(diag)?;
      session
        .execute_simple("copy bad_copy from stdin", budget, &abort.token())
        .await
        .map_err(diag)?;
      session
        .copy_in_data(b"1\n", TimeoutBudget::empty(), &AbortSource::new().token())
        .await
        .map_err(diag)?;
      let err = session
        .copy_in_finish(budget, &abort.token())
        .await
        .expect_err("a short row must fail");
      assert_eq!(err.sqlstate, "22P04");
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn client_parameter_oid_is_cast_to_plan_type() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();
      // psycopg declares `%s::int4` as int2 when the value fits.
      session
        .parse(
          "s",
          "select $1::int4 as v",
          &[Oid::new(21)],
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(diag)?;
      let param = 2_i16.to_be_bytes();
      session
        .bind(BindReq {
          portal: "p",
          stmt: "s",
          param_format_li: &[FormatCode::Binary],
          param_val_li: &[Some(param.as_slice())],
          result_format_li: &[],
        })
        .await
        .map_err(diag)?;
      let out = session
        .execute_portal("p", 0, budget, &abort.token())
        .await
        .map_err(diag)?;
      let ExecOutput::RowSet(batch) = out else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.col_li[0].type_oid.get(), 23);
      assert_eq!(batch.row_li[0][0], Some(b"2".as_slice()));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn pg_sleep_and_pg_notify_wire_paths() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let mut session = new_session().await?;
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();
      session
        .execute_simple("listen probe_channel", budget, &abort.token())
        .await
        .map_err(diag)?;
      session
        .execute_simple(
          "select pg_notify('probe_channel', 'payload')",
          budget,
          &abort.token(),
        )
        .await
        .map_err(diag)?;
      assert_eq!(
        session.take_notification_li(),
        vec![(String::from("probe_channel"), String::from("payload"))]
      );
      let out = session
        .execute_simple("select pg_sleep(0)", budget, &abort.token())
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.col_li[0].type_oid.get(), 2278);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_in_keeps_one_cpu_budget_across_data_frames() -> TestResult {
  use std::num::NonZeroU32;
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
      let (org, database, role) = engine
        .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
        .await?;
      let auth = auth_lookup(org, database, role).identity.clone();
      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();
      session
        .execute_simple(
          "create table cp_cpu (id int, txt text)",
          budget,
          &abort.token(),
        )
        .await
        .map_err(diag)?;
      engine.cpu_policy().set_default(NonZeroU32::new(1).unwrap());
      let out = session
        .execute_simple("copy cp_cpu from stdin", budget, &abort.token())
        .await
        .map_err(diag)?;
      assert!(matches!(out.as_slice(), [ExecOutput::CopyIn { .. }]));
      let mut payload = Vec::new();
      for i in 0..200 {
        payload.extend_from_slice(format!("{i}\tpayload-{i:04}\n").as_bytes());
      }
      let mut limit = None;
      for _ in 0..50_000 {
        match session
          .copy_in_data(
            &payload,
            TimeoutBudget::empty(),
            &AbortSource::new().token(),
          )
          .await
        {
          Ok(()) => {}
          Err(err) => {
            limit = Some(err);
            break;
          }
        }
      }
      let err = limit.ok_or("expected COPY FROM CPU limit")?;
      assert_eq!(err.sqlstate, "57014", "{err:?}");
      assert!(err.message.contains("CPU"), "{err:?}");
      assert!(session.take_usage(1).sql_cpu_us >= 1_000);
      engine
        .cpu_policy()
        .set_default(NonZeroU32::new(100).unwrap());
      let out = session
        .execute_simple("select count(*) from cp_cpu", budget, &abort.token())
        .await
        .map_err(diag)?;
      let [ExecOutput::RowSet(batch)] = out.as_slice() else {
        return Err("row set expected".into());
      };
      assert_eq!(batch.row_li[0][0], Some(b"0".as_slice()));
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn copy_out_keeps_one_cpu_budget_across_chunk_fetches() -> TestResult {
  use std::num::NonZeroU32;
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(async {
      let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
      let (org, database, role) = engine
        .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
        .await?;
      let auth = auth_lookup(org, database, role).identity.clone();
      let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();
      session
        .execute_simple(
          "create table cp_out_cpu (id int, txt text)",
          budget,
          &abort.token(),
        )
        .await
        .map_err(diag)?;
      session
        .execute_simple(
          "insert into cp_out_cpu select i, repeat('x', 120) from generate_series(1, 3000) t(i)",
          budget,
          &abort.token(),
        )
        .await
        .map_err(diag)?;
      engine
        .cpu_policy()
        .set_default(NonZeroU32::new(40).unwrap());
      let out = session
        .execute_simple("copy cp_out_cpu to stdout", budget, &abort.token())
        .await
        .map_err(diag)?;
      assert!(matches!(out.as_slice(), [ExecOutput::CopyOut(_)]));
      let mut chunks = 0usize;
      let mut limit = None;
      for _ in 0..100_000 {
        match session
          .next_copy_out(TimeoutBudget::empty(), &AbortSource::new().token())
          .await
        {
          Ok(CopyOutStep::Chunk(_)) => chunks += 1,
          Ok(CopyOutStep::Done(_)) => break,
          Err(err) => {
            limit = Some(err);
            break;
          }
        }
      }
      assert!(
        chunks > 1,
        "COPY OUT must stream multiple chunks: chunks={chunks}, limit={limit:?}"
      );
      let err = limit.ok_or("expected COPY TO CPU limit")?;
      assert_eq!(err.sqlstate, "57014", "{err:?}");
      assert!(err.message.contains("CPU"), "{err:?}");
      assert!(session.take_usage(1).sql_cpu_us >= 40_000);
      Ok::<(), Box<dyn error::Error>>(())
    })
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

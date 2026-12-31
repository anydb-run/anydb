//! Regression tests for wire parameter decoding, validation, and type-cast safety.

use core::fmt::Debug;
use std::{error::Error, rc::Rc};

use anydb_base::{Oid, OidMap, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_err::SQLSTATE_INVALID_PARAMETER_VALUE;
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgDiag, SqlSessionSpi};
use anydb_spi_type::SqlType;
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;
type TestSession = EmbedSqlSession<ScopedMemKvStore, support::TestPlane>;

fn to_err<E: Debug>(err: E) -> Box<dyn Error> {
  format!("{err:?}").into()
}

async fn new_session() -> Result<TestSession, Box<dyn Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed(
      "param_dec",
      "param_dec_db",
      "alice",
      TimeoutCeiling::default(),
    )
    .await?;
  let auth = try_auth_lookup(org, db, role).map_err(to_err)?.identity;
  Ok(EmbedSqlSession::new(engine, auth))
}

fn collect_rows(out: ExecOutput<'_>) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn Error>> {
  let batch = match out {
    ExecOutput::RowSet(batch) => batch,
    ExecOutput::FlatRowSet(batch) => batch.to_row_batch(),
    other => return Err(format!("expected row set, got {other:?}").into()),
  };
  Ok(
    batch
      .row_li
      .into_iter()
      .map(|row| {
        row
          .into_iter()
          .map(|cell| cell.map(<[u8]>::to_vec))
          .collect()
      })
      .collect(),
  )
}

async fn run_simple(
  sess: &mut TestSession,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn Error>> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  let out_li = sess
    .execute_simple(sql, budget, &abort)
    .await
    .map_err(to_err)?;
  let mut rows = Vec::new();
  for out in out_li {
    if matches!(out, ExecOutput::RowSet(_) | ExecOutput::FlatRowSet(_)) {
      rows = collect_rows(out)?;
    }
  }
  Ok(rows)
}

async fn exec_portal_raw(
  sess: &mut TestSession,
  stmt: &str,
  fmt_li: &[FormatCode],
  val_li: &[Option<&[u8]>],
) -> Result<ExecOutput<'_>, Box<PgDiag>> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  sess.begin_simple_batch(budget, &abort).await?;
  sess
    .bind(BindReq {
      portal: "",
      stmt,
      param_format_li: fmt_li,
      param_val_li: val_li,
      result_format_li: &[FormatCode::Text],
    })
    .await?;
  sess.execute_portal("", 0, budget, &abort).await
}

fn encode_binary_1d_array(elem_oid: Oid, elem_bytes: &[u8]) -> Vec<u8> {
  let mut buf = Vec::with_capacity(24 + elem_bytes.len());
  buf.extend_from_slice(&1_i32.to_be_bytes());
  buf.extend_from_slice(&0_i32.to_be_bytes());
  buf.extend_from_slice(&elem_oid.0.to_be_bytes());
  buf.extend_from_slice(&1_i32.to_be_bytes());
  buf.extend_from_slice(&1_i32.to_be_bytes());
  buf.extend_from_slice(&(elem_bytes.len() as i32).to_be_bytes());
  buf.extend_from_slice(elem_bytes);
  buf
}

#[test]
fn name_truncates_utf8_and_cstring_rejects_nul() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut sess = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    // `Name` cast from `Text` must truncate at 63 bytes on a UTF-8 char boundary.
    sess
      .parse(
        "name_from_text",
        "SELECT $1::name",
        &[OidMap::oid(SqlType::Text)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    let ascii_70 = "a".repeat(70);
    let out = exec_portal_raw(
      &mut sess,
      "name_from_text",
      &[FormatCode::Text],
      &[Some(ascii_70.as_bytes())],
    )
    .await
    .map_err(to_err)?;
    let rows = collect_rows(out)?;
    sess.sync(true).await.map_err(to_err)?;
    assert_eq!(rows, vec![vec![Some(b"a".repeat(63))]]);

    // 62 ASCII bytes + 3-byte UTF-8 char + 1 ASCII byte = 66 bytes -> must stop at 62.
    let utf8_boundary = format!("{}中z", "a".repeat(62));
    let out = exec_portal_raw(
      &mut sess,
      "name_from_text",
      &[FormatCode::Text],
      &[Some(utf8_boundary.as_bytes())],
    )
    .await
    .map_err(to_err)?;
    let rows = collect_rows(out)?;
    sess.sync(true).await.map_err(to_err)?;
    assert_eq!(rows, vec![vec![Some(b"a".repeat(62))]]);

    // Direct `Name` OID parameter must also truncate on decode.
    sess
      .parse(
        "name_oid",
        "SELECT $1::text",
        &[OidMap::oid(SqlType::Name)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    let out = exec_portal_raw(
      &mut sess,
      "name_oid",
      &[FormatCode::Text],
      &[Some(ascii_70.as_bytes())],
    )
    .await
    .map_err(to_err)?;
    let rows = collect_rows(out)?;
    sess.sync(true).await.map_err(to_err)?;
    assert_eq!(rows, vec![vec![Some(b"a".repeat(63))]]);

    // SQL `PREPARE`/`EXECUTE` hits `cast_param_datum` for `Name` and must truncate too.
    run_simple(&mut sess, "PREPARE prep_name (name) AS SELECT $1::text").await?;
    let prep_sql = format!("EXECUTE prep_name('{ascii_70}')");
    let prep_rows = run_simple(&mut sess, &prep_sql).await?;
    assert_eq!(prep_rows, vec![vec![Some(b"a".repeat(63))]]);

    // `Cstring` must reject interior NUL bytes in both text and binary formats.
    sess
      .parse(
        "cstr_oid",
        "SELECT $1::text",
        &[OidMap::oid(SqlType::Cstring)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    for fmt in [FormatCode::Text, FormatCode::Binary] {
      let err = match exec_portal_raw(&mut sess, "cstr_oid", &[fmt], &[Some(b"abc\0def")]).await {
        Ok(_) => return Err("expected NUL byte in cstring parameter to fail".into()),
        Err(diag) => diag,
      };
      assert_eq!(err.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
      sess.sync(false).await.map_err(to_err)?;
    }

    // Casting `Text` -> `Cstring` must also reject embedded NUL bytes.
    sess
      .parse(
        "cstr_cast",
        "SELECT $1::cstring::text",
        &[OidMap::oid(SqlType::Text)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    let err = match exec_portal_raw(
      &mut sess,
      "cstr_cast",
      &[FormatCode::Text],
      &[Some(b"x\0y")],
    )
    .await
    {
      Ok(_) => return Err("expected Text->Cstring cast with NUL byte to fail".into()),
      Err(diag) => diag,
    };
    assert_eq!(err.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
    sess.sync(false).await.map_err(to_err)?;

    let ok_out = exec_portal_raw(
      &mut sess,
      "cstr_oid",
      &[FormatCode::Text],
      &[Some(b"clean_cstr")],
    )
    .await
    .map_err(to_err)?;
    let ok_rows = collect_rows(ok_out)?;
    sess.sync(true).await.map_err(to_err)?;
    assert_eq!(ok_rows, vec![vec![Some(b"clean_cstr".to_vec())]]);

    Ok(())
  }))
}

#[test]
fn bpchar_text_zero_and_reused_portal_params() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut sess = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    // `Bpchar` <-> `Text` conversion must run without bypassing type coercion.
    run_simple(
      &mut sess,
      "CREATE TABLE bp_tbl (id int4 PRIMARY KEY, c char(4), t text)",
    )
    .await?;
    sess
      .parse(
        "bp_ins",
        "INSERT INTO bp_tbl VALUES ($1, $2, $3)",
        &[
          OidMap::oid(SqlType::Int4),
          OidMap::oid(SqlType::Text),
          OidMap::oid(SqlType::Bpchar),
        ],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    sess
      .parse(
        "bp_ins_text",
        "INSERT INTO bp_tbl VALUES ($1, $2, $3)",
        &[
          OidMap::oid(SqlType::Int4),
          OidMap::oid(SqlType::Text),
          OidMap::oid(SqlType::Text),
        ],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    let _ = exec_portal_raw(
      &mut sess,
      "bp_ins",
      &[FormatCode::Text],
      &[Some(b"1"), Some(b"ab"), Some(b"cd  ")],
    )
    .await
    .map_err(to_err)?;
    sess.sync(true).await.map_err(to_err)?;

    let _ = exec_portal_raw(
      &mut sess,
      "bp_ins_text",
      &[FormatCode::Text],
      &[Some(b"2"), Some(b"ab"), Some(b"cd  ")],
    )
    .await
    .map_err(to_err)?;
    sess.sync(true).await.map_err(to_err)?;

    let bp_rows = run_simple(&mut sess, "SELECT c, t FROM bp_tbl ORDER BY id").await?;
    assert_eq!(
      bp_rows,
      vec![
        // `Bpchar -> Text` trims trailing padding (`FuncId::Rtrim`), whereas `Text` keeps it.
        vec![Some(b"ab  ".to_vec()), Some(b"cd".to_vec())],
        vec![Some(b"ab  ".to_vec()), Some(b"cd  ".to_vec())],
      ]
    );

    // 0-parameter fast path and repeated portal rebinding across varying param counts.
    sess
      .parse("zero_p", "SELECT 42", &[], budget, &abort)
      .await
      .map_err(to_err)?;
    sess
      .parse(
        "one_p",
        "SELECT $1::int4",
        &[OidMap::oid(SqlType::Int4)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    sess
      .parse(
        "three_p",
        "SELECT $1::int4, $2::text, $3::int4",
        &[
          OidMap::oid(SqlType::Int4),
          OidMap::oid(SqlType::Text),
          OidMap::oid(SqlType::Int4),
        ],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;

    for _ in 0..2 {
      let out = exec_portal_raw(&mut sess, "zero_p", &[], &[])
        .await
        .map_err(to_err)?;
      let rows = collect_rows(out)?;
      sess.sync(true).await.map_err(to_err)?;
      assert_eq!(rows, vec![vec![Some(b"42".to_vec())]]);
    }

    let out = exec_portal_raw(&mut sess, "one_p", &[FormatCode::Text], &[Some(b"7")])
      .await
      .map_err(to_err)?;
    let rows = collect_rows(out)?;
    sess.sync(true).await.map_err(to_err)?;
    assert_eq!(rows, vec![vec![Some(b"7".to_vec())]]);

    let out = exec_portal_raw(
      &mut sess,
      "three_p",
      &[FormatCode::Text],
      &[Some(b"9"), None, Some(b"11")],
    )
    .await
    .map_err(to_err)?;
    let rows = collect_rows(out)?;
    sess.sync(true).await.map_err(to_err)?;
    assert_eq!(
      rows,
      vec![vec![Some(b"9".to_vec()), None, Some(b"11".to_vec())]]
    );

    let out = exec_portal_raw(&mut sess, "zero_p", &[], &[])
      .await
      .map_err(to_err)?;
    let rows = collect_rows(out)?;
    sess.sync(true).await.map_err(to_err)?;
    assert_eq!(rows, vec![vec![Some(b"42".to_vec())]]);

    Ok(())
  }))
}

#[test]
fn binary_int4_array_rejects_text_element_oid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut sess = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    sess
      .parse(
        "arr_p",
        "SELECT $1",
        &[OidMap::oid(SqlType::Int4Array)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;

    let bad_payload = encode_binary_1d_array(OidMap::oid(SqlType::Text), b"42");
    let err = match exec_portal_raw(
      &mut sess,
      "arr_p",
      &[FormatCode::Binary],
      &[Some(bad_payload.as_slice())],
    )
    .await
    {
      Ok(_) => return Err("expected binary int4[] with _text element OID to fail".into()),
      Err(diag) => diag,
    };
    assert_eq!(err.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
    sess.sync(false).await.map_err(to_err)?;

    let ok_payload = encode_binary_1d_array(OidMap::oid(SqlType::Int4), &42_i32.to_be_bytes());
    let ok_out = exec_portal_raw(
      &mut sess,
      "arr_p",
      &[FormatCode::Binary],
      &[Some(ok_payload.as_slice())],
    )
    .await
    .map_err(to_err)?;
    let ok_rows = collect_rows(ok_out)?;
    sess.sync(true).await.map_err(to_err)?;
    assert_eq!(ok_rows, vec![vec![Some(b"{42}".to_vec())]]);

    Ok(())
  }))
}

#[cfg(feature = "hstore")]
#[test]
fn hstore_param_rejects_invalid_and_canonicalizes_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut sess = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();

    run_simple(&mut sess, "CREATE EXTENSION hstore").await?;
    run_simple(
      &mut sess,
      "CREATE TABLE hs_tbl (id int4 PRIMARY KEY, h hstore)",
    )
    .await?;

    sess
      .parse(
        "hs_ins_typed",
        "INSERT INTO hs_tbl VALUES ($1, $2)",
        &[OidMap::oid(SqlType::Int4), OidMap::oid(SqlType::Hstore)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;
    sess
      .parse(
        "hs_ins_text",
        "INSERT INTO hs_tbl VALUES ($1, $2)",
        &[OidMap::oid(SqlType::Int4), OidMap::oid(SqlType::Text)],
        budget,
        &abort,
      )
      .await
      .map_err(to_err)?;

    for stmt in ["hs_ins_typed", "hs_ins_text"] {
      if exec_portal_raw(
        &mut sess,
        stmt,
        &[FormatCode::Text],
        &[Some(b"1"), Some(b"invalid")],
      )
      .await
      .is_ok()
      {
        return Err(format!("expected invalid hstore literal to fail on {stmt}").into());
      }
      sess.sync(false).await.map_err(to_err)?;
    }

    let _ = exec_portal_raw(
      &mut sess,
      "hs_ins_typed",
      &[FormatCode::Text],
      &[Some(b"2"), Some(b"b=>2, a=>1")],
    )
    .await
    .map_err(to_err)?;
    sess.sync(true).await.map_err(to_err)?;

    // SQL `PREPARE`/`EXECUTE` hits `cast_param_datum` for `Hstore` and must validate + sort too.
    run_simple(
      &mut sess,
      "PREPARE prep_hs (int4, hstore) AS INSERT INTO hs_tbl VALUES ($1, $2)",
    )
    .await?;
    if run_simple(&mut sess, "EXECUTE prep_hs(3, 'invalid')")
      .await
      .is_ok()
    {
      return Err("expected EXECUTE prep_hs(3, 'invalid') to fail".into());
    }
    run_simple(&mut sess, "EXECUTE prep_hs(3, 'b=>2, a=>1')").await?;

    let hs_rows = run_simple(&mut sess, "SELECT id, h::text FROM hs_tbl ORDER BY id").await?;
    assert_eq!(
      hs_rows,
      vec![
        vec![Some(b"2".to_vec()), Some(br#""a"=>"1", "b"=>"2""#.to_vec())],
        vec![Some(b"3".to_vec()), Some(br#""a"=>"1", "b"=>"2""#.to_vec())],
      ]
    );

    Ok(())
  }))
}

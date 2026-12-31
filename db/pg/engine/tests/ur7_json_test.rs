//! SQL and wire regressions for JSON operator overloads and JSONB ordering.

use core::slice::from_ref;
use std::{error::Error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, RowBatch, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/simple.rs"]
mod simple;
mod support;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Session = support::MockSession;

async fn session() -> TestResult<Session> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, db, role) = engine
    .seed("ur7_org", "ur7_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role).map_err(|err| format!("test role lookup: {err}"))?;
  Ok(EmbedSqlSession::new(engine, auth.identity))
}

async fn query<'a>(session: &'a mut Session, sql: &str) -> TestResult<RowBatch<'a>> {
  let abort = AbortSource::new();
  let mut out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{sql}: {} ({})", diag.message, diag.sqlstate))?;
  match out.pop() {
    Some(ExecOutput::RowSet(batch)) => Ok(batch),
    _ => Err(format!("expected rows for {sql}").into()),
  }
}

#[test]
fn ur7_11_operator_matrix_and_wire_type() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let mut s = session().await?;
    for (ty, oid) in [("json", 114), ("jsonb", 3802)] {
      for (op, ret) in [("->", oid), ("->>", 25)] {
        for (doc, array) in [("[42]", true), (r#"{"0":42}"#, false)] {
          for (rhs, index) in [("0::int4", true), ("'0'::text", false)] {
            let sql = format!("SELECT '{doc}'::{ty} {op} {rhs}");
            let batch = query(&mut s, &sql).await?;
            assert_eq!(batch.col_li[0].type_oid.get(), ret, "{sql}");
            assert_eq!(
              batch.row_li[0][0],
              (array == index).then_some(&b"42"[..]),
              "{sql}"
            );
          }
        }
      }
      let sql = format!(
        "SELECT '[1,42]'::{ty} ->> -1, '[1,42]'::{ty} -> -3, '[1,42]'::{ty} ->> 2, \
         '[1,42]'::{ty} -> '-1', '[42]'::{ty} #> '{{0}}', '[42]'::{ty} #>> '{{0}}', \
         '[null]'::{ty} -> 0, '[null]'::{ty} ->> 0, NULL::{ty} -> 0, '[42]'::{ty} -> NULL::int4"
      );
      let batch = query(&mut s, &sql).await?;
      let answer = Some(&b"42"[..]);
      assert_eq!(
        batch.row_li[0].as_ref(),
        [
          answer,
          None,
          None,
          None,
          answer,
          answer,
          Some(&b"null"[..]),
          None,
          None,
          None
        ],
        "{sql}"
      );
    }
    Ok(())
  }))
}

#[test]
fn ur7_11_prepared_parameter_types_survive_reuse() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let mut s = session().await?;
    for ty in ["json", "jsonb"] {
      let stmt = format!("get_{ty}");
      simple::exec(
        &mut s,
        &format!(
          "PREPARE {stmt} (int4, text) AS SELECT '[7,42]'::{ty} ->> $1, '[7,42]'::{ty} -> $2, \
         '{{\"0\":7,\"-1\":42}}'::{ty} -> $1, '{{\"0\":7,\"-1\":42}}'::{ty} ->> $2"
        ),
      )
      .await?;
      for (key, expected) in [("0", "7"), ("-1", "42")] {
        let sql = format!("EXECUTE {stmt} ({key}, '{key}')");
        let batch = query(&mut s, &sql).await?;
        let expected = Some(expected.as_bytes());
        assert_eq!(
          batch.row_li[0].as_ref(),
          [expected, None, None, expected],
          "{sql}"
        );
      }
    }
    Ok(())
  }))
}

#[test]
fn ur7_09_10_jsonb_predicate_filter_and_sort() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let mut s = session().await?;
    let batch = query(
      &mut s,
      r#"SELECT
      '{"b":0}'::jsonb > '{"aa":0}'::jsonb,
      '{"aa":0}'::jsonb > '{"b":0}'::jsonb,
      '{"x":{"b":0}}'::jsonb > '{"x":{"aa":0}}'::jsonb,
      '{"b":0,"zzz":1}'::jsonb > '{"aa":0,"zzz":1}'::jsonb,
      '[]'::jsonb < 'null'::jsonb,
      '[[]]'::jsonb > '[null]'::jsonb,
      '1'::jsonb = '1.0'::jsonb,
      '{"b":0,"aa":2,"b":1}'::jsonb ->> 'b'"#,
    )
    .await?;
    let yes = Some(&b"t"[..]);
    assert_eq!(
      batch.row_li[0].as_ref(),
      [
        yes,
        Some(&b"f"[..]),
        yes,
        yes,
        yes,
        yes,
        yes,
        Some(&b"1"[..])
      ]
    );
    simple::exec(
      &mut s,
      "CREATE TABLE doc_order (id int PRIMARY KEY, doc jsonb)",
    )
    .await?;
    simple::exec(
      &mut s,
      r#"INSERT INTO doc_order VALUES
      (9, '{"b":0}'::jsonb), (5, 'false'::jsonb), (3, '"x"'::jsonb), (2, 'null'::jsonb),
      (6, '[1]'::jsonb), (1, '[]'::jsonb), (4, '1'::jsonb), (7, '{}'::jsonb),
      (8, '{"aa":0}'::jsonb), (0, NULL)"#,
    )
    .await?;
    for (suffix, expected) in [
      ("ORDER BY doc ASC NULLS LAST", "1234567890"),
      ("ORDER BY doc DESC NULLS FIRST", "0987654321"),
      ("WHERE doc < 'null'::jsonb ORDER BY doc", "1"),
      (r#"WHERE doc > '{"aa":0}'::jsonb ORDER BY doc"#, "9"),
      ("WHERE doc = doc ORDER BY doc", "123456789"),
    ] {
      let batch = query(&mut s, &format!("SELECT id FROM doc_order {suffix}")).await?;
      assert_eq!(batch.row_li.len(), expected.len(), "{suffix}");
      for (row, id) in batch.row_li.iter().zip(expected.as_bytes()) {
        assert_eq!(row[0], Some(from_ref(id)), "{suffix}");
      }
    }
    Ok(())
  }))
}

//! Regression coverage for the r31 PG execution and DML consistency lane.

use std::{error, rc::Rc};

use anydb_base::{PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
type RowList = Vec<Vec<Option<Vec<u8>>>>;

async fn new_session() -> Result<support::MockSession, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, database, role)
    .map_err(|err| format!("auth lookup requires non-zero tenant and role ids: {err}"))?
    .identity
    .clone();
  Ok(EmbedSqlSession::new(engine, auth))
}

async fn exec_sql(session: &mut support::MockSession, text: &str) -> Result<RowList, Box<PgDiag>> {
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
  session: &mut support::MockSession,
  text: &str,
) -> Result<RowList, Box<dyn error::Error>> {
  exec_sql(session, text)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn copy_in(
  session: &mut support::MockSession,
  sql: &str,
  payload: &[u8],
) -> Result<u64, Box<dyn error::Error>> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new();
  session
    .execute_simple(sql, budget, &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  session
    .copy_in_data(payload, budget, &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  session
    .copy_in_finish(budget, &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

#[test]
fn bpchar_normalizes_copy_add_column_and_delete() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(&mut s, "CREATE TABLE bp (id int PRIMARY KEY, c char(4))").await?;
    run_sql(&mut s, "CREATE UNIQUE INDEX bp_u ON bp (c)").await?;
    run_sql(&mut s, "INSERT INTO bp VALUES (1, 'a')").await?;

    let dup = copy_in(&mut s, "COPY bp FROM STDIN", b"2\ta   \n").await;
    assert!(
      dup.is_err(),
      "bpchar trailing spaces must collapse into one unique key"
    );

    run_sql(&mut s, "INSERT INTO bp VALUES (2, 'b   ')").await?;
    run_sql(&mut s, "DELETE FROM bp WHERE id = 2").await?;
    run_sql(&mut s, "INSERT INTO bp VALUES (2, 'b')").await?;

    run_sql(&mut s, "ALTER TABLE bp ADD COLUMN d char(4) DEFAULT 'z   '").await?;
    let rows = run_sql(&mut s, "SELECT c, d FROM bp ORDER BY id").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("a   "));
    assert_eq!(cell_text(&rows[0], 1).as_deref(), Some("z   "));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn unsupported_types_reject_and_supported_types_roundtrip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE regt (id int PRIMARY KEY, r regclass, m macaddr, l pg_lsn)",
    )
    .await?;
    run_sql(
      &mut s,
      "INSERT INTO regt VALUES (1, 1234::regclass, '08:00:2b:01:02:03', '16/B374D848')",
    )
    .await?;
    let rows = run_sql(&mut s, "SELECT id FROM regt").await?;
    assert_eq!(rows.len(), 1);
    run_sql(&mut s, "DELETE FROM regt WHERE id = 1").await?;

    copy_in(
      &mut s,
      "COPY regt (id, r, m, l) FROM STDIN",
      b"2\t1234\t08:00:2b:01:02:03\t16/B374D848\n",
    )
    .await?;
    let rows = run_sql(&mut s, "SELECT id FROM regt").await?;
    assert_eq!(rows.len(), 1);
    run_sql(&mut s, "DELETE FROM regt WHERE id = 2").await?;

    run_sql(&mut s, "CREATE TABLE cidrt (id int PRIMARY KEY, c cidr)").await?;
    run_sql(&mut s, "INSERT INTO cidrt VALUES (1, '10.0.0.0/8')").await?;
    let rows = run_sql(&mut s, "SELECT c::text FROM cidrt").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("10.0.0.0/8"));

    let bad = match exec_sql(&mut s, "CREATE TABLE geot (id int PRIMARY KEY, p point)").await {
      Ok(v) => {
        return Err(
          format!(
            "expected error: unsupported geometric column must be rejected at create, got {v:?}"
          )
          .into(),
        );
      }
      Err(err) => err,
    };
    assert_eq!(bad.sqlstate, "0A000");
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn leaf_partition_rejects_out_of_range_dml_and_copy() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE lp (id int, k int, PRIMARY KEY (id, k)) PARTITION BY RANGE (k); \
       CREATE TABLE lp1 PARTITION OF lp FOR VALUES FROM (0) TO (10); \
       CREATE TABLE lp2 PARTITION OF lp FOR VALUES FROM (10) TO (20)",
    )
    .await?;

    let bad = match exec_sql(&mut s, "INSERT INTO lp1 VALUES (1, 15)").await {
      Ok(v) => {
        return Err(
          format!("expected error: direct leaf insert outside the bound must fail, got {v:?}")
            .into(),
        );
      }
      Err(err) => err,
    };
    assert_eq!(bad.sqlstate, "23514");

    run_sql(&mut s, "INSERT INTO lp1 VALUES (1, 5)").await?;
    let bad = match exec_sql(&mut s, "UPDATE lp1 SET k = 15 WHERE id = 1").await {
      Ok(v) => {
        return Err(
          format!("expected error: direct leaf update outside the bound must fail, got {v:?}")
            .into(),
        );
      }
      Err(err) => err,
    };
    assert_eq!(bad.sqlstate, "23514");
    let bad = copy_in(&mut s, "COPY lp1 FROM STDIN", b"2\t15\n").await;
    assert!(bad.is_err());

    copy_in(&mut s, "COPY lp1 FROM STDIN", b"2\t6\n").await?;
    let rows = run_sql(&mut s, "SELECT count(*) FROM lp").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("2"));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn nested_intermediate_partition_accepts_in_subtree_dml() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE np (id int, k int, PRIMARY KEY (id, k)) PARTITION BY RANGE (k); \
       CREATE TABLE np_mid PARTITION OF np FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (k); \
       CREATE TABLE np_leaf PARTITION OF np_mid FOR VALUES FROM (0) TO (10)",
    )
    .await?;

    // Direct DML on a nested intermediate partition must route into a
    // descendant leaf instead of comparing against the intermediate descriptor.
    run_sql(&mut s, "INSERT INTO np_mid VALUES (1, 5)").await?;
    let rows = run_sql(&mut s, "SELECT count(*) FROM np").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("1"));

    run_sql(&mut s, "INSERT INTO np_leaf VALUES (2, 6)").await?;
    let bad = match exec_sql(&mut s, "INSERT INTO np_leaf VALUES (3, 50)").await {
      Ok(v) => {
        return Err(
          format!("expected error: direct leaf insert outside the leaf bound must fail, got {v:?}")
            .into(),
        );
      }
      Err(err) => err,
    };
    assert_eq!(bad.sqlstate, "23514");
    let rows = run_sql(&mut s, "SELECT count(*) FROM np").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("2"));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn default_partition_conflict_scan_maps_columns_by_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE dp (a int, k int) PARTITION BY RANGE (k)",
    )
    .await?;
    run_sql(&mut s, "CREATE TABLE dp_def (k int, a int)").await?;
    run_sql(&mut s, "INSERT INTO dp_def VALUES (5, 100)").await?;
    run_sql(&mut s, "ALTER TABLE dp ATTACH PARTITION dp_def DEFAULT").await?;

    let bad = match exec_sql(
      &mut s,
      "CREATE TABLE dp_p1 PARTITION OF dp FOR VALUES FROM (0) TO (10)",
    )
    .await
    {
      Ok(v) => {
        return Err(
          format!(
            "expected error: default partition row with k = 5 must overlap [0, 10), got {v:?}"
          )
          .into(),
        );
      }
      Err(err) => err,
    };
    assert_eq!(bad.sqlstate, "23514");
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn limit_pushdown_respects_uncovered_filter_and_srf() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(&mut s, "CREATE TABLE lim_t (id int PRIMARY KEY, b int)").await?;
    run_sql(
      &mut s,
      "INSERT INTO lim_t VALUES (1, 0), (2, 0), (3, 2), (4, 2)",
    )
    .await?;
    let rows = run_sql(
      &mut s,
      "SELECT * FROM (SELECT id, b + 1 AS b1 FROM lim_t) s WHERE b1 = 3 LIMIT 2",
    )
    .await?;
    assert_eq!(rows.len(), 2);

    run_sql(&mut s, "CREATE TABLE srf_t (id int PRIMARY KEY, arr int[])").await?;
    run_sql(
      &mut s,
      "INSERT INTO srf_t VALUES (1, '{}'), (2, '{}'), (3, '{}'), (4, '{}'), (5, '{}'), (6, '{1,2,3}')",
    )
    .await?;
    let rows = run_sql(&mut s, "SELECT unnest(arr) FROM srf_t LIMIT 5").await?;
    assert_eq!(rows.len(), 3);
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn covering_include_numeric_uses_declared_scale() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE cov (id int PRIMARY KEY, k int, v numeric(10, 2))",
    )
    .await?;
    run_sql(&mut s, "CREATE INDEX cov_idx ON cov (k) INCLUDE (v)").await?;
    run_sql(&mut s, "INSERT INTO cov VALUES (1, 10, 5)").await?;
    let rows = run_sql(&mut s, "SELECT k, v FROM cov WHERE k = 10").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_text(&rows[0], 1).as_deref(), Some("5.00"));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn partition_conflict_remaps_expression_index_and_attach_checks_signature() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE ex_p (id int, a text) PARTITION BY RANGE (id)",
    )
    .await?;
    run_sql(&mut s, "CREATE UNIQUE INDEX ex_idx ON ex_p (lower(a))").await?;
    run_sql(&mut s, "CREATE TABLE ex_c (id int, a text)").await?;
    run_sql(&mut s, "CREATE UNIQUE INDEX ex_idx ON ex_c (a)").await?;
    let bad = match exec_sql(
      &mut s,
      "ALTER TABLE ex_p ATTACH PARTITION ex_c FOR VALUES FROM (0) TO (10)",
    )
    .await
    {
      Ok(v) => {
        return Err(
          format!(
            "expected error: same-name index with a different definition must reject attach, got {v:?}"
          )
          .into(),
        );
      }
      Err(err) => err,
    };
    assert_eq!(bad.sqlstate, "42P17");

    run_sql(
      &mut s,
      "CREATE TABLE ex2_p (id int, a text) PARTITION BY RANGE (id)",
    )
    .await?;
    run_sql(&mut s, "CREATE UNIQUE INDEX ex2_idx ON ex2_p (lower(a))").await?;
    run_sql(&mut s, "CREATE TABLE ex2_c (id int, a text)").await?;
    run_sql(
      &mut s,
      "ALTER TABLE ex2_p ATTACH PARTITION ex2_c FOR VALUES FROM (0) TO (10)",
    )
    .await?;
    run_sql(&mut s, "INSERT INTO ex2_p VALUES (1, 'abc')").await?;
    run_sql(
      &mut s,
      "INSERT INTO ex2_p VALUES (2, 'ABC') ON CONFLICT (lower(a)) DO NOTHING",
    )
    .await?;
    let rows = run_sql(&mut s, "SELECT count(*) FROM ex2_p").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("1"));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn bpchar_assignment_preserves_padding_and_checks_width() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE fixed_width (id int PRIMARY KEY, c char(2) UNIQUE, a char(2)[])",
    )
    .await?;
    run_sql(
      &mut s,
      "INSERT INTO fixed_width VALUES (1,'树',ARRAY['中文长',NULL,'a']::char(2)[])",
    )
    .await?;
    for sql in [
      "INSERT INTO fixed_width VALUES (2,'树🌳长',NULL)",
      "UPDATE fixed_width SET c='xyz' WHERE id=1",
      "INSERT INTO fixed_width SELECT 3,'abc'::text,NULL",
      "INSERT INTO fixed_width VALUES (4,NULL,'{xyz}')",
      "UPDATE fixed_width SET a=ARRAY['xyz']::text[] WHERE id=1",
    ] {
      let err = match exec_sql(&mut s, sql).await {
        Ok(v) => return Err(format!("expected error for `{sql}`, got {v:?}").into()),
        Err(err) => err,
      };
      assert_eq!(err.sqlstate, "22001", "{sql}");
    }
    let rows = run_sql(
      &mut s,
      "SELECT c, c::text, octet_length(c), length(c), a, bit_length(c) FROM fixed_width WHERE c='树'",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(cell_text(row, 0).as_deref(), Some("树 "));
    assert_eq!(cell_text(row, 1).as_deref(), Some("树"));
    assert_eq!(cell_text(row, 2).as_deref(), Some("4"));
    assert_eq!(cell_text(row, 3).as_deref(), Some("1"));
    assert_eq!(cell_text(row, 4).as_deref(), Some(r#"{中文,NULL,"a "}"#));
    assert_eq!(cell_text(row, 5).as_deref(), Some("24"));
    run_sql(
      &mut s,
      "UPDATE fixed_width SET c='树🌳长'::char(2) WHERE id=1",
    )
    .await?;
    let rows = run_sql(&mut s, "SELECT c FROM fixed_width").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("树🌳"));
    Ok(())
  }))
}

#[test]
fn character_declarations_and_casts_agree() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let mut s = new_session().await?;
    for ty in ["varchar", "char"] {
      for (args, state) in [("0", "22023"), ("10485761", "22023"), ("2,3", "42601")] {
        for sql in [
          format!("CREATE TABLE bad_width (v {ty}({args}))"),
          format!("SELECT 'abc'::{ty}({args})"),
        ] {
          let err = match exec_sql(&mut s, &sql).await {
            Ok(v) => return Err(format!("expected error for `{sql}`, got {v:?}").into()),
            Err(err) => err,
          };
          assert_eq!(err.sqlstate, state, "{sql}");
        }
      }
    }
    run_sql(&mut s, "CREATE TABLE default_width (v varchar, c char)").await?;
    run_sql(
      &mut s,
      "INSERT INTO default_width VALUES ('abc', 'xy'::char)",
    )
    .await?;
    let rows = run_sql(&mut s, "SELECT v, c FROM default_width").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("abc"));
    assert_eq!(cell_text(&rows[0], 1).as_deref(), Some("x"));
    Ok(())
  }))
}

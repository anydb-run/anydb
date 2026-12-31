//! Zero-transaction point select and zero-clone point update fast paths.

use std::{error, rc::Rc};

use anydb_base::{OidMap, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use anydb_spi_type::SqlType;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::MockInstance;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

fn sorted_col0(res: &QueryOutcome) -> Vec<String> {
  let mut out: Vec<String> = (0..res.row_li.len()).map(|row| cell(res, row, 0)).collect();
  out.sort();
  out
}

/// Runs one prepared text-parameter query and returns its sorted first column.
async fn run_prepared_id_query(
  session: &mut support::MockSession,
  portal: &str,
  stmt: &str,
  param_val_li: &[Option<&[u8]>],
  budget: TimeoutBudget,
  abort: &hio_sync::AbortToken,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  sql(session.begin_simple_batch(budget, abort).await)?;
  let text_fmt = [FormatCode::Text];
  sql(
    session
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &text_fmt,
        param_val_li,
        result_format_li: &text_fmt,
      })
      .await,
  )?;
  let ids = {
    let out = sql(session.execute_portal(portal, 0, budget, abort).await)?;
    let ExecOutput::RowSet(batch) = out else {
      return Err("expected RowSet from prepared point query".into());
    };
    let mut ids: Vec<String> = batch
      .row_li
      .iter()
      .map(|row| {
        row.first().copied().flatten().map_or_else(
          || String::from("NULL"),
          |raw| String::from_utf8_lossy(raw).into_owned(),
        )
      })
      .collect();
    ids.sort();
    ids
  };
  sql(session.sync(true).await)?;
  Ok(ids)
}

async fn seed_point_table(instance: &MockInstance) -> Result<(), Box<dyn error::Error>> {
  let mut session = instance.session()?;
  sql(
    session
      .execute("CREATE TABLE pt (id int4 PRIMARY KEY, a text, b int8)")
      .await,
  )?;
  sql(
    session
      .execute("INSERT INTO pt VALUES (1, 'x', 7), (2, 'y', 8)")
      .await,
  )?;
  Ok(())
}

#[test]
fn point_select_pk_key_sets_cover_in_or_any_duplicates_residuals_and_limits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE pk_set (id int4 PRIMARY KEY, grp text, v int8)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO pk_set VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'b', 40)")
        .await,
    )?;

    let single = sql(
      session
        .execute("SELECT id, v FROM pk_set WHERE id = 2")
        .await,
    )?;
    assert_eq!(single.row_li.len(), 1);
    assert_eq!(cell(&single, 0, 0), "2");
    assert_eq!(cell(&single, 0, 1), "20");

    // Duplicate IN members collapse and missing members are skipped.
    let in_dup = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id IN (1, 3, 3, 99)")
        .await,
    )?;
    assert_eq!(sorted_col0(&in_dup), vec!["1", "3"]);

    let or_rows = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id = 2 OR id = 4")
        .await,
    )?;
    assert_eq!(sorted_col0(&or_rows), vec!["2", "4"]);

    let or_dup = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id = 2 OR id = 2")
        .await,
    )?;
    assert_eq!(sorted_col0(&or_dup), vec!["2"]);

    let missing = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id IN (97, 98)")
        .await,
    )?;
    assert!(missing.row_li.is_empty());

    // Residual predicates still run after the point key set is probed.
    let residual_hit = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id IN (1, 2) AND grp = 'a'")
        .await,
    )?;
    assert_eq!(sorted_col0(&residual_hit), vec!["1"]);

    let residual_miss = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id IN (1, 2) AND grp = 'z'")
        .await,
    )?;
    assert!(residual_miss.row_li.is_empty());

    let value_hit = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id = 1 AND v > 5")
        .await,
    )?;
    assert_eq!(sorted_col0(&value_hit), vec!["1"]);

    let value_miss = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id = 1 AND v > 500")
        .await,
    )?;
    assert!(value_miss.row_li.is_empty());

    let null_eq = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id = NULL")
        .await,
    )?;
    assert!(null_eq.row_li.is_empty());

    let null_member = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id IN (1, NULL)")
        .await,
    )?;
    assert_eq!(sorted_col0(&null_member), vec!["1"]);

    let limit_zero_eq = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id = 1 LIMIT 0")
        .await,
    )?;
    assert!(limit_zero_eq.row_li.is_empty());
    let limit_zero_in = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id IN (1, 2) LIMIT 0")
        .await,
    )?;
    assert!(limit_zero_in.row_li.is_empty());
    let limited = sql(
      session
        .execute("SELECT id FROM pk_set WHERE id IN (1, 2, 3) LIMIT 2")
        .await,
    )?;
    assert_eq!(limited.row_li.len(), 2);
    assert!(limited.row_li.iter().all(|row| {
      row[0].as_deref().is_some_and(|raw| {
        raw == b"1".as_slice() || raw == b"2".as_slice() || raw == b"3".as_slice()
      })
    }));

    // Invalid integer constants remain cast errors instead of empty results.
    for bad in [
      "SELECT id FROM pk_set WHERE id = 'not_a_number'",
      "SELECT id FROM pk_set WHERE id IN (1, 'not_a_number')",
    ] {
      let err = session
        .execute(bad)
        .await
        .err()
        .ok_or_else(|| format!("expected cast error for {bad}"))?;
      assert_eq!(err.sqlstate, "22P02", "{bad}");
    }

    sql(
      session
        .execute("CREATE TABLE comp_set (a int4, b int4, v text, PRIMARY KEY (a, b))")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO comp_set VALUES (1, 1, 'x'), (1, 2, 'y'), (2, 1, 'z')")
        .await,
    )?;
    let comp_eq = sql(
      session
        .execute("SELECT v FROM comp_set WHERE a = 1 AND b = 2")
        .await,
    )?;
    assert_eq!(comp_eq.row_li.len(), 1);
    assert_eq!(cell(&comp_eq, 0, 0), "y");

    let comp_or = sql(
      session
        .execute("SELECT v FROM comp_set WHERE a = 1 AND (b = 1 OR b = 2)")
        .await,
    )?;
    assert_eq!(comp_or.row_li.len(), 2);

    let comp_in = sql(
      session
        .execute("SELECT v FROM comp_set WHERE (a, b) IN ((1, 2), (2, 1))")
        .await,
    )?;
    assert_eq!(comp_in.row_li.len(), 2);

    let comp_in_dup = sql(
      session
        .execute("SELECT v FROM comp_set WHERE (a, b) IN ((1, 2), (1, 2))")
        .await,
    )?;
    assert_eq!(comp_in_dup.row_li.len(), 1);
    assert_eq!(cell(&comp_in_dup, 0, 0), "y");

    let comp_missing = sql(
      session
        .execute("SELECT v FROM comp_set WHERE (a, b) IN ((9, 9))")
        .await,
    )?;
    assert!(comp_missing.row_li.is_empty());

    let comp_err = session
      .execute("SELECT v FROM comp_set WHERE a = 1 AND b = 'not_a_number'")
      .await
      .err()
      .ok_or_else(|| String::from("expected composite cast error"))?;
    assert_eq!(comp_err.sqlstate, "22P02");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn point_select_any_array_param_uses_pk_and_unique_probes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "pf1_any_org",
        "pf1_any_db",
        "pf1_any_user",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut spi = EmbedSqlSession::new(engine, auth);
    let abort = AbortSource::new().token();
    let budget = TimeoutBudget::empty();
    for stmt in [
      "CREATE TABLE any_pk (id int4 PRIMARY KEY, tag text)",
      "INSERT INTO any_pk VALUES (1, 'a'), (2, 'b'), (3, 'a')",
      "CREATE TABLE any_uniq (id int4 PRIMARY KEY, email text NOT NULL, note text)",
      "CREATE UNIQUE INDEX idx_any_uniq_email ON any_uniq (email)",
      "INSERT INTO any_uniq VALUES (1, 'a@x', 'keep'), (2, 'b@x', 'skip'), (3, 'c@x', 'keep')",
    ] {
      sql(spi.execute_simple(stmt, budget, &abort).await)?;
    }
    sql(
      spi
        .parse(
          "pk_any",
          "SELECT id FROM any_pk WHERE id = ANY($1)",
          &[OidMap::oid(SqlType::Int4Array)],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .parse(
          "pk_any_res",
          "SELECT id FROM any_pk WHERE id = ANY($1) AND tag = 'a'",
          &[OidMap::oid(SqlType::Int4Array)],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .parse(
          "uniq_any",
          "SELECT id FROM any_uniq WHERE email = ANY($1)",
          &[OidMap::oid(SqlType::TextArray)],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .parse(
          "uniq_any_res",
          "SELECT id FROM any_uniq WHERE email = ANY($1) AND note = 'keep'",
          &[OidMap::oid(SqlType::TextArray)],
          budget,
          &abort,
        )
        .await,
    )?;

    let dup: [Option<&[u8]>; 1] = [Some(b"{1,3,3,99}")];
    assert_eq!(
      run_prepared_id_query(&mut spi, "p1", "pk_any", &dup, budget, &abort).await?,
      vec!["1", "3"]
    );
    let one: [Option<&[u8]>; 1] = [Some(b"{2}")];
    assert_eq!(
      run_prepared_id_query(&mut spi, "p2", "pk_any", &one, budget, &abort).await?,
      vec!["2"]
    );
    let empty: [Option<&[u8]>; 1] = [Some(b"{}")];
    assert!(
      run_prepared_id_query(&mut spi, "p3", "pk_any", &empty, budget, &abort)
        .await?
        .is_empty()
    );
    let null_member: [Option<&[u8]>; 1] = [Some(b"{1,NULL}")];
    assert_eq!(
      run_prepared_id_query(&mut spi, "p4", "pk_any", &null_member, budget, &abort).await?,
      vec!["1"]
    );
    let null_param: [Option<&[u8]>; 1] = [None];
    assert!(
      run_prepared_id_query(&mut spi, "p5", "pk_any", &null_param, budget, &abort)
        .await?
        .is_empty()
    );

    let residual: [Option<&[u8]>; 1] = [Some(b"{1,2}")];
    assert_eq!(
      run_prepared_id_query(&mut spi, "p6", "pk_any_res", &residual, budget, &abort).await?,
      vec!["1"]
    );

    let uniq_dup: [Option<&[u8]>; 1] = [Some(b"{a@x,c@x,c@x,missing@x}")];
    assert_eq!(
      run_prepared_id_query(&mut spi, "p7", "uniq_any", &uniq_dup, budget, &abort).await?,
      vec!["1", "3"]
    );
    let uniq_empty: [Option<&[u8]>; 1] = [Some(b"{}")];
    assert!(
      run_prepared_id_query(&mut spi, "p8", "uniq_any", &uniq_empty, budget, &abort)
        .await?
        .is_empty()
    );
    let uniq_res: [Option<&[u8]>; 1] = [Some(b"{a@x,b@x}")];
    assert_eq!(
      run_prepared_id_query(&mut spi, "p9", "uniq_any_res", &uniq_res, budget, &abort).await?,
      vec!["1"]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn autocommit_point_select_projects_identity_reordered_and_repeated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    seed_point_table(&instance).await?;
    let mut session = instance.session()?;

    // Identity projection moves the decoded row through unchanged.
    let identity = sql(session.execute("SELECT * FROM pt WHERE id = 1").await)?;
    assert_eq!(identity.col_li, vec!["id", "a", "b"]);
    assert_eq!(cell(&identity, 0, 0), "1");
    assert_eq!(cell(&identity, 0, 1), "x");
    assert_eq!(cell(&identity, 0, 2), "7");

    // Reordered and repeated slots must address the decoded scan row.
    let mixed = sql(
      session
        .execute("SELECT b, id, b, a FROM pt WHERE id = 2")
        .await,
    )?;
    assert_eq!(mixed.col_li, vec!["b", "id", "b", "a"]);
    assert_eq!(cell(&mixed, 0, 0), "8");
    assert_eq!(cell(&mixed, 0, 1), "2");
    assert_eq!(cell(&mixed, 0, 2), "8");
    assert_eq!(cell(&mixed, 0, 3), "y");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn autocommit_point_select_handles_missing_key_and_residual_miss() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    seed_point_table(&instance).await?;
    let mut session = instance.session()?;

    let missing = sql(session.execute("SELECT * FROM pt WHERE id = 99").await)?;
    assert!(missing.row_li.is_empty());

    let residual = sql(
      session
        .execute("SELECT id FROM pt WHERE id = 1 AND a = 'nope'")
        .await,
    )?;
    assert!(residual.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn explicit_transaction_reads_its_own_overlay() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    seed_point_table(&instance).await?;
    let mut session = instance.session()?;

    sql(session.execute("BEGIN").await)?;
    sql(session.execute("INSERT INTO pt VALUES (3, 'z', 9)").await)?;
    // The transaction owns a txn handle, so the point read must come from its
    // overlay rather than the zero-transaction snapshot path.
    let inside = sql(session.execute("SELECT * FROM pt WHERE id = 3").await)?;
    assert_eq!(cell(&inside, 0, 1), "z");
    assert_eq!(cell(&inside, 0, 2), "9");
    sql(session.execute("ROLLBACK").await)?;

    let outside = sql(session.execute("SELECT * FROM pt WHERE id = 3").await)?;
    assert!(outside.row_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn point_select_reads_a_partitioned_parent_through_the_generic_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE fp (id int8 PRIMARY KEY, body text) PARTITION BY RANGE (id)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE fp_lo PARTITION OF fp FOR VALUES FROM (0) TO (100)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO fp VALUES (42, 'partitioned')")
        .await,
    )?;

    // The row lives in the child table, so the parent store fast path must not
    // answer this point select.
    let out = sql(
      session
        .execute("SELECT id, body FROM fp WHERE id = 42")
        .await,
    )?;
    assert_eq!(cell(&out, 0, 0), "42");
    assert_eq!(cell(&out, 0, 1), "partitioned");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn point_update_swaps_columns_from_the_original_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE sw (id int4 PRIMARY KEY, a int4, b int4)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO sw VALUES (1, 10, 20), (2, 30, 40)")
        .await,
    )?;

    // PostgreSQL evaluates every SET expression against the original row.
    sql(
      session
        .execute("UPDATE sw SET a = b, b = a WHERE id = 1")
        .await,
    )?;
    let swapped = sql(session.execute("SELECT a, b FROM sw WHERE id = 1").await)?;
    assert_eq!(cell(&swapped, 0, 0), "20");
    assert_eq!(cell(&swapped, 0, 1), "10");

    // An untouched row keeps both columns.
    let untouched = sql(session.execute("SELECT a, b FROM sw WHERE id = 2").await)?;
    assert_eq!(cell(&untouched, 0, 0), "30");
    assert_eq!(cell(&untouched, 0, 1), "40");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn direct_flat_point_select_ycsb_types_defaults_and_contradiction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;
    sql(
      session
        .execute(
          "CREATE TABLE ycsb_pt (
            k1 int4,
            k2 text,
            f0 varchar(120),
            f1 varchar(120),
            f2 char(6),
            f3 bytea,
            f4 numeric(10, 2),
            f5 int8,
            PRIMARY KEY (k1, k2)
          )",
        )
        .await,
    )?;
    let v0 = "a".repeat(100);
    let v1 = "b".repeat(100);
    sql(
      session
        .execute(&format!(
          "INSERT INTO ycsb_pt VALUES (1, 'p', '{v0}', '{v1}', 'hi', E'\\\\x00abff', 12.30, NULL)"
        ))
        .await,
    )?;
    // ADD COLUMN DEFAULT tests RowCell::Absent fallback inside direct flat streaming.
    sql(
      session
        .execute("ALTER TABLE ycsb_pt ADD COLUMN f6 text DEFAULT 'def-val'")
        .await,
    )?;

    let out = sql(
      session
        .execute(
          "SELECT f1, f0, f1, f2, f3, f4, f5, f6 FROM ycsb_pt WHERE k1 = 1 AND k2 = 'p'",
        )
        .await,
    )?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(cell(&out, 0, 0), v1);
    assert_eq!(cell(&out, 0, 1), v0);
    assert_eq!(cell(&out, 0, 2), v1);
    assert_eq!(cell(&out, 0, 3), "hi    ");
    assert_eq!(cell(&out, 0, 4), "\\x00abff");
    assert_eq!(cell(&out, 0, 5), "12.30");
    assert_eq!(cell(&out, 0, 6), "NULL");
    assert_eq!(cell(&out, 0, 7), "def-val");

    // Binary format code on direct flat path using EmbedSqlSession.
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("bin_org", "bin_db", "bin_user", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role).expect("auth lookup requires non-zero tenant and role ids").identity.clone();
    let mut spi = EmbedSqlSession::new(engine, auth);
    let abort = AbortSource::new().token();
    let budget = TimeoutBudget::empty();
    sql(
      spi
        .execute_simple(
          "CREATE TABLE ycsb_bin (k1 int4, k2 text, f0 varchar(120), f5 int8, PRIMARY KEY (k1, k2))",
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .execute_simple(
          &format!("INSERT INTO ycsb_bin VALUES (1, 'p', '{v0}', NULL)"),
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .execute_simple(
          "ALTER TABLE ycsb_bin ADD COLUMN f6 text DEFAULT 'def-val'",
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .parse(
          "ycsb_sel",
          "SELECT f0, f5, f6 FROM ycsb_bin WHERE k1 = $1 AND k2 = $2",
          &[OidMap::oid(SqlType::Int4), OidMap::oid(SqlType::Text)],
          budget,
          &abort,
        )
        .await,
    )?;
    sql(
      spi
        .bind(BindReq {
          portal: "",
          stmt: "ycsb_sel",
          param_format_li: &[FormatCode::Text, FormatCode::Text],
          param_val_li: &[Some(b"1".as_slice()), Some(b"p".as_slice())],
          result_format_li: &[FormatCode::Binary],
        })
        .await,
    )?;
    let bin = sql(spi.execute_portal("", 0, budget, &abort).await)?;
    let ExecOutput::RowSet(batch) = bin else {
      return Err("expected RowSet from binary point select".into());
    };
    assert_eq!(batch.row_li.len(), 1);
    assert_eq!(batch.row_li[0][0], Some(v0.as_bytes()));
    assert_eq!(batch.row_li[0][1], None);
    assert_eq!(batch.row_li[0][2], Some(b"def-val".as_slice()));

    // Contradictory PK equality must NOT skip predicate checks.
    let empty = sql(
      session
        .execute("SELECT f0 FROM ycsb_pt WHERE k1 = 1 AND k1 = 2 AND k2 = 'p'")
        .await,
    )?;
    assert!(empty.row_li.is_empty());

    // Point update across wide VARCHAR columns verifies encode_row_xmin_with_cap round-trip.
    let v0_new = "c".repeat(110);
    sql(
      session
        .execute(&format!(
          "UPDATE ycsb_pt SET f0 = '{v0_new}', f5 = 99 WHERE k1 = 1 AND k2 = 'p'"
        ))
        .await,
    )?;
    let updated = sql(
      session
        .execute("SELECT f0, f5, f6 FROM ycsb_pt WHERE k1 = 1 AND k2 = 'p'")
        .await,
    )?;
    assert_eq!(cell(&updated, 0, 0), v0_new);
    assert_eq!(cell(&updated, 0, 1), "99");
    assert_eq!(cell(&updated, 0, 2), "def-val");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

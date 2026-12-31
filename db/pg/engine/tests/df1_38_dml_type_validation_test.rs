//! Targeted DML coercion, syntax validation, and diagnostic regressions for `DF1_38`.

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
type CopyBadCase = (&'static str, &'static [u8], &'static str, &'static str);

async fn new_session()
-> Result<EmbedSqlSession<ScopedMemKvStore, support::TestPlane>, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("df138", "df138_db", "alice", TimeoutCeiling::default())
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

async fn copy_in(
  session: &mut EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
  sql: &str,
  payload: &[u8],
) -> Result<u64, Box<PgDiag>> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new();
  session.execute_simple(sql, budget, &abort.token()).await?;
  session
    .copy_in_data(payload, budget, &abort.token())
    .await?;
  session.copy_in_finish(budget, &abort.token()).await
}

fn cell_text(row: &[Option<Vec<u8>>], col: usize) -> Option<String> {
  row
    .get(col)?
    .as_deref()
    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
}

#[test]
fn macaddr_and_ts_types_validate_and_roundtrip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE df138_net (
        id int PRIMARY KEY,
        secret_mac_col macaddr,
        secret_mac8_col macaddr8,
        secret_vec_col tsvector,
        secret_q_col tsquery
      )",
    )
    .await?;

    // Valid PostgreSQL MAC-48 / EUI-64 formats canonicalize to lowercase colon form.
    // `INSERT` tokenizes prose tsvector literals via `cast.rs`, whereas `COPY FROM STDIN`
    // sends raw text directly to `encode.rs::coerce_mac_or_ts` (`TsVector::parse`).
    run_sql(
      &mut s,
      "INSERT INTO df138_net VALUES
        (1, '08-00-2B-01-02-03', '08-00-2B-01-02-03-04-05', '''beta'':2 ''alpha'':1 ''alpha'':3', 'alpha & !beta'),
        (2, '0800.2b01.0203', '08:00:2b:01:02:03', 'fat cats', '''quick'' <-> ''brown''')",
    )
    .await?;
    copy_in(
      &mut s,
      "COPY df138_net (id, secret_mac_col, secret_mac8_col, secret_vec_col, secret_q_col) FROM STDIN",
      b"3\t08002b010203\t0800.2b01.0203.0405\t'gamma':1A\tcat | dog\n\
        4\t08-00-2B-01-02-03\t08:00:2b:01:02:03\tfat cats\t'quick' <-> 'brown'\n",
    )
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;

    let row_li = run_sql(
      &mut s,
      "SELECT secret_mac_col, secret_mac8_col, secret_vec_col, secret_q_col
       FROM df138_net ORDER BY id",
    )
    .await?;
    assert_eq!(row_li.len(), 4);
    assert_eq!(cell_text(&row_li[0], 0).as_deref(), Some("08:00:2b:01:02:03"));
    assert_eq!(cell_text(&row_li[0], 1).as_deref(), Some("08:00:2b:01:02:03:04:05"));
    assert_eq!(cell_text(&row_li[0], 2).as_deref(), Some("'alpha':1,3 'beta':2"));
    assert_eq!(cell_text(&row_li[0], 3).as_deref(), Some("'alpha' & !'beta'"));

    assert_eq!(cell_text(&row_li[1], 0).as_deref(), Some("08:00:2b:01:02:03"));
    assert_eq!(cell_text(&row_li[1], 1).as_deref(), Some("08:00:2b:ff:fe:01:02:03"));
    assert_eq!(cell_text(&row_li[1], 2).as_deref(), Some("'cat':2 'cats':2 'fat':1"));
    assert_eq!(cell_text(&row_li[1], 3).as_deref(), Some("'quick' <-> 'brown'"));

    assert_eq!(cell_text(&row_li[2], 0).as_deref(), Some("08:00:2b:01:02:03"));
    assert_eq!(cell_text(&row_li[2], 1).as_deref(), Some("08:00:2b:01:02:03:04:05"));
    assert_eq!(cell_text(&row_li[2], 2).as_deref(), Some("'gamma':1A"));
    assert_eq!(cell_text(&row_li[2], 3).as_deref(), Some("'cat' | 'dog'"));

    assert_eq!(cell_text(&row_li[3], 0).as_deref(), Some("08:00:2b:01:02:03"));
    assert_eq!(cell_text(&row_li[3], 1).as_deref(), Some("08:00:2b:ff:fe:01:02:03"));
    assert_eq!(cell_text(&row_li[3], 2).as_deref(), Some("'cats' 'fat'"));
    assert_eq!(cell_text(&row_li[3], 3).as_deref(), Some("'quick' <-> 'brown'"));

    // Invalid MAC literals via INSERT/cast reject with 22P02 and SQL type name,
    // never leaking the table column name.
    let insert_bad_case_li = [
      (
        "INSERT INTO df138_net (id, secret_mac_col) VALUES (10, 'not-a-mac')",
        "macaddr",
        "secret_mac_col",
      ),
      (
        "INSERT INTO df138_net (id, secret_mac_col) VALUES (11, '08:00-2b:01:02:03')",
        "macaddr",
        "secret_mac_col",
      ),
      (
        "INSERT INTO df138_net (id, secret_mac8_col) VALUES (12, '08:00:2b:01:02:03:04')",
        "macaddr8",
        "secret_mac8_col",
      ),
      (
        "INSERT INTO df138_net (id, secret_mac_col) VALUES (13, '08:00:2b:01:02:9z'::macaddr)",
        "macaddr",
        "secret_mac_col",
      ),
    ];
    for (sql, expected_ty, forbidden_col) in insert_bad_case_li {
      let diag = match exec_sql(&mut s, sql).await {
        Ok(rows) => return Err(format!("{sql}: expected error, got {rows:?}").into()),
        Err(err) => err,
      };
      assert_eq!(diag.sqlstate, "22P02", "{sql}: {}", diag.message);
      assert!(
        diag.message.contains(expected_ty),
        "expected type {expected_ty} in error: {}",
        diag.message
      );
      assert!(
        !diag.message.contains(forbidden_col),
        "column name {forbidden_col} leaked into type error: {}",
        diag.message
      );
    }

    let bad_insert_q = match exec_sql(
      &mut s,
      "INSERT INTO df138_net (id, secret_q_col) VALUES (14, 'alpha &')",
    )
    .await
    {
      Ok(rows) => {
        return Err(format!("malformed tsquery literal must fail INSERT, got {rows:?}").into());
      }
      Err(err) => err,
    };
    assert_eq!(bad_insert_q.sqlstate, "22P02");
    assert!(!bad_insert_q.message.contains("secret_q_col"));

    // COPY FROM STDIN routes raw text payloads straight to `encode.rs::coerce_mac_or_ts`,
    // which rejects malformed syntax for all four types with 22P02 and the SQL type name.
    let copy_bad_case_li: [CopyBadCase; 5] = [
      (
        "COPY df138_net (id, secret_mac_col) FROM STDIN",
        b"20\tgg:00:2b:01:02:03\n",
        "macaddr",
        "secret_mac_col",
      ),
      (
        "COPY df138_net (id, secret_mac8_col) FROM STDIN",
        b"21\t08:00:2b:01:02:03:04\n",
        "macaddr8",
        "secret_mac8_col",
      ),
      (
        "COPY df138_net (id, secret_vec_col) FROM STDIN",
        b"22\t'unclosed\n",
        "tsvector",
        "secret_vec_col",
      ),
      (
        "COPY df138_net (id, secret_vec_col) FROM STDIN",
        b"23\t'alpha':0\n",
        "tsvector",
        "secret_vec_col",
      ),
      (
        "COPY df138_net (id, secret_q_col) FROM STDIN",
        b"24\talpha &\n",
        "tsquery",
        "secret_q_col",
      ),
    ];
    for (sql, payload, expected_ty, forbidden_col) in copy_bad_case_li {
      let diag = match copy_in(&mut s, sql, payload).await {
        Ok(n) => return Err(format!("{sql}: expected error, got {n} rows").into()),
        Err(err) => err,
      };
      assert_eq!(diag.sqlstate, "22P02", "{sql}: {}", diag.message);
      assert!(
        diag.message.contains(expected_ty),
        "expected type {expected_ty} in COPY error: {}",
        diag.message
      );
      assert!(
        !diag.message.contains(forbidden_col),
        "column name {forbidden_col} leaked into COPY type error: {}",
        diag.message
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn bit_and_varbit_boundaries_and_diag_type_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE df138_bits (
        id int PRIMARY KEY,
        secret_bit_col bit(4),
        secret_varbit_col varbit(4),
        secret_lsn_col pg_lsn,
        secret_date_col date
      )",
    )
    .await?;

    copy_in(
      &mut s,
      "COPY df138_bits (id, secret_bit_col, secret_varbit_col, secret_lsn_col, secret_date_col) FROM STDIN",
      b"1\t1010\t10\t16/b374d848\t2026-12-28\n",
    )
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    let row_li = run_sql(
      &mut s,
      "SELECT secret_bit_col, secret_varbit_col, secret_lsn_col, secret_date_col
       FROM df138_bits WHERE id = 1",
    )
    .await?;
    assert_eq!(cell_text(&row_li[0], 0).as_deref(), Some("1010"));
    assert_eq!(cell_text(&row_li[0], 1).as_deref(), Some("10"));
    assert_eq!(cell_text(&row_li[0], 2).as_deref(), Some("16/B374D848"));
    assert_eq!(cell_text(&row_li[0], 3).as_deref(), Some("2026-12-28"));

    let bad_bit = match copy_in(
      &mut s,
      "COPY df138_bits (id, secret_bit_col, secret_varbit_col, secret_lsn_col, secret_date_col) FROM STDIN",
      b"2\t1020\t10\t16/B374D848\t2026-12-28\n",
    )
    .await
    {
      Ok(n) => return Err(format!("non-binary digit must fail bit assignment, got {n}").into()),
      Err(err) => err,
    };
    assert_eq!(bad_bit.sqlstate, "22023");

    let short_bit = match copy_in(
      &mut s,
      "COPY df138_bits (id, secret_bit_col, secret_varbit_col, secret_lsn_col, secret_date_col) FROM STDIN",
      b"3\t101\t10\t16/B374D848\t2026-12-28\n",
    )
    .await
    {
      Ok(n) => return Err(format!("wrong bit(4) width must fail assignment, got {n}").into()),
      Err(err) => err,
    };
    assert_eq!(short_bit.sqlstate, "22026");

    let long_varbit = match copy_in(
      &mut s,
      "COPY df138_bits (id, secret_bit_col, secret_varbit_col, secret_lsn_col, secret_date_col) FROM STDIN",
      b"4\t1010\t10101\t16/B374D848\t2026-12-28\n",
    )
    .await
    {
      Ok(n) => return Err(format!("over-long varbit(4) must fail assignment, got {n}").into()),
      Err(err) => err,
    };
    assert_eq!(long_varbit.sqlstate, "22001");

    // Non-text types passed through COPY as raw text (such as `pg_lsn`) reach
    // `encode.rs::DecodeBuf::decode_text`, which reports 22P02 and the SQL type name.
    let bad_lsn_copy = match copy_in(
      &mut s,
      "COPY df138_bits (id, secret_bit_col, secret_varbit_col, secret_lsn_col) FROM STDIN",
      b"5\t1010\t10\tnot-an-lsn\n",
    )
    .await
    {
      Ok(n) => {
        return Err(
          format!("invalid pg_lsn COPY input must fail encode.rs decode_text, got {n}").into(),
        );
      }
      Err(err) => err,
    };
    assert_eq!(bad_lsn_copy.sqlstate, "22P02");
    assert!(
      bad_lsn_copy.message.contains("pg_lsn"),
      "expected type pg_lsn in diagnostic: {}",
      bad_lsn_copy.message
    );
    assert!(
      !bad_lsn_copy.message.contains("secret_lsn_col"),
      "column name leaked into pg_lsn parse diagnostic: {}",
      bad_lsn_copy.message
    );

    let bad_lsn_insert = match exec_sql(
      &mut s,
      "INSERT INTO df138_bits (id, secret_bit_col, secret_varbit_col, secret_lsn_col)
       VALUES (6, '1010', '10', 'not-an-lsn')",
    )
    .await
    {
      Ok(rows) => {
        return Err(format!("invalid pg_lsn INSERT input must fail, got {rows:?}").into());
      }
      Err(err) => err,
    };
    assert_eq!(bad_lsn_insert.sqlstate, "22P02");
    assert!(
      bad_lsn_insert.message.contains("pg_lsn"),
      "expected type pg_lsn in INSERT diagnostic: {}",
      bad_lsn_insert.message
    );
    assert!(!bad_lsn_insert.message.contains("secret_lsn_col"));

    let bad_date_insert = match exec_sql(
      &mut s,
      "INSERT INTO df138_bits (id, secret_bit_col, secret_varbit_col, secret_date_col)
       VALUES (7, '1010', '10', 'not-a-date')",
    )
    .await
    {
      Ok(rows) => {
        return Err(format!("invalid date INSERT input must fail, got {rows:?}").into());
      }
      Err(err) => err,
    };
    assert_eq!(bad_date_insert.sqlstate, "22P02");
    assert!(!bad_date_insert.message.contains("secret_date_col"));

    // `date` fields in COPY are validated early by `CopyParser::parse_field` (22P04).
    let bad_date_copy = match copy_in(
      &mut s,
      "COPY df138_bits (id, secret_bit_col, secret_varbit_col, secret_date_col) FROM STDIN",
      b"8\t1010\t10\tnot-a-date\n",
    )
    .await
    {
      Ok(n) => return Err(format!("invalid date COPY input must fail CopyParser, got {n}").into()),
      Err(err) => err,
    };
    assert_eq!(bad_date_copy.sqlstate, "22P04");
    assert!(!bad_date_copy.message.contains("secret_date_col"));
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn array_coercion_preserves_elements_and_propagates_errors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE df138_arr (
        id int PRIMARY KEY,
        small_li smallint[],
        mat int[][]
      )",
    )
    .await?;

    run_sql(
      &mut s,
      "INSERT INTO df138_arr VALUES (1, ARRAY[10, 20]::int4[], '{{1,2},{3,4}}'::int[])",
    )
    .await?;
    let row_li = run_sql(&mut s, "SELECT small_li, mat FROM df138_arr WHERE id = 1").await?;
    assert_eq!(cell_text(&row_li[0], 0).as_deref(), Some("{10,20}"));
    assert_eq!(cell_text(&row_li[0], 1).as_deref(), Some("{{1,2},{3,4}}"));

    let overflow_err = match exec_sql(
      &mut s,
      "INSERT INTO df138_arr (id, small_li) VALUES (2, ARRAY[100000]::int4[])",
    )
    .await
    {
      Ok(rows) => {
        return Err(format!("out-of-range array element coercion must fail, got {rows:?}").into());
      }
      Err(err) => err,
    };
    assert!(!overflow_err.message.is_empty());

    let bad_copy_arr = match copy_in(
      &mut s,
      "COPY df138_arr (id, small_li) FROM STDIN",
      b"3\t{1,bad}\n",
    )
    .await
    {
      Ok(n) => {
        return Err(
          format!("malformed array element text must fail instead of falling back, got {n}").into(),
        );
      }
      Err(err) => err,
    };
    assert!(!bad_copy_arr.message.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn varchar_assignment_counts_unicode_and_only_discards_excess_spaces() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut session = new_session().await?;
    run_sql(
      &mut session,
      "CREATE TABLE display_name (id u64 PRIMARY KEY, name varchar(255) NOT NULL)",
    )
    .await?;
    let name = format!("{}🌳", "树".repeat(254));
    run_sql(
      &mut session,
      &format!("INSERT INTO display_name VALUES (1, '{name}'), (2, '{name}'), (3, '{name}  ')"),
    )
    .await?;
    let rows = run_sql(&mut session, "SELECT name FROM display_name ORDER BY id").await?;
    assert_eq!(rows.len(), 3);
    for row in &rows {
      assert_eq!(cell_text(row, 0).as_deref(), Some(name.as_str()));
    }
    for sql in [
      format!("INSERT INTO display_name VALUES (4, '{name}树')"),
      format!("UPDATE display_name SET name = '{name}树' WHERE id = 1"),
    ] {
      let err = match exec_sql(&mut session, &sql).await {
        Ok(rows) => return Err(format!("varchar overflow: {sql} got {rows:?}").into()),
        Err(err) => err,
      };
      assert_eq!(err.sqlstate, "22001");
    }
    Ok(())
  }))
}

#[test]
fn varchar_assignment_keeps_explicit_casts_and_unique_keys_distinct() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE label (id u64 PRIMARY KEY, parent_id u64, name varchar(255) NOT NULL)",
    )
    .await?;
    run_sql(
      &mut s,
      "CREATE UNIQUE INDEX label_parent_name ON label(parent_id,name) NULLS NOT DISTINCT",
    )
    .await?;
    run_sql(
      &mut s,
      "INSERT INTO label VALUES (1,NULL,'上海'), (2,1,'上海'), (3,2,'上海')",
    )
    .await?;
    for sql in [
      "INSERT INTO label VALUES (4,NULL,'上海')",
      "INSERT INTO label VALUES (5,1,'上海')",
    ] {
      let err = match exec_sql(&mut s, sql).await {
        Ok(rows) => return Err(format!("duplicate sibling: {sql} got {rows:?}").into()),
        Err(err) => err,
      };
      assert_eq!(err.sqlstate, "23505");
    }
    let name = "树".repeat(255);
    let sql = format!("INSERT INTO label SELECT 6, 1, '{name}长'");
    let err = match exec_sql(&mut s, &sql).await {
      Ok(rows) => return Err(format!("overlong projection: got {rows:?}").into()),
      Err(err) => err,
    };
    assert_eq!(err.sqlstate, "22001");
    run_sql(
      &mut s,
      &format!("INSERT INTO label VALUES (7, 1, '{name}长'::varchar(255))"),
    )
    .await?;
    let rows = run_sql(&mut s, "SELECT name FROM label WHERE id=7").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some(name.as_str()));
    let rows = run_sql(
      &mut s,
      &format!("SELECT id FROM label WHERE parent_id=1 AND name='{name} '"),
    )
    .await?;
    assert!(rows.is_empty());
    Ok(())
  }))
}

#[test]
fn varchar_width_survives_ddl_catalog_and_copy() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    for width in ["0", "10485761", "2147483647"] {
      let sql = format!("CREATE TABLE invalid_width (v varchar({width}))");
      let err = match exec_sql(&mut s, &sql).await {
        Ok(rows) => return Err(format!("invalid width: {sql} got {rows:?}").into()),
        Err(err) => err,
      };
      assert_eq!(err.sqlstate, "22023");
    }
    run_sql(
      &mut s,
      "CREATE TABLE varchar_check (
         id int PRIMARY KEY, v varchar(2), note varchar, wide varchar(10485760)
       )",
    )
    .await?;
    let columns = run_sql(
      &mut s,
      "SELECT character_maximum_length FROM information_schema.columns
       WHERE table_name='varchar_check' ORDER BY ordinal_position",
    )
    .await?;
    let width_li: Vec<_> = columns.iter().map(|row| cell_text(row, 0)).collect();
    assert_eq!(
      width_li,
      [None, Some("2".into()), None, Some("10485760".into())]
    );
    let copy = "COPY varchar_check (id,v) FROM STDIN";
    copy_in(&mut s, copy, "1\t树🌳  \n".as_bytes())
      .await
      .map_err(|e| e.message.to_string())?;
    let err = match copy_in(&mut s, copy, "2\t树🌳长\n".as_bytes()).await {
      Ok(n) => return Err(format!("overflow: got {n} rows").into()),
      Err(err) => err,
    };
    assert_eq!(err.sqlstate, "22001");
    let rows = run_sql(&mut s, "SELECT v FROM varchar_check ORDER BY id").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("树🌳"));
    let narrow = "ALTER TABLE varchar_check ALTER COLUMN v TYPE varchar(1)";
    let err = match exec_sql(&mut s, narrow).await {
      Ok(rows) => return Err(format!("data loss: got {rows:?}").into()),
      Err(err) => err,
    };
    assert_eq!(err.sqlstate, "22001");
    run_sql(
      &mut s,
      "ALTER TABLE varchar_check ALTER COLUMN v TYPE varchar(3)",
    )
    .await?;
    run_sql(&mut s, "UPDATE varchar_check SET v='树🌳长' WHERE id=1").await?;
    Ok(())
  }))
}

#[test]
fn varchar_array_assignment_and_narrowing_preserve_shape_and_nulls() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE arr_width (id int PRIMARY KEY, v varchar(2)[])",
    )
    .await?;
    for sql in [
      "INSERT INTO arr_width VALUES (1,'{abc}')",
      "INSERT INTO arr_width VALUES (2,ARRAY['abc']::varchar[])",
      "INSERT INTO arr_width VALUES (3,ARRAY['abc']::text[])",
    ] {
      let err = match exec_sql(&mut s, sql).await {
        Ok(rows) => return Err(format!("{sql}: expected error, got {rows:?}").into()),
        Err(err) => err,
      };
      assert_eq!(err.sqlstate, "22001", "{sql}");
    }
    run_sql(
      &mut s,
      r#"INSERT INTO arr_width VALUES (4,'{{"树🌳 ",NULL},{"ab ","xy"}}')"#,
    )
    .await?;
    let rows = run_sql(&mut s, "SELECT v FROM arr_width").await?;
    assert_eq!(
      cell_text(&rows[0], 0).as_deref(),
      Some("{{树🌳,NULL},{ab,xy}}")
    );
    let narrow = "ALTER TABLE arr_width ALTER COLUMN v TYPE varchar(1)[]";
    let err = match exec_sql(&mut s, narrow).await {
      Ok(rows) => return Err(format!("lossy narrowing: got {rows:?}").into()),
      Err(err) => err,
    };
    assert_eq!(err.sqlstate, "22001");
    Ok(())
  }))
}

#[test]
fn varchar_narrowing_rewrites_excess_spaces_without_stale_indexes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut s = new_session().await?;
    run_sql(
      &mut s,
      "CREATE TABLE label_width (id int PRIMARY KEY, v varchar(5), a varchar(5)[], CHECK (id > 0))",
    )
    .await?;
    run_sql(
      &mut s,
      r#"INSERT INTO label_width VALUES (1,'ab ','{"树🌳 ",NULL}')"#,
    )
    .await?;
    run_sql(
      &mut s,
      "ALTER TABLE label_width ALTER COLUMN v TYPE varchar(2)",
    )
    .await?;
    run_sql(
      &mut s,
      "ALTER TABLE label_width ALTER COLUMN a TYPE varchar(2)[]",
    )
    .await?;
    let rows = run_sql(&mut s, "SELECT v, a FROM label_width").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("ab"));
    assert_eq!(cell_text(&rows[0], 1).as_deref(), Some("{树🌳,NULL}"));
    run_sql(&mut s, "CREATE UNIQUE INDEX by_label ON label_width(v)").await?;
    run_sql(&mut s, "UPDATE label_width SET v='a ' WHERE id=1").await?;
    let narrow = "ALTER TABLE label_width ALTER COLUMN v TYPE varchar(1)";
    let err = match exec_sql(&mut s, narrow).await {
      Ok(rows) => return Err(format!("index rewrite: got {rows:?}").into()),
      Err(err) => err,
    };
    assert_eq!(err.sqlstate, "0A000");
    let rows = run_sql(&mut s, "SELECT v FROM label_width WHERE v='a '").await?;
    assert_eq!(cell_text(&rows[0], 0).as_deref(), Some("a "));
    Ok(())
  }))
}

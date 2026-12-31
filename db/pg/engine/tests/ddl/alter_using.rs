//! ALTER COLUMN TYPE USING binds once and rewrites the pre-ALTER row.

use std::error;

use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn transform_old_row_even_when_type_is_unchanged() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE conv (id int PRIMARY KEY, v varchar(8), tag text)",
      "INSERT INTO conv VALUES (1,'abc','x'), (2, NULL, '中文')",
      "ALTER TABLE conv ALTER COLUMN v TYPE varchar(8) USING upper(coalesce(v, tag))",
    ] {
      run(&mut s, sql).await?;
    }
    let row = run(&mut s, "SELECT v FROM conv ORDER BY id").await?;
    assert_eq!(cell(&row, 0, 0), "ABC");
    assert_eq!(cell(&row, 1, 0), "中文");
    run(
      &mut s,
      "ALTER TABLE conv ALTER COLUMN v SET DATA TYPE varchar(2) USING v::varchar(2)",
    )
    .await?;
    let row = run(&mut s, "SELECT v FROM conv ORDER BY id").await?;
    assert_eq!(cell(&row, 0, 0), "AB");
    assert_eq!(cell(&row, 1, 0), "中文");
    run(
      &mut s,
      "ALTER TABLE conv ALTER v TYPE integer USING id + 10",
    )
    .await?;
    let row = run(&mut s, "SELECT v,tag FROM conv ORDER BY id").await?;
    assert_eq!(cell(&row, 0, 0), "11");
    assert_eq!(cell(&row, 1, 1), "中文");
    run(&mut s, "ALTER TABLE conv ALTER v TYPE text USING 'done'").await?;
    let row = run(&mut s, "SELECT v FROM conv ORDER BY id").await?;
    assert_eq!(cell(&row, 1, 0), "done");
    Ok(())
  }))
}

#[test]
fn rewrite_failure_discards_rows_and_schema() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE conv (id int PRIMARY KEY, v text NOT NULL)",
      "INSERT INTO conv VALUES (1,'abc'),(2,'long')",
    ] {
      run(&mut s, sql).await?;
    }
    for (stmt, state) in [
      (
        "ALTER TABLE conv ALTER v TYPE varchar(3) USING upper(v)",
        "22001",
      ),
      ("ALTER TABLE conv ALTER v TYPE text USING NULL", "23502"),
      ("ALTER TABLE conv ALTER id TYPE int USING id + 2", "0A000"),
      (
        "ALTER TABLE conv ALTER v TYPE text USING invalid_name",
        "42703",
      ),
      (
        "ALTER TABLE conv ALTER v TYPE text USING upper(v), ALTER id SET NOT NULL",
        "0A000",
      ),
    ] {
      let diag = run_err(&mut s, stmt).await?;
      assert_eq!(diag.sqlstate, state, "{stmt}: {}", diag.message);
    }
    for sql in [
      "BEGIN",
      "ALTER TABLE conv ALTER v TYPE varchar(10) USING upper(v)",
    ] {
      run(&mut s, sql).await?;
    }
    assert_eq!(
      cell(&run(&mut s, "SELECT v FROM conv WHERE id=1").await?, 0, 0),
      "ABC"
    );
    run(&mut s, "ROLLBACK").await?;
    let row = run(&mut s, "SELECT v FROM conv ORDER BY id").await?;
    assert_eq!(cell(&row, 0, 0), "abc");
    assert_eq!(cell(&row, 1, 0), "long");
    run(
      &mut s,
      "INSERT INTO conv VALUES(3, 'more than ten characters')",
    )
    .await?;
    Ok(())
  }))
}

#[test]
fn rewrite_materializes_absent_columns_and_keeps_new_defaults() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE conv (id int PRIMARY KEY)",
      "INSERT INTO conv VALUES (1)",
      "ALTER TABLE conv ADD COLUMN v text DEFAULT 'abc'",
      "ALTER TABLE conv ALTER COLUMN v TYPE text USING upper(conv.v)",
      "INSERT INTO conv(id) VALUES (2)",
    ] {
      run(&mut s, sql).await?;
    }
    let row = run(&mut s, "SELECT v FROM conv ORDER BY id").await?;
    assert_eq!(cell(&row, 0, 0), "ABC");
    assert_eq!(cell(&row, 1, 0), "abc");
    Ok(())
  }))
}

#[test]
fn fixed_character_rewrite_rechecks_padding_and_index_dependencies() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE conv (id int PRIMARY KEY, v char(2))",
      "INSERT INTO conv VALUES (1,'ab')",
      "ALTER TABLE conv ALTER COLUMN v TYPE char(5)",
    ] {
      run(&mut s, sql).await?;
    }
    let row = run(&mut s, "SELECT v, octet_length(v) FROM conv").await?;
    assert_eq!(cell(&row, 0, 0), "ab   ");
    assert_eq!(cell(&row, 0, 1), "5");
    run(&mut s, "ALTER TABLE conv ALTER COLUMN v TYPE char(2)").await?;
    assert_eq!(
      run_err(&mut s, "ALTER TABLE conv ALTER COLUMN v TYPE char(1)")
        .await?
        .sqlstate,
      "22001"
    );
    run(&mut s, "CREATE INDEX conv_v_idx ON conv(v)").await?;
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE conv ALTER COLUMN v TYPE char(2) USING 'cc'"
      )
      .await?
      .sqlstate,
      "0A000"
    );
    assert_eq!(cell(&run(&mut s, "SELECT v FROM conv").await?, 0, 0), "ab");
    Ok(())
  }))
}

#[test]
fn character_padding_is_stripped_when_converted_to_varchar_types() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE pad (id int PRIMARY KEY, t char(5), v char(5), a char(5)[], w char(5)[])",
      "INSERT INTO pad VALUES (1, 'ab', 'xy', '{ab,c}', '{de,f}')",
      "ALTER TABLE pad ALTER COLUMN t TYPE text",
      "ALTER TABLE pad ALTER COLUMN v TYPE varchar(10)",
      "ALTER TABLE pad ALTER COLUMN a TYPE text[]",
      "ALTER TABLE pad ALTER COLUMN w TYPE varchar(10)[]",
    ] {
      run(&mut s, sql).await?;
    }
    let row = run(
      &mut s,
      "SELECT t, octet_length(t), v, octet_length(v), a, w FROM pad",
    )
    .await?;
    assert_eq!(cell(&row, 0, 0), "ab");
    assert_eq!(cell(&row, 0, 1), "2");
    assert_eq!(cell(&row, 0, 2), "xy");
    assert_eq!(cell(&row, 0, 3), "2");
    assert_eq!(cell(&row, 0, 4), "{ab,c}");
    assert_eq!(cell(&row, 0, 5), "{de,f}");
    Ok(())
  }))
}

#[test]
fn character_resize_allows_indexed_empty_table() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE keep (id int PRIMARY KEY, v char(2))",
      "CREATE INDEX keep_v_idx ON keep(v)",
      "ALTER TABLE keep ALTER COLUMN v TYPE char(5)",
    ] {
      run(&mut s, sql).await?;
    }
    run(&mut s, "INSERT INTO keep VALUES (1, 'ab')").await?;
    let row = run(&mut s, "SELECT v, octet_length(v) FROM keep ORDER BY id").await?;
    assert_eq!(cell(&row, 0, 0), "ab   ");
    assert_eq!(cell(&row, 0, 1), "5");
    assert_eq!(
      run_err(&mut s, "ALTER TABLE keep ALTER COLUMN v TYPE char(4)")
        .await?
        .sqlstate,
      "0A000"
    );
    assert_eq!(
      cell(&run(&mut s, "SELECT v FROM keep").await?, 0, 0),
      "ab   "
    );
    Ok(())
  }))
}

#[test]
fn view_dependency_blocks_column_type_change_on_populated_and_empty_tables() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE vdep (id int PRIMARY KEY, v varchar(8))",
      "INSERT INTO vdep VALUES (1, 'abc')",
      "CREATE VIEW vdep_view AS SELECT v FROM vdep",
      "CREATE TABLE vdep_empty (id int PRIMARY KEY, v varchar(8))",
      "CREATE VIEW vdep_empty_view AS SELECT v FROM vdep_empty",
    ] {
      run(&mut s, sql).await?;
    }
    for stmt in [
      "ALTER TABLE vdep ALTER COLUMN v TYPE varchar(12)",
      "ALTER TABLE vdep ALTER COLUMN v TYPE varchar(12) USING v::varchar(12)",
      "ALTER TABLE vdep_empty ALTER COLUMN v TYPE varchar(12)",
      "ALTER TABLE vdep_empty ALTER COLUMN v TYPE varchar(12) USING v::varchar(12)",
    ] {
      let diag = run_err(&mut s, stmt).await?;
      assert_eq!(diag.sqlstate, "0A000", "{stmt}: {}", diag.message);
      assert!(
        diag.message.contains("depends on column \"v\""),
        "{stmt}: {}",
        diag.message
      );
    }
    let row = run(&mut s, "SELECT v FROM vdep ORDER BY id").await?;
    assert_eq!(row.row_li.len(), 1);
    assert_eq!(cell(&row, 0, 0), "abc");
    for stmt in [
      "INSERT INTO vdep VALUES (2, 'abcdefghij')",
      "INSERT INTO vdep_empty VALUES (2, 'abcdefghij')",
    ] {
      let diag = run_err(&mut s, stmt).await?;
      assert_eq!(diag.sqlstate, "22001", "{stmt}: {}", diag.message);
    }
    assert!(
      run(&mut s, "SELECT v FROM vdep_empty")
        .await?
        .row_li
        .is_empty()
    );
    Ok(())
  }))
}

#[test]
fn materialized_view_dependency_blocks_column_type_change() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE mvdep (id int PRIMARY KEY, v varchar(8))",
      "INSERT INTO mvdep VALUES (1, 'abc')",
      "CREATE MATERIALIZED VIEW mvdep_view AS SELECT v FROM mvdep",
    ] {
      run(&mut s, sql).await?;
    }
    for stmt in [
      "ALTER TABLE mvdep ALTER COLUMN v TYPE varchar(12)",
      "ALTER TABLE mvdep ALTER COLUMN v TYPE varchar(12) USING v::varchar(12)",
    ] {
      let diag = run_err(&mut s, stmt).await?;
      assert_eq!(diag.sqlstate, "0A000", "{stmt}: {}", diag.message);
      assert!(
        diag.message.contains("mvdep_view"),
        "{stmt}: {}",
        diag.message
      );
    }
    assert_eq!(
      cell(&run(&mut s, "SELECT v FROM mvdep").await?, 0, 0),
      "abc"
    );
    assert_eq!(
      run_err(&mut s, "INSERT INTO mvdep VALUES (2, 'abcdefghij')")
        .await?
        .sqlstate,
      "22001"
    );
    Ok(())
  }))
}

#[test]
fn view_filter_and_star_references_block_column_type_change() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE vstar (id int PRIMARY KEY, v varchar(8))",
      "CREATE VIEW vstar_view AS SELECT * FROM vstar",
      "CREATE TABLE vwhere (id int PRIMARY KEY, v varchar(8))",
      "CREATE VIEW vwhere_view AS SELECT id FROM vwhere WHERE v = 'a'",
    ] {
      run(&mut s, sql).await?;
    }
    for stmt in [
      "ALTER TABLE vstar ALTER COLUMN v TYPE varchar(12)",
      "ALTER TABLE vwhere ALTER COLUMN v TYPE varchar(12)",
      "ALTER TABLE vwhere ALTER COLUMN v TYPE varchar(12) USING v::varchar(12)",
    ] {
      let diag = run_err(&mut s, stmt).await?;
      assert_eq!(diag.sqlstate, "0A000", "{stmt}: {}", diag.message);
      assert!(
        diag.message.contains("depends on column \"v\""),
        "{stmt}: {}",
        diag.message
      );
    }
    Ok(())
  }))
}

#[test]
fn view_referencing_other_column_allows_unrelated_type_change() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE vfree (id int PRIMARY KEY, w text, v varchar(8))",
      "INSERT INTO vfree VALUES (1, 'w', 'abc')",
      "CREATE VIEW vfree_view AS SELECT w FROM vfree",
      "ALTER TABLE vfree ALTER COLUMN v TYPE varchar(12)",
      "ALTER TABLE vfree ALTER COLUMN v TYPE varchar(16) USING v::varchar(16)",
    ] {
      run(&mut s, sql).await?;
    }
    let row = run(&mut s, "SELECT w, v FROM vfree").await?;
    assert_eq!(cell(&row, 0, 0), "w");
    assert_eq!(cell(&row, 0, 1), "abc");
    run(&mut s, "INSERT INTO vfree VALUES (2, 'w', 'abcdefghijklm')").await?;
    Ok(())
  }))
}

#[test]
fn cross_schema_view_dependency_is_detected() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE SCHEMA s1",
      "CREATE SCHEMA s2",
      "CREATE TABLE s1.t(id int PRIMARY KEY, v varchar(8))",
      "INSERT INTO s1.t VALUES (1, 'abc')",
      "SET search_path = s1",
      "CREATE VIEW s2.v_only AS SELECT v FROM t",
      "SET search_path = public",
    ] {
      run(&mut s, sql).await?;
    }
    for stmt in [
      "ALTER TABLE s1.t ALTER COLUMN v TYPE varchar(12)",
      "ALTER TABLE s1.t ALTER COLUMN v TYPE varchar(12) USING v::varchar(12)",
    ] {
      let diag = run_err(&mut s, stmt).await?;
      assert_eq!(diag.sqlstate, "0A000", "{stmt}: {}", diag.message);
      assert!(
        diag.message.contains("depends on column \"v\""),
        "{stmt}: {}",
        diag.message
      );
    }
    run(&mut s, "DROP VIEW s2.v_only").await?;
    run(&mut s, "ALTER TABLE s1.t ALTER COLUMN v TYPE varchar(12)").await?;
    run(&mut s, "ALTER TABLE s1.t ALTER COLUMN v TYPE varchar(8)").await?;

    for sql in [
      "CREATE TABLE public.t(id int PRIMARY KEY, v varchar(8))",
      "CREATE VIEW s2.v_qual AS SELECT v FROM s1.t",
    ] {
      run(&mut s, sql).await?;
    }
    for stmt in [
      "ALTER TABLE s1.t ALTER COLUMN v TYPE varchar(12)",
      "ALTER TABLE s1.t ALTER COLUMN v TYPE varchar(12) USING v::varchar(12)",
    ] {
      let diag = run_err(&mut s, stmt).await?;
      assert_eq!(diag.sqlstate, "0A000", "{stmt}: {}", diag.message);
      assert!(
        diag.message.contains("depends on column \"v\""),
        "{stmt}: {}",
        diag.message
      );
    }
    run(&mut s, "DROP VIEW s2.v_qual").await?;

    // The unqualified reference resolves to `s1.t` even though `public.t`
    // exists and the session search path only names `public`.
    run(&mut s, "SET search_path = s1").await?;
    run(&mut s, "CREATE VIEW s2.v_unqual AS SELECT v FROM t").await?;
    run(&mut s, "SET search_path = public").await?;
    for stmt in [
      "ALTER TABLE s1.t ALTER COLUMN v TYPE varchar(12)",
      "ALTER TABLE s1.t ALTER COLUMN v TYPE varchar(12) USING v::varchar(12)",
    ] {
      let diag = run_err(&mut s, stmt).await?;
      assert_eq!(diag.sqlstate, "0A000", "{stmt}: {}", diag.message);
      assert!(
        diag.message.contains("depends on column \"v\""),
        "{stmt}: {}",
        diag.message
      );
    }
    run(&mut s, "DROP VIEW s2.v_unqual").await?;
    run(&mut s, "ALTER TABLE s1.t ALTER COLUMN v TYPE varchar(12)").await?;
    let row = run(&mut s, "SELECT v FROM s1.t ORDER BY id").await?;
    assert_eq!(cell(&row, 0, 0), "abc");
    Ok(())
  }))
}

#[test]
fn dependent_view_does_not_block_set_not_null() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE nnview (id int PRIMARY KEY, v varchar(8))",
      "INSERT INTO nnview VALUES (1, 'abc')",
      "CREATE VIEW nnview_dep AS SELECT v FROM nnview",
      "ALTER TABLE nnview ALTER COLUMN v SET NOT NULL",
    ] {
      run(&mut s, sql).await?;
    }
    let diag = run_err(&mut s, "INSERT INTO nnview VALUES (2, NULL)").await?;
    assert_eq!(diag.sqlstate, "23502", "{}", diag.message);
    let row = run(&mut s, "SELECT v FROM nnview ORDER BY id").await?;
    assert_eq!(cell(&row, 0, 0), "abc");
    Ok(())
  }))
}

#[test]
fn dropping_dependent_view_allows_column_type_change() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut s, ..) = new_session().await?;
    for sql in [
      "CREATE TABLE vdrop (id int PRIMARY KEY, v varchar(8))",
      "INSERT INTO vdrop VALUES (1, 'abc')",
      "CREATE VIEW vdrop_view AS SELECT v FROM vdrop",
    ] {
      run(&mut s, sql).await?;
    }
    let diag = run_err(&mut s, "ALTER TABLE vdrop ALTER COLUMN v TYPE varchar(12)").await?;
    assert_eq!(diag.sqlstate, "0A000", "{}", diag.message);
    run(&mut s, "DROP VIEW vdrop_view").await?;
    run(&mut s, "ALTER TABLE vdrop ALTER COLUMN v TYPE varchar(12)").await?;
    run(&mut s, "CREATE VIEW vdrop_view AS SELECT v FROM vdrop").await?;
    let diag = run_err(
      &mut s,
      "ALTER TABLE vdrop ALTER COLUMN v TYPE varchar(16) USING v::varchar(16)",
    )
    .await?;
    assert_eq!(diag.sqlstate, "0A000", "{}", diag.message);
    run(&mut s, "DROP VIEW vdrop_view").await?;
    run(
      &mut s,
      "ALTER TABLE vdrop ALTER COLUMN v TYPE varchar(16) USING v::varchar(16)",
    )
    .await?;
    let row = run(&mut s, "SELECT v FROM vdrop ORDER BY id").await?;
    assert_eq!(cell(&row, 0, 0), "abc");
    run(&mut s, "INSERT INTO vdrop VALUES (2, 'abcdefghijklm')").await?;
    assert_eq!(
      run_err(&mut s, "INSERT INTO vdrop VALUES (3, 'abcdefghijklmnopq')")
        .await?
        .sqlstate,
      "22001"
    );
    Ok(())
  }))
}

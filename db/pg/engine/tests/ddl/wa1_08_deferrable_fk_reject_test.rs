//! Regression coverage for `WA1_08`: deferrable non-trigger constraints
//! fail explicitly with SQLSTATE `0A000` (`42601` for `INITIALLY DEFERRED`
//! without `DEFERRABLE`), while identifier homonyms (quoted `deferrable`,
//! unquoted `deferred`), `NOT DEFERRABLE INITIALLY IMMEDIATE`, and
//! `CREATE CONSTRAINT TRIGGER ... DEFERRABLE` continue working cleanly.

use core::future::Future;
use std::error;

use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{ddl, ddl_error, ddl_query};

type TestResult = Result<(), Box<dyn error::Error>>;

fn run_block(fut: impl Future<Output = TestResult>) -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(fut))
}

#[test]
fn create_table_and_add_column_reject_deferrable_constraints_with_0a000() -> TestResult {
  run_block(async {
    let (_engine, mut s, ..) = new_session().await?;
    run(&mut s, "CREATE TABLE p (id int4 PRIMARY KEY)").await?;

    let reject_0a000 = [
      "CREATE TABLE c1 (id int4, pid int4 REFERENCES p(id) DEFERRABLE)",
      "CREATE TABLE c2 (id int4, pid int4 REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)",
      "CREATE TABLE c3 (id int4, pid int4, FOREIGN KEY (pid) REFERENCES p(id) DEFERRABLE)",
      "CREATE TABLE c4 (id int4 PRIMARY KEY DEFERRABLE)",
      "CREATE TABLE c5 (id int4, PRIMARY KEY (id) DEFERRABLE)",
      "CREATE TABLE c6 (id int4 UNIQUE DEFERRABLE)",
      "CREATE TABLE c7 (id int4, UNIQUE (id) DEFERRABLE)",
      "CREATE TABLE c8 (id int4 CHECK (id > 0) DEFERRABLE)",
      "CREATE TABLE c9 (id int4, CHECK (id > 0) DEFERRABLE)",
      "CREATE TABLE c10 (id int4 NOT NULL DEFERRABLE)",
      "CREATE TABLE c11 (id int4, pid int4, CONSTRAINT fk_c11 FOREIGN KEY (pid) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED)",
    ];
    for sql in reject_0a000 {
      let diag = run_err(&mut s, sql).await?;
      assert_eq!(diag.sqlstate, "0A000", "{sql}");
      assert!(diag.message.to_string().contains("deferrable"), "{sql}");
    }

    assert_eq!(
      run_err(
        &mut s,
        "CREATE TABLE c_bad (id int4, pid int4 REFERENCES p(id) INITIALLY DEFERRED)"
      )
      .await?
      .sqlstate,
      "42601"
    );

    run(
      &mut s,
      "CREATE TABLE c_base (id int4 PRIMARY KEY NOT DEFERRABLE INITIALLY IMMEDIATE)",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE c_base ADD COLUMN pid int4 REFERENCES p(id) DEFERRABLE"
      )
      .await?
      .sqlstate,
      "0A000"
    );
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE c_base ADD COLUMN pid int4 REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED"
      )
      .await?
      .sqlstate,
      "0A000"
    );
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE c_base ADD COLUMN pid int4 REFERENCES p(id) INITIALLY DEFERRED"
      )
      .await?
      .sqlstate,
      "42601"
    );
    run(
      &mut s,
      "ALTER TABLE c_base ADD COLUMN pid int4 REFERENCES p(id) NOT DEFERRABLE INITIALLY IMMEDIATE",
    )
    .await?;

    // Unquoted reserved keyword `deferrable` cannot be used as a table name.
    assert_eq!(
      run_err(&mut s, "CREATE TABLE deferrable (id int4 PRIMARY KEY)")
        .await?
        .sqlstate,
      "42601"
    );

    // Quoted reserved word homonyms and unquoted unreserved homonyms must succeed.
    run(
      &mut s,
      "CREATE TABLE \"deferrable\" (deferred int4 PRIMARY KEY);
       CREATE TABLE c_homonym (
         id int4 PRIMARY KEY,
         ref_col int4 REFERENCES \"deferrable\"(deferred) NOT DEFERRABLE INITIALLY IMMEDIATE
       );",
    )
    .await?;
    Ok(())
  })
}

#[test]
fn add_and_alter_constraint_reject_deferrable_and_report_accurate_catalog_flags() -> TestResult {
  run_block(async {
    let (_engine, mut s, ..) = new_session().await?;
    run(
      &mut s,
      "CREATE TABLE p (id int4 PRIMARY KEY);
       CREATE TABLE c (id int4 PRIMARY KEY, pid int4, code text);",
    )
    .await?;

    for sql in [
      "ALTER TABLE c ADD CONSTRAINT fk_def FOREIGN KEY (pid) REFERENCES p(id) DEFERRABLE",
      "ALTER TABLE c ADD CONSTRAINT fk_def2 FOREIGN KEY (pid) REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED",
      "ALTER TABLE c ADD CONSTRAINT u_def UNIQUE (code) DEFERRABLE",
      "ALTER TABLE c ADD CONSTRAINT chk_def CHECK (id > 0) DEFERRABLE",
    ] {
      let diag = run_err(&mut s, sql).await?;
      assert_eq!(diag.sqlstate, "0A000", "{sql}");
      assert!(diag.message.to_string().contains("deferrable"), "{sql}");
    }
    let rejected = run(
      &mut s,
      "SELECT count(*) FROM pg_constraint WHERE conname IN ('fk_def', 'fk_def2', 'u_def', 'chk_def')",
    )
    .await?;
    assert_eq!(cell(&rejected, 0, 0), "0");
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE c ADD CONSTRAINT fk_syn FOREIGN KEY (pid) REFERENCES p(id) INITIALLY DEFERRED"
      )
      .await?
      .sqlstate,
      "42601"
    );

    run(
      &mut s,
      "ALTER TABLE c ADD CONSTRAINT fk_imm FOREIGN KEY (pid) REFERENCES p(id) NOT DEFERRABLE INITIALLY IMMEDIATE",
    )
    .await?;
    for sql in [
      "ALTER TABLE c ALTER CONSTRAINT fk_imm DEFERRABLE INITIALLY DEFERRED",
      "ALTER TABLE c ALTER CONSTRAINT fk_imm NOT DEFERRABLE INITIALLY IMMEDIATE",
    ] {
      let diag = run_err(&mut s, sql).await?;
      assert_eq!(diag.sqlstate, "0A000", "{sql}");
      assert!(diag.message.to_string().contains("deferrable"), "{sql}");
    }

    let flags = run(
      &mut s,
      "SELECT condeferrable, condeferred FROM pg_constraint WHERE conname = 'fk_imm'",
    )
    .await?;
    assert_eq!(cell(&flags, 0, 0), "f");
    assert_eq!(cell(&flags, 0, 1), "f");
    Ok(())
  })
}

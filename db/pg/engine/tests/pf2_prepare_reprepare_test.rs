//! Regression tests for `PF2_01` `parse_inner` re-prepare fast-path and
//! invalidation correctness across DDL, `search_path`, parameter OID changes,
//! and transaction/index-overlay guards.

use std::{error::Error, rc::Rc};

use anydb_base::{Oid, PgDiag, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{BindReq, ExecOutput, FormatCode, PgResult, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn Error>>;
type SimSession = support::MockSession;

fn map_pg<T>(res: PgResult<T>) -> Result<T, String> {
  res.map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))
}

fn diag_err<T>(res: PgResult<T>) -> Box<PgDiag> {
  match res {
    Ok(_) => Box::new(PgDiag::new("00000", "unexpected success")),
    Err(diag) => diag,
  }
}

async fn exec_simple(session: &mut SimSession, sql: &str) -> Result<Vec<Vec<String>>, String> {
  let out_li = map_pg(
    session
      .execute_simple(sql, TimeoutBudget::empty(), &AbortSource::new().token())
      .await,
  )?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(
          row
            .iter()
            .map(|cell| {
              cell.map_or_else(
                || String::from("NULL"),
                |raw| String::from_utf8_lossy(raw).into_owned(),
              )
            })
            .collect(),
        );
      }
    }
  }
  Ok(rows)
}

async fn exec_prepared_text(
  session: &mut SimSession,
  stmt: &str,
  portal: &str,
  params: &[Option<&[u8]>],
) -> Result<Vec<Vec<String>>, String> {
  let budget = TimeoutBudget::empty();
  let abort = AbortSource::new().token();
  let fmt = vec![FormatCode::Text; params.len()];
  map_pg(
    session
      .bind(BindReq {
        portal,
        stmt,
        param_format_li: &fmt,
        param_val_li: params,
        result_format_li: &[],
      })
      .await,
  )?;
  let out = map_pg(session.execute_portal(portal, 0, budget, &abort).await)?;
  let mut rows = Vec::new();
  if let ExecOutput::RowSet(batch) = out {
    for row in batch.row_li {
      rows.push(
        row
          .iter()
          .map(|cell| {
            cell.map_or_else(
              || String::from("NULL"),
              |raw| String::from_utf8_lossy(raw).into_owned(),
            )
          })
          .collect(),
      );
    }
  }
  map_pg(session.sync(true).await)?;
  Ok(rows)
}

async fn col_names(session: &SimSession, stmt: &str) -> Result<Vec<String>, String> {
  let desc = map_pg(session.describe_stmt(stmt).await)?;
  Ok(desc.field_li.iter().map(|f| f.name.to_owned()).collect())
}

async fn param_oids(session: &SimSession, stmt: &str) -> Result<Vec<u32>, String> {
  let desc = map_pg(session.describe_stmt(stmt).await)?;
  Ok(desc.param_oid_li.iter().map(|o| o.get()).collect())
}

#[test]
fn reprepare_same_sql_and_params_reuses_plan_and_invalidates_on_ddl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed("pf2_org", "pf2_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)?.identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    let mut peer = EmbedSqlSession::new(Rc::clone(&engine), auth);

    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    exec_simple(
      &mut sess,
      "CREATE TABLE pf2_items (id int PRIMARY KEY, v text); INSERT INTO pf2_items VALUES (1, 'one');",
    )
    .await?;

    // Parameterized re-prepare with identical SQL (modulo comment/semicolon) and identical OIDs.
    let oids_int4 = [Oid::new(23)];
    map_pg(
      sess
        .parse(
          "p_param",
          "SELECT v FROM pf2_items WHERE id = $1",
          &oids_int4,
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(
      exec_prepared_text(&mut sess, "p_param", "pt1", &[Some(b"1")]).await?,
      vec![vec![String::from("one")]]
    );
    map_pg(
      sess
        .parse(
          "p_param",
          " /* re-prepare */ SELECT v FROM pf2_items WHERE id = $1 ; ",
          &oids_int4,
          budget,
          &abort,
        )
        .await,
    )?;
    assert_eq!(param_oids(&sess, "p_param").await?, vec![23]);
    assert_eq!(col_names(&sess, "p_param").await?, vec!["v"]);
    assert_eq!(
      exec_prepared_text(&mut sess, "p_param", "pt2", &[Some(b"1")]).await?,
      vec![vec![String::from("one")]]
    );

    // Zero-parameter query (`param_types.is_empty()`) re-prepare and DDL invalidation.
    map_pg(
      sess
        .parse("p_star", "SELECT * FROM pf2_items ORDER BY id", &[], budget, &abort)
        .await,
    )?;
    assert_eq!(col_names(&sess, "p_star").await?, vec!["id", "v"]);
    map_pg(
      sess
        .parse("p_star", "SELECT * FROM pf2_items ORDER BY id", &[], budget, &abort)
        .await,
    )?;
    assert_eq!(col_names(&sess, "p_star").await?, vec!["id", "v"]);

    // Peer session runs ALTER TABLE ADD COLUMN: re-preparing the same name+SQL MUST rebind.
    exec_simple(
      &mut peer,
      "ALTER TABLE pf2_items ADD COLUMN note text DEFAULT 'd';",
    )
    .await?;
    map_pg(
      sess
        .parse("p_star", "SELECT * FROM pf2_items ORDER BY id", &[], budget, &abort)
        .await,
    )?;
    assert_eq!(col_names(&sess, "p_star").await?, vec!["id", "v", "note"]);
    assert_eq!(
      exec_prepared_text(&mut sess, "p_star", "ps1", &[]).await?,
      vec![vec![
        String::from("1"),
        String::from("one"),
        String::from("d")
      ]]
    );

    // Changing declared parameter OIDs on unchanged SQL must not hit the old slot.
    map_pg(
      sess
        .parse("p_ty", "SELECT $1", &[Oid::new(23)], budget, &abort)
        .await,
    )?;
    assert_eq!(param_oids(&sess, "p_ty").await?, vec![23]);
    map_pg(
      sess
        .parse("p_ty", "SELECT $1", &[Oid::new(25)], budget, &abort)
        .await,
    )?;
    assert_eq!(param_oids(&sess, "p_ty").await?, vec![25]);

    // Peer session drops the table: re-preparing MUST fail with 42P01, never serve stale plan.
    exec_simple(&mut peer, "DROP TABLE pf2_items;").await?;
    let err = diag_err(
      sess
        .parse("p_star", "SELECT * FROM pf2_items ORDER BY id", &[], budget, &abort)
        .await,
    );
    assert_eq!(err.sqlstate, "42P01");

    instance.shutdown().await?;
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

#[test]
fn reprepare_honors_search_path_shadow_table_and_txn_guards() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let (org, db, role) = engine
      .seed(
        "pf2_sp_org",
        "pf2_sp_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let auth = try_auth_lookup(org, db, role)?.identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    exec_simple(
      &mut sess,
      "CREATE SCHEMA s_alt;
       CREATE TABLE public.pf2_sc (col_pub int PRIMARY KEY);
       CREATE TABLE s_alt.pf2_sc (col_alt text PRIMARY KEY);
       CREATE TABLE public.pf2_shadow (orig_col int PRIMARY KEY);",
    )
    .await?;

    // Changing search_path must invalidate the re-prepare fast-path.
    map_pg(
      sess
        .parse("p_sc", "SELECT * FROM pf2_sc", &[], budget, &abort)
        .await,
    )?;
    assert_eq!(col_names(&sess, "p_sc").await?, vec!["col_pub"]);

    exec_simple(&mut sess, "SET search_path = s_alt, public;").await?;
    map_pg(
      sess
        .parse("p_sc", "SELECT * FROM pf2_sc", &[], budget, &abort)
        .await,
    )?;
    assert_eq!(col_names(&sess, "p_sc").await?, vec!["col_alt"]);

    // Creating a shadowing table earlier in search_path must invalidate the cached plan.
    map_pg(
      sess
        .parse("p_sh", "SELECT * FROM pf2_shadow", &[], budget, &abort)
        .await,
    )?;
    assert_eq!(col_names(&sess, "p_sh").await?, vec!["orig_col"]);

    exec_simple(
      &mut sess,
      "CREATE TABLE s_alt.pf2_shadow (shadow_col text PRIMARY KEY);",
    )
    .await?;
    map_pg(
      sess
        .parse("p_sh", "SELECT * FROM pf2_shadow", &[], budget, &abort)
        .await,
    )?;
    assert_eq!(col_names(&sess, "p_sh").await?, vec!["shadow_col"]);

    // DISCARD PLANS clears cached plans cleanly.
    exec_simple(&mut sess, "DISCARD PLANS;").await?;
    map_pg(
      sess
        .parse("p_sh", "SELECT * FROM pf2_shadow", &[], budget, &abort)
        .await,
    )?;
    assert_eq!(col_names(&sess, "p_sh").await?, vec!["shadow_col"]);

    // Uncommitted index overlay (`CREATE INDEX` in explicit BEGIN) and failed txn guards.
    exec_simple(
      &mut sess,
      "CREATE TABLE pf2_idx (id int PRIMARY KEY, v int);",
    )
    .await?;
    map_pg(
      sess
        .parse(
          "p_idx",
          "SELECT v FROM pf2_idx WHERE id = $1",
          &[Oid::new(23)],
          budget,
          &abort,
        )
        .await,
    )?;
    exec_simple(&mut sess, "BEGIN; CREATE INDEX pf2_idx_v ON pf2_idx (v);").await?;
    map_pg(
      sess
        .parse(
          "p_idx",
          "SELECT v FROM pf2_idx WHERE id = $1",
          &[Oid::new(23)],
          budget,
          &abort,
        )
        .await,
    )?;
    exec_simple(&mut sess, "ROLLBACK;").await?;

    // Failed transaction keeps abort semantics intact.
    exec_simple(&mut sess, "BEGIN;").await?;
    let div_err = exec_simple(&mut sess, "SELECT 1 / 0;").await;
    assert!(div_err.is_err());
    map_pg(
      sess
        .parse(
          "p_idx",
          "SELECT v FROM pf2_idx WHERE id = $1",
          &[Oid::new(23)],
          budget,
          &abort,
        )
        .await,
    )?;
    map_pg(
      sess
        .bind(BindReq {
          portal: "p_abort",
          stmt: "p_idx",
          param_format_li: &[FormatCode::Text],
          param_val_li: &[Some(b"1")],
          result_format_li: &[],
        })
        .await,
    )?;
    let exec_res = diag_err(sess.execute_portal("p_abort", 0, budget, &abort).await);
    assert_eq!(exec_res.sqlstate, "25P02");
    exec_simple(&mut sess, "ROLLBACK;").await?;

    instance.shutdown().await?;
    Ok::<(), Box<dyn Error>>(())
  }))?;
  Ok(())
}

//! Regression tests for `LG5_33`: binder and engine agree on all FK actions
//! and `LIKE ... INCLUDING CONSTRAINTS` duplicate-name numbering.

use std::{error, rc::Rc, str::from_utf8};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{ConstraintKind, FkAction};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_plan::SchemaSnapshot;
use hio::MockRuntime;
use hio_sync::AbortSource;
use ihash::HashSet;

use super::dir_meta;
use crate::support::{self, MockSession};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec(session: &mut MockSession, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  Ok(())
}

async fn text_li(
  session: &mut MockSession,
  sql: &str,
) -> Result<Vec<String>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  for item in out {
    if let ExecOutput::RowSet(batch) = item {
      return Ok(
        batch
          .row_li
          .iter()
          .filter_map(|row| {
            row
              .first()
              .and_then(|cell| cell.as_deref())
              .and_then(|raw| from_utf8(raw).ok())
              .map(str::to_owned)
          })
          .collect(),
      );
    }
  }
  Err(format!("expected row set for {sql}").into())
}

#[test]
fn lg5_33_fk_actions_match_binder_and_catalog() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "lg533_fk_org",
        "lg533_fk_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = try_auth_lookup(org, db, role)?.identity;
    let mut s = EmbedSqlSession::new(Rc::clone(&engine), auth);

    exec(&mut s, "CREATE TABLE p (id int8 PRIMARY KEY)").await?;
    let cases = [
      ("c_default", "", "", FkAction::NoAction, FkAction::NoAction),
      (
        "c_no_action",
        "ON UPDATE NO ACTION",
        "ON DELETE NO ACTION",
        FkAction::NoAction,
        FkAction::NoAction,
      ),
      (
        "c_restrict",
        "ON UPDATE RESTRICT",
        "ON DELETE RESTRICT",
        FkAction::Restrict,
        FkAction::Restrict,
      ),
      (
        "c_cascade",
        "ON UPDATE CASCADE",
        "ON DELETE CASCADE",
        FkAction::Cascade,
        FkAction::Cascade,
      ),
      (
        "c_set_null",
        "ON UPDATE SET NULL",
        "ON DELETE SET NULL",
        FkAction::SetNull,
        FkAction::SetNull,
      ),
      (
        "c_set_default",
        "ON UPDATE SET DEFAULT",
        "ON DELETE SET DEFAULT",
        FkAction::SetDefault,
        FkAction::SetDefault,
      ),
    ];

    for (tbl, on_upd, on_del, want_upd, want_del) in cases {
      let ddl =
        format!("CREATE TABLE {tbl} (id int8, pid int8 REFERENCES p (id) {on_upd} {on_del})");
      let bind_sql_all = format!("CREATE TABLE p (id int8 PRIMARY KEY); {ddl};");
      let snap = SchemaSnapshot::from_ddl_full(&bind_sql_all, org_id, db_id, "lg533_fk_db")
        .map_err(|e| format!("{e:?}"))?;
      let bound_tbl = snap
        .table_li()
        .iter()
        .find(|t| t.meta.name.as_str() == tbl)
        .ok_or("bound table missing")?;
      assert_eq!(bound_tbl.meta.foreign_key_li.len(), 1);
      let bound_fk = &bound_tbl.meta.foreign_key_li[0];

      exec(&mut s, &ddl).await?;
      let cat_tbl = dir_meta(&engine, org_id, db_id, tbl).ok_or("catalog table missing")?;
      assert_eq!(cat_tbl.foreign_key_li.len(), 1);
      let cat_fk = &cat_tbl.foreign_key_li[0];

      assert_eq!(bound_fk.on_update, want_upd);
      assert_eq!(bound_fk.on_delete, want_del);
      assert_eq!(cat_fk.on_update, bound_fk.on_update);
      assert_eq!(cat_fk.on_delete, bound_fk.on_delete);
      assert_eq!(cat_fk.name, bound_fk.name);
    }
    Ok(())
  }))
}

#[test]
fn lg5_33_like_unique_name_matches_binder_and_catalog() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "lg533_lk_org",
        "lg533_lk_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = try_auth_lookup(org, db, role)?.identity;
    let mut s = EmbedSqlSession::new(Rc::clone(&engine), auth);

    let setup = "\
      CREATE TABLE s1 (a int4, CONSTRAINT c CHECK (a > 0)); \
      CREATE TABLE s2 (b int4, CONSTRAINT c CHECK (b > 0)); \
      CREATE TABLE s3 (d int4, CONSTRAINT c CHECK (d > 0));";
    let target = "\
      CREATE TABLE dst (\
        x int4, \
        CONSTRAINT c_1 CHECK (x > 0), \
        LIKE s1 INCLUDING CONSTRAINTS, \
        LIKE s2 INCLUDING CONSTRAINTS, \
        LIKE s3 INCLUDING CONSTRAINTS\
      )";
    let snap =
      SchemaSnapshot::from_ddl_full(&format!("{setup} {target};"), org_id, db_id, "lg533_lk_db")
        .map_err(|e| format!("{e:?}"))?;
    let bound_dst = snap
      .table_li()
      .iter()
      .find(|t| t.meta.name.as_str() == "dst")
      .ok_or("bound dst missing")?;
    let mut bound_names: Vec<String> = bound_dst
      .meta
      .constraint_li
      .iter()
      .filter(|c| c.kind == ConstraintKind::Check)
      .map(|c| c.name.as_str().to_owned())
      .collect();
    bound_names.sort();

    exec(
      &mut s,
      "CREATE TABLE s1 (a int4, CONSTRAINT c CHECK (a > 0))",
    )
    .await?;
    exec(
      &mut s,
      "CREATE TABLE s2 (b int4, CONSTRAINT c CHECK (b > 0))",
    )
    .await?;
    exec(
      &mut s,
      "CREATE TABLE s3 (d int4, CONSTRAINT c CHECK (d > 0))",
    )
    .await?;
    exec(&mut s, target).await?;

    let mut cat_names = text_li(
      &mut s,
      "SELECT conname FROM pg_constraint \
       WHERE conrelid = 'dst'::regclass AND contype = 'c' ORDER BY conname",
    )
    .await?;
    cat_names.sort();

    assert_eq!(bound_names, vec!["c_1", "dst_c", "dst_c_1", "dst_c_2"]);
    assert_eq!(cat_names, bound_names);
    Ok(())
  }))
}

#[test]
fn lg5_33_like_unique_name_fills_gap_after_preexisting_suffix() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "lg533_gap_org",
        "lg533_gap_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let auth = try_auth_lookup(org, db, role)?.identity;
    let mut s = EmbedSqlSession::new(Rc::clone(&engine), auth);

    // Pre-populate `dst_c` and `dst_c_2` (leaving `dst_c_1` open) so the first
    // copied constraint fills the gap and later ones continue at `_3`, `_4`.
    let mut used = HashSet::default();
    used.insert(String::from("dst_c"));
    used.insert(String::from("dst_c_2"));
    let expected_added = [
      anydb_pg_binder::unique_name("dst_c", &mut used),
      anydb_pg_binder::unique_name("dst_c", &mut used),
      anydb_pg_binder::unique_name("dst_c", &mut used),
    ];
    assert_eq!(expected_added, ["dst_c_1", "dst_c_3", "dst_c_4"]);
    let mut expected_all: Vec<String> = used.into_iter().collect();
    expected_all.sort();

    let setup = "\
      CREATE TABLE s1 (a int4, CONSTRAINT c CHECK (a > 0)); \
      CREATE TABLE s2 (b int4, CONSTRAINT c CHECK (b > 0)); \
      CREATE TABLE s3 (d int4, CONSTRAINT c CHECK (d > 0));";
    let target = "\
      CREATE TABLE dst (\
        x int4, \
        CONSTRAINT dst_c CHECK (x > 0), \
        CONSTRAINT dst_c_2 CHECK (x < 100), \
        LIKE s1 INCLUDING CONSTRAINTS, \
        LIKE s2 INCLUDING CONSTRAINTS, \
        LIKE s3 INCLUDING CONSTRAINTS\
      )";
    let snap =
      SchemaSnapshot::from_ddl_full(&format!("{setup} {target};"), org_id, db_id, "lg533_gap_db")
        .map_err(|e| format!("{e:?}"))?;
    let bound_dst = snap
      .table_li()
      .iter()
      .find(|t| t.meta.name.as_str() == "dst")
      .ok_or("bound dst missing")?;
    let mut bound_names: Vec<String> = bound_dst
      .meta
      .constraint_li
      .iter()
      .filter(|c| c.kind == ConstraintKind::Check)
      .map(|c| c.name.as_str().to_owned())
      .collect();
    bound_names.sort();

    exec(
      &mut s,
      "CREATE TABLE s1 (a int4, CONSTRAINT c CHECK (a > 0))",
    )
    .await?;
    exec(
      &mut s,
      "CREATE TABLE s2 (b int4, CONSTRAINT c CHECK (b > 0))",
    )
    .await?;
    exec(
      &mut s,
      "CREATE TABLE s3 (d int4, CONSTRAINT c CHECK (d > 0))",
    )
    .await?;
    exec(&mut s, target).await?;

    let mut cat_names = text_li(
      &mut s,
      "SELECT conname FROM pg_constraint \
       WHERE conrelid = 'dst'::regclass AND contype = 'c' ORDER BY conname",
    )
    .await?;
    cat_names.sort();

    assert_eq!(bound_names, expected_all);
    assert_eq!(cat_names, expected_all);
    Ok(())
  }))
}

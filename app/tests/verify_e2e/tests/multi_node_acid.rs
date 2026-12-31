//! Multi-node ACID verification: two independent engines over one storage
//! cluster with zero node-to-node communication.

mod support;

use std::{rc::Rc, time::Instant};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup, own_output,
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_verify_e2e::{TestResult, VerifyError, mock_runtime, pg_error};
use hio_sync::AbortSource;
use support::on_test_stack;

async fn exec(
  session: &mut support::MockSession,
  query: &str,
) -> Result<QueryOutcome, VerifyError> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session
    .execute_simple(query, budget, &token)
    .await
    .map_err(pg_error)?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

fn scalar(res: &QueryOutcome) -> String {
  res
    .row_li
    .first()
    .and_then(|row| row.first())
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[test]
fn two_nodes_share_storage_without_talking() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let (org, db, role) = node_a
        .seed("acid_t", "acid_db", "acid_u", TimeoutCeiling::default())
        .await?;
      let node_b = Rc::new(support::clone_engine(&node_a, &cfg)?);
      assert_ne!(node_a.node_id, node_b.node_id);
      let org_id = OrgId::new(org.tenant_id);
      node_b.mark_db_stale(org_id, db.db_id, 0, None);
      assert!(
        node_b
          .ensure_db_loaded(org_id, db.db_id, TimeoutBudget::empty())
          .await?
      );

      let auth = try_auth_lookup(org.clone(), db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity
        .clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(
        &mut sess_a,
        "CREATE TABLE acid_rows (id int8 PRIMARY KEY, v text)",
      )
      .await?;
      let org_id = OrgId::new(org.tenant_id);
      node_b.mark_db_stale(org_id, db.db_id, 0, None);
      assert!(
        node_b
          .ensure_db_loaded(org_id, db.db_id, TimeoutBudget::empty())
          .await?
      );

      exec(&mut sess_b, "INSERT INTO acid_rows (id, v) VALUES (1, 'b')").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM acid_rows").await?),
        "1"
      );

      exec(&mut sess_b, "BEGIN").await?;
      exec(
        &mut sess_b,
        "INSERT INTO acid_rows (id, v) VALUES (2, 'gone')",
      )
      .await?;
      exec(&mut sess_b, "ROLLBACK").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM acid_rows").await?),
        "1"
      );

      exec(&mut sess_b, "BEGIN").await?;
      exec(
        &mut sess_b,
        "INSERT INTO acid_rows (id, v) VALUES (3, 'kept')",
      )
      .await?;
      exec(&mut sess_b, "COMMIT").await?;
      assert_eq!(
        scalar(&exec(&mut sess_a, "SELECT count(*) FROM acid_rows").await?),
        "2"
      );
      Ok::<(), VerifyError>(())
    }))
  })
}

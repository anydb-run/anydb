//! Shared SQL execution and scan-gate helpers for `pg2_04_fk_partition_merge_test`.

use std::{error, rc::Rc, time::Duration};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio_exec::timeout;
use hio_sync::{AbortSource, Notify};

use crate::{
  fk_probe::{ProbeInstance, ProbeSession},
  probe_store::ProbeMetric,
};

pub(super) type TestResult = Result<(), Box<dyn error::Error>>;

pub(super) async fn exec_rows(
  session: &mut ProbeSession,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, Box<dyn error::Error>> {
  let abort = AbortSource::new().token();
  let out_li = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort)
    .await
    .map_err(|diag| format!("{}: {}", diag.sqlstate, diag.message))?;
  let mut rows = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        rows.push(
          row
            .iter()
            .map(|c| c.map(|b| String::from_utf8_lossy(b).into_owned()))
            .collect(),
        );
      }
    }
  }
  Ok(rows)
}

pub(super) async fn scalar_text(
  session: &mut ProbeSession,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let rows = exec_rows(session, sql).await?;
  Ok(
    rows
      .first()
      .and_then(|r| r.first())
      .and_then(Clone::clone)
      .unwrap_or_else(|| "NULL".to_owned()),
  )
}

pub(super) async fn exec_expect_sqlstate(
  session: &mut ProbeSession,
  sql: &str,
  expected_state: &str,
) -> TestResult {
  let abort = AbortSource::new().token();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort)
    .await
  {
    Ok(_) => Err(format!("expected SQLSTATE {expected_state} for `{sql}`, got Ok").into()),
    Err(diag) => {
      assert_eq!(
        diag.sqlstate, expected_state,
        "unexpected diag for `{sql}`: {}",
        diag.message
      );
      Ok(())
    }
  }
}

/// Run a competing write after the first statement takes its snapshot but
/// before the scan of `table`. Catalog scans must not release the barrier.
pub(super) async fn write_during_scan(
  instance: &ProbeInstance,
  session: &mut ProbeSession,
  metric: &ProbeMetric,
  table: &str,
  query: &str,
  change: &str,
) -> TestResult {
  let mut writer = EmbedSqlSession::new(instance.engine_handle(), session.auth().clone());
  let org = OrgId::new(session.auth().tenant_id.get());
  let db = DatabaseId::new(session.auth().db_id.get());
  let phys = instance
    .engine_handle()
    .probe()
    .dir
    .borrow()
    .table(org, db, table)
    .ok_or("missing probe table")?
    .meta
    .phys_table_id;
  let entered = Rc::new(Notify::new());
  let resume = Rc::new(Notify::new());
  *metric.scan_prefix_filter.borrow_mut() = Some(anydb_store::row_prefix(phys));
  *metric.scan_gate.borrow_mut() = Some((Rc::clone(&entered), Rc::clone(&resume)));
  let (read, write) = hio::join(exec_rows(session, query), async {
    timeout(Duration::from_secs(1), entered.notified()).await?;
    let result = exec_rows(&mut writer, change).await;
    resume.notify_one();
    result.map(|_| ())
  })
  .await;
  write.map_err(|e| format!("competing statement failed: {e}"))?;
  read.map(|_| ())
}

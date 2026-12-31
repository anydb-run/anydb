//! Cancellation finalization coverage for ordinary statements and streamed cursors.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_catalog::{SYS_ADVISORY_LOCK, table_prefix_with};
use anydb_pg_proto::SqlSessionSpi;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::{
  TestResult, bind_portal, holder_rows, lock_rows, other_can_lock, portal_rows, probe_setup, run,
};

#[test]
fn r36p02_cancel_keeps_statement_error_and_release_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, _engine, mut session, mut other, catalog) = probe_setup("cancel_rel").await?;
    let event_li = Rc::new(RefCell::new(Vec::new()));
    *metric.rollback_event_li.borrow_mut() = Some(Rc::clone(&event_li));
    let prefix = table_prefix_with(SYS_ADVISORY_LOCK, 0);
    run(
      &mut session,
      "CREATE TABLE t_cancel_rel (id int4 PRIMARY KEY)",
    )
    .await?;
    run(
      &mut session,
      "INSERT INTO t_cancel_rel SELECT g FROM generate_series(1, 1050) AS g",
    )
    .await?;

    // A cancelled ordinary statement reports 57014 and never keeps a holder row.
    let abort = AbortSource::new();
    abort.abort();
    let diag = match session
      .execute_simple(
        "SELECT id FROM t_cancel_rel FOR UPDATE",
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
    {
      Ok(_) => return Err("cancelled ordinary statement must fail".into()),
      Err(diag) => diag,
    };
    assert_eq!(diag.sqlstate, "57014");
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cancel_rel").await?);

    // Cancelling a suspended cursor while release also fails keeps 57014.
    bind_portal(
      &mut session,
      "s_cancel_rel",
      "p_cancel_rel",
      "SELECT id FROM t_cancel_rel FOR UPDATE",
    )
    .await?;
    let fetched = portal_rows(&mut session, "p_cancel_rel", 1).await?;
    assert_eq!(fetched, (1, true));
    assert!(!holder_rows(&catalog).await?.is_empty());
    assert!(!other_can_lock(&mut other, "t_cancel_rel").await?);
    event_li.borrow_mut().clear();
    *metric.fail_delete_prefix.borrow_mut() = Some(prefix);
    let before = metric.delete_prefix_fail_cnt.get();
    let abort = AbortSource::new();
    abort.abort();
    let diag = match session
      .execute_portal("p_cancel_rel", 0, TimeoutBudget::empty(), &abort.token())
      .await
    {
      Ok(_) => return Err("cancelled cursor must fail".into()),
      Err(diag) => diag,
    };
    assert_eq!(diag.sqlstate, "57014");
    assert!(metric.delete_prefix_fail_cnt.get() > before);
    assert!(
      !event_li.borrow().is_empty() && event_li.borrow().iter().all(|&e| e == "rollback_ok"),
      "cancelled cursor must roll back cleanly before the release failure"
    );
    assert!(!holder_rows(&catalog).await?.is_empty());
    *metric.fail_delete_prefix.borrow_mut() = None;
    run(&mut session, "SELECT 1").await?;
    assert!(lock_rows(&catalog).await?.is_empty());
    assert!(other_can_lock(&mut other, "t_cancel_rel").await?);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

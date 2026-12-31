//! Regression tests for `LA5_45`: `AFTER` trigger queues must bill spill bytes
//! to the session tenant quota, keep tenant delta equal to core delta when
//! multiple queues spill concurrently, enforce tenant caps with SQLSTATE `53100`
//! without affecting other tenants, and release both tenant and core accounting
//! on rollback, commit, and statement cancel.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::{error, rc::Rc};

use anydb_base::{OwnedDatum, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, SharedEngineCfg,
  auth::try_auth_lookup,
  tier2::{
    HioSpill, core_spill_limit_bytes, core_spill_used_bytes, set_core_spill_limit_bytes,
    tenant_spill_used_bytes,
  },
};
use anydb_pg_proto::SqlSessionSpi;
use anydb_trigger::{AfterEvent, AfterQueue, Event, RowImage};
use hio::Runtime;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

struct CoreLimitGuard(usize);

impl CoreLimitGuard {
  fn install(limit: usize) -> Self {
    Self(set_core_spill_limit_bytes(limit))
  }
}

impl Drop for CoreLimitGuard {
  fn drop(&mut self) {
    let _ = set_core_spill_limit_bytes(self.0);
  }
}

/// Invokes `on_pending` whenever the wrapped future suspends on async I/O.
struct PollObserve<F, C> {
  inner: F,
  on_pending: C,
}

impl<F: Future + Unpin, C: FnMut() + Unpin> Future for PollObserve<F, C> {
  type Output = F::Output;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let res = Pin::new(&mut self.inner).poll(cx);
    if res.is_pending() {
      (self.on_pending)();
    }
    res
  }
}

async fn exec_ok(sess: &mut support::MockSession, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  Ok(())
}

async fn exec_err_state(
  sess: &mut support::MockSession,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  match sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected error for {sql}").into()),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

async fn init_deferred_table(sess: &mut support::MockSession, suffix: &str) -> TestResult {
  exec_ok(
    sess,
    &format!("CREATE TABLE t_{suffix} (id int8 PRIMARY KEY, body text)"),
  )
  .await?;
  exec_ok(sess, &format!("CREATE TABLE log_{suffix} (cnt int8)")).await?;
  exec_ok(
    sess,
    &format!(
      "CREATE FUNCTION f_{suffix}() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO log_{suffix} VALUES (NEW.id); RETURN NEW; END $$"
    ),
  )
  .await?;
  exec_ok(
    sess,
    &format!(
      "CREATE CONSTRAINT TRIGGER tr_{suffix} AFTER INSERT ON t_{suffix} \
       DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION f_{suffix}()"
    ),
  )
  .await?;
  Ok(())
}

async fn setup_sessions(
  label: &str,
) -> Result<(support::MockSession, support::MockSession, u64, u64), Box<dyn error::Error>> {
  let cfg = AnyDbConfig {
    shared: SharedEngineCfg {
      work_mem: 1,
      ..SharedEngineCfg::default()
    },
    ..AnyDbConfig::default()
  };
  let engine = Rc::new(support::mock_engine(&cfg)?);
  let (org_a, db_a, role_a) = engine
    .seed(
      &format!("{label}_a"),
      &format!("{label}_db_a"),
      "alice",
      TimeoutCeiling::default(),
    )
    .await?;
  let (org_b, db_b, role_b) = engine
    .seed(
      &format!("{label}_b"),
      &format!("{label}_db_b"),
      "bob",
      TimeoutCeiling::default(),
    )
    .await?;
  let tid_a = org_a.tenant_id;
  let tid_b = org_b.tenant_id;
  let mut sess_a = EmbedSqlSession::new(
    Rc::clone(&engine),
    try_auth_lookup(org_a, db_a, role_a)?.identity,
  );
  let mut sess_b = EmbedSqlSession::new(
    Rc::clone(&engine),
    try_auth_lookup(org_b, db_b, role_b)?.identity,
  );
  init_deferred_table(&mut sess_a, "a").await?;
  init_deferred_table(&mut sess_b, "b").await?;
  Ok((sess_a, sess_b, tid_a, tid_b))
}

fn sample_after_event(id: i64) -> AfterEvent {
  AfterEvent {
    queue_scope: 0,
    event: Event::Insert,
    target_col_li_idx: 0,
    old: None,
    new: Some(RowImage::new(vec![
      OwnedDatum::Int8(id),
      OwnedDatum::Text(LocalHipStr::from("x".repeat(512))),
    ])),
  }
}

#[test]
fn la5_45_after_trigger_queue_spill_bills_tenant_and_clears_on_txn_end() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let (mut sess_a, mut sess_b, tid_a, tid_b) = setup_sessions("la545").await?;

    let base_core = core_spill_used_bytes();
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    assert_eq!(tenant_spill_used_bytes(tid_b), 0);

    // Deferred trigger queue must spill under `work_mem = 1` and bill tenant A == core delta.
    exec_ok(&mut sess_a, "BEGIN").await?;
    exec_ok(
      &mut sess_a,
      "INSERT INTO t_a SELECT g, repeat('a', 512) FROM generate_series(1, 64) AS g",
    )
    .await?;
    let used_a = tenant_spill_used_bytes(tid_a);
    let core_delta = core_spill_used_bytes().saturating_sub(base_core);
    assert!(
      used_a > 0,
      "expected deferred queue to spill under work_mem = 1"
    );
    assert_eq!(used_a, core_delta);

    // Savepoint rollback must unwind the deferred queue spill without leaking quota.
    exec_ok(&mut sess_a, "SAVEPOINT sp1").await?;
    exec_ok(
      &mut sess_a,
      "INSERT INTO t_a SELECT g, repeat('b', 512) FROM generate_series(65, 96) AS g",
    )
    .await?;
    assert!(tenant_spill_used_bytes(tid_a) > used_a);
    exec_ok(&mut sess_a, "ROLLBACK TO SAVEPOINT sp1").await?;
    assert_eq!(tenant_spill_used_bytes(tid_a), used_a);

    // Tight core cap must reject further spill with SQLSTATE 53100.
    {
      let _guard = CoreLimitGuard::install(core_spill_used_bytes().saturating_add(16));
      let state = exec_err_state(
        &mut sess_a,
        "INSERT INTO t_a SELECT g, repeat('c', 512) FROM generate_series(97, 160) AS g",
      )
      .await?;
      assert_eq!(state, "53100");
    }

    // Tenant A rollback must release both tenant and core accounting back to baseline.
    exec_ok(&mut sess_a, "ROLLBACK").await?;
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    assert_eq!(core_spill_used_bytes(), base_core);

    // Reusing the session for tenant A and tenant B must still isolate and clear cleanly.
    exec_ok(&mut sess_b, "BEGIN").await?;
    exec_ok(
      &mut sess_b,
      "INSERT INTO t_b SELECT g, repeat('d', 512) FROM generate_series(1, 48) AS g",
    )
    .await?;
    assert!(tenant_spill_used_bytes(tid_b) > 0);
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    exec_ok(&mut sess_b, "COMMIT").await?;
    assert_eq!(tenant_spill_used_bytes(tid_b), 0);
    assert_eq!(core_spill_used_bytes(), base_core);
    Ok(())
  }))
}

#[test]
fn la5_45_dual_queue_concurrent_spill_matches_core_delta() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let (mut sess_a, _sess_b, tid_a, tid_b) = setup_sessions("la545_dual").await?;
    let base_core = core_spill_used_bytes();
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    assert_eq!(tenant_spill_used_bytes(tid_b), 0);

    // First statement populates and spills the deferred queue.
    exec_ok(&mut sess_a, "BEGIN").await?;
    exec_ok(
      &mut sess_a,
      "INSERT INTO t_a SELECT g, repeat('a', 512) FROM generate_series(1, 32) AS g",
    )
    .await?;
    let deferred_used = tenant_spill_used_bytes(tid_a);
    assert!(deferred_used > 0);
    assert_eq!(
      deferred_used,
      core_spill_used_bytes().saturating_sub(base_core)
    );

    // Second statement spills its statement-frame queue while the deferred queue
    // stays resident; every suspension must keep tenant delta == core delta.
    let (saw_dual_growth, stmt_err) = {
      let abort = AbortSource::new();
      let token = abort.token();
      let mut saw_dual_growth = false;
      let err = {
        let fut = Box::pin(sess_a.execute_simple(
          "INSERT INTO t_a SELECT g, repeat('b', 512) FROM generate_series(33, 96) AS g",
          TimeoutBudget::empty(),
          &token,
        ));
        PollObserve {
          inner: fut,
          on_pending: || {
            let t_used = tenant_spill_used_bytes(tid_a);
            let c_delta = core_spill_used_bytes().saturating_sub(base_core);
            assert_eq!(t_used, c_delta);
            if t_used > deferred_used {
              saw_dual_growth = true;
            }
          },
        }
        .await
        .err()
        .map(|diag| format!("{} ({})", diag.message, diag.sqlstate))
      };
      (saw_dual_growth, err)
    };
    if let Some(err) = stmt_err {
      return Err(err.into());
    }
    assert!(
      saw_dual_growth,
      "expected statement frame spill to grow while deferred queue stayed spilled"
    );
    let sql_total = tenant_spill_used_bytes(tid_a);
    assert!(sql_total > deferred_used);
    assert_eq!(sql_total, core_spill_used_bytes().saturating_sub(base_core));
    assert_eq!(tenant_spill_used_bytes(tid_b), 0);

    // Also hold a statement-frame queue and a deferred queue spilled simultaneously
    // on the same tenant and verify exact additive accounting against core delta.
    let mut frame_queue = AfterQueue::new(1);
    let mut frame_spill = HioSpill::default().with_tenant_id(tid_a);
    let mut deferred_queue = AfterQueue::new(1);
    let mut deferred_spill = HioSpill::default().with_tenant_id(tid_a);
    frame_queue
      .push(&mut frame_spill, sample_after_event(1))
      .await?;
    deferred_queue
      .push(&mut deferred_spill, sample_after_event(2))
      .await?;
    let frame_bytes = frame_spill.used_bytes();
    let deferred_bytes = deferred_spill.used_bytes();
    assert!(frame_bytes > 0);
    assert!(deferred_bytes > 0);
    assert_eq!(
      tenant_spill_used_bytes(tid_a),
      sql_total + frame_bytes + deferred_bytes
    );
    assert_eq!(
      tenant_spill_used_bytes(tid_a),
      core_spill_used_bytes().saturating_sub(base_core)
    );
    assert_eq!(tenant_spill_used_bytes(tid_b), 0);

    frame_queue.clear(&mut frame_spill).await?;
    deferred_queue.clear(&mut deferred_spill).await?;
    assert_eq!(tenant_spill_used_bytes(tid_a), sql_total);

    exec_ok(&mut sess_a, "ROLLBACK").await?;
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    assert_eq!(core_spill_used_bytes(), base_core);
    Ok(())
  }))
}

#[test]
fn la5_45_tenant_cap_rejects_third_queue_and_isolates_tenant_b() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let (_sess_a, _sess_b, tid_a, tid_b) = setup_sessions("la545_cap").await?;
    let base_core = core_spill_used_bytes();
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    assert_eq!(tenant_spill_used_bytes(tid_b), 0);

    // Spill two queues for tenant A using the same row shape.
    let mut queue_a1 = AfterQueue::new(1);
    let mut spill_a1 = HioSpill::default().with_tenant_id(tid_a);
    let mut queue_a2 = AfterQueue::new(1);
    let mut spill_a2 = HioSpill::default().with_tenant_id(tid_a);
    queue_a1.push(&mut spill_a1, sample_after_event(1)).await?;
    let q1_bytes = spill_a1.used_bytes();
    assert!(q1_bytes > 0);
    assert_eq!(tenant_spill_used_bytes(tid_a), q1_bytes);

    queue_a2.push(&mut spill_a2, sample_after_event(1)).await?;
    let q2_total = tenant_spill_used_bytes(tid_a);
    assert!(q2_total > q1_bytes);
    assert_eq!(q2_total, spill_a1.used_bytes() + spill_a2.used_bytes());
    assert_eq!(q2_total, core_spill_used_bytes().saturating_sub(base_core));

    // Tighten only the tenant cap (strictly below the untouched core cap).
    let tenant_cap = q2_total;
    assert!(
      base_core.saturating_add(tenant_cap) < core_spill_limit_bytes(),
      "tenant cap must trigger independently of the core spill limit"
    );

    // Third queue for tenant A must be rejected with SQLSTATE 53100 without leaking bytes.
    let mut queue_a3 = AfterQueue::new(1);
    let mut spill_a3 = HioSpill::default()
      .with_tenant_id(tid_a)
      .with_tenant_max_bytes(tenant_cap);
    let err = queue_a3
      .push(&mut spill_a3, sample_after_event(1))
      .await
      .err()
      .ok_or("expected tenant quota error on third queue")?;
    assert_eq!(err.sqlstate(), "53100");
    assert!(queue_a3.is_empty());
    assert_eq!(spill_a3.used_bytes(), 0);
    assert_eq!(tenant_spill_used_bytes(tid_a), q2_total);
    assert_eq!(core_spill_used_bytes().saturating_sub(base_core), q2_total);

    // Keeping the tenant cap active, tenant B must still spill normally.
    let mut queue_b = AfterQueue::new(1);
    let mut spill_b = HioSpill::default()
      .with_tenant_id(tid_b)
      .with_tenant_max_bytes(tenant_cap);
    queue_b.push(&mut spill_b, sample_after_event(1)).await?;
    let used_b = spill_b.used_bytes();
    assert!(used_b > 0);
    assert_eq!(tenant_spill_used_bytes(tid_b), used_b);
    assert_eq!(tenant_spill_used_bytes(tid_a), q2_total);
    assert_eq!(
      core_spill_used_bytes().saturating_sub(base_core),
      q2_total + used_b
    );

    // Tenant A's third queue must still reject while the cap remains in force.
    let retry_err = queue_a3
      .push(&mut spill_a3, sample_after_event(2))
      .await
      .err()
      .ok_or("expected tenant quota to remain enforced on retry")?;
    assert_eq!(retry_err.sqlstate(), "53100");
    assert_eq!(tenant_spill_used_bytes(tid_a), q2_total);
    assert_eq!(tenant_spill_used_bytes(tid_b), used_b);

    queue_b.clear(&mut spill_b).await?;
    queue_a2.clear(&mut spill_a2).await?;
    queue_a1.clear(&mut spill_a1).await?;
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    assert_eq!(tenant_spill_used_bytes(tid_b), 0);
    assert_eq!(core_spill_used_bytes(), base_core);
    Ok(())
  }))
}

#[test]
fn la5_45_statement_cancel_clears_tenant_and_core_spill() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let (mut sess_a, _sess_b, tid_a, tid_b) = setup_sessions("la545_cancel").await?;
    let base_core = core_spill_used_bytes();
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    assert_eq!(tenant_spill_used_bytes(tid_b), 0);

    // Autocommit statement cancelled after spill starts must release both levels to zero.
    let (cancelled, cancel_state) = {
      let abort = AbortSource::new();
      let token = abort.token();
      let mut cancelled = false;
      let state = {
        let fut = Box::pin(sess_a.execute_simple(
          "INSERT INTO t_a SELECT g, repeat('x', 512) FROM generate_series(1, 64) AS g",
          TimeoutBudget::empty(),
          &token,
        ));
        PollObserve {
          inner: fut,
          on_pending: || {
            let t_used = tenant_spill_used_bytes(tid_a);
            let c_delta = core_spill_used_bytes().saturating_sub(base_core);
            assert_eq!(t_used, c_delta);
            if t_used > 0 && !cancelled {
              cancelled = true;
              abort.abort();
            }
          },
        }
        .await
        .err()
        .map(|diag| diag.sqlstate.to_string())
      };
      (cancelled, state)
    };
    assert!(cancelled, "expected abort to trigger after spill started");
    assert_eq!(cancel_state.as_deref(), Some("57014"));
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    assert_eq!(core_spill_used_bytes(), base_core);

    // Explicit transaction: cancel the second statement while the deferred queue
    // is spilled, verify accounting stays consistent, and confirm ROLLBACK zeroes both.
    exec_ok(&mut sess_a, "BEGIN").await?;
    exec_ok(
      &mut sess_a,
      "INSERT INTO t_a SELECT g, repeat('y', 512) FROM generate_series(1, 32) AS g",
    )
    .await?;
    let deferred_used = tenant_spill_used_bytes(tid_a);
    assert!(deferred_used > 0);
    assert_eq!(
      deferred_used,
      core_spill_used_bytes().saturating_sub(base_core)
    );

    let (cancelled_txn, txn_cancel_state) = {
      let abort = AbortSource::new();
      let token = abort.token();
      let mut cancelled = false;
      let state = {
        let fut = Box::pin(sess_a.execute_simple(
          "INSERT INTO t_a SELECT g, repeat('z', 512) FROM generate_series(33, 96) AS g",
          TimeoutBudget::empty(),
          &token,
        ));
        PollObserve {
          inner: fut,
          on_pending: || {
            let t_used = tenant_spill_used_bytes(tid_a);
            let c_delta = core_spill_used_bytes().saturating_sub(base_core);
            assert_eq!(t_used, c_delta);
            if t_used > deferred_used && !cancelled {
              cancelled = true;
              abort.abort();
            }
          },
        }
        .await
        .err()
        .map(|diag| diag.sqlstate.to_string())
      };
      (cancelled, state)
    };
    assert!(
      cancelled_txn,
      "expected abort to trigger after statement frame spill started"
    );
    assert_eq!(txn_cancel_state.as_deref(), Some("57014"));
    assert_eq!(
      tenant_spill_used_bytes(tid_a),
      core_spill_used_bytes().saturating_sub(base_core)
    );

    exec_ok(&mut sess_a, "ROLLBACK").await?;
    assert_eq!(tenant_spill_used_bytes(tid_a), 0);
    assert_eq!(core_spill_used_bytes(), base_core);
    assert_eq!(tenant_spill_used_bytes(tid_b), 0);
    Ok(())
  }))
}

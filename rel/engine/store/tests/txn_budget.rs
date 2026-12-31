//! Transaction deadline defaults, boundary enforcement, and concurrent isolation.

use std::{
  error::Error as StdError,
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, LockStrength, LockWait, TimeoutBudget, TimeoutKind};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_store::{DEFAULT_TXN_TIMEOUT, Error, SqlTxn, SqlTxnCfg, TxnStateTag};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn StdError>>;
type TxnResult = Result<SqlTxn<ScopedMemKvStore>, Box<dyn StdError>>;

async fn begin(cluster: &MockKvCluster, cfg: SqlTxnCfg) -> TxnResult {
  let store = cluster.scoped_by_name("anydb")?;
  Ok(SqlTxn::begin(store, cfg).await?)
}

#[test]
fn default_budget_is_bounded_and_empty_budget_stays_unbounded() -> TestResult {
  // The default configuration must carry a transaction deadline for callers
  // that omit a session policy, while an explicit empty budget must remain
  // unbounded both before and after transaction startup.
  let default_cfg = SqlTxnCfg::new();
  // Sample `now` after `SqlTxnCfg::new()` builds its deadline, so the
  // remaining budget can never exceed `DEFAULT_TXN_TIMEOUT`.
  let now = Instant::now();
  assert!(default_cfg.budget.txn_deadline.is_some());
  assert!(default_cfg.budget.stmt_deadline.is_none());
  assert!(default_cfg.budget.lock_deadline.is_none());
  assert!(
    default_cfg.budget.effective_deadline().is_some(),
    "the default transaction configuration must carry a deadline"
  );
  assert!(
    default_cfg
      .budget
      .remaining_dur(now)
      .is_some_and(|rem| rem <= DEFAULT_TXN_TIMEOUT),
    "the default deadline must remain bounded by DEFAULT_TXN_TIMEOUT"
  );

  let empty_cfg_li = [
    SqlTxnCfg::new().with_budget(TimeoutBudget::empty()),
    SqlTxnCfg::new()
      .optimistic()
      .with_budget(TimeoutBudget::empty()),
    SqlTxnCfg::new()
      .pessimistic()
      .with_budget(TimeoutBudget::empty()),
    SqlTxnCfg::new()
      .with_txn_source(7)
      .with_budget(TimeoutBudget::empty()),
  ];
  for cfg in &empty_cfg_li {
    assert!(
      cfg.budget.effective_deadline().is_none(),
      "an explicit empty budget must not resolve a deadline"
    );
    assert!(cfg.budget.remaining_ms(now).is_none());
    assert!(cfg.budget.check(now).is_ok());
  }

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, default_cfg).await?;
    assert!(
      txn.budget().effective_deadline().is_some(),
      "a started default transaction must stay bounded"
    );
    txn.put(b"bounded", b"ok")?;
    assert_eq!(txn.get(b"bounded").await?, Some(b"ok".to_vec()));
    txn.commit().await?;

    for (idx, cfg) in empty_cfg_li.into_iter().enumerate() {
      let mut txn = begin(&cluster, cfg).await?;
      assert!(
        txn.budget().effective_deadline().is_none(),
        "a started empty-budget transaction must stay unbounded"
      );
      let key = format!("empty-{idx}");
      txn.put(key.as_bytes(), b"ok")?;
      assert_eq!(txn.get(key.as_bytes()).await?, Some(b"ok".to_vec()));
      txn.commit().await?;
    }
    Ok::<(), Box<dyn StdError>>(())
  }))?;
  Ok(())
}

#[test]
fn timeout_budget_boundary_allows_before_deadline_and_rejects_at_expiry() -> TestResult {
  // Verify exact-limit vs expired-by-one-tick behavior on TimeoutBudget itself.
  let anchor = Instant::now();
  let exact_limit = anchor + Duration::from_millis(1);
  let stmt_budget = TimeoutBudget::new(Some(exact_limit), None, None);
  assert_eq!(stmt_budget.remaining_ms(anchor), Some(1));
  assert_eq!(stmt_budget.expired_kind(anchor), None);
  assert!(stmt_budget.check(anchor).is_ok());

  assert_eq!(
    stmt_budget.expired_kind(exact_limit),
    Some(TimeoutKind::Statement)
  );
  assert!(matches!(
    stmt_budget.check(exact_limit),
    Err(BaseError::Timeout(TimeoutKind::Statement))
  ));

  // On an exact tie, transaction timeout outranks lock timeout, which outranks statement timeout.
  let tied_all = TimeoutBudget::new(Some(exact_limit), Some(exact_limit), Some(exact_limit));
  assert_eq!(
    tied_all.expired_kind(exact_limit),
    Some(TimeoutKind::Transaction)
  );
  let tied_lock_stmt = TimeoutBudget::new(Some(exact_limit), None, Some(exact_limit));
  assert_eq!(
    tied_lock_stmt.expired_kind(exact_limit),
    Some(TimeoutKind::Lock)
  );

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let future = Instant::now() + Duration::from_secs(30);
    let past = Instant::now() - Duration::from_nanos(1);

    // Expired budget must be rejected before starting a KV transaction.
    let err = begin(
      &cluster,
      SqlTxnCfg::new().with_budget(TimeoutBudget::new(None, Some(past), None)),
    )
    .await
    .err()
    .ok_or("expired budget must reject begin")?;
    let store_err = err
      .downcast_ref::<Error>()
      .ok_or("expected store Error on expired begin")?;
    assert_eq!(store_err.timeout_kind(), Some(TimeoutKind::Transaction));
    assert_eq!(store_err.sqlstate(), "25P04");

    // Replacing a live statement budget and restoring the outer budget keeps the txn active.
    let outer_budget = TimeoutBudget::new(None, Some(future), None);
    let mut txn = begin(&cluster, SqlTxnCfg::new().with_budget(outer_budget)).await?;
    txn.set_budget(TimeoutBudget::new(Some(future), Some(future), None));
    txn.put(b"k1", b"v1")?;
    assert_eq!(txn.get(b"k1").await?, Some(b"v1".to_vec()));
    txn.set_budget(outer_budget);
    assert_eq!(txn.state_tag(), TxnStateTag::Active);

    // Crossing the statement deadline rejects the next statement and latches Failed state.
    txn.set_budget(TimeoutBudget::new(Some(past), Some(future), None));
    let err = txn
      .get(b"k1")
      .await
      .err()
      .ok_or("expired statement deadline must fail get")?;
    assert_eq!(err.timeout_kind(), Some(TimeoutKind::Statement));
    assert_eq!(err.sqlstate(), "57014");
    assert_eq!(txn.state_tag(), TxnStateTag::Failed);

    // Restoring an empty budget cannot resurrect a transaction that already failed.
    txn.set_budget(TimeoutBudget::empty());
    let err = txn
      .get(b"k1")
      .await
      .err()
      .ok_or("failed txn must reject later reads")?;
    assert!(matches!(err, Error::InFailedTransaction));
    txn.rollback().await?;
    Ok::<(), Box<dyn StdError>>(())
  }))?;
  Ok(())
}

#[test]
fn expired_txn_rollback_releases_locks_and_isolates_concurrent_txn_budgets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let future = Instant::now() + Duration::from_secs(30);
    let past = Instant::now() - Duration::from_nanos(1);

    let mut txn_a = begin(
      &cluster,
      SqlTxnCfg::new()
        .pessimistic()
        .with_budget(TimeoutBudget::new(None, Some(future), None)),
    )
    .await?;
    let mut txn_b = begin(
      &cluster,
      SqlTxnCfg::new()
        .pessimistic()
        .with_budget(TimeoutBudget::new(None, Some(future), None)),
    )
    .await?;
    let mut txn_c = begin(
      &cluster,
      SqlTxnCfg::new().with_budget(TimeoutBudget::empty()),
    )
    .await?;

    txn_a
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    txn_a.put(b"a-only", b"staged")?;

    // Expire txn_a's statement budget and verify concurrent transactions remain unaffected.
    txn_a.set_budget(TimeoutBudget::new(Some(past), Some(future), None));
    let err = txn_a
      .get(b"a-only")
      .await
      .err()
      .ok_or("expected txn_a statement timeout")?;
    assert_eq!(err.timeout_kind(), Some(TimeoutKind::Statement));
    assert_eq!(txn_a.state_tag(), TxnStateTag::Failed);

    assert_eq!(txn_b.state_tag(), TxnStateTag::Active);
    assert!(txn_b.budget().effective_deadline().is_some());
    assert_eq!(txn_c.state_tag(), TxnStateTag::Active);
    assert!(txn_c.budget().effective_deadline().is_none());

    txn_c.put(b"c-only", b"unbounded-ok")?;
    assert_eq!(txn_c.get(b"c-only").await?, Some(b"unbounded-ok".to_vec()));
    txn_c.commit().await?;

    // Before txn_a rolls back, its exclusive lock remains held against other transactions.
    let mut probe = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let lock_err = probe
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await
      .err()
      .ok_or("expected lock contention while txn_a has not rolled back")?;
    assert!(matches!(lock_err, Error::LockUnavailable(_)));
    probe.rollback().await?;

    // Rolling back txn_a returns it to Idle and releases its held lock for txn_b.
    txn_a.rollback().await?;
    assert_eq!(txn_a.state_tag(), TxnStateTag::Idle);

    txn_b
      .lock_key_li(
        &[b"shared-key".to_vec()],
        LockStrength::Update,
        LockWait::NoWait,
      )
      .await?;
    txn_b.put(b"shared-key", b"b-owned")?;
    txn_b.commit().await?;

    let mut verify = begin(&cluster, SqlTxnCfg::new()).await?;
    assert!(verify.budget().effective_deadline().is_some());
    assert_eq!(verify.get(b"shared-key").await?, Some(b"b-owned".to_vec()));
    assert_eq!(verify.get(b"a-only").await?, None);
    verify.rollback().await?;
    Ok::<(), Box<dyn StdError>>(())
  }))?;
  Ok(())
}

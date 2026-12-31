//! Fault-injection atomicity tests for `R2L10_06`: single-transaction DKIM slot promotion.

use core::{
  error::Error,
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  DKIM_ACTIVE, DKIM_RETIRE_MS, DKIM_RETIRING, DKIM_REVOKED, DKIM_WARMUP, DkimKeyring,
  Error as CoreErr, MailPlane,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_rel::{RelErr, RelTxn};
use anydb_spi_type::TenantId;

type TestResult = Result<(), Box<dyn Error>>;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(fut);
  loop {
    match Pin::as_mut(&mut fut).poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => spin_loop(),
    }
  }
}

#[test]
fn r2l10_06_dkim_promote_commit_failure_is_atomic() -> TestResult {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = MailPlane::new(store.clone(), MemObjStore::new())?
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x5a_u8; 32]));
    let tid = TenantId::new(19).ok_or("valid tenant id")?;
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await?;
    let (dom, _) = plane
      .create_domain(tid, "dkim-atomic.example", 1, pool.pool_id, 1)
      .await?;

    // Seed slot 0 as active and begin warmup on slot 1.
    let w0 = plane.dkim_begin_rotation(tid, dom.domain_id, 1_000).await?;
    assert_eq!(w0.slot, 0);
    let a0 = plane.dkim_promote(tid, dom.domain_id, 0, 2_000).await?;
    assert_eq!(a0.state, DKIM_ACTIVE);

    let w1 = plane.dkim_begin_rotation(tid, dom.domain_id, 3_000).await?;
    assert_eq!(w1.slot, 1);
    assert_eq!(w1.state, DKIM_WARMUP);

    // Inject commit-point failure during single-transaction promotion of slot 1 -> active.
    let mut txn = plane.begin_dkim_txn(tid).await?;
    let staged = plane
      .apply_dkim_promote_in_txn(&mut txn, tid, dom.domain_id, 1, 5_000)
      .await?;
    assert_eq!(staged.slot, 1);
    assert_eq!(staged.state, DKIM_ACTIVE);
    store.set_epoch(2);
    assert!(matches!(txn.commit().await, Err(RelErr::Kv(_))));

    // Zero tear: slot 0 stays DKIM_ACTIVE and slot 1 stays DKIM_WARMUP.
    let s0_after_fail = plane
      .get_dkim_key(tid, dom.domain_id, 0)
      .await?
      .ok_or("slot 0 exists")?;
    let s1_after_fail = plane
      .get_dkim_key(tid, dom.domain_id, 1)
      .await?
      .ok_or("slot 1 exists")?;
    assert_eq!(s0_after_fail.state, DKIM_ACTIVE);
    assert_eq!(s0_after_fail.retire_until_ms, 0);
    assert_eq!(s1_after_fail.state, DKIM_WARMUP);
    assert_eq!(s1_after_fail.promoted_ms, 0);

    // Invalid slot or non-warmup promotion leaves both slots unchanged.
    assert!(matches!(
      plane.dkim_promote(tid, dom.domain_id, 0, 5_500).await,
      Err(CoreErr::InvalidRow(_))
    ));
    assert!(matches!(
      plane.dkim_promote(tid, dom.domain_id, 2, 5_500).await,
      Err(CoreErr::InvalidRow(_))
    ));

    // Retry succeeds atomically: slot 0 -> DKIM_RETIRING and slot 1 -> DKIM_ACTIVE.
    let promoted = plane.dkim_promote(tid, dom.domain_id, 1, 6_000).await?;
    assert_eq!(promoted.slot, 1);
    assert_eq!(promoted.state, DKIM_ACTIVE);
    assert_eq!(promoted.promoted_ms, 6_000);

    let s0_final = plane
      .get_dkim_key(tid, dom.domain_id, 0)
      .await?
      .ok_or("slot 0 final")?;
    assert_eq!(s0_final.state, DKIM_RETIRING);
    assert_eq!(s0_final.retire_until_ms, 6_000 + DKIM_RETIRE_MS);
    Ok(())
  }))
}

#[test]
fn gv1_52_dkim_rotate_immediate_is_single_txn_atomic() -> TestResult {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = MailPlane::new(store.clone(), MemObjStore::new())?
      .with_dkim_keyring(DkimKeyring::with_key(1, [0x6b_u8; 32]));
    let tid = TenantId::new(23).ok_or("valid tenant id")?;
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await?;
    let (dom, _) = plane
      .create_domain(tid, "dkim-rotate-atomic.example", 1, pool.pool_id, 1)
      .await?;

    // Seed slot 0 as the sole active key (generation 1).
    let active0 = plane
      .dkim_rotate_immediate(tid, dom.domain_id, 1_000)
      .await?;
    assert_eq!(active0.slot, 0);
    assert_eq!(active0.state, DKIM_ACTIVE);
    assert_eq!(active0.generation, 1);

    // Inject commit-point epoch mismatch while staging immediate rotation to slot 1.
    let mut txn = plane.begin_dkim_txn(tid).await?;
    let staged = plane
      .apply_dkim_rotate_immediate_in_txn(&mut txn, tid, dom.domain_id, 2_000)
      .await?;
    assert_eq!(staged.slot, 1);
    assert_eq!(staged.state, DKIM_ACTIVE);
    assert_eq!(staged.generation, 2);
    store.set_epoch(2);
    assert!(matches!(txn.commit().await, Err(RelErr::Kv(_))));

    // Zero tear after failed commit: slot 0 stays active and slot 1 was never written.
    let s0_after = plane
      .get_dkim_key(tid, dom.domain_id, 0)
      .await?
      .ok_or("slot 0 persists")?;
    assert_eq!(s0_after.state, DKIM_ACTIVE);
    assert_eq!(s0_after.generation, 1);
    assert!(!s0_after.enc_secret.is_empty());
    assert!(plane.get_dkim_key(tid, dom.domain_id, 1).await?.is_none());

    // Retry succeeds atomically: slot 1 -> DKIM_ACTIVE and slot 0 -> DKIM_REVOKED.
    let rotated = plane
      .dkim_rotate_immediate(tid, dom.domain_id, 3_000)
      .await?;
    assert_eq!(rotated.slot, 1);
    assert_eq!(rotated.state, DKIM_ACTIVE);
    assert_eq!(rotated.generation, 2);
    let s0_revoked = plane
      .get_dkim_key(tid, dom.domain_id, 0)
      .await?
      .ok_or("slot 0 revoked")?;
    assert_eq!(s0_revoked.state, DKIM_REVOKED);
    assert!(s0_revoked.enc_secret.is_empty());
    assert_eq!(s0_revoked.retire_until_ms, 3_000);
    Ok(())
  }))
}

//! GV4_73 regressions: cancelled quota and lease waiters must not block or
//! poison remaining concurrent writers.

use core::time::Duration;
use std::rc::Rc;

use anydb_s3_gateway::{
  NoopQuotaLease, QuotaLeaseGrant, QuotaScopeKey, S3BucketQuotaCfg, S3Error, S3QuotaLeaseSpi,
  S3QuotaLedger, S3Result,
};
use anydb_spi_kv::KeyVersion;
use anydb_spi_type::TenantId;
use hio::{
  spawn_local,
  sync::Notify,
  time::{sleep, timeout},
};

fn test_scope() -> QuotaScopeKey {
  QuotaScopeKey {
    tenant_id: TenantId::new(1).expect("tid"),
    bucket_id: 301,
    incarnation: 1,
  }
}

fn quota_cfg() -> S3BucketQuotaCfg {
  S3BucketQuotaCfg {
    max_logical_bytes: 1_000,
    max_object_count: 16,
    incarnation: 1,
  }
}

struct BlockingLeaseSpi {
  entered: Rc<Notify>,
  release: Rc<Notify>,
}

impl S3QuotaLeaseSpi for BlockingLeaseSpi {
  async fn acquire_lease(
    &self,
    _key: QuotaScopeKey,
    _need_bytes: u64,
    _need_objs: u64,
    _now_ms: u64,
  ) -> S3Result<Option<QuotaLeaseGrant>> {
    self.entered.notify_one();
    self.release.notified().await;
    Ok(Some(QuotaLeaseGrant {
      granted_bytes: 1_024,
      granted_objs: 16,
      lease_epoch: 1,
      expires_at_ms: u64::MAX,
    }))
  }

  fn release_lease(&self, _key: QuotaScopeKey, _unused_bytes: u64, _unused_objs: u64, _epoch: u64) {
  }

  fn now_ms(&self) -> u64 {
    1_000
  }
}

#[hio::test]
async fn gv4_73_cancelled_lease_waiters_do_not_block_remaining_writers() {
  let entered = Rc::new(Notify::new());
  let release = Rc::new(Notify::new());
  let ledger = Rc::new(S3QuotaLedger::new(BlockingLeaseSpi {
    entered: Rc::clone(&entered),
    release: Rc::clone(&release),
  }));
  let scope = test_scope();
  let cfg = quota_cfg();
  ledger.complete_seed(
    ledger.begin_seed(scope),
    Some(cfg),
    KeyVersion::default(),
    0,
    0,
  );

  let leader = {
    let ledger = Rc::clone(&ledger);
    spawn_local(async move {
      let reservation = ledger.reserve_write(scope, cfg, 10, 1, 1_000).await?;
      drop(reservation);
      Ok::<(), S3Error>(())
    })
  };
  timeout(Duration::from_secs(1), entered.notified())
    .await
    .expect("leader must enter the lease acquisition");

  let mut waiters = Vec::new();
  for _ in 0..4 {
    let ledger = Rc::clone(&ledger);
    waiters.push(spawn_local(async move {
      let reservation = ledger.reserve_write(scope, cfg, 10, 1, 1_000).await?;
      drop(reservation);
      Ok::<(), S3Error>(())
    }));
  }
  sleep(Duration::from_millis(5)).await;
  waiters.remove(2).abort();
  waiters.remove(1).abort();
  sleep(Duration::from_millis(5)).await;
  release.notify_one();

  timeout(Duration::from_secs(1), leader)
    .await
    .expect("leader timed out")
    .expect("leader join")
    .expect("leader reservation");
  for waiter in waiters {
    timeout(Duration::from_secs(1), waiter)
      .await
      .expect("waiter timed out")
      .expect("waiter join")
      .expect("waiter reservation");
  }
}

#[hio::test]
async fn gv4_73_cancelled_seed_and_reconcile_waiters_release_survivors() {
  let ledger = Rc::new(S3QuotaLedger::new(NoopQuotaLease));
  let scope = test_scope();
  let cfg = quota_cfg();

  let seed_guard = ledger.begin_seed(scope);
  let survivor = {
    let ledger = Rc::clone(&ledger);
    spawn_local(async move {
      ledger.wait_seeding(scope).await;
    })
  };
  let cancelled = {
    let ledger = Rc::clone(&ledger);
    spawn_local(async move {
      ledger.wait_seeding(scope).await;
    })
  };
  sleep(Duration::from_millis(5)).await;
  cancelled.abort();
  ledger.complete_seed(seed_guard, Some(cfg), KeyVersion::default(), 0, 0);
  timeout(Duration::from_secs(1), survivor)
    .await
    .expect("seed waiter timed out")
    .expect("seed waiter join");
  assert!(ledger.is_seeded(scope));

  let reconcile_guard = ledger.begin_reconcile(scope);
  let survivor = {
    let ledger = Rc::clone(&ledger);
    spawn_local(async move {
      ledger.wait_reconcile(scope).await;
    })
  };
  let cancelled = {
    let ledger = Rc::clone(&ledger);
    spawn_local(async move {
      ledger.wait_reconcile(scope).await;
    })
  };
  sleep(Duration::from_millis(5)).await;
  cancelled.cancel();
  sleep(Duration::from_millis(5)).await;
  ledger.complete_reconcile(reconcile_guard, KeyVersion::default(), 0, 0);
  timeout(Duration::from_secs(1), survivor)
    .await
    .expect("reconcile waiter timed out")
    .expect("reconcile waiter join");
  assert!(!ledger.is_reconciling(scope));

  let aborted_seed_guard = ledger.begin_seed(scope);
  let survivor = {
    let ledger = Rc::clone(&ledger);
    spawn_local(async move {
      ledger.wait_seeding(scope).await;
    })
  };
  let guard_dropper = {
    let ledger = Rc::clone(&ledger);
    spawn_local(async move {
      let cancelled = {
        let ledger = Rc::clone(&ledger);
        spawn_local(async move {
          ledger.wait_seeding(scope).await;
        })
      };
      sleep(Duration::from_millis(5)).await;
      cancelled.abort();
      drop(aborted_seed_guard);
    })
  };
  timeout(Duration::from_secs(1), guard_dropper)
    .await
    .expect("seed guard drop timed out")
    .expect("seed guard drop join");
  timeout(Duration::from_secs(1), survivor)
    .await
    .expect("aborted seed waiter timed out")
    .expect("aborted seed waiter join");
  assert!(!ledger.is_seeding(scope));
}

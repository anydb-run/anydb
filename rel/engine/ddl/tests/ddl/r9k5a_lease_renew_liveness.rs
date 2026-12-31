//! Expired table locks must fail ownership checks instead of reviving.

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlJob, DdlKind, DdlQueue, Error as DdlError,
};
use hio::MockRuntime;

use super::common::{DB_ID, SCHEMA_ID, TestCluster, TestResult, backend};

#[test]
fn r9k5a_expired_table_lock_cannot_validate_renew_or_fence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let budget = TimeoutBudget::empty();
    let queue = DdlQueue::new(
      backend(&cluster)?,
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([7; 16]),
      DEFAULT_DDL_LEASE_MS,
    )?;
    let lease = queue
      .try_table_lease(1, DB_ID, 10, budget)
      .await?
      .ok_or("table lease must be acquired")?;
    lease.validate(budget).await?;
    lease.renew(budget).await?;

    cluster.advance_physical_ms(DEFAULT_DDL_LEASE_MS + 1);
    assert!(matches!(
      lease.validate(budget).await,
      Err(DdlError::LeaseLost)
    ));
    assert!(matches!(
      lease.renew(budget).await,
      Err(DdlError::LeaseLost)
    ));
    let job = DdlJob::new(1, 1, DB_ID, SCHEMA_ID, 10, DdlKind::CreateIndex);
    assert!(matches!(
      queue.checkpoint(&job, &lease, budget).await,
      Err(DdlError::LeaseLost)
    ));
    Ok(())
  }))
}

#[test]
fn r9k5a_live_table_lock_validates_renews_and_releases() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let budget = TimeoutBudget::empty();
    let owner = LeaseOwnerId::new([7; 16]);
    let queue = DdlQueue::new(
      backend(&cluster)?,
      DEFAULT_DDL_SHARD_CNT,
      owner,
      DEFAULT_DDL_LEASE_MS,
    )?;
    let lease = queue
      .try_table_lease(1, DB_ID, 10, budget)
      .await?
      .ok_or("table lease must be acquired")?;
    lease.validate(budget).await?;
    // Past half of the TTL so renew actually rewrites the expiry.
    cluster.advance_physical_ms(DEFAULT_DDL_LEASE_MS / 2 + 1);
    lease.renew(budget).await?;
    lease.validate(budget).await?;
    queue.release_table(&lease, budget).await?;

    let peer = DdlQueue::new(
      backend(&cluster)?,
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([8; 16]),
      DEFAULT_DDL_LEASE_MS,
    )?;
    let reclaimed = peer
      .try_table_lease(1, DB_ID, 10, budget)
      .await?
      .expect("a released table lock must be reclaimable");
    reclaimed.validate(budget).await?;
    Ok(())
  }))
}

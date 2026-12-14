//! Archive ordering and bounded pruning regressions.

use std::error;

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_ddl::{DdlJob, DdlKind, DdlQueue, Error as DdlError, ShardLease};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn backend(cluster: &MockCluster) -> Result<MockTiKvClient, Box<dyn error::Error>> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

const TENANT_A: u64 = 1;
const TENANT_B: u64 = 2;

fn job(job_id: u64, tenant_id: u64) -> DdlJob {
  DdlJob::new(job_id, tenant_id, 2, 3, 4, DdlKind::CreateTable)
}

async fn archive_one(
  queue: &DdlQueue<MockTiKvClient>,
  lease: &ShardLease<'_, MockTiKvClient>,
  job: DdlJob,
) -> TestResult {
  let budget = TimeoutBudget::empty();
  queue.submit(&job, lease, budget).await?;
  queue.archive(&job, lease, budget).await?;
  Ok(())
}

#[test]
fn interleaved_tenant_numbers_keep_the_newest_archive_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let budget = TimeoutBudget::empty();
    // One shard makes the interleaving deterministic without hunting for a
    // hash collision between tenant ids.
    let queue = DdlQueue::new(backend(&cluster)?, 1, LeaseOwnerId::generate()?, 5_000)?;
    let lease = queue
      .try_lease(0, budget)
      .await?
      .ok_or("shard lease is busy")?;
    for job_id in 1_001..=2_024 {
      archive_one(&queue, &lease, job(job_id, TENANT_A)).await?;
    }
    // Tenant B's only job has the smallest per-tenant number but the newest
    // archive time, so a job-id-ordered cap evicts it immediately.
    archive_one(&queue, &lease, job(1, TENANT_B)).await?;

    let history = queue.history(0, budget).await?;
    assert!(
      history
        .iter()
        .any(|job| job.tenant_id == TENANT_B && job.job_id == 1),
      "the newest tenant must keep its only archived job"
    );
    let mut tenant_a: Vec<u64> = history
      .iter()
      .filter(|job| job.tenant_id == TENANT_A)
      .map(|job| job.job_id)
      .collect();
    tenant_a.sort_unstable();
    assert_eq!(
      tenant_a,
      (1_002..=2_024).collect::<Vec<_>>(),
      "the oldest archive row must be pruned"
    );
    assert_eq!(history.len(), 1_024);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rearchiving_does_not_add_a_second_history_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let budget = TimeoutBudget::empty();
    let queue = DdlQueue::new(backend(&cluster)?, 1, LeaseOwnerId::generate()?, 5_000)?;
    let lease = queue
      .try_lease(0, budget)
      .await?
      .ok_or("shard lease is busy")?;
    let item = job(7, TENANT_A);
    archive_one(&queue, &lease, item.clone()).await?;
    assert!(matches!(
      queue.archive(&item, &lease, budget).await,
      Err(DdlError::LeaseLost)
    ));
    let history = queue.history(0, budget).await?;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].job_id, item.job_id);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn reverse_completion_keeps_the_last_archived_half() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let budget = TimeoutBudget::empty();
    let queue = DdlQueue::new(backend(&cluster)?, 1, LeaseOwnerId::generate()?, 5_000)?;
    let lease = queue
      .try_lease(0, budget)
      .await?
      .ok_or("shard lease is busy")?;
    // Tenant A finishes high job numbers first, so job-id order disagrees with
    // archive time inside one tenant.
    for job_id in (1_001..=2_024).rev() {
      archive_one(&queue, &lease, job(job_id, TENANT_A)).await?;
    }
    archive_one(&queue, &lease, job(1, TENANT_B)).await?;

    let history = queue.history(0, budget).await?;
    let mut tenant_a: Vec<u64> = history
      .iter()
      .filter(|job| job.tenant_id == TENANT_A)
      .map(|job| job.job_id)
      .collect();
    tenant_a.sort_unstable();
    assert_eq!(
      tenant_a,
      (1_001..=2_023).collect::<Vec<_>>(),
      "the first archived row, not the smallest job id, is pruned"
    );
    assert!(
      history
        .iter()
        .any(|job| job.tenant_id == TENANT_B && job.job_id == 1)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn adjacent_shards_prune_independently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let budget = TimeoutBudget::empty();
    let queue = DdlQueue::new(backend(&cluster)?, 2, LeaseOwnerId::generate()?, 5_000)?;
    let tenant_b = (1..=64)
      .find(|tenant| queue.shard_of(*tenant) != queue.shard_of(TENANT_A))
      .ok_or("no tenant lands on the adjacent shard")?;
    let shard_a = queue.shard_of(TENANT_A);
    let shard_b = queue.shard_of(tenant_b);
    let lease_a = queue
      .try_lease(shard_a, budget)
      .await?
      .ok_or("shard A lease is busy")?;
    let lease_b = queue
      .try_lease(shard_b, budget)
      .await?
      .ok_or("shard B lease is busy")?;
    for job_id in 1_001..=2_024 {
      archive_one(&queue, &lease_a, job(job_id, TENANT_A)).await?;
    }
    archive_one(&queue, &lease_b, job(1, tenant_b)).await?;
    assert_eq!(
      queue.history(shard_b, budget).await?.len(),
      1,
      "pruning another shard must not touch the adjacent one"
    );
    assert_eq!(queue.history(shard_a, budget).await?.len(), 1_024);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn same_job_number_in_two_tenants_is_ordered_by_archive_time() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let budget = TimeoutBudget::empty();
    let queue = DdlQueue::new(backend(&cluster)?, 1, LeaseOwnerId::generate()?, 5_000)?;
    let lease = queue
      .try_lease(0, budget)
      .await?
      .ok_or("shard lease is busy")?;
    // Both tenants reuse the same local job ids. Ordering by the identity
    // tuple alone would keep the old tenant and drop the newer one.
    for job_id in 1_001..=2_024 {
      archive_one(&queue, &lease, job(job_id, TENANT_A)).await?;
    }
    archive_one(&queue, &lease, job(1_001, TENANT_B)).await?;

    let history = queue.history(0, budget).await?;
    assert_eq!(history.len(), 1_024);
    assert!(
      history
        .iter()
        .any(|job| job.tenant_id == TENANT_B && job.job_id == 1_001),
      "the newer tenant with a reused number must keep its row"
    );
    assert!(
      !history
        .iter()
        .any(|job| job.tenant_id == TENANT_A && job.job_id == 1_001),
      "the first archived row of the old tenant must be pruned"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

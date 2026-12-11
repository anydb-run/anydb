//! Durable DDL shard lease behaviour across TTL expiry and takeover.
//!
//! A batch slower than `DEFAULT_DDL_LEASE_MS` must renew its own expired row
//! instead of failing a job no peer has claimed. Once another worker commits a
//! takeover, that same worker is fenced on the bumped epoch.

use std::time::Instant;

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{DdlLease, commit_mutation_li, ddl_shard_lease_key};
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlJob, DdlKind, DdlQueue, Error as DdlError,
};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

const OWNER_A: [u8; 16] = [7; 16];
const OWNER_B: [u8; 16] = [8; 16];
const REQUEST_SOURCE: &str = "internal_ddl";
const DB_ID: u64 = 2;
const SCHEMA_ID: u64 = 3;

type TestResult = Result<(), String>;

fn backend(cluster: &MockCluster) -> Result<MockTiKvClient, String> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb").map_err(|err| err.to_string())?,
  ))
}

async fn read_lease(backend: &MockTiKvClient, shard: u16) -> Result<Option<DdlLease>, String> {
  let ts = backend.tso().await.map_err(|err| err.to_string())?;
  let raw = backend
    .get(GetReq {
      key_li: vec![ddl_shard_lease_key(shard)],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await
    .map_err(|err| err.to_string())?
    .into_iter()
    .next()
    .flatten();
  raw
    .as_deref()
    .map(DdlLease::decode)
    .transpose()
    .map_err(|err| err.to_string())
}

/// Moves the durable row past its expiry without any takeover.
async fn expire(backend: &MockTiKvClient, shard: u16) -> TestResult {
  let mut lease = read_lease(backend, shard)
    .await?
    .ok_or_else(|| String::from("shard lease row is missing"))?;
  lease.expire_ts_ms = 0;
  let key = ddl_shard_lease_key(shard);
  commit_mutation_li(
    backend,
    vec![MutationEntry::put(&key, &lease.encode())],
    &key,
    TimeoutBudget::empty(),
    REQUEST_SOURCE,
  )
  .await
  .map(|_| ())
  .map_err(|err| err.to_string())
}

#[test]
fn expired_lease_stays_owned_until_a_takeover_bumps_the_epoch() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let backend = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let queue = DdlQueue::new(
      backend.clone(),
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new(OWNER_A),
      DEFAULT_DDL_LEASE_MS,
    )
    .map_err(|err| err.to_string())?;
    let shard = queue.shard_of(1);
    let lease = queue
      .try_lease(shard, budget)
      .await
      .ok_or_else(|| String::from("shard busy"))?;
    let mut job = DdlJob::new(1, 1, DB_ID, SCHEMA_ID, 4, DdlKind::CreateIndex);
    job.payload = vec![0; 20];
    queue
      .submit(&job, &lease, budget)
      .await
      .map_err(|err| err.to_string())?;

    // TTL expiry alone must not fail a slow batch: the row still names this
    // owner and epoch.
    expire(&backend, shard).await?;
    lease
      .validate(budget)
      .await
      .map_err(|err| err.to_string())?;
    lease.renew(budget).await.map_err(|err| err.to_string())?;
    expire(&backend, shard).await?;
    queue
      .checkpoint(&job, &lease, budget)
      .await
      .map_err(|err| err.to_string())?;
    let renewed = read_lease(&backend, shard)
      .await?
      .ok_or_else(|| String::from("shard lease row is missing"))?;
    assert!(
      renewed.expire_ts_ms > 0,
      "a checkpoint must renew the expired lease it still owns"
    );
    assert_eq!(renewed.lease_epoch, lease.lease_epoch());

    // A final slow batch skips its checkpoint, so archiving runs with an expiry
    // that elapsed while nobody else claimed the shard; it must still commit.
    expire(&backend, shard).await?;
    queue
      .archive(&job, &lease, budget)
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      queue
        .pending(shard, budget)
        .await
        .map_err(|err| err.to_string())?
        .is_empty()
    );
    assert_eq!(
      queue
        .history(shard, budget)
        .await
        .map_err(|err| err.to_string())?
        .len(),
      1
    );

    let mut next = DdlJob::new(2, 1, DB_ID, SCHEMA_ID, 4, DdlKind::CreateIndex);
    next.payload = vec![0; 20];
    queue
      .submit(&next, &lease, budget)
      .await
      .map_err(|err| err.to_string())?;

    // A rival may take over only the expired row, and the takeover bumps the
    // epoch so the previous owner is fenced on every later operation.
    expire(&backend, shard).await?;
    let rival = DdlQueue::new(
      backend.clone(),
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new(OWNER_B),
      DEFAULT_DDL_LEASE_MS,
    )
    .map_err(|err| err.to_string())?;
    let rival_lease = rival
      .try_lease(shard, budget)
      .await
      .ok_or_else(|| String::from("rival could not take over the expired lease"))?;
    assert!(rival_lease.lease_epoch() > lease.lease_epoch());

    assert!(matches!(
      lease.validate(budget).await,
      Err(DdlError::LeaseLost)
    ));
    assert!(matches!(
      lease.renew(budget).await,
      Err(DdlError::LeaseLost)
    ));
    assert!(matches!(
      queue.checkpoint(&next, &lease, budget).await,
      Err(DdlError::LeaseLost)
    ));
    assert!(matches!(
      queue.archive(&next, &lease, budget).await,
      Err(DdlError::LeaseLost)
    ));
    Ok(())
  })
}

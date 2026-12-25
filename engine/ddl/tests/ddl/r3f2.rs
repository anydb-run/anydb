//! r3f2 regression tests: event-driven convergence and boxed DDL errors.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, LeaseOwnerId, NodeId, OrgId, TimeoutBudget, TimeoutKind, Tso};
use anydb_catalog::{Catalog, NodeLease, node_lease_key};
use anydb_cdc::CdcChange;
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, Error as DdlError, SchemaEpoch};
use hio::MockRuntime;
use hio_exec::sleep;

use super::common::{
  TestCluster, TestError, TestResult, abort_token, backend, seed_parent, table_meta,
};

#[test]
fn node_lease_event_wakes_the_schema_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging = lease_of(1, 1, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let abort = abort_token();
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    let fence = barrier_fence(5);
    let barrier = executor.schema_barrier(fence, budget, &abort);
    let feed = async {
      sleep(Duration::from_millis(1)).await;
      let converged = NodeLease {
        applied_control_ts: 5,
        ..lagging
      };
      executor.apply_node_lease_row(1, &converged, Tso::new(u64::MAX / 2))
    };
    let (barrier_result, applied) = hio::join(barrier, feed).await;
    barrier_result?;
    assert!(applied?, "the committed lease row must advance the watch");
    Ok(())
  })
}

/// One live lease row with the supplied applied epoch.
fn lease_of(node: u64, applied_control_ts: u64, expire_ts_ms: u64) -> TestResult<NodeLease> {
  Ok(NodeLease {
    node_id: NodeId::new(node).ok_or("invalid node id")?,
    owner_id: LeaseOwnerId::new([9; 16]),
    expire_ts_ms,
    applied_control_ts,
    oldest_active_start_ts: 0,
  })
}

fn barrier_fence(epoch: u64) -> SchemaEpoch {
  SchemaEpoch {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    epoch,
  }
}

#[test]
fn unwatched_lease_change_still_wakes_the_barrier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging = lease_of(1, 1, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    let abort = abort_token();
    let barrier = executor.schema_barrier(barrier_fence(5), budget, &abort);
    let feed = async {
      sleep(Duration::from_millis(1)).await;
      let converged = NodeLease {
        applied_control_ts: 5,
        ..lagging
      };
      catalog
        .put_raw(
          &node_lease_key(1),
          &converged.encode(),
          TimeoutBudget::empty(),
        )
        .await?;
      // A commit for a node this process never scanned must still wake the
      // barrier: the watcher list is seeded lazily by the lease scan.
      let foreign = lease_of(99, 1, u64::MAX)?;
      let change = CdcChange::put(
        node_lease_key(99),
        foreign.encode().to_vec(),
        Tso::new(1),
        Tso::new(u64::MAX / 2),
      );
      assert!(!executor.apply_node_lease_change(&change)?);
      Ok::<(), TestError>(())
    };
    let (barrier_result, feed_result) = hio::join(barrier, feed).await;
    barrier_result?;
    feed_result?;
    Ok(())
  })
}

#[test]
fn lagging_node_li_wake_aggregately_and_offline_node_is_pruned() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging_a = lease_of(1, 1, u64::MAX)?;
    let lagging_b = lease_of(2, 1, u64::MAX)?;
    for lease in [lagging_a, lagging_b] {
      catalog
        .put_raw(
          &node_lease_key(lease.node_id.get()),
          &lease.encode(),
          TimeoutBudget::empty(),
        )
        .await?;
    }
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    let abort = abort_token();
    let barrier = executor.schema_barrier(barrier_fence(5), budget, &abort);
    let feed = async {
      sleep(Duration::from_millis(1)).await;
      let converged_a = NodeLease {
        applied_control_ts: 5,
        ..lagging_a
      };
      catalog
        .put_raw(
          &node_lease_key(1),
          &converged_a.encode(),
          TimeoutBudget::empty(),
        )
        .await?;
      assert!(executor.apply_node_lease_row(1, &converged_a, Tso::new(u64::MAX / 2))?);
      sleep(Duration::from_millis(1)).await;
      // The second node stops heartbeating; the routed CDC change must wake the
      // barrier so it prunes the stale watcher instead of polling forever.
      let expired_b = NodeLease {
        expire_ts_ms: 0,
        ..lagging_b
      };
      catalog
        .put_raw(
          &node_lease_key(2),
          &expired_b.encode(),
          TimeoutBudget::empty(),
        )
        .await?;
      let change = CdcChange::put(
        node_lease_key(2),
        expired_b.encode().to_vec(),
        Tso::new(1),
        Tso::new(u64::MAX / 2),
      );
      assert!(executor.apply_node_lease_change(&change)?);
      Ok::<(), TestError>(())
    };
    let (barrier_result, feed_result) = hio::join(barrier, feed).await;
    barrier_result?;
    feed_result?;
    let converged_b = NodeLease {
      applied_control_ts: 5,
      ..lagging_b
    };
    assert!(
      !executor.apply_node_lease_row(2, &converged_b, Tso::new(u64::MAX / 2))?,
      "the watcher of the offline node must be pruned"
    );
    Ok(())
  })
}

#[test]
fn local_commit_proves_only_its_own_fence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging = lease_of(1, 80, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let consumed = Rc::new(Cell::new(80_u64));
    let reader = Rc::clone(&consumed);
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_local_watermark(1, move |commit_ts| {
        Some(commit_ts.map_or(reader.get(), |ts| reader.get().max(ts)))
      });
    let meta = table_meta(1, 4, 4096);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let outcome = executor.alter_table(&meta, TimeoutBudget::empty()).await?;
    let commit_ts = outcome.commit_ts;
    assert!(
      commit_ts > 80,
      "the local commit must advance past the old slot"
    );
    let mid = 80 + (commit_ts - 80) / 2;
    let short = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(40)), None, None);
    let mid_res = executor
      .schema_barrier(barrier_fence(mid), short, &abort_token())
      .await;
    assert!(
      matches!(mid_res, Err(DdlError::Timeout(TimeoutKind::Statement))),
      "a later local commit must never satisfy an earlier change's barrier, got {mid_res:?}"
    );
    // Only full consumption of the earlier change releases its barrier.
    consumed.set(mid);
    let wait = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    executor
      .schema_barrier(barrier_fence(mid), wait, &abort_token())
      .await?;
    // The commit proof itself was scoped to the committing wait and did not
    // persist as the node watermark.
    let short = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(40)), None, None);
    let tail_res = executor
      .schema_barrier(barrier_fence(commit_ts), short, &abort_token())
      .await;
    assert!(
      matches!(tail_res, Err(DdlError::Timeout(TimeoutKind::Statement))),
      "an uncommitted fence must wait for consumed progress, got {tail_res:?}"
    );
    Ok(())
  })
}

#[test]
fn local_live_watermark_settles_a_stale_local_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let lagging = lease_of(1, 1, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &lagging.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_local_watermark(1, |_| Some(5));
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(60)), None, None);
    executor
      .schema_barrier(barrier_fence(5), budget, &abort_token())
      .await?;
    Ok(())
  })
}

#[test]
fn local_live_watermark_below_fence_keeps_the_barrier_closed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let catalog = Catalog::new(backend(&cluster)?)?;
    let converged = lease_of(1, 5, u64::MAX)?;
    catalog
      .put_raw(
        &node_lease_key(1),
        &converged.encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    let executor = DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_local_watermark(1, |_| Some(1));
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(30)), None, None);
    let lag_res = executor
      .schema_barrier(barrier_fence(5), budget, &abort_token())
      .await;
    assert!(
      matches!(lag_res, Err(DdlError::Timeout(TimeoutKind::Statement))),
      "a lagging local core must still block even when the durable lease is ahead, got {lag_res:?}"
    );
    Ok(())
  })
}

const _: () = assert!(
  size_of::<anydb_ddl::Error>() <= 48,
  "cold variants stay boxed and the hot index variant bounds the size"
);

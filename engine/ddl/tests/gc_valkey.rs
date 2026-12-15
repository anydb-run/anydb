//! Valkey GC task validation, encoding and drain tests.

use core::fmt;
use std::{io::Error as IoError, time::Instant};

use anydb_base::{OrgId, TimeoutBudget, VALKEY_GEN_PREFIX_LEN, ValkeyDbHead, valkey_sub_key};
use anydb_catalog::commit_mutation_li;
use anydb_ddl::{
  Error as DdlError, GcDrain, GcQueue, GcRoute, GcTask, ValkeyGcTarget, valkey_gen_range,
  valkey_version_range,
};
use anydb_kv::{GcCoordinator, KvClient, KvError, MutationEntry, ReadMode, ScanReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

/// Concrete test failure without a dynamic error object.
#[derive(Debug)]
struct TestError(String);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl From<DdlError> for TestError {
  fn from(value: DdlError) -> Self {
    Self(value.to_string())
  }
}

impl From<KvError> for TestError {
  fn from(value: KvError) -> Self {
    Self(value.to_string())
  }
}

impl From<IoError> for TestError {
  fn from(value: IoError) -> Self {
    Self(value.to_string())
  }
}

type TestResult = Result<(), TestError>;

fn abort_token() -> AbortToken {
  AbortSource::new().token()
}

fn backend(cluster: &MockCluster) -> Result<MockTiKvClient, TestError> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

fn drain_run(lease_held: bool, abort: &AbortToken) -> GcDrain<'_> {
  GcDrain {
    lease_held,
    budget: TimeoutBudget::empty(),
    abort,
  }
}

#[test]
fn valkey_task_with_a_zero_org_is_rejected_on_persist() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let kv = backend(&cluster)?;
    let queue = GcQueue::new();
    let target = ValkeyGcTarget {
      org_gen: 0,
      space: 0,
      db_id: 2,
      version: 3,
    };
    let task = GcTask::valkey(
      1,
      0,
      1_000,
      target,
      vec![valkey_version_range(0, 0, 0, 2, 3)],
    );
    let err = queue
      .persist(&kv, &task, TimeoutBudget::empty())
      .await
      .expect_err("the reserved org must be rejected before it is durable");
    assert!(matches!(err, DdlError::UnsafeRange(_)));
    assert!(
      queue
        .pending_li(&kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok(())
  })
}

#[test]
fn gc_queue_accepts_a_valkey_version_prefix() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let (start, end) = valkey_version_range(1, 0, 0, 2, 7);
    let target = ValkeyGcTarget {
      org_gen: 0,
      space: 0,
      db_id: 2,
      version: 7,
    };
    let mut task = GcTask::valkey(1, 1, 1_000, target, vec![(start, end)]);
    task.drop_ts = 1_000;
    queue.persist(&kv, &task, budget).await?;
    // A version-8 interval or a neighbor generation can never be destroyed by
    // a generation-0 version-7 task.
    let (other_start, other_end) = valkey_version_range(1, 0, 0, 2, 8);
    let mut escaped = GcTask::valkey(2, 1, 1_000, target, vec![(other_start, other_end)]);
    escaped.drop_ts = 1_000;
    assert!(matches!(
      queue.persist(&kv, &escaped, budget).await,
      Err(DdlError::UnsafeRange(_))
    ));
    let (next_gen_start, next_gen_end) = valkey_version_range(1, 1, 0, 2, 7);
    let mut cross_gen = GcTask::valkey(3, 1, 1_000, target, vec![(next_gen_start, next_gen_end)]);
    cross_gen.drop_ts = 1_000;
    assert!(matches!(
      queue.persist(&kv, &cross_gen, budget).await,
      Err(DdlError::UnsafeRange(_))
    ));
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let safe = coordinator
      .advance(&cluster, 1_000, 600, budget, Some(&abort))
      .await?;
    let gc_sp = cluster.advance_gc_safe_point(codec.id().get(), safe.txn_safe_point)?;
    let safe = anydb_kv::GcBound {
      gc_safe_point: gc_sp,
      txn_safe_point: safe.txn_safe_point,
    };
    assert_eq!(
      queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            pd: &cluster
          },
          &coordinator,
          &kv,
          safe,
          drain_run(true, &abort)
        )
        .await?,
      1
    );
    assert_eq!(cluster.destroy_li().len(), 1);
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  })
}

#[test]
fn valkey_task_carries_its_physical_space_and_generation() {
  let identity = valkey_version_range(1, 3, 0, 2, 7);
  let rotation = valkey_version_range(1, 3, 1, 2, 7);
  // The space marker follows `v{org}{org_gen}` and keeps the two namespaces apart.
  assert_eq!(identity.0[VALKEY_GEN_PREFIX_LEN], 0);
  assert_eq!(rotation.0[VALKEY_GEN_PREFIX_LEN], 1);
  assert_ne!(identity, rotation);
  let target = ValkeyGcTarget {
    org_gen: 3,
    space: 1,
    db_id: 2,
    version: 7,
  };
  let task = GcTask::valkey(3, 1, 1_000, target, vec![rotation]);
  let raw = task.encode().expect("encode");
  assert_eq!(GcTask::decode(&raw).expect("decode"), task);
  // An unknown space can never be persisted or decoded.
  let bad_target = ValkeyGcTarget {
    org_gen: 3,
    space: 2,
    db_id: 2,
    version: 7,
  };
  let bad = GcTask::valkey(4, 1, 1_000, bad_target, Vec::new());
  assert!(bad.encode().is_err());
}

#[test]
fn valkey_gen_gc_drains_old_generation_and_preserves_adjacent_generation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let oid = OrgId::new(1);
    let gen0_key = valkey_sub_key(ValkeyDbHead::new(oid, 0, 0, 2), 7, b'f', b"old");
    let gen1_key = valkey_sub_key(ValkeyDbHead::new(oid, 1, 0, 2), 7, b'f', b"new");
    commit_mutation_li(
      &kv,
      vec![
        MutationEntry::put(&gen0_key, b"v0"),
        MutationEntry::put(&gen1_key, b"v1"),
      ],
      &gen0_key,
      budget,
      "internal_ddl",
    )
    .await?;

    let (g0_start, g0_end) = valkey_gen_range(1, 0);
    let mut task = GcTask::valkey_gen(9, 1, 1_000, 0, vec![(g0_start, g0_end)]);
    task.drop_ts = 1_000;
    queue.persist(&kv, &task, budget).await?;

    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let safe = coordinator
      .advance(&cluster, 2_000, 600, budget, Some(&abort))
      .await?;
    let gc_sp = cluster.advance_gc_safe_point(codec.id().get(), safe.txn_safe_point)?;
    let safe = anydb_kv::GcBound {
      gc_safe_point: gc_sp,
      txn_safe_point: safe.txn_safe_point,
    };
    assert_eq!(
      queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            pd: &cluster,
          },
          &coordinator,
          &kv,
          safe,
          drain_run(true, &abort),
        )
        .await?,
      1
    );

    let read_ts = kv.tso().await?;
    let left_g0 = kv
      .scan(ScanReq {
        begin: gen0_key.clone(),
        end: gen1_key.clone(),
        limit: 10,
        ts: read_ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "test".into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    assert!(left_g0.is_empty(), "old generation keys must be removed");

    let (g1_start, g1_end) = valkey_gen_range(1, 1);
    let left_g1 = kv
      .scan(ScanReq {
        begin: g1_start,
        end: g1_end,
        limit: 10,
        ts: read_ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "test".into(),
        budget,
        now: Instant::now(),
      })
      .await?;
    assert_eq!(left_g1, vec![(gen1_key, b"v1".to_vec())]);
    Ok(())
  })
}

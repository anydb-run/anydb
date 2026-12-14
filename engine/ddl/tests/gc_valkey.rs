//! Valkey GC task validation, encoding and drain tests.

use core::fmt;
use std::io::Error as IoError;

use anydb_base::TimeoutBudget;
use anydb_ddl::{
  Error as DdlError, GcDrain, GcQueue, GcRoute, GcTask, ValkeyGcTarget, valkey_version_range,
};
use anydb_kv::{GcCoordinator, KvError};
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
fn valkey_task_with_a_zero_tenant_is_rejected_on_persist() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let kv = backend(&cluster)?;
    let queue = GcQueue::new();
    let target = ValkeyGcTarget {
      space: 0,
      db_id: 2,
      version: 3,
    };
    let task = GcTask::valkey(1, 0, 1_000, target, vec![valkey_version_range(0, 0, 2, 3)]);
    let err = queue
      .persist(&kv, &task, TimeoutBudget::empty())
      .await
      .expect_err("the reserved tenant must be rejected before it is durable");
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
    let (start, end) = valkey_version_range(1, 0, 2, 7);
    let target = ValkeyGcTarget {
      space: 0,
      db_id: 2,
      version: 7,
    };
    let mut task = GcTask::valkey(1, 1, 1_000, target, vec![(start, end)]);
    task.drop_ts = 1_000;
    queue.persist(&kv, &task, budget).await?;
    // A version-8 interval can never be destroyed by a version-7 task.
    let (other_start, other_end) = valkey_version_range(1, 0, 2, 8);
    let mut escaped = GcTask::valkey(2, 1, 1_000, target, vec![(other_start, other_end)]);
    escaped.drop_ts = 1_000;
    assert!(matches!(
      queue.persist(&kv, &escaped, budget).await,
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
fn valkey_task_carries_its_physical_space() {
  let identity = valkey_version_range(1, 0, 2, 7);
  let rotation = valkey_version_range(1, 1, 2, 7);
  // The space marker follows `v{tenant}` and keeps the two namespaces apart.
  assert_eq!(identity.0[1 + 8], 0);
  assert_eq!(rotation.0[1 + 8], 1);
  assert_ne!(identity, rotation);
  let target = ValkeyGcTarget {
    space: 1,
    db_id: 2,
    version: 7,
  };
  let task = GcTask::valkey(3, 1, 1_000, target, vec![rotation]);
  let raw = task.encode().expect("encode");
  assert_eq!(GcTask::decode(&raw).expect("decode"), task);
  // An unknown space can never be persisted or decoded.
  let bad_target = ValkeyGcTarget {
    space: 2,
    db_id: 2,
    version: 7,
  };
  let bad = GcTask::valkey(4, 1, 1_000, bad_target, Vec::new());
  assert!(bad.encode().is_err());
}

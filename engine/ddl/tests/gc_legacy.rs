//! Legacy `SYS_GC_TASK` rows are migrated instead of quarantined on sight.
//!
//! A version-4 row still names the ranges it must retire. Deleting it as a
//! poison row would leak those ranges forever, so the drain rewrites it in
//! place and retires it once the safe point passes.

use core::fmt;
use std::io::Error as IoError;

use anydb_base::TimeoutBudget;
use anydb_catalog::{Error as CatalogError, commit_mutation_li, gc_task_key};
use anydb_ddl::{Error as DdlError, GcDrain, GcQueue, GcRoute, table_range};
use anydb_kv::{GcCoordinator, KvError, MutationEntry};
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

impl From<&str> for TestError {
  fn from(value: &str) -> Self {
    Self(value.to_owned())
  }
}

impl From<DdlError> for TestError {
  fn from(value: DdlError) -> Self {
    Self(value.to_string())
  }
}

impl From<CatalogError> for TestError {
  fn from(value: CatalogError) -> Self {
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

fn backend(cluster: &MockCluster) -> Result<MockTiKvClient, TestError> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

fn abort_token() -> AbortToken {
  AbortSource::new().token()
}

fn drain_run(abort: &AbortToken) -> GcDrain<'_> {
  GcDrain {
    lease_held: true,
    budget: TimeoutBudget::empty(),
    abort,
  }
}

/// Encodes one pre-routing version-4 task row.
fn encode_v4(
  task_id: u64,
  drop_ts: u64,
  phys_table_id: i64,
  range: &(Vec<u8>, Vec<u8>),
) -> Result<Vec<u8>, TestError> {
  let mut out = Vec::new();
  out.extend_from_slice(b"GCTK");
  out.push(4);
  out.extend_from_slice(&task_id.to_le_bytes());
  out.extend_from_slice(&1_u64.to_le_bytes());
  out.extend_from_slice(&drop_ts.to_le_bytes());
  out.extend_from_slice(&1_u64.to_le_bytes());
  out.push(0);
  out.extend_from_slice(&phys_table_id.to_le_bytes());
  out.push(0);
  out.extend_from_slice(&1_u32.to_le_bytes());
  for part in [&range.0, &range.1] {
    let len = u32::try_from(part.len()).map_err(|_| "range key too long")?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(part);
  }
  Ok(out)
}

#[test]
fn legacy_gc_task_row_is_migrated_and_then_retired() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut queue = GcQueue::new();
    let range = table_range(1024);
    let raw = encode_v4(7, 5_000, 1024, &range)?;
    let key = gc_task_key(1, 7);
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(&key, &raw)],
      &key,
      budget,
      "internal_ddl",
    )
    .await?;

    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    // The safe point still protects the range, so this round may only migrate
    // the row, not retire it.
    let early = coordinator
      .advance(&cluster, 1_000, 600, budget, Some(&abort))
      .await?;
    assert_eq!(
      queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            pd: &cluster,
          },
          &coordinator,
          &kv,
          early,
          drain_run(&abort),
        )
        .await?,
      0,
      "a protected task is not retired"
    );
    let pending_li = queue.pending_li(&kv, budget).await?;
    let migrated = pending_li
      .iter()
      .find(|task| task.task_id == 7)
      .ok_or("the legacy row was deleted instead of migrated")?;
    assert_eq!(migrated.range_li, vec![range.clone()]);
    assert_ne!(
      migrated.keyspace_id, 0,
      "the migrated row carries its routing identity"
    );

    let late = coordinator
      .advance(&cluster, 10_000, 600, budget, Some(&abort))
      .await?;
    let gc_sp = cluster.advance_gc_safe_point(codec.id().get(), late.txn_safe_point)?;
    let late = anydb_kv::GcBound {
      gc_safe_point: gc_sp,
      txn_safe_point: late.txn_safe_point,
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
          late,
          drain_run(&abort),
        )
        .await?,
      1
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    assert!(
      cluster.destroy_li().is_empty(),
      "a probed empty range costs zero writes"
    );
    Ok(())
  })
}

//! r11k7: shared GC drain pagination and prefix upper bound for both queues.

use std::slice;

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_catalog::{
  Catalog, commit_mutation_li, gc_task_done_key, gc_task_key, gc_task_open_key,
  gc_task_quarantine_key,
};
use anydb_ddl::{Error as DdlError, GcQueue, GcRoute, GcTask, table_range};
use anydb_kv::{GcBound, GcCoordinator, GcLeaseStamp, KeyspaceCodec, KvClient, MutationEntry};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;
use hio_sync::AbortToken;

use super::common::{AbortAfterScan, TestError, TestResult, abort_token, arm_gc_lease, backend, drain_run};

const PAGE: u64 = 256;
const MAX_KEYSPACE_ID: u32 = 0x00FF_FFFF;

#[derive(Clone, Copy)]
enum Tag {
  Final,
  Quarantine,
}

fn bound(ts: u64) -> GcBound {
  GcBound {
    txn_safe_point: ts,
    gc_safe_point: ts,
  }
}

fn task(keyspace_id: u32, org_id: u64, task_id: u64, drop_ts: u64) -> GcTask {
  let mut task = GcTask::new(task_id, org_id, 1_000, 1024, vec![table_range(1024)]);
  task.keyspace_id = keyspace_id;
  task.drop_ts = drop_ts;
  task
}

fn task_key(tag: Tag, task: &GcTask) -> Vec<u8> {
  match tag {
    Tag::Final => gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id),
    Tag::Quarantine => {
      gc_task_quarantine_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id)
    }
  }
}

async fn seed(
  kv: &MockTiKvClient,
  tag: Tag,
  task_li: &[GcTask],
  budget: TimeoutBudget,
) -> TestResult {
  let mut mutation_li = Vec::with_capacity(task_li.len() * 2);
  let mut primary = Vec::new();
  for task in task_li {
    let key = task_key(tag, task);
    if primary.is_empty() {
      primary = key.clone();
    }
    mutation_li.push(MutationEntry::put(&key, &task.encode()?));
    if matches!(tag, Tag::Final) {
      let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
      mutation_li.push(MutationEntry::put(&done_key, &[1]));
    }
  }
  if primary.is_empty() {
    return Ok::<(), TestError>(());
  }
  commit_mutation_li(kv, mutation_li, &primary, budget, "test").await?;
  Ok::<(), TestError>(())
}

async fn drain<B: KvClient>(
  queue: &mut GcQueue,
  cluster: &MockCluster,
  kv: &B,
  stamp: GcLeaseStamp,
  abort: &AbortToken,
  bound: GcBound,
) -> TestResult<usize> {
  let coordinator = GcCoordinator::new(kv.keyspace(), 0);
  let done = queue
    .drain_routed(
      GcRoute {
        target_li: &[],
        pd: cluster,
      },
      &coordinator,
      kv,
      bound,
      drain_run(stamp, abort),
    )
    .await?;
  Ok(done)
}

async fn assert_clean(
  kv: &MockTiKvClient,
  tag: Tag,
  task_li: &[GcTask],
  budget: TimeoutBudget,
) -> TestResult {
  let catalog = Catalog::new(kv.clone())?;
  for task in task_li {
    let key = task_key(tag, task);
    assert!(
      catalog.get_raw(&key, budget).await?.is_none(),
      "retired task row must be removed"
    );
    if matches!(tag, Tag::Final) {
      let done_key = gc_task_done_key(task.keyspace_id, task.org_id, task.task_id);
      assert!(
        catalog.get_raw(&done_key, budget).await?.is_none(),
        "retired task marker must be removed"
      );
    }
  }
  Ok::<(), TestError>(())
}

async fn scenario(
  tag: Tag,
  cluster: &MockCluster,
  kv: &MockTiKvClient,
  task_li: &[GcTask],
  bound_ts: u64,
) -> TestResult {
  let budget = TimeoutBudget::empty();
  let mut queue = GcQueue::new();
  seed(kv, tag, task_li, budget).await?;
  let stamp = arm_gc_lease(kv, kv.keyspace().id().get()).await?;
  let abort = abort_token();
  let done = drain(&mut queue, cluster, kv, stamp, &abort, bound(bound_ts)).await?;
  assert_eq!(done, task_li.len());
  assert!(queue.pending_li(kv, budget).await?.is_empty());
  assert_clean(kv, tag, task_li, budget).await
}

#[test]
fn r11k7_empty_page_for_both_queues() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for _tag in [Tag::Final, Tag::Quarantine] {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let budget = TimeoutBudget::empty();
      let mut queue = GcQueue::new();
      let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
      let abort = abort_token();
      let done = drain(&mut queue, &cluster, &kv, stamp, &abort, bound(1_000)).await?;
      assert_eq!(done, 0);
      assert!(queue.pending_li(&kv, budget).await?.is_empty());
    }
    Ok::<(), TestError>(())
  })
}

#[test]
fn r11k7_full_page_trailing_zero_and_overflow_for_both_queues() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for tag in [Tag::Final, Tag::Quarantine] {
      for total in [PAGE, PAGE + 1] {
        let cluster = MockCluster::new();
        let codec = cluster.codec("anydb")?;
        let kv = backend(&cluster)?;
        let keyspace_id = codec.id().get();
        let task_li: Vec<_> = (1..=total)
          .map(|id| task(keyspace_id, 1, id, 1_000))
          .collect();
        let boundary = task_li
          .get(PAGE as usize - 1)
          .ok_or("missing boundary task")?;
        assert_eq!(task_key(tag, boundary).last(), Some(&0_u8));
        scenario(tag, &cluster, &kv, &task_li, 1_000).await?;
      }
    }
    Ok::<(), TestError>(())
  })
}

#[test]
fn r11k7_max_keyspace_all_ones_suffix_for_both_queues() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for tag in [Tag::Final, Tag::Quarantine] {
      let cluster = MockCluster::new();
      let id = KeyspaceId::new(MAX_KEYSPACE_ID).map_err(|err| err.to_string())?;
      let codec = KeyspaceCodec::new(id, "anydb_sys");
      let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
      let keyspace_id = codec.id().get();
      let task_li: Vec<_> = (0..PAGE)
        .map(|back| task(keyspace_id, u64::MAX, u64::MAX - back, u64::MAX))
        .collect();
      scenario(tag, &cluster, &kv, &task_li, u64::MAX).await?;
    }
    Ok::<(), TestError>(())
  })
}

#[test]
fn r11k7_cancel_then_rescan_for_both_queues() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for tag in [Tag::Final, Tag::Quarantine] {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let keyspace_id = codec.id().get();
      let budget = TimeoutBudget::empty();
      let task_li: Vec<_> = (1..=PAGE + 1)
        .map(|id| task(keyspace_id, 1, id, 1_000))
        .collect();
      let mut queue = GcQueue::new();
      seed(&kv, tag, &task_li, budget).await?;
      let stamp = arm_gc_lease(&kv, keyspace_id).await?;
      let abort_after = match tag {
        Tag::Final => 259,
        Tag::Quarantine => 260,
      };
      let (cancel_kv, cancel_abort) = AbortAfterScan::new(kv.clone(), abort_after);
      let done = drain(
        &mut queue,
        &cluster,
        &cancel_kv,
        stamp,
        &cancel_abort,
        bound(1_000),
      )
      .await?;
      assert_eq!(done, PAGE as usize, "cancel must stop after the first page");
      assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);
      let abort = abort_token();
      let done = drain(&mut queue, &cluster, &kv, stamp, &abort, bound(1_000)).await?;
      assert_eq!(done, 1, "rescan must retire the remaining task");
      assert!(queue.pending_li(&kv, budget).await?.is_empty());
      assert_clean(&kv, tag, &task_li, budget).await?;
    }
    Ok::<(), TestError>(())
  })
}

#[test]
fn r11k7_short_scan_pages_do_not_truncate_queue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for tag in [Tag::Final, Tag::Quarantine] {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let keyspace_id = codec.id().get();
      let budget = TimeoutBudget::empty();
      let task_li: Vec<_> = (1..=5).map(|id| task(keyspace_id, 1, id, 1_000)).collect();
      let mut queue = GcQueue::new();
      seed(&kv, tag, &task_li, budget).await?;
      let stamp = arm_gc_lease(&kv, keyspace_id).await?;
      let abort = abort_token();
      let (short_kv, _) = AbortAfterScan::new(kv.clone(), u32::MAX);
      let short_kv = short_kv.with_scan_cap(1);
      let done = drain(&mut queue, &cluster, &short_kv, stamp, &abort, bound(1_000)).await?;
      assert_eq!(done, task_li.len());
      assert!(queue.pending_li(&kv, budget).await?.is_empty());
      assert_clean(&kv, tag, &task_li, budget).await?;
    }
    Ok::<(), TestError>(())
  })
}

#[test]
fn r11k7_malformed_row_cleanup_differs_by_queue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for tag in [Tag::Final, Tag::Quarantine] {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let budget = TimeoutBudget::empty();
      let keyspace_id = codec.id().get();
      let raw = b"malformed";
      let key = task_key(tag, &task(keyspace_id, 1, 1, 1_000));
      commit_mutation_li(
        &kv,
        vec![MutationEntry::put(&key, raw)],
        &key,
        budget,
        "test",
      )
      .await?;
      let mut queue = GcQueue::new();
      let stamp = arm_gc_lease(&kv, keyspace_id).await?;
      let abort = abort_token();
      let done = drain(&mut queue, &cluster, &kv, stamp, &abort, bound(1_000)).await?;
      assert_eq!(done, 0);
      let catalog = Catalog::new(kv.clone())?;
      let present = catalog.get_raw(&key, budget).await?.is_some();
      assert_eq!(
        present,
        matches!(tag, Tag::Quarantine),
        "live malformed rows are deleted while quarantined rows stay"
      );
    }
    Ok::<(), TestError>(())
  })
}

#[test]
fn r11k7_failed_quarantine_retry_stays_retryable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.add_keyspace("anydb_pg");
    let other_codec = cluster.codec("anydb_pg")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let range = table_range(1024);
    let ts = cluster.tso_one();
    let mut write_li = Vec::with_capacity(1_025);
    for offset in 0..1_025_u32 {
      let mut key = range.0.clone();
      key.extend_from_slice(&offset.to_be_bytes());
      write_li.push((codec.pack_key(&key), Some(vec![1_u8])));
    }
    cluster.commit_write(write_li, ts, ts, 0);
    let keyspace_id = codec.id().get();
    let task_li = vec![task(keyspace_id, 1, 1, 1_000)];
    seed(&kv, Tag::Quarantine, &task_li, budget).await?;
    let mut queue = GcQueue::new();
    let stamp = arm_gc_lease(&kv, keyspace_id).await?;
    let abort = abort_token();
    let wrong = GcCoordinator::new(&other_codec, 0);
    let done = queue
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &wrong,
        &kv,
        bound(1_000),
        drain_run(stamp, &abort),
      )
      .await?;
    assert_eq!(done, 0, "a failed quarantine retry must keep the row");
    assert!(cluster.destroy_li().is_empty());
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);
    let done = drain(&mut queue, &cluster, &kv, stamp, &abort, bound(1_000)).await?;
    assert_eq!(done, 1, "a fixed quarantine retry must retire the task");
    assert_eq!(
      cluster.destroy_li(),
      vec![(codec.pack_key(&range.0), codec.pack_key(&range.1))]
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok::<(), TestError>(())
  })
}

#[test]
fn r11k7_unstamped_task_is_rejected_not_routed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let zero = KeyspaceId::new(0).map_err(|err| err.to_string())?;
    let kv = MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(zero, "anydb_sys"));
    let budget = TimeoutBudget::empty();
    let unstamped = task(0, 1, 1, 1_000);
    let key = task_key(Tag::Final, &unstamped);
    seed(&kv, Tag::Final, slice::from_ref(&unstamped), budget).await?;
    let mut queue = GcQueue::new();
    let stamp = arm_gc_lease(&kv, 0).await?;
    let abort = abort_token();
    let done = drain(&mut queue, &cluster, &kv, stamp, &abort, bound(1_000)).await?;
    assert_eq!(
      done, 0,
      "an unstamped task must not destroy the scan keyspace"
    );
    let catalog = Catalog::new(kv.clone())?;
    assert!(
      catalog.get_raw(&key, budget).await?.is_none(),
      "an unstamped task must be removed as an invalid poison row"
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    assert!(cluster.destroy_li().is_empty());
    Ok::<(), TestError>(())
  })?;
  Ok::<(), TestError>(())
}

#[test]
fn r11k7_unstamped_finalise_and_open_repair_are_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let zero = KeyspaceId::new(0).map_err(|err| err.to_string())?;
    let kv = MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(zero, "anydb_sys"));
    let budget = TimeoutBudget::empty();
    let queue = GcQueue::new();
    let unstamped_final = task(0, 1, 11, 1_000);
    assert!(matches!(
      queue.finalise(&kv, &unstamped_final, budget).await,
      Err(DdlError::InvalidJob(_))
    ));

    let open = task(0, 1, 12, 0);
    let key = gc_task_open_key(open.keyspace_id, open.org_id, open.task_id);
    commit_mutation_li(
      &kv,
      vec![MutationEntry::put(&key, &open.encode()?)],
      &key,
      budget,
      "test",
    )
    .await?;
    let mut queue = GcQueue::new();
    let stamp = arm_gc_lease(&kv, 0).await?;
    let abort = abort_token();
    let done = drain(&mut queue, &cluster, &kv, stamp, &abort, bound(1_000)).await?;
    assert_eq!(done, 0);
    let catalog = Catalog::new(kv.clone())?;
    assert!(
      catalog.get_raw(&key, budget).await?.is_none(),
      "an unstamped open task must be quarantined as a poison row"
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok::<(), TestError>(())
  })?;
  Ok::<(), TestError>(())
}

//! r34p01: paged GC storage-accounting tasks accumulate raw byte deductions.

use std::time::Instant;

use anydb_base::{TimeoutBudget, strinc};
use anydb_catalog::{gc_task_key, gc_task_prefix};
use anydb_ddl::{GcQueue, GcTask, GcTaskCtx, table_range};
use anydb_kv::{GcCoordinator, GetReq, KvClient, ReadMode, ScanReq};
use anydb_kv_mock::MockCluster;
use anydb_tuple::push_record_prefix;
use hio::MockRuntime;
use hipstr::LocalHipStr;

use super::common::{TestResult, abort_token, advance_gc, backend, drained};

#[test]
fn usage_task_roundtrips_subranges_and_sign() -> TestResult {
  let phys = 1024;
  let mut task = GcTask::usage(GcTaskCtx {
    task_id: 7,
    org_id: 3,
    drop_start_ts: 11,
    phys_table_id: phys,
    db_id: 19,
    at_hour: 2_001,
    adding: false,
    range_li: vec![(table_range(phys).0, table_range(phys).1)],
  });
  task.drop_ts = 10;
  let decoded = GcTask::decode(&task.encode()?)?;
  assert_eq!(decoded, task);
  Ok(())
}

#[test]
fn usage_task_pages_across_drains_and_emits_negative_storage_delta() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let (table_start, _) = table_range(1024);
    let mut begin = table_start.clone();
    begin.extend_from_slice(b"a");
    let mut end = table_start;
    end.extend_from_slice(b"z");
    let mut write_li = Vec::with_capacity(1_501);
    let mut expected_byte = 0_u64;
    for id in 0..1_500_u32 {
      let mut key = begin.clone();
      key.extend_from_slice(&id.to_be_bytes());
      expected_byte = expected_byte.saturating_add(
        u64::try_from(key.len())
          .unwrap_or(u64::MAX)
          .saturating_add(3),
      );
      write_li.push((codec.pack_key(&key), Some(vec![1_u8; 3])));
    }
    let write_ts = cluster.tso_one();
    cluster.commit_write(write_li, write_ts, write_ts, 0);
    let scan_ts = cluster.tso_one();
    let mut task = GcTask::usage(GcTaskCtx {
      task_id: 9,
      org_id: 5,
      drop_start_ts: 11,
      phys_table_id: 1024,
      db_id: 7,
      at_hour: scan_ts / 3_600_000,
      adding: false,
      range_li: vec![(begin, end)],
    });
    task.drop_start_ts = scan_ts.saturating_add(1);
    task.drop_ts = 1_000;
    GcQueue::new().persist(&kv, &task, budget).await?;
    let mut queue = GcQueue::new();
    let coordinator = GcCoordinator::new(&codec, 0);
    let abort = abort_token();
    let safe = advance_gc(&cluster, &coordinator, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &coordinator, &cluster, &kv, safe, &abort).await?,
      0
    );
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);
    let safe = advance_gc(&cluster, &coordinator, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &coordinator, &cluster, &kv, safe, &abort).await?,
      0
    );
    assert_eq!(queue.pending_li(&kv, budget).await?.len(), 1);
    let safe = advance_gc(&cluster, &coordinator, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &coordinator, &cluster, &kv, safe, &abort).await?,
      1
    );
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    let task_key = gc_task_key(task.keyspace_id, task.drop_ts, task.org_id, task.task_id);
    assert!(
      kv.get(GetReq {
        key_li: vec![task_key],
        ts: cluster.tso_one(),
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await?
      .into_iter()
      .next()
      .flatten()
      .is_none()
    );
    let mut usage_prefix = Vec::new();
    push_record_prefix(&mut usage_prefix, 198);
    let usage_end = strinc(&usage_prefix).ok_or("usage prefix has no successor")?;
    let pair_li = kv
      .scan(ScanReq {
        begin: usage_prefix,
        end: usage_end,
        limit: 16,
        ts: cluster.tso_one(),
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::from("test"),
        budget,
        now: Instant::now(),
      })
      .await?;
    assert_eq!(pair_li.len(), 2);
    let mut total_delta = 0_i64;
    let mut page_seq_li = Vec::with_capacity(pair_li.len());
    for (key, value) in pair_li {
      assert_eq!(value.len(), 40);
      let delta = i64::from_le_bytes(value[32..].try_into().map_err(|_| "short delta")?);
      assert!(delta < 0);
      total_delta = total_delta.saturating_add(delta);
      let seq = u64::from_be_bytes(
        key[key.len() - 8..]
          .try_into()
          .map_err(|_| "short page sequence")?,
      );
      page_seq_li.push(seq);
    }
    assert_eq!(total_delta, -i64::try_from(expected_byte).unwrap_or(i64::MAX));
    assert_eq!(page_seq_li, vec![1, 2], "page identity must be monotonic");
    let task_prefix = gc_task_prefix();
    let task_end = strinc(&task_prefix).ok_or("GC task prefix has no successor")?;
    let task_pair_li = kv
      .scan(ScanReq {
        begin: task_prefix,
        end: task_end,
        limit: 16,
        ts: cluster.tso_one(),
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::from("test"),
        budget,
        now: Instant::now(),
      })
      .await?;
    assert!(
      task_pair_li.is_empty(),
      "retired usage task must clear its page sequence progress row"
    );
    Ok(())
  })
}

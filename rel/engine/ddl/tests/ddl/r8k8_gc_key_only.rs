//! r8k8: GC small-range probes stay bounded by both row count and key bytes
//! while ordinary reads still see stored values.

use anydb_base::TimeoutBudget;
use anydb_ddl::{GcQueue, GcRoute, table_range};
use anydb_spi_type::KeyspaceCodec;
use hio::MockRuntime;

use super::common::{
  TestCluster, TestResult, abort_token, advance_gc, arm_gc_lease, backend, drain_run, table_gc_task,
};

fn row_key(range: &(Vec<u8>, Vec<u8>), idx: u32, pad: usize) -> Vec<u8> {
  let mut key = range.0.clone();
  key.extend_from_slice(&idx.to_be_bytes());
  if pad > 0 {
    key.resize(key.len() + pad, b'x');
  }
  key
}

async fn seed_rows(
  cluster: &TestCluster,
  codec: &KeyspaceCodec,
  range: &(Vec<u8>, Vec<u8>),
  count: u32,
  value: &[u8],
  pad: usize,
) -> TestResult<Vec<Vec<u8>>> {
  let write_li: Vec<_> = (0..count)
    .map(|idx| {
      let key = codec.pack_key(&row_key(range, idx, pad));
      (key, Some(value.to_vec()))
    })
    .collect();
  let first_li = write_li.iter().map(|(key, _)| key.clone()).collect();
  cluster.commit_write(write_li).await?;
  Ok(first_li)
}

#[test]
fn r8k8_gc_probe_is_key_only_and_preserves_read_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let values = [Vec::new(), b"sm".to_vec(), vec![b'v'; 64 * 1024]];
    for (idx, value) in values.into_iter().enumerate() {
      let cluster = TestCluster::with_max_key_len(128 * 1024);
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let budget = TimeoutBudget::empty();
      let range = table_range(4_351 + idx as i64);
      let rows = seed_rows(&cluster, &codec, &range, 4, &value, 0).await?;
      let ts = cluster.tso_one().await?;

      let missing = codec.pack_key(&row_key(&range, 99, 0));
      assert_eq!(
        cluster.get_value(&rows[0], ts).await?,
        Some(value.clone()),
        "ordinary reads must keep the stored value"
      );
      assert_eq!(
        cluster.get_value(&missing, ts).await?,
        None,
        "ordinary reads must still distinguish a missing key"
      );

      let mut queue = GcQueue::new();
      queue
        .persist(
          &codec,
          &kv,
          &table_gc_task(1, 4_351 + idx as i64, 1_000),
          budget,
        )
        .await?;
      let abort = abort_token();
      let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
      let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
      let done = queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            safe_point: &cluster,
          },
          &codec,
          &kv,
          safe,
          drain_run(stamp, &abort),
        )
        .await?;
      assert_eq!(done, 1);
      assert!(
        cluster.destroy_li().is_empty(),
        "small range stays on MVCC track"
      );
      for key in &rows {
        assert_eq!(
          cluster.get_value(key, u64::MAX).await?,
          None,
          "row must be deleted"
        );
      }
      assert!(queue.pending_li(&kv, budget).await?.is_empty());
    }
    Ok(())
  }))
}

#[test]
fn r8k8_gc_probe_stops_at_count_threshold_sides() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    for (idx, count, expect_destroy) in [(0_usize, 1_024_u32, false), (1, 1_025, true)] {
      let cluster = TestCluster::with_max_key_len(128 * 1024);
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let budget = TimeoutBudget::empty();
      let phys = 4_352 + idx as i64;
      let range = table_range(phys);
      let rows = seed_rows(&cluster, &codec, &range, count, b"v", 0).await?;
      let mut queue = GcQueue::new();
      queue
        .persist(&codec, &kv, &table_gc_task(1, phys, 1_000), budget)
        .await?;
      let abort = abort_token();
      let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
      let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
      let done = queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            safe_point: &cluster,
          },
          &codec,
          &kv,
          safe,
          drain_run(stamp, &abort),
        )
        .await?;
      assert_eq!(done, 1);
      if expect_destroy {
        assert_eq!(
          cluster.destroy_li(),
          vec![(codec.pack_key(&range.0), codec.pack_key(&range.1))],
          "1025 keys must move to range destruction"
        );
        assert!(
          cluster.scan_limit_li().contains(&1_025),
          "probe must stop at the split limit"
        );
      } else {
        assert!(
          cluster.destroy_li().is_empty(),
          "1024 keys stay on MVCC track"
        );
      }
      for key in &rows {
        assert_eq!(
          cluster.get_value(key, u64::MAX).await?,
          None,
          "row must be removed"
        );
      }
      assert!(queue.pending_li(&kv, budget).await?.is_empty());
    }
    Ok(())
  }))
}

#[test]
fn r8k8_gc_probe_bounds_long_keys_by_bytes_and_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    for (idx, count, expect_destroy) in [(0_usize, 3_u32, false), (1, 40, true)] {
      let cluster = TestCluster::with_max_key_len(128 * 1024);
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let budget = TimeoutBudget::empty();
      let phys = 4_372 + idx as i64;
      let range = table_range(phys);
      let rows = seed_rows(&cluster, &codec, &range, count, b"v", 32 * 1024).await?;
      let mut queue = GcQueue::new();
      queue
        .persist(&codec, &kv, &table_gc_task(1, phys, 1_000), budget)
        .await?;
      let abort = abort_token();
      let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
      let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
      let done = queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            safe_point: &cluster,
          },
          &codec,
          &kv,
          safe,
          drain_run(stamp, &abort),
        )
        .await?;
      assert_eq!(done, 1);
      if expect_destroy {
        assert_eq!(
          cluster.destroy_li(),
          vec![(codec.pack_key(&range.0), codec.pack_key(&range.1))],
          "long keys over the byte bound must move to range destruction"
        );
      } else {
        assert!(
          cluster.destroy_li().is_empty(),
          "few long keys stay on MVCC track"
        );
      }
      for key in &rows {
        assert_eq!(
          cluster.get_value(key, u64::MAX).await?,
          None,
          "row must be removed"
        );
      }
      assert!(queue.pending_li(&kv, budget).await?.is_empty());
    }
    Ok(())
  }))
}

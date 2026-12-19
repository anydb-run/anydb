//! r8k8: GC small-range probes use the key-only projection and stay bounded by
//! both row count and key bytes while ordinary reads still see stored values.

use anydb_base::TimeoutBudget;
use anydb_ddl::{GcQueue, GcRoute, table_range};
use anydb_kv::GcCoordinator;
use anydb_kv_mock::MockCluster;
use hio::MockRuntime;

use super::common::{
  TestResult, abort_token, advance_gc, arm_gc_lease, backend, drain_run, table_gc_task,
};

fn row_key(range: &(Vec<u8>, Vec<u8>), idx: u32, pad: usize) -> Vec<u8> {
  let mut key = range.0.clone();
  key.extend_from_slice(&idx.to_be_bytes());
  if pad > 0 {
    key.resize(key.len() + pad, b'x');
  }
  key
}

fn seed_rows(
  cluster: &MockCluster,
  codec: &anydb_kv::KeyspaceCodec,
  range: &(Vec<u8>, Vec<u8>),
  count: u32,
  value: &[u8],
  pad: usize,
) -> Vec<Vec<u8>> {
  let write_li: Vec<_> = (0..count)
    .map(|idx| {
      let key = codec.pack_key(&row_key(range, idx, pad));
      (key, Some(value.to_vec()))
    })
    .collect();
  let first_li = write_li.iter().map(|(key, _)| key.clone()).collect();
  let ts = cluster.tso_one();
  cluster.commit_write(write_li, ts, ts, 0);
  first_li
}

#[test]
fn r8k8_gc_probe_is_key_only_and_preserves_read_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let values = [Vec::new(), b"sm".to_vec(), vec![b'v'; 64 * 1024]];
    for (idx, value) in values.into_iter().enumerate() {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let budget = TimeoutBudget::empty();
      let range = table_range(1_279 + idx as i64);
      let rows = seed_rows(&cluster, &codec, &range, 4, &value, 0);
      let ts = cluster.tso_one();

      let missing = codec.pack_key(&row_key(&range, 99, 0));
      assert_eq!(
        cluster.get_value(&rows[0], ts),
        Some(value.clone()),
        "ordinary reads must keep the stored value"
      );
      assert_eq!(
        cluster.get_value(&missing, ts),
        None,
        "ordinary reads must still distinguish a missing key"
      );

      let mut queue = GcQueue::new();
      queue
        .persist(&kv, &table_gc_task(1, 1_279 + idx as i64, 1_000), budget)
        .await?;
      let abort = abort_token();
      let coordinator = GcCoordinator::new(&codec, 0);
      let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
      let safe = advance_gc(&cluster, &coordinator, 1_000, &abort).await?;
      let scan_before = cluster.scan_key_only_li().len();
      let done = queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            pd: &cluster,
          },
          &coordinator,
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
      let flag_li = cluster.scan_key_only_li();
      assert!(
        flag_li[scan_before..].iter().any(|key_only| *key_only),
        "the small-range probe must request the key-only projection"
      );
      for key in &rows {
        assert_eq!(
          cluster.get_value(key, u64::MAX),
          None,
          "row must be deleted"
        );
      }
      assert!(queue.pending_li(&kv, budget).await?.is_empty());
    }
    Ok(())
  })
}

#[test]
fn r8k8_gc_probe_stops_at_count_threshold_sides() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for (idx, count, expect_destroy) in [(0_usize, 1_024_u32, false), (1, 1_025, true)] {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let budget = TimeoutBudget::empty();
      let phys = 1_280 + idx as i64;
      let range = table_range(phys);
      let rows = seed_rows(&cluster, &codec, &range, count, b"v", 0);
      let mut queue = GcQueue::new();
      queue
        .persist(&kv, &table_gc_task(1, phys, 1_000), budget)
        .await?;
      let abort = abort_token();
      let coordinator = GcCoordinator::new(&codec, 0);
      let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
      let safe = advance_gc(&cluster, &coordinator, 1_000, &abort).await?;
      let scan_before = cluster.scan_key_only_li().len();
      let done = queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            pd: &cluster,
          },
          &coordinator,
          &kv,
          safe,
          drain_run(stamp, &abort),
        )
        .await?;
      assert_eq!(done, 1);
      let flag_li = cluster.scan_key_only_li();
      assert!(
        flag_li[scan_before..].iter().any(|key_only| *key_only),
        "threshold probe must request only keys"
      );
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
          cluster.get_value(key, u64::MAX),
          None,
          "row must be removed"
        );
      }
      assert!(queue.pending_li(&kv, budget).await?.is_empty());
    }
    Ok(())
  })
}

#[test]
fn r8k8_gc_probe_bounds_long_keys_by_bytes_and_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for (idx, count, expect_destroy) in [(0_usize, 3_u32, false), (1, 40, true)] {
      let cluster = MockCluster::new();
      let codec = cluster.codec("anydb")?;
      let kv = backend(&cluster)?;
      let budget = TimeoutBudget::empty();
      let phys = 1_300 + idx as i64;
      let range = table_range(phys);
      let rows = seed_rows(&cluster, &codec, &range, count, b"v", 32 * 1024);
      let mut queue = GcQueue::new();
      queue
        .persist(&kv, &table_gc_task(1, phys, 1_000), budget)
        .await?;
      let abort = abort_token();
      let coordinator = GcCoordinator::new(&codec, 0);
      let stamp = arm_gc_lease(&kv, codec.id().get()).await?;
      let safe = advance_gc(&cluster, &coordinator, 1_000, &abort).await?;
      let scan_before = cluster.scan_key_only_li().len();
      let done = queue
        .drain_routed(
          GcRoute {
            target_li: &[],
            pd: &cluster,
          },
          &coordinator,
          &kv,
          safe,
          drain_run(stamp, &abort),
        )
        .await?;
      assert_eq!(done, 1);
      let flag_li = cluster.scan_key_only_li();
      assert!(
        flag_li[scan_before..].iter().any(|key_only| *key_only),
        "long-key probe must request only keys"
      );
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
          cluster.get_value(key, u64::MAX),
          None,
          "row must be removed"
        );
      }
      assert!(queue.pending_li(&kv, budget).await?.is_empty());
    }
    Ok(())
  })
}

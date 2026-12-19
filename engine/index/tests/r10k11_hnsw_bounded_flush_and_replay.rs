//! Bounded HNSW pending scans, batched flush and lazy deletion (`r10k11`).

use std::error;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{Error, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 1024,
    index_id: IndexId::new(index_id),
    scope_id: None,
  }
}

#[test]
fn r10k11_pending_scan_and_flush_are_bounded_and_hide_deleted_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(1101);
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 64)?;
    let budget = TimeoutBudget::empty();
    let row_cnt = 1_100_usize;
    let deleted = 1_u64;
    let vector_li: Vec<[f32; 2]> = (0..row_cnt).map(|id| [id as f32, 0.0]).collect();
    let write_li: Vec<NodeWrite<'_>> = vector_li
      .iter()
      .enumerate()
      .map(|(node, vector)| NodeWrite {
        node: node as u64,
        vector,
        neighbor_li: &[],
      })
      .collect();
    index.put_and_enqueue_batch(&write_li, budget).await?;
    index.mark_tombstone(deleted, budget).await?;

    // More pending rows than one scan page: the paged top-k search must still
    // return the nearest live pending vectors without an unbounded scan.
    let scan_before = cluster.scan_limit_li().len();
    let found = index.search(&[500.0, 0.0], 3, 8, budget).await?;
    let scan_li = cluster.scan_limit_li()[scan_before..].to_vec();
    assert!(
      scan_li.len() >= 2,
      "a pending queue wider than one page must be paged: {scan_li:?}"
    );
    assert!(
      scan_li.iter().all(|&limit| limit != u32::MAX),
      "pending search used an unbounded scan: {scan_li:?}"
    );
    assert_eq!(
      found.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
      vec![500, 499, 501]
    );

    let flush_before = cluster.scan_limit_li().len();
    let mut processed = 0_usize;
    loop {
      let step = index.flush_delta(256, budget).await?;
      if step == 0 {
        break;
      }
      processed += step;
    }
    let flush_scans = cluster.scan_limit_li()[flush_before..].to_vec();
    assert!(
      flush_scans.iter().all(|&limit| limit != u32::MAX),
      "flush used an unbounded scan: {flush_scans:?}"
    );
    assert_eq!(processed, row_cnt);
    assert_eq!(index.delta_len(), 0);

    let ts = cluster.tso_one();
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.vector_key(deleted)?), ts)
        .is_none(),
      "the deleted vector row survived the flush"
    );
    let visible = index.search(&[500.0, 0.0], row_cnt, row_cnt, budget).await?;
    assert!(
      !visible.iter().any(|(id, _)| *id == deleted),
      "the deleted node is still visible"
    );
    let mut seen_li: Vec<u64> = visible.iter().map(|(id, _)| *id).collect();
    seen_li.sort_unstable();
    seen_li.dedup();
    let expected_li: Vec<u64> = (0..row_cnt as u64).filter(|&id| id != deleted).collect();
    assert_eq!(seen_li, expected_li, "every live vector must be searchable");
    Ok::<(), Error>(())
  })?;
  Ok(())
}

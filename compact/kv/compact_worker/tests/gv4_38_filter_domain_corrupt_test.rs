//! Regression tests for `GV4_38`: SST streams with a missing or truncated filter header
//! must fail cursor open with `CompactErr::CorruptFormat` instead of guessing `FullKey`.

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, sst_obj_key};
use anydb_kv_format::{EntryKind, FILTER_HEADER_LEN, FOOTER_LEN, SstBuilder, SstFooter};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactScheduler, CompactionManifestFence, SstId};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;

#[test]
fn gv4_38_missing_or_truncated_filter_header_fails_cursor_open() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    for (case, filter_len) in [
      ("missing", 0_u32),
      ("truncated", (FILTER_HEADER_LEN - 1) as u32),
    ] {
      let obj = MemObjStore::new();
      let scope = format!("shard/gv4-38-{case}");
      let mut builder = SstBuilder::new(4096).with_small_sst_omit_filter(false);
      builder.push(b"k1", EntryKind::Put, b"v1").unwrap();
      let built = builder.finish().unwrap();
      let mut footer = SstFooter::decode(&built.bytes[built.bytes.len() - FOOTER_LEN..]).unwrap();
      footer.filter_len = filter_len;
      let mut corrupted = built.bytes[..built.bytes.len() - FOOTER_LEN].to_vec();
      corrupted.extend_from_slice(&footer.encode());

      obj
        .put(
          &sst_obj_key(&scope, SstId(1)).unwrap(),
          &corrupted,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
      let store = CompactionsStore::new(obj.clone(), scope.as_str()).with_manifest_fence(1, 100);
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1,
        min_l0_ulid_ms: 100,
      };
      store
        .plan_jobs(ShardId::new(1), vec![SstId(1)], 6, fence, 10)
        .await
        .unwrap();
      let mut worker = CompactionWorker::new(
        store,
        WorkerCfg {
          worker_id: "w-gv4-38".into(),
          bottommost_level: 6,
          next_output_sst_id: 10,
        },
      );
      let err = worker.run_once(20).await.unwrap_err();
      assert!(
        matches!(err, CompactErr::CorruptFormat),
        "{case}: expected CorruptFormat, got {err:?}"
      );
    }
  }));
}

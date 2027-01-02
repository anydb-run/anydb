//! Barrier and late-arrival GC regression checks for `if262_bounded_gc_window_test`.

use core::future::ready;
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{DEFAULT_HOT_CHUNK_BYTE, ExtentId, ExtentKeyCodec};
use anydb_spi_obj::{ObjKey, ObjStore, ObjStreamStore, StreamPutInit};
use anydb_spi_type::{PoolId, SetId};
use anyframe::{FrameSpec, encode_frame};
use hio::yield_now;
use icode::Encode;

use super::{
  CountingDrive, TestCluster, WriteBarrier, assert_all_drive_shards, count_drive_shards, gc_cnt, k,
  open_cluster, raw_absent, run_test, setup_with_live, st, try_put_absent,
};

// Wire variant indices must match `GcOrigin` in `obj/pool/src/gc/intent.rs`.
#[derive(Default, Encode)]
pub(super) enum TestGcOrigin {
  #[default]
  Unpublished,
  Obsolete,
}

#[derive(Encode)]
struct TestGcIntent {
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  key: String,
  origin: TestGcOrigin,
  next_chunk_idx: u32,
}

pub(super) async fn insert_gc_intent(
  meta: &MemObjStore,
  key: &ObjKey,
  version: u64,
  chunk_cnt: u32,
  origin: TestGcOrigin,
) -> ObjKey {
  let bucket = u8::from(matches!(origin, TestGcOrigin::Obsolete));
  let payload = icode::encode(&TestGcIntent {
    pool_id: 1,
    set_id: 0,
    version,
    chunk_cnt,
    key: key.as_str().to_owned(),
    origin,
    next_chunk_idx: 0,
  });
  let raw = encode_frame(FrameSpec::raw(*b"PGCI", 3), &payload).unwrap();
  let ext = ExtentId::new(PoolId(1), SetId(0), version, key);
  let gkey = ExtentKeyCodec::encode_gc_intent_key(bucket != 0, ext).unwrap();
  meta.put(&gkey, &raw, raw_absent()).await.unwrap();
  gkey
}

async fn gc_pass(cluster: &TestCluster) -> (usize, usize, usize, usize) {
  st(cluster.run_gc_pass(64).await.unwrap())
}

fn set_defer(drives: &[CountingDrive], on: bool) {
  for d in drives {
    d.defer_puts.set(on);
  }
}

async fn wait_shards_landed(drives: &[CountingDrive], frag: &str, want: usize) {
  for _ in 0..4096 {
    let mut ready_cnt = 0;
    for d in drives {
      ready_cnt += usize::from(count_drive_shards(&d.inner, frag).await == want);
    }
    if ready_cnt == drives.len() {
      return;
    }
    yield_now().await;
  }
  panic!("deferred writes did not land");
}

#[test]
fn if262_zq1_01_counting_drive_barrier_3_rounds_both_orders() {
  run_test(async {
    let live = vec![0x9A_u8; 24 * 1024];
    for release_before_sweep in [false, true] {
      let barrier = Rc::new(WriteBarrier::default());
      let (meta, _stats, drives, cluster, live_key) =
        setup_with_live(false, Some(&barrier), "if262/zq1-live", &live).await;
      for round in 0..3_usize {
        barrier.reset();
        set_defer(&drives, true);
        let late_key = k(&format!("if262/zq1-late-{round}"));
        assert!(!try_put_absent(&cluster, &late_key, &vec![0x4B_u8; 24 * 1024]).await);
        assert_eq!(barrier.started.get(), drives.len());
        assert_eq!(gc_cnt(&meta).await, 1);
        if !release_before_sweep {
          assert_eq!(gc_pass(&cluster).await, (1, 0, 1, 0));
          assert_eq!(gc_cnt(&meta).await, 1);
        }
        barrier.release();
        wait_shards_landed(&drives, late_key.as_str(), 1).await;
        if release_before_sweep {
          assert_eq!(gc_pass(&cluster).await, (1, 1, 0, drives.len()));
        }
        let reopened = open_cluster(&meta, &drives).await;
        let want = if release_before_sweep {
          (0, 0, 0, 0)
        } else {
          (1, 1, 0, drives.len())
        };
        assert_eq!(gc_pass(&reopened).await, want);
        assert_eq!(reopened.get_ec(&live_key).await.unwrap(), live);
        set_defer(&drives, false);
        assert_eq!(gc_cnt(&meta).await, 0);
        assert_all_drive_shards(&drives, late_key.as_str(), 0).await;
        assert_all_drive_shards(&drives, "if262/zq1-live", 1).await;
      }
    }

    // Multi-chunk put_stream: chunk 0 succeeds, chunk 1 defers after failure -> intent stays protected.
    let barrier = Rc::new(WriteBarrier::default());
    let (meta, _stats, drives, cluster, live_key) =
      setup_with_live(false, Some(&barrier), "if262/zq1-live", &live).await;
    let stream_key = k("if262/zq1-multichunk-stream");
    let mut init = StreamPutInit::new(stream_key.clone(), raw_absent());
    init.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
    let (sent, drv_ref) = (Rc::new(Cell::new(0_usize)), drives.clone());
    assert!(
      cluster
        .put_stream(init, || {
          let cur = sent.get();
          sent.set(cur + 1);
          if cur == 1 {
            set_defer(&drv_ref, true);
          }
          ready(Ok((cur < 2).then(|| vec![0x77_u8; DEFAULT_HOT_CHUNK_BYTE])))
        })
        .await
        .is_err()
    );
    assert_eq!(gc_pass(&cluster).await, (1, 0, 1, drives.len()));
    barrier.release();
    wait_shards_landed(&drives, stream_key.as_str(), 1).await;
    let reopened = open_cluster(&meta, &drives).await;
    assert_eq!(gc_pass(&reopened).await, (1, 1, 0, drives.len()));
    assert_eq!(gc_cnt(&meta).await, 0);
    assert_all_drive_shards(&drives, stream_key.as_str(), 0).await;
    assert_all_drive_shards(&drives, "if262/zq1-live", 1).await;
    assert_eq!(reopened.get_ec(&live_key).await.unwrap(), live);
  });
}

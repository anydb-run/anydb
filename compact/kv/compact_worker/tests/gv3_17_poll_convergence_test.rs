//! GV3_17 regressions: idle discovery/scope backoff convergence and one discovery per GC round.

use core::{error::Error, future::Future};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Duration,
};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{GcLoopCfg, LoopCfg, run_worker_and_gc_loop, run_worker_loop};
use anydb_kv_format::{Manifest, encode_manifest, shard_manifest_key};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, GcWatermark};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{Runtime, spawn_local, time::sleep};
use hio_sync::Notify;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone, Default)]
struct CountingObj {
  inner: MemObjStore,
  compaction_list_cnt: Rc<Cell<usize>>,
  manifest_get_cnt: Rc<Cell<usize>>,
  per_scope_head_get: Rc<RefCell<Vec<usize>>>,
}

impl CountingObj {
  fn with_scope_slots(slot_cnt: usize) -> Self {
    Self {
      per_scope_head_get: Rc::new(RefCell::new(vec![0_usize; slot_cnt])),
      ..Self::default()
    }
  }
}

impl ObjStreamStore for CountingObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for CountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let raw = key.as_str();
    if raw.ends_with("/head.acmp")
      && let Some(rest) = raw.strip_prefix("compactions/idle-")
      && let Some(idx_txt) = rest.strip_suffix("/head.acmp")
      && let Ok(idx) = idx_txt.parse::<usize>()
      && let Some(slot) = self.per_scope_head_get.borrow_mut().get_mut(idx)
    {
      *slot = slot.saturating_add(1);
    }
    if raw.ends_with("/manifest") {
      self
        .manifest_get_cnt
        .set(self.manifest_get_cnt.get().saturating_add(1));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if req.prefix.as_ref() == "compactions/" {
      self
        .compaction_list_cnt
        .set(self.compaction_list_cnt.get().saturating_add(1));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn worker_cfg(poll_ms: u64) -> LoopCfg {
  LoopCfg {
    worker_id: Box::from("gv3-17-w"),
    poll_ms,
    heartbeat_ms: 1_000,
    lease_timeout_ms: 5_000,
    shutdown_grace_ms: 500,
    max_job_cnt: 1,
    bottommost_level: 6,
    staging_dir: None,
  }
}

/// Scaled idle observation window that exercises the same backoff progression as a 60s run.
const SCALED_OBSERVE_MS: u64 = 3_000;

#[test]
fn gv3_17_empty_cluster_discovery_converges_over_scaled_window() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = CountingObj::default();
    let stop = Rc::new(Notify::new());
    let stop_c = Rc::clone(&stop);
    let obj_c = obj.clone();
    // poll_ms=10 scales discover_base_ms to the 250ms floor so backoff steps stay observable.
    let handle =
      spawn_local(async move { run_worker_loop(obj_c, &worker_cfg(10), stop_c.notified()).await });
    sleep(Duration::from_millis(SCALED_OBSERVE_MS)).await;
    let calls = obj.compaction_list_cnt.get();
    stop.notify_one();
    handle.await??;
    assert!(calls >= 2, "expected repeated scope discovery, got {calls}");
    assert!(
      calls <= 6,
      "empty cluster discovery made {calls} list_page calls within scaled window"
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn gv3_17_idle_scopes_converge_over_scaled_window() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = CountingObj::with_scope_slots(100);
    for idx in 0..100_usize {
      let scope = format!("idle-{idx}");
      CompactionsStore::new(obj.inner.clone(), scope.as_str())
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 0,
          min_manifest_ver: 1,
        })
        .await?;
    }
    let stop = Rc::new(Notify::new());
    let stop_c = Rc::clone(&stop);
    let obj_c = obj.clone();
    let handle =
      spawn_local(async move { run_worker_loop(obj_c, &worker_cfg(10), stop_c.notified()).await });
    sleep(Duration::from_millis(SCALED_OBSERVE_MS)).await;
    let counts = obj.per_scope_head_get.borrow().clone();
    let compaction_lists = obj.compaction_list_cnt.get();
    stop.notify_one();
    handle.await??;
    let max_per_scope = counts.iter().copied().max().unwrap_or(0);
    let total: usize = counts.iter().sum();
    assert!(
      counts.iter().all(|&cnt| cnt >= 1),
      "every idle scope must be polled at least once"
    );
    assert!(
      max_per_scope <= 12,
      "idle scope head.acmp GETs did not converge: max={max_per_scope}, total={total}"
    );
    assert!(
      compaction_lists <= 6,
      "multi-scope discovery made {compaction_lists} list_page calls within scaled window"
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn gv3_17_single_gc_round_discovers_scopes_once() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = CountingObj::default();
    let scope = "shard/1";
    CompactionsStore::new(obj.inner.clone(), scope)
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 1,
      })
      .await?;
    let manifest = Manifest {
      shard_id: 1,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 10,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: Vec::new(),
      checkpoints: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    obj
      .inner
      .put(
        &ObjKey::parse(&shard_manifest_key(1))?,
        &encode_manifest(&manifest)?,
        PutCond::overwrite(),
      )
      .await?;

    let stop = Rc::new(Notify::new());
    let stop_c = Rc::clone(&stop);
    let obj_c = obj.clone();
    let handle = spawn_local(async move {
      run_worker_and_gc_loop(
        obj_c,
        &worker_cfg(5_000),
        GcLoopCfg {
          grace_ms: 10_000,
          sweep_interval_ms: 250,
          max_entries: 65_536,
          scope_quota: 4_096,
        },
        stop_c.notified(),
        |_event| {},
      )
      .await
    });
    let mut waited_ms = 0_u64;
    while obj.compaction_list_cnt.get() < 2 && waited_ms < SCALED_OBSERVE_MS {
      sleep(Duration::from_millis(10)).await;
      waited_ms = waited_ms.saturating_add(10);
    }
    let list_calls = obj.compaction_list_cnt.get();
    let manifest_gets = obj.manifest_get_cnt.get();
    stop.notify_one();
    handle.await??;
    assert_eq!(
      list_calls, 2,
      "one worker discovery plus one single-discovery GC round expected"
    );
    assert_eq!(
      manifest_gets, 1,
      "GC round must reuse one loaded Manifest state across phases"
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

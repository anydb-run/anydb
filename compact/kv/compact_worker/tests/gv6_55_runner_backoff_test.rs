//! GV6_55 regression test: `run_worker_and_gc_loop` applies exponential `gc_wait` backoff
//! when `sweep_periodic_meta_gc_scopes` repeatedly fails even while `kept_cnt > 0`.

use core::{cell::Cell, error::Error, future::Future, time::Duration};
use std::{cell::RefCell, rc::Rc};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  GcLoopCfg, LocalNotify, LoopCfg, WorkerLoopEvent, run_worker_and_gc_loop,
};
use anydb_kv_format::{
  EntryKind, MIN_BLOCK_SIZE, Manifest, SstBuilder, encode_manifest, shard_manifest_key, sst_obj_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{Runtime, spawn_local};
use hio_exec::{sleep, try_now_ns};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Clone, Default)]
struct FailMetaGcObj {
  inner: MemObjStore,
  sst_list_calls: Rc<Cell<usize>>,
}

impl ObjStreamStore for FailMetaGcObj {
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

impl ObjStore for FailMetaGcObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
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
    if req.prefix.ends_with("/sst/") {
      self
        .sst_list_calls
        .set(self.sst_list_calls.get().saturating_add(1));
    }
    if req.prefix.ends_with("/manifest.edit/") {
      // Non-retryable error so WorkerRetryingObj surfaces meta-GC failure immediately.
      return Err(ObjErr::InvalidKey);
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn gv6_55_runner_applies_exponential_gc_backoff_when_meta_gc_fails_with_kept_sst() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = FailMetaGcObj::default();
    let shard_id = 55_u64;
    let scope = "shard/55";
    let manifest = Manifest {
      shard_id,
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
      .put(
        &ObjKey::parse(&shard_manifest_key(shard_id))?,
        &encode_manifest(&manifest)?,
        PutCond::overwrite(),
      )
      .await?;

    // Seed an orphan SST within grace_ms so SafeGc succeeds with `kept_cnt == 1`, while
    // `sweep_periodic_meta_gc_scopes` fails on `/manifest.edit/` listing every round.
    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0)?;
    builder.push(b"k1", EntryKind::Put, b"v1")?;
    let built = builder.finish()?;
    obj
      .put(
        &ObjKey::parse(&sst_obj_key(scope, 1))?,
        &built.bytes,
        PutCond::if_absent(),
      )
      .await?;

    // Publish `compactions/shard/55/head.acmp` so `discover_scope_li` observes `scope`.
    let mut coord = CompactionsStore::new(obj.clone(), scope);
    coord.advance_epoch(Epoch(1)).await?;

    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let failure_times_ns = Rc::new(RefCell::new(Vec::<u64>::new()));
    let times_c = Rc::clone(&failure_times_ns);
    let obj_loop = obj.clone();
    let sweep_ms = 20_u64;

    let handle = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("w-gc-backoff"),
        poll_ms: 50,
        heartbeat_ms: 200,
        lease_timeout_ms: 5_000,
        shutdown_grace_ms: 100,
        max_job_cnt: 1,
        bottommost_level: 6,
        staging_dir: None,
      };
      let gc_cfg = GcLoopCfg {
        grace_ms: 60_000,
        sweep_interval_ms: sweep_ms,
        max_entries: 1024,
        scope_quota: 256,
      };
      run_worker_and_gc_loop(obj_loop, &cfg, gc_cfg, stop_c.notified(), move |ev| {
        if let WorkerLoopEvent::GcScopeFailed { scope: s, .. } = ev
          && s == scope
          && let Ok(now_ns) = try_now_ns()
        {
          times_c.borrow_mut().push(now_ns);
        }
      })
      .await
    });

    sleep(Duration::from_millis(650)).await;
    stop.notify_one();
    handle.await??;

    let times = failure_times_ns.borrow();
    // Without backoff, 650ms / 20ms would produce ~32 rounds; exponential backoff keeps rounds <= 12.
    assert!(
      times.len() >= 4 && times.len() <= 12,
      "expected 4..=12 exponential backoff GC rounds in 650ms, got {} (sst_lists={})",
      times.len(),
      obj.sst_list_calls.get()
    );
    let intervals_ms: Vec<u64> = times
      .windows(2)
      .map(|w| w[1].saturating_sub(w[0]) / 1_000_000)
      .collect();
    let max_interval_ms = intervals_ms.iter().copied().max().unwrap_or(0);
    assert!(
      max_interval_ms > sweep_ms * 2,
      "expected gc_wait to back off exponentially past {}ms, got intervals {:?}",
      sweep_ms * 2,
      intervals_ms
    );
    Ok(())
  }))
}

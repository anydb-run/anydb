//! Regression tests for `OS5_25`: streaming compaction output via `SstStreamBuilder` +
//! `ObjStreamStore::put_stream`, bounded chunk buffers, zero-remnant cancellation/drop,
//! `StaleEpoch` propagation, and `AlreadyExists` ID conflict retry.

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, JobTierSpec, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactionWorker, LocalNotify, LoopCfg, WorkerCfg, WorkerOutcome, run_worker_loop, sst_obj_key,
};
use anydb_kv_format::{
  CompressionKind, DEFAULT_BLOCK_SIZE, EntryKind, FilterKeyDomain, FilterPolicy, SstMeta,
  SstStreamBuilder,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{Runtime, spawn_local, time::sleep};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct SuspendForever;

impl Future for SuspendForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

#[derive(Default)]
struct CompactStreamCtrl {
  unary_sst_puts: usize,
  stream_sst_puts: usize,
  chunks_seen: usize,
  max_chunk_byte: usize,
  total_stream_bytes: u64,
  cancel_on_chunk: Option<usize>,
  pause_on_chunk: Option<usize>,
  paused_entered: bool,
  inject_stale_epoch_once: Option<(Epoch, Epoch)>,
  already_exists_once: bool,
}

#[derive(Clone, Default)]
struct CompactStreamInspectObj {
  inner: MemObjStore,
  ctrl: Rc<RefCell<CompactStreamCtrl>>,
}

impl CompactStreamInspectObj {
  fn reset_counters(&self) {
    let mut st = self.ctrl.borrow_mut();
    st.unary_sst_puts = 0;
    st.stream_sst_puts = 0;
    st.chunks_seen = 0;
    st.max_chunk_byte = 0;
    st.total_stream_bytes = 0;
  }
}

impl ObjStore for CompactStreamInspectObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/sst/") {
      self.ctrl.borrow_mut().unary_sst_puts += 1;
    }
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
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for CompactStreamInspectObj {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let is_sst = init.key.as_str().contains("/sst/");
    if is_sst {
      let mut st = self.ctrl.borrow_mut();
      st.stream_sst_puts += 1;
      if let Some((expected, actual)) = st.inject_stale_epoch_once.take() {
        return Err(ObjErr::StaleEpoch { expected, actual });
      }
      if st.already_exists_once {
        st.already_exists_once = false;
        return Err(ObjErr::AlreadyExists);
      }
    }

    let ctrl_ref = Rc::clone(&self.ctrl);
    let chunk_idx = Cell::new(0_usize);
    self
      .inner
      .put_stream(init, || {
        let idx = chunk_idx.get().saturating_add(1);
        chunk_idx.set(idx);
        let chunk_fut = next_chunk();
        let ctrl = Rc::clone(&ctrl_ref);
        async move {
          let next = chunk_fut.await?;
          let Some(chunk) = next else {
            return Ok(None);
          };
          if is_sst {
            let (do_cancel, do_pause) = {
              let mut st = ctrl.borrow_mut();
              st.chunks_seen = st.chunks_seen.saturating_add(1);
              st.max_chunk_byte = st.max_chunk_byte.max(chunk.len());
              st.total_stream_bytes = st.total_stream_bytes.saturating_add(chunk.len() as u64);
              let cancel = st.cancel_on_chunk == Some(idx);
              let pause = st.pause_on_chunk == Some(idx);
              if pause {
                st.paused_entered = true;
              }
              (cancel, pause)
            };
            if do_cancel {
              return Err(ObjErr::Cancelled);
            }
            if do_pause {
              SuspendForever.await;
            }
          }
          Ok(Some(chunk))
        }
      })
      .await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

fn make_val(seed: usize, len: usize) -> Vec<u8> {
  let fill = ((seed % 251) as u8).max(1);
  let mut val = vec![fill; len];
  let tag = format!("cmp-{seed:05}:");
  let copy_len = tag.len().min(val.len());
  val[..copy_len].copy_from_slice(&tag.as_bytes()[..copy_len]);
  val
}

async fn write_raw_input_sst(
  obj: &MemObjStore,
  scope: &str,
  id: SstId,
  start_idx: usize,
  count: usize,
  val_len: usize,
) -> TestResult<SstMeta> {
  let key = sst_obj_key(scope, id)?;
  let mut builder = SstStreamBuilder::new(DEFAULT_BLOCK_SIZE)
    .with_compression(CompressionKind::Raw)
    .with_filter_policy(FilterPolicy::Omit)?;
  let mut buf = Vec::new();
  let mut min_k = Vec::new();
  let mut max_k = Vec::new();
  for offset in 0..count {
    let idx = start_idx + offset;
    let k = format!("k-{idx:06}").into_bytes();
    let v = make_val(idx, val_len);
    if offset == 0 {
      min_k = k.clone();
    }
    max_k = k.clone();
    if let Some(block) = builder.push(&k, EntryKind::Put, &v)? {
      buf.extend_from_slice(&block);
    }
  }
  let tail = builder.finish()?;
  if let Some(last_block) = tail.last_block {
    buf.extend_from_slice(&last_block);
  }
  for part in tail.index_partitions {
    buf.extend_from_slice(&part);
  }
  buf.extend_from_slice(&tail.filter_bytes);
  buf.extend_from_slice(&tail.index_bytes);
  buf.extend_from_slice(&tail.footer_bytes);
  let total_len = buf.len();
  let off = Cell::new(0_usize);
  let meta = obj
    .put_stream(StreamPutInit::new(key, PutCond::if_absent()), || {
      let cur = off.get();
      let chunk = if cur < total_len {
        let next_end = cur.saturating_add(DEFAULT_CHUNK_BYTE).min(total_len);
        off.set(next_end);
        Some(buf[cur..next_end].to_vec())
      } else {
        None
      };
      async move { Ok(chunk) }
    })
    .await?;
  Ok(SstMeta::new(
    id.0,
    0,
    min_k,
    max_k,
    meta.size_byte,
    tail.entry_cnt,
  ))
}

fn raw_tier_spec() -> JobTierSpec {
  JobTierSpec {
    block_size_byte: 64 * 1024,
    compression: CompressionKind::Raw,
    filter: FilterPolicy::Omit,
    range_digest_max_len: 0,
    small_sst_omit_filter: true,
    key_domain: FilterKeyDomain::FullKey,
  }
}

#[test]
fn os5_25_compaction_streams_64mib_sst_multi_chunk_without_unary_put() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let obj = CompactStreamInspectObj::default();
    let scope = "shard/21";
    let _in1 = write_raw_input_sst(&obj.inner, scope, SstId(1), 0, 512, 64 * 1024).await?;
    let _in2 = write_raw_input_sst(&obj.inner, scope, SstId(2), 512, 512, 64 * 1024).await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 50);
    store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(21),
        input_sst_li: vec![SstId(1), SstId(2)],
        target_level: 2,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 50,
        },
        tier_spec: Some(raw_tier_spec()),
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1)), (0, SstId(2))],
        now_ms: 100,
      })
      .await?;

    obj.reset_counters();
    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-os5-25".into(),
        bottommost_level: 6,
        next_output_sst_id: 10,
      },
    );
    let outcome = worker.run_once(110).await?;
    assert!(matches!(
      outcome,
      WorkerOutcome::Compacted {
        output_sst_id: SstId(10),
        entry_cnt: 1024,
        ..
      }
    ));

    let st = obj.ctrl.borrow();
    assert_eq!(st.unary_sst_puts, 0, "compaction must never call unary put");
    assert_eq!(st.stream_sst_puts, 1, "expected 1 streamed output SST");
    assert!(
      st.max_chunk_byte <= DEFAULT_CHUNK_BYTE,
      "chunk size {} exceeded DEFAULT_CHUNK_BYTE {}",
      st.max_chunk_byte,
      DEFAULT_CHUNK_BYTE
    );
    assert!(
      st.chunks_seen >= 200,
      "64 MiB compacted SST should stream across >= 200 chunks, saw {}",
      st.chunks_seen
    );
    assert!(
      st.total_stream_bytes >= 64 * 1024 * 1024,
      "streamed bytes {} below 64 MiB",
      st.total_stream_bytes
    );
    Ok(())
  })
}

#[test]
fn os5_25_compaction_mid_stream_cancel_and_drop_leave_no_sst_remnant() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    // Subcase A: backend returns ObjErr::Cancelled mid-stream.
    let obj_cancel = CompactStreamInspectObj::default();
    let scope_a = "shard/22";
    let _ = write_raw_input_sst(&obj_cancel.inner, scope_a, SstId(1), 0, 24, 64 * 1024).await?;
    let store_a = CompactionsStore::new(obj_cancel.clone(), scope_a).with_manifest_fence(1, 50);
    store_a
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(22),
        input_sst_li: vec![SstId(1)],
        target_level: 2,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 50,
        },
        tier_spec: Some(raw_tier_spec()),
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 100,
      })
      .await?;

    obj_cancel.ctrl.borrow_mut().cancel_on_chunk = Some(3);
    let mut worker_a = CompactionWorker::new(
      store_a,
      WorkerCfg {
        worker_id: "w-cancel".into(),
        bottommost_level: 6,
        next_output_sst_id: 20,
      },
    );
    let res_a = worker_a.run_once(110).await;
    assert!(res_a.is_err(), "cancelled compaction stream must fail");
    let head_a = obj_cancel
      .inner
      .head(&sst_obj_key(scope_a, SstId(20))?)
      .await;
    assert!(
      matches!(head_a, Err(ObjErr::NotFound)),
      "cancelled compaction must leave no output SST, got {head_a:?}"
    );

    // Subcase B: dropping run_once future mid-stream leaves no output SST.
    let obj_drop = CompactStreamInspectObj::default();
    let scope_b = "shard/23";
    let _ = write_raw_input_sst(&obj_drop.inner, scope_b, SstId(1), 0, 24, 64 * 1024).await?;
    let store_b = CompactionsStore::new(obj_drop.clone(), scope_b).with_manifest_fence(1, 50);
    store_b
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(23),
        input_sst_li: vec![SstId(1)],
        target_level: 2,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 50,
        },
        tier_spec: Some(raw_tier_spec()),
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 100,
      })
      .await?;

    obj_drop.ctrl.borrow_mut().pause_on_chunk = Some(2);
    let mut worker_b = CompactionWorker::new(
      store_b,
      WorkerCfg {
        worker_id: "w-drop".into(),
        bottommost_level: 6,
        next_output_sst_id: 21,
      },
    );
    {
      let mut fut = pin!(worker_b.run_once(110));
      let waker = Waker::noop();
      let mut cx = Context::from_waker(waker);
      for _ in 0..64 {
        let poll = fut.as_mut().poll(&mut cx);
        assert!(poll.is_pending(), "expected run_once to suspend mid-stream");
        if obj_drop.ctrl.borrow().paused_entered {
          break;
        }
      }
      assert!(
        obj_drop.ctrl.borrow().paused_entered,
        "compaction did not pause mid-stream"
      );
    }
    let head_b = obj_drop.inner.head(&sst_obj_key(scope_b, SstId(21))?).await;
    assert!(
      matches!(head_b, Err(ObjErr::NotFound)),
      "dropped compaction future must leave no output SST, got {head_b:?}"
    );
    Ok(())
  })
}

#[test]
fn os5_25_compaction_put_stream_stale_epoch_and_already_exists_retry() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    // 1. StaleEpoch propagates cleanly.
    let obj_fence = CompactStreamInspectObj::default();
    let scope_a = "shard/24";
    let _ = write_raw_input_sst(&obj_fence.inner, scope_a, SstId(1), 0, 8, 1024).await?;
    let store_a = CompactionsStore::new(obj_fence.clone(), scope_a).with_manifest_fence(1, 50);
    store_a
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(24),
        input_sst_li: vec![SstId(1)],
        target_level: 2,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 50,
        },
        tier_spec: Some(raw_tier_spec()),
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 100,
      })
      .await?;

    obj_fence.ctrl.borrow_mut().inject_stale_epoch_once = Some((Epoch(7), Epoch(1)));
    let mut worker_a = CompactionWorker::new(
      store_a,
      WorkerCfg {
        worker_id: "w-stale".into(),
        bottommost_level: 6,
        next_output_sst_id: 30,
      },
    );
    let err = worker_a.run_once(110).await;
    assert!(
      matches!(
        err,
        Err(CompactErr::StaleEpoch {
          expected: Epoch(7),
          actual: Epoch(1)
        })
      ),
      "expected StaleEpoch from put_stream, got {err:?}"
    );

    // 2. Dynamic output SST ID bumps on AlreadyExists before chunks are pulled.
    let obj_bump = CompactStreamInspectObj::default();
    let scope_b = "shard/25";
    let _ = write_raw_input_sst(&obj_bump.inner, scope_b, SstId(1), 0, 8, 1024).await?;
    obj_bump.ctrl.borrow_mut().already_exists_once = true;
    let store_b = CompactionsStore::new(obj_bump.clone(), scope_b).with_manifest_fence(1, 50);
    let planned_job = store_b
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(25),
        input_sst_li: vec![SstId(1)],
        target_level: 2,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 50,
        },
        tier_spec: Some(raw_tier_spec()),
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 100,
      })
      .await?;
    let job_id = planned_job.id;

    let stop = Rc::new(LocalNotify::new());
    let stop_c = Rc::clone(&stop);
    let obj_w = obj_bump.clone();
    let h = spawn_local(async move {
      let cfg = LoopCfg {
        worker_id: Box::from("w-bump"),
        poll_ms: 5,
        heartbeat_ms: 50,
        lease_timeout_ms: 2_000,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
      };
      run_worker_loop(obj_w, &cfg, stop_c.notified()).await
    });

    for _ in 0..100 {
      if let Ok(state) = store_b.load_latest().await
        && state
          .job_li
          .iter()
          .any(|job| job.id == job_id && job.state == CompactionJobState::Compacted)
      {
        break;
      }
      sleep(Duration::from_millis(5)).await;
    }
    stop.notify_waiter_li();
    let _ = h.await?;

    let final_state = store_b.load_latest().await?;
    let final_job = final_state
      .job_li
      .iter()
      .find(|job| job.id == job_id)
      .ok_or("missing dynamically compacted job")?;
    assert_eq!(final_job.state, CompactionJobState::Compacted);
    assert!(
      obj_bump.ctrl.borrow().stream_sst_puts >= 2,
      "expected dynamic output ID retry after AlreadyExists, got {} put_stream calls",
      obj_bump.ctrl.borrow().stream_sst_puts
    );
    Ok(())
  })
}

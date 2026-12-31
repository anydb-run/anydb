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
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, JobTierSpec, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactionWorker, LocalNotify, LoopCfg, WorkerCfg, WorkerOutcome, run_worker_loop, sst_obj_key,
};
use anydb_kv_format::{
  BlockHandle, CodecKind, DEFAULT_BLOCK_SIZE, DataBlock, EntryKind, FOOTER_LEN, FilterKeyDomain,
  FilterPolicy, SstFooter, SstIndexRef, SstMeta, SstStreamBuilder,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactionJob, CompactionJobState, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{Runtime, spawn_local, time::sleep};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// Temporary staging directory reclaimed when the owning test scope ends.
struct TempStagingDir {
  path: PathBuf,
}

impl TempStagingDir {
  fn new(tag: &str) -> TestResult<Self> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |dur| dur.as_nanos());
    let path = env::temp_dir().join(format!("anydb-os5-25-{tag}-{}-{nanos}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    Ok(Self { path })
  }
}

impl Drop for TempStagingDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

struct SuspendForever;

impl Future for SuspendForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

#[derive(Default)]
struct CompactStreamCtrl {
  input_reads: usize,
  unary_sst_puts: usize,
  stream_sst_puts: usize,
  chunks_seen: usize,
  max_chunk_byte: usize,
  total_stream_bytes: u64,
  cancel_on_chunk: Option<usize>,
  cancel_on_eof: bool,
  pause_on_chunk: Option<usize>,
  paused_entered: bool,
  inject_stale_epoch_once: Option<(Epoch, Epoch)>,
  already_exists_once: bool,
  wait_for_heartbeat: Option<&'static str>,
  head_writes: usize,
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
    let meta = self.inner.put(key, data, cond).await?;
    if key.as_str().ends_with("/head.acmp") {
      self.ctrl.borrow_mut().head_writes += 1;
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.ctrl.borrow_mut().input_reads += 1;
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
  type PinnedFile = UnsupportedPinned;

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

    let wait_scope = self.ctrl.borrow().wait_for_heartbeat;
    if let Some(scope) = wait_scope.filter(|_| is_sst) {
      let before = self.ctrl.borrow().head_writes;
      for _ in 0..60 {
        sleep(Duration::from_millis(5)).await;
        if self.ctrl.borrow().head_writes > before {
          break;
        }
      }
      assert!(
        self.ctrl.borrow().head_writes > before,
        "lease not renewed during PUT"
      );
      let state = CompactionsStore::new(self.inner.clone(), scope)
        .load_latest()
        .await
        .expect("read heartbeating job");
      let protected = &state.job_li[0].output_sst_li;
      assert_eq!(protected.len(), 1);
      assert_eq!(
        sst_obj_key(scope, protected[0]).expect("reserved output"),
        init.key
      );
    }
    // The destination can hold the very volume lock needed by an input read.
    let input_reads = self.ctrl.borrow().input_reads;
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
          assert_eq!(
            ctrl.borrow().input_reads,
            input_reads,
            "nested read during upload"
          );
          let Some(chunk) = next else {
            if is_sst && ctrl.borrow().cancel_on_eof {
              return Err(ObjErr::Cancelled);
            }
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
    .with_compression(CodecKind::Raw)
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
    FilterKeyDomain::FullKey,
  ))
}

fn raw_tier_spec() -> JobTierSpec {
  JobTierSpec {
    block_size_byte: 64 * 1024,
    compression: CodecKind::Raw,
    filter: FilterPolicy::Omit,
    range_digest_max_len: 0,
    small_sst_omit_filter: true,
    key_domain: FilterKeyDomain::FullKey,
  }
}

async fn plan_raw_l2_job(
  store: &CompactionsStore<CompactStreamInspectObj>,
  shard: u64,
  input_ids: &[SstId],
) -> TestResult<CompactionJob> {
  Ok(
    store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(shard),
        input_sst_li: input_ids.to_vec(),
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
        input_level_li: input_ids.iter().copied().map(|id| (0, id)).collect(),
        now_ms: 100,
      })
      .await?,
  )
}

async fn resolve_edge_block_handle(
  obj: &MemObjStore,
  key: &ObjKey,
  idx: &SstIndexRef<'_>,
  last: bool,
) -> TestResult<BlockHandle> {
  let slot = if last {
    idx.block_cnt().saturating_sub(1)
  } else {
    0
  };
  let top = idx
    .get(slot)?
    .ok_or("missing edge entry in SST block index")?;
  if !idx.is_partitioned() {
    return Ok(top.handle);
  }
  let part_raw = obj
    .range_read(
      key,
      RangeSpec {
        off: top.handle.off,
        len: top.handle.len,
      },
    )
    .await?;
  let part_idx = SstIndexRef::decode_checked(&part_raw)?;
  let leaf_slot = if last {
    part_idx.block_cnt().saturating_sub(1)
  } else {
    0
  };
  Ok(
    part_idx
      .get(leaf_slot)?
      .ok_or("missing edge entry in partitioned SST index")?
      .handle,
  )
}

struct SstRangeExpect<'a> {
  entry_cnt: u64,
  first: (&'a [u8], &'a [u8]),
  last: (&'a [u8], &'a [u8]),
}

async fn verify_sst_range_endpoints(
  obj: &MemObjStore,
  scope: &str,
  id: SstId,
  exp: &SstRangeExpect<'_>,
) -> TestResult {
  let key = sst_obj_key(scope, id)?;
  let meta = obj.head(&key).await?;
  let footer_raw = obj
    .range_read(
      &key,
      RangeSpec {
        off: meta
          .size_byte
          .checked_sub(FOOTER_LEN as u64)
          .ok_or("SST shorter than footer")?,
        len: FOOTER_LEN as u32,
      },
    )
    .await?;
  let footer = SstFooter::decode(&footer_raw)?;
  assert_eq!(footer.entry_cnt, exp.entry_cnt);
  let idx_raw = obj
    .range_read(
      &key,
      RangeSpec {
        off: footer.index_off,
        len: footer.index_len,
      },
    )
    .await?;
  let idx = SstIndexRef::decode_checked(&idx_raw)?;
  assert!(idx.block_cnt() >= 1);

  let first_h = resolve_edge_block_handle(obj, &key, &idx, false).await?;
  let first_blk = DataBlock::decode(
    &obj
      .range_read(
        &key,
        RangeSpec {
          off: first_h.off,
          len: first_h.len,
        },
      )
      .await?,
  )?;
  assert_eq!(
    first_blk.get(exp.first.0)?,
    Some((EntryKind::Put, exp.first.1.to_vec()))
  );

  let last_h = resolve_edge_block_handle(obj, &key, &idx, true).await?;
  let last_blk = DataBlock::decode(
    &obj
      .range_read(
        &key,
        RangeSpec {
          off: last_h.off,
          len: last_h.len,
        },
      )
      .await?,
  )?;
  assert_eq!(
    last_blk.get(exp.last.0)?,
    Some((EntryKind::Put, exp.last.1.to_vec()))
  );
  Ok(())
}

#[test]
fn os5_25_compaction_streams_64mib_sst_multi_chunk_without_unary_put() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = CompactStreamInspectObj::default();
    let scope = "shard/21";
    // A 64 MiB output exceeds the in-memory chunk window and must spill into staging files.
    let staging = TempStagingDir::new("stream-64mib")?;
    let _in1 = write_raw_input_sst(&obj.inner, scope, SstId(1), 0, 512, 64 * 1024).await?;
    let _in2 = write_raw_input_sst(&obj.inner, scope, SstId(2), 512, 512, 64 * 1024).await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 50);
    plan_raw_l2_job(&store, 21, &[SstId(1), SstId(2)]).await?;

    obj.reset_counters();
    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-os5-25".into(),
        bottommost_level: 6,
        next_output_sst_id: 10,
      },
    )
    .with_staging_dir(staging.path.clone());
    let outcome = worker.run_once(110).await?;
    assert!(matches!(
      outcome,
      WorkerOutcome::Compacted {
        output_sst_id: SstId(10),
        entry_cnt: 1024,
        ..
      }
    ));

    {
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
    }
    verify_sst_range_endpoints(
      &obj.inner,
      scope,
      SstId(10),
      &SstRangeExpect {
        entry_cnt: 1024,
        first: (b"k-000000", &make_val(0, 64 * 1024)),
        last: (b"k-001023", &make_val(1023, 64 * 1024)),
      },
    )
    .await?;
    Ok(())
  }))
}

#[test]
fn os5_25_compaction_mid_stream_cancel_and_drop_leave_no_sst_remnant() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Subcase A: backend returns ObjErr::Cancelled mid-stream.
    let obj_cancel = CompactStreamInspectObj::default();
    let scope_a = "shard/22";
    let _ = write_raw_input_sst(&obj_cancel.inner, scope_a, SstId(1), 0, 24, 64 * 1024).await?;
    let store_a = CompactionsStore::new(obj_cancel.clone(), scope_a).with_manifest_fence(1, 50);
    plan_raw_l2_job(&store_a, 22, &[SstId(1)]).await?;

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
    plan_raw_l2_job(&store_b, 23, &[SstId(1)]).await?;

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

    // Subcase C: failing on EOF after all payload/footer chunks must never publish SST or job.
    let obj_eof = CompactStreamInspectObj::default();
    let scope_c = "shard/26";
    let _ = write_raw_input_sst(&obj_eof.inner, scope_c, SstId(1), 0, 24, 64 * 1024).await?;
    let store_c = CompactionsStore::new(obj_eof.clone(), scope_c).with_manifest_fence(1, 50);
    let job_c = plan_raw_l2_job(&store_c, 26, &[SstId(1)]).await?;
    obj_eof.ctrl.borrow_mut().cancel_on_eof = true;
    let mut worker_c = CompactionWorker::new(
      store_c,
      WorkerCfg {
        worker_id: "w-eof".into(),
        bottommost_level: 6,
        next_output_sst_id: 22,
      },
    );
    assert!(
      worker_c.run_once(110).await.is_err(),
      "EOF failure must reject stream publication"
    );
    assert!(matches!(
      obj_eof.inner.head(&sst_obj_key(scope_c, SstId(22))?).await,
      Err(ObjErr::NotFound)
    ));
    let fresh_store_c = CompactionsStore::new(obj_eof.clone(), scope_c);
    let state_c = fresh_store_c.load_latest().await?;
    assert!(
      !state_c
        .job_li
        .iter()
        .any(|j| j.id == job_c.id && j.state == CompactionJobState::Compacted)
    );

    // Subcase D: 3 deterministic fresh rounds verifying footer, block index, and endpoint keys.
    for round in 0..3_u32 {
      let obj_r = CompactStreamInspectObj::default();
      let scope_r = format!("shard/{}", 30 + round);
      let _ = write_raw_input_sst(&obj_r.inner, &scope_r, SstId(1), 0, 24, 64 * 1024).await?;
      let store_r =
        CompactionsStore::new(obj_r.clone(), scope_r.clone()).with_manifest_fence(1, 50);
      let planned = plan_raw_l2_job(&store_r, 30 + u64::from(round), &[SstId(1)]).await?;
      let out_id = SstId(40 + u64::from(round));
      let mut worker_r = CompactionWorker::new(
        store_r,
        WorkerCfg {
          worker_id: format!("w-r{round}").into_boxed_str(),
          bottommost_level: 6,
          next_output_sst_id: out_id.0,
        },
      );
      let outcome = worker_r.run_once(110).await?;
      assert!(matches!(
        outcome,
        WorkerOutcome::Compacted {
          output_sst_id,
          entry_cnt: 24,
          ..
        } if output_sst_id == out_id
      ));
      let reopened_store = CompactionsStore::new(obj_r.clone(), scope_r.clone());
      let reopened_state = reopened_store.load_latest().await?;
      assert!(
        reopened_state
          .job_li
          .iter()
          .any(|j| j.id == planned.id && j.state == CompactionJobState::Compacted)
      );
      verify_sst_range_endpoints(
        &obj_r.inner,
        &scope_r,
        out_id,
        &SstRangeExpect {
          entry_cnt: 24,
          first: (b"k-000000", &make_val(0, 64 * 1024)),
          last: (b"k-000023", &make_val(23, 64 * 1024)),
        },
      )
      .await?;
    }
    Ok(())
  }))
}

#[test]
fn os5_25_compaction_put_stream_stale_epoch_and_already_exists_retry() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 1. StaleEpoch propagates cleanly.
    let obj_fence = CompactStreamInspectObj::default();
    let scope_a = "shard/24";
    let _ = write_raw_input_sst(&obj_fence.inner, scope_a, SstId(1), 0, 8, 1024).await?;
    let store_a = CompactionsStore::new(obj_fence.clone(), scope_a).with_manifest_fence(1, 50);
    plan_raw_l2_job(&store_a, 24, &[SstId(1)]).await?;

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
    obj_bump.ctrl.borrow_mut().wait_for_heartbeat = Some(scope_b);
    let store_b = CompactionsStore::new(obj_bump.clone(), scope_b).with_manifest_fence(1, 50);
    let planned_job = plan_raw_l2_job(&store_b, 25, &[SstId(1)]).await?;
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
        staging_dir: None,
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
  }))
}

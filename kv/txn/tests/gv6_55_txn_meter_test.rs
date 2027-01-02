//! GV6_55 regression tests: zero unlocked `latest_version_batch` pre-read when
//! `commit_meter == None`, and concurrent same-key write meter consistency on 2PC commits.

#[path = "support/t06_env.rs"]
mod t06_env;

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  pin::Pin,
  slice::from_ref,
  task::{Context, Poll, Waker},
};
use std::{fs, rc::Rc};

use anydb_kv_txn::{CommitUsageMeter, LsmKvStore};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::{PlatDriver, spawn_local};
use hio_exec::yield_now;
use t06_env::{collect_fences, next_dir, open_store};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Default)]
struct SpyState {
  sst_range_reads_s0: usize,
  pause_wal_put_s0: bool,
  paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct MeterSpyObj {
  inner: MemObjStore,
  st: Rc<RefCell<SpyState>>,
}

impl MeterSpyObj {
  fn reset_reads(&self) {
    self.st.borrow_mut().sst_range_reads_s0 = 0;
  }

  fn sst_reads_s0(&self) -> usize {
    self.st.borrow().sst_range_reads_s0
  }

  fn arm_pause_wal_put_s0(&self) {
    let mut s = self.st.borrow_mut();
    s.pause_wal_put_s0 = true;
    s.paused = false;
    s.entered_waker = None;
    s.release_waker = None;
  }

  async fn wait_paused(&self) {
    struct WaitPaused(Rc<RefCell<SpyState>>);
    impl Future for WaitPaused {
      type Output = ();
      fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut s = self.0.borrow_mut();
        if s.paused {
          Poll::Ready(())
        } else {
          s.entered_waker = Some(cx.waker().clone());
          Poll::Pending
        }
      }
    }
    WaitPaused(Rc::clone(&self.st)).await;
  }

  fn release(&self) {
    let wk = {
      let mut s = self.st.borrow_mut();
      s.paused = false;
      s.release_waker.take()
    };
    if let Some(w) = wk {
      w.wake();
    }
  }

  fn wait_release(&self) -> impl Future<Output = ()> {
    struct WaitRelease(Rc<RefCell<SpyState>>);
    impl Future for WaitRelease {
      type Output = ();
      fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut s = self.0.borrow_mut();
        if !s.paused {
          Poll::Ready(())
        } else {
          s.release_waker = Some(cx.waker().clone());
          Poll::Pending
        }
      }
    }
    WaitRelease(Rc::clone(&self.st))
  }
}

impl ObjStreamStore for MeterSpyObj {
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

impl ObjStore for MeterSpyObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let should_pause = {
      let mut s = self.st.borrow_mut();
      if s.pause_wal_put_s0 && key.as_str().starts_with("shard/0/wal/") {
        s.pause_wal_put_s0 = false;
        s.paused = true;
        true
      } else {
        false
      }
    };
    if should_pause {
      if let Some(w) = self.st.borrow_mut().entered_waker.take() {
        w.wake();
      }
      self.wait_release().await;
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().starts_with("shard/0/sst/") {
      let mut s = self.st.borrow_mut();
      s.sst_range_reads_s0 = s.sst_range_reads_s0.saturating_add(1);
    }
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

fn find_key_on_shard(
  store: &LsmKvStore<MeterSpyObj, MockWallClock, PlatDriver>,
  target_shard: ShardId,
  prefix: &str,
) -> TestResult<Vec<u8>> {
  for i in 0..4096_u32 {
    let key = format!("{prefix}:{i:04}").into_bytes();
    if store.shard_fence(&key)?.shard == target_shard {
      return Ok(key);
    }
  }
  Err("no key mapped to target shard".into())
}

#[hio::test]
async fn gv6_55_no_preread_when_meter_unset_and_concurrent_same_key_meter_consistent() -> TestResult
{
  let dir1 = next_dir("gv6-55-no-meter");
  let obj = MeterSpyObj::default();
  let k0;
  let k1;
  {
    let seed_store = open_store(&dir1, 2, 1, obj.clone(), 60_000).await;
    let fences = collect_fences(&seed_store, 2);
    k0 = find_key_on_shard(&seed_store, ShardId(0), "t")?;
    k1 = find_key_on_shard(&seed_store, ShardId(1), "t")?;
    let _ = seed_store
      .write_batch(
        &fences,
        &[
          WriteItem {
            key: k0.clone(),
            op: WriteOp::Put(vec![b'a'; 10]),
            cond: WriteCond::None,
          },
          WriteItem {
            key: k1.clone(),
            op: WriteOp::Put(vec![b'b'; 10]),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await?;
    for sid in 0..2 {
      let eng = seed_store.shard(sid).ok_or("missing shard")?;
      while eng.flush().await?.is_some() {}
    }
  }

  // Reopen with cold cache and NO commit_meter registered.
  let dir2 = next_dir("gv6-55-no-meter-reopen");
  let store = open_store(&dir2, 2, 2, obj.clone(), 65_000).await;
  let fences: Vec<ShardFence> = collect_fences(&store, 2);
  obj.reset_reads();

  // Hold shard 0's key gate; if 2PC prepare performed an unlocked `latest_version_batch` pre-read,
  // it would read shard 0's SST before blocking on `key_gates`.
  let held_gate = store
    .key_gates()
    .acquire_key_gate_li(0, from_ref(&k0))
    .await;
  let store_c = store.clone();
  let k0_c = k0.clone();
  let k1_c = k1.clone();
  let fences_c = fences.clone();
  let wb_entered = Rc::new(Cell::new(false));
  let wb_entered_c = Rc::clone(&wb_entered);
  let wb_task = spawn_local(async move {
    wb_entered_c.set(true);
    store_c
      .write_batch(
        &fences_c,
        &[
          WriteItem {
            key: k0_c,
            op: WriteOp::Put(vec![b'c'; 20]),
            cond: WriteCond::None,
          },
          WriteItem {
            key: k1_c,
            op: WriteOp::Put(vec![b'd'; 20]),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await
  });

  // Yield so `wb_task` reaches `acquire_key_gate_li` on shard 0.
  for _ in 0..4 {
    yield_now().await;
  }
  assert!(wb_entered.get());
  assert_eq!(
    obj.sst_reads_s0(),
    0,
    "commit_meter == None must perform 0 unlocked SST pre-reads before acquiring key_gates"
  );
  drop(held_gate);
  let _ = wb_task.await??;
  assert!(
    obj.sst_reads_s0() > 0,
    "locked scan inside key_gates reads the cold SST once"
  );

  // Part 2: Enable meter and verify concurrent same-key write meter consistency.
  let meter = Rc::new(CommitUsageMeter::new());
  store.set_commit_meter(Rc::clone(&meter));

  // Pause single-shard write on shard 0 (`k0` -> 25B) inside WAL put while holding `key_gates`,
  // then launch a concurrent cross-shard 2PC write on `(k0 -> 50B, k1 -> 50B)`.
  obj.arm_pause_wal_put_s0();
  let store_b = store.clone();
  let fences_b = fences.clone();
  let k0_b = k0.clone();
  let task_b = spawn_local(async move {
    store_b
      .write_batch(
        &fences_b,
        &[WriteItem {
          key: k0_b,
          op: WriteOp::Put(vec![b'x'; 25]),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
  });
  obj.wait_paused().await;

  let store_a = store.clone();
  let fences_a = fences.clone();
  let k0_a = k0.clone();
  let k1_a = k1.clone();
  let task_a = spawn_local(async move {
    store_a
      .write_batch(
        &fences_a,
        &[
          WriteItem {
            key: k0_a,
            op: WriteOp::Put(vec![b'y'; 50]),
            cond: WriteCond::None,
          },
          WriteItem {
            key: k1_a,
            op: WriteOp::Put(vec![b'z'; 50]),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await
  });
  for _ in 0..4 {
    yield_now().await;
  }
  obj.release();

  let _ = task_b.await??;
  let a_res = task_a.await?;
  assert_eq!(a_res, Err(KvErr::KeyLocked));
  // Only task_b committed (+5B overwrite over 20B -> 0 live-row delta), no leaked delta from task_a.
  assert_eq!(meter.snapshot().data_bytes, 5);
  assert_eq!(meter.snapshot().write_rows, 0);

  // Snapshot-concurrent same-key write: tx_a begins before concurrent write bumps k0 to 35B,
  // hits Conflict inside key_gates with zero leaked delta, and retry observes prev=35B cleanly.
  let mut tx_a = store.begin(None).await?;
  let _ = store
    .write_batch(
      &fences,
      &[WriteItem {
        key: k0.clone(),
        op: WriteOp::Put(vec![b'w'; 35]),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
  assert_eq!(meter.snapshot().data_bytes, 15);
  tx_a.put(k0.clone(), vec![b'y'; 50])?;
  tx_a.put(k1.clone(), vec![b'z'; 50])?;
  assert_eq!(tx_a.commit(&fences, None).await, Err(KvErr::Conflict));
  assert_eq!(meter.snapshot().data_bytes, 15);
  assert_eq!(meter.snapshot().write_rows, 0);

  // Retry task_a: must observe locked prev=35B on k0 and 20B on k1 -> delta (+15 + +30) = +45B.
  let _ = store
    .write_batch(
      &fences,
      &[
        WriteItem {
          key: k0.clone(),
          op: WriteOp::Put(vec![b'y'; 50]),
          cond: WriteCond::None,
        },
        WriteItem {
          key: k1.clone(),
          op: WriteOp::Put(vec![b'z'; 50]),
          cond: WriteCond::None,
        },
      ],
      None,
    )
    .await?;
  assert_eq!(meter.snapshot().data_bytes, 60);
  assert_eq!(meter.snapshot().write_rows, 0);

  // Verify batched multi-shard read path + transaction staged overlay parity.
  assert_eq!(
    store
      .batch_get(&[k0.as_slice(), k1.as_slice()], None, None)
      .await?,
    vec![Some(vec![b'y'; 50]), Some(vec![b'z'; 50])]
  );
  let mut tx_overlay = store.begin(None).await?;
  tx_overlay.put(k0.clone(), b"staged".to_vec())?;
  assert_eq!(
    tx_overlay
      .batch_get(&[k0.as_slice(), k1.as_slice()], None)
      .await?,
    vec![Some(b"staged".to_vec()), Some(vec![b'z'; 50])]
  );
  tx_overlay.rollback().await?;

  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
  Ok(())
}

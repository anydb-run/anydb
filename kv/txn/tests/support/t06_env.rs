use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::LsmKvStore;
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcSource, KvStore, ShardFence};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio_cache::RegionCfg;
use hlc_clock::HlcClock;

thread_local! {
  static T06_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub fn next_dir(tag: &str) -> PathBuf {
  let seq = T06_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-txn-t06-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

#[derive(Default)]
struct PauseState {
  pause_next_wal: bool,
  paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
}

#[derive(Clone)]
pub struct PauseWalObj {
  inner: MemObjStore,
  st: Rc<RefCell<PauseState>>,
}

impl PauseWalObj {
  pub fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      st: Rc::new(RefCell::new(PauseState::default())),
    }
  }

  pub fn arm_pause_next_wal(&self) {
    let mut s = self.st.borrow_mut();
    s.pause_next_wal = true;
    s.paused = false;
    s.entered_waker = None;
    s.release_waker = None;
  }

  pub async fn wait_paused(&self) {
    struct WaitPaused(Rc<RefCell<PauseState>>);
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

  pub fn release(&self) {
    let w = {
      let mut s = self.st.borrow_mut();
      s.paused = false;
      s.release_waker.take()
    };
    if let Some(wk) = w {
      wk.wake();
    }
  }
}

impl ObjStreamStore for PauseWalObj {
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

impl ObjStore for PauseWalObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/wal/") {
      let pause = {
        let mut s = self.st.borrow_mut();
        if s.pause_next_wal {
          s.pause_next_wal = false;
          s.paused = true;
          true
        } else {
          false
        }
      };
      if pause {
        if let Some(w) = self.st.borrow_mut().entered_waker.take() {
          w.wake();
        }
        struct WaitRelease(Rc<RefCell<PauseState>>);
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
        WaitRelease(Rc::clone(&self.st)).await;
      }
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

pub async fn open_store<O: ObjStore + ObjStreamStore + Clone + 'static>(
  dir: &Path,
  shard_cnt: u64,
  epoch: u64,
  obj: O,
  base_ms: u64,
) -> LsmKvStore<O, MockWallClock, hio::PlatDriver> {
  let mut shard_li = Vec::with_capacity(shard_cnt as usize);
  let driver = hio::try_current_driver().expect("active hio driver");
  for sid in 0..shard_cnt {
    let cache_dir = dir.join(format!("cache-s{sid}-e{epoch}"));
    let disk = open_region_cache(driver.clone(), RegionCfg::new(&cache_dir, 2, 16 * 1024))
      .await
      .unwrap();
    let cache = HybridCache::new(512 * 1024, disk, obj.clone());
    let lsm = LsmEngine::open(LsmCfg::new(sid, Epoch(epoch)), obj.clone(), cache)
      .await
      .unwrap();
    shard_li.push(lsm);
  }
  let clock = HlcClock::new(MockWallClock::new(base_ms), 500).unwrap();
  LsmKvStore::new(clock, shard_li, epoch).unwrap()
}

pub fn collect_fences<O: ObjStore + ObjStreamStore, W: hlc_clock::WallClock>(
  store: &LsmKvStore<O, W, hio::PlatDriver>,
  shard_cnt: usize,
) -> Vec<ShardFence> {
  let mut out = Vec::new();
  for i in 0..1024_u32 {
    let f = store.shard_fence(format!("probe:{i}").as_bytes()).unwrap();
    if !out.iter().any(|x: &ShardFence| x.shard == f.shard) {
      out.push(f);
    }
    if out.len() == shard_cnt {
      break;
    }
  }
  out
}

pub async fn drain_all<S: CdcSource>(
  src: &S,
  mut cursor: CdcCursor,
  page_size: usize,
) -> Vec<CdcEvent> {
  let mut out = Vec::new();
  loop {
    let page = src.poll_cdc(cursor, page_size, None).await.unwrap();
    assert!(page.event_li.len() <= page_size);
    for pair in page.event_li.windows(2) {
      assert!(pair[0].cursor() < pair[1].cursor());
    }
    cursor = page.next_cursor;
    out.extend(page.event_li);
    if !page.has_more {
      break;
    }
  }
  out
}

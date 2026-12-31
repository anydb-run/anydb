use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;

#[derive(Default)]
struct PauseState {
  pause_next_wal: bool,
  paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
}

/// Object store wrapper that can pause the next WAL upload until released.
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

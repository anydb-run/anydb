use core::future::poll_fn;
use std::{cell::RefCell, rc::Rc, task::Poll};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;

#[derive(Clone, Default)]
struct DriveFault {
  hang_puts: bool,
  hang_streams: bool,
  hits: usize,
  stream_hits: usize,
}

#[derive(Clone)]
pub(super) struct BlockDrive {
  pub(super) inner: MemObjStore,
  fault: Rc<RefCell<DriveFault>>,
}

impl BlockDrive {
  pub(super) fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fault: Rc::new(RefCell::new(DriveFault::default())),
    }
  }

  pub(super) fn set_hang_puts(&self, hang: bool) {
    self.fault.borrow_mut().hang_puts = hang;
  }

  pub(super) fn set_hang_streams(&self, hang: bool) {
    self.fault.borrow_mut().hang_streams = hang;
  }

  pub(super) fn reset_faults(&self) {
    *self.fault.borrow_mut() = DriveFault::default();
  }

  pub(super) fn hits(&self) -> usize {
    self.fault.borrow().hits
  }

  pub(super) fn stream_hits(&self) -> usize {
    self.fault.borrow().stream_hits
  }
}

impl ObjStore for BlockDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let hang = {
      let mut f = self.fault.borrow_mut();
      f.hits += 1;
      f.hang_puts
    };
    if hang {
      return poll_fn(|_| Poll::<ObjResult<ObjMeta>>::Pending).await;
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

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for BlockDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let hang = {
      let mut f = self.fault.borrow_mut();
      f.stream_hits += 1;
      f.hang_streams
    };
    if hang {
      return poll_fn(|_| Poll::<ObjResult<ObjMeta>>::Pending).await;
    }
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

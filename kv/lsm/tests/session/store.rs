use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjReadSession,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio_sync::Notify;

#[derive(Clone, Default)]
pub(super) struct SessionTrackObj {
  pub(super) inner: MemObjStore,
  pub(super) gate: Option<Rc<Notify>>,
  pub(super) opened_key: Rc<Cell<*const u8>>,
  pub(super) open_session_cnt: Rc<Cell<usize>>,
  pub(super) session_range_cnt: Rc<Cell<usize>>,
  pub(super) raw_range_cnt: Rc<Cell<usize>>,
  pub(super) full_get_cnt: Rc<Cell<usize>>,
  pub(super) session_reads: Rc<RefCell<Vec<(RangeSpec, usize)>>>,
}

impl ObjStreamStore for SessionTrackObj {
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

impl ObjStore for SessionTrackObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.full_get_cnt.set(self.full_get_cnt.get() + 1);
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.raw_range_cnt.set(self.raw_range_cnt.get() + 1);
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

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.inner.prefix_empty(prefix, start_after).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self.open_session_cnt.set(self.open_session_cnt.get() + 1);
    if let Some(gate) = &self.gate {
      gate.notified().await;
    }
    self.inner.head(key).await?;
    let owned = key.clone();
    self.opened_key.set(owned.as_str().as_ptr());
    Ok(ObjReadSession::with_locator(
      owned,
      key.as_str().as_bytes().to_vec(),
    ))
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self.session_range_cnt.set(self.session_range_cnt.get() + 1);
    let Some(raw) = session.locator_bytes() else {
      return Err(ObjErr::Protocol("expected populated read session".into()));
    };
    assert_eq!(session.key().as_str().as_ptr(), self.opened_key.get());
    assert_eq!(raw, session.key().as_str().as_bytes());
    let bytes = self.inner.range_read(session.key(), range).await?;
    self.session_reads.borrow_mut().push((range, bytes.len()));
    Ok(bytes)
  }
}

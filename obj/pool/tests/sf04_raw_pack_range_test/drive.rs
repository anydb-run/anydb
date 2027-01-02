use std::{
  cell::{Cell, RefCell},
  future::pending,
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;

pub(super) type RangeLog = Rc<RefCell<Vec<(String, RangeSpec)>>>;

#[derive(Clone)]
pub(super) struct TrackDrive {
  pub(super) inner: MemObjStore,
  pub(super) get_calls: Rc<RefCell<Vec<String>>>,
  pub(super) range_calls: RangeLog,
  pub(super) range_bytes: Rc<Cell<usize>>,
  pub(super) puts: Rc<Cell<usize>>,
  pub(super) uploads: Rc<Cell<usize>>,
  pub(super) pause_upload: Rc<Cell<bool>>,
  pub(super) upload_paused: Rc<Cell<bool>>,
  pub(super) fail_reads: Rc<Cell<bool>>,
}

impl TrackDrive {
  pub(super) fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_calls: Rc::new(RefCell::new(Vec::new())),
      range_calls: Rc::new(RefCell::new(Vec::new())),
      range_bytes: Rc::default(),
      puts: Rc::default(),
      uploads: Rc::default(),
      pause_upload: Rc::default(),
      upload_paused: Rc::default(),
      fail_reads: Rc::new(Cell::new(false)),
    }
  }

  pub(super) fn clear(&self) {
    self.get_calls.borrow_mut().clear();
    self.range_calls.borrow_mut().clear();
    self.range_bytes.set(0);
  }
}

impl ObjStreamStore for TrackDrive {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.uploads.set(self.uploads.get() + 1);
    let mut received = false;
    self
      .inner
      .put_stream(init, || {
        let chunk = next_chunk();
        let pause = received && self.pause_upload.get();
        received = true;
        async move {
          if pause {
            self.upload_paused.set(true);
            pending::<()>().await;
          }
          chunk.await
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

impl ObjStore for TrackDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.puts.set(self.puts.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_calls.borrow_mut().push(key.as_str().to_owned());
    if self.fail_reads.get() {
      return Err(ObjErr::Backend("injected drive get fault".into()));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .range_calls
      .borrow_mut()
      .push((key.as_str().to_owned(), range));
    if self.fail_reads.get() {
      return Err(ObjErr::Backend("injected drive range fault".into()));
    }
    let bytes = self.inner.range_read(key, range).await?;
    self.range_bytes.set(self.range_bytes.get() + bytes.len());
    Ok(bytes)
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

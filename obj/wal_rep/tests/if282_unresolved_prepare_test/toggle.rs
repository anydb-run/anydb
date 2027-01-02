use core::future::pending;
use std::{cell::Cell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::Epoch;

#[derive(Clone)]
pub(super) struct ToggleStore {
  pub(super) inner: MemObjStore,
  pub(super) fail: Rc<Cell<bool>>,
  pub(super) meta_get_cnt: Rc<Cell<usize>>,
  pub(super) fail_once_get: Rc<Cell<Option<usize>>>,
  pub(super) fail_from_get: Rc<Cell<Option<usize>>>,
  pub(super) hang_get: Rc<Cell<bool>>,
}

impl ToggleStore {
  pub(super) fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      fail: Rc::new(Cell::new(false)),
      meta_get_cnt: Rc::new(Cell::new(0)),
      fail_once_get: Rc::new(Cell::new(None)),
      fail_from_get: Rc::new(Cell::new(None)),
      hang_get: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for ToggleStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransport("simulated peer disconnect".into()));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("m/") {
      let cnt = self.meta_get_cnt.get() + 1;
      self.meta_get_cnt.set(cnt);
      if self.hang_get.get() {
        pending::<()>().await;
      }
      if self.fail_once_get.get() == Some(cnt) {
        self.fail_once_get.set(None);
        return Err(ObjErr::RpcTransient("simulated probe timeout"));
      }
      if self.fail_from_get.get().is_some_and(|from| cnt >= from) {
        return Err(ObjErr::RpcTransient("simulated probe failure"));
      }
    }
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated rpc timeout"));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated rpc timeout"));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated rpc timeout"));
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransport("simulated peer disconnect".into()));
    }
    self.inner.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated scan timeout"));
    }
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated list timeout"));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    if self.fail.get() {
      return Err(ObjErr::RpcTransient("simulated fence timeout"));
    }
    self.inner.fence_epoch(scope, epoch).await
  }
}

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::ConditionalDeleteStore;
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;

pub type InflightTrack = (Rc<Cell<usize>>, Rc<Cell<usize>>);
pub type RangeMutate = Rc<RefCell<Option<(ObjKey, Vec<u8>)>>>;

#[derive(Clone, Default)]
pub struct SpyHooks {
  pub inflight_track: Option<InflightTrack>,
  pub corrupt_bitrot: Rc<Cell<bool>>,
  pub dirty_tail: Rc<Cell<bool>>,
  pub corrupt_first_window: Rc<Cell<bool>>,
  pub dirty_tail_after_corrupt: Rc<Cell<bool>>,
  pub range_read_cnt: Rc<Cell<usize>>,
  pub get_stream_cnt: Rc<Cell<usize>>,
  pub delete_always_conflict: Rc<Cell<bool>>,
  pub mutate_on_first_range: RangeMutate,
}

impl SpyHooks {
  fn clear_faults_on_put(&self) {
    self.corrupt_bitrot.set(false);
    self.dirty_tail.set(false);
    self.corrupt_first_window.set(false);
    self.dirty_tail_after_corrupt.set(false);
  }
}

#[derive(Clone)]
pub struct SpyMemStore {
  pub inner: MemObjStore,
  pub hooks: SpyHooks,
}

impl SpyMemStore {
  pub fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      hooks: SpyHooks::default(),
    }
  }
}

impl ObjStore for SpyMemStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let meta = self.inner.put(key, data, cond).await?;
    self.hooks.clear_faults_on_put();
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.hooks.corrupt_bitrot.get() {
      return Err(ObjErr::Corrupt {
        expected: 0x1111_2222,
        actual: 0x3333_4444,
      });
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .hooks
      .range_read_cnt
      .set(self.hooks.range_read_cnt.get() + 1);
    if let Some((cur_ref, max_ref)) = &self.hooks.inflight_track {
      let cur = cur_ref.get() + 1;
      cur_ref.set(cur);
      if cur > max_ref.get() {
        max_ref.set(cur);
      }
      hio::yield_now().await;
    }
    let res = if self.hooks.corrupt_bitrot.get() {
      Err(ObjErr::Corrupt {
        expected: 0x1111_2222,
        actual: 0x3333_4444,
      })
    } else if self.hooks.corrupt_first_window.get() && range.off == 0 {
      Err(ObjErr::Corrupt {
        expected: 0x1111_2222,
        actual: 0x5555_6666,
      })
    } else if self.hooks.dirty_tail_after_corrupt.get() && range.off > 0 {
      Ok(vec![0x99; range.len as usize])
    } else if self.hooks.dirty_tail.get() {
      Ok(vec![0xE5; range.len as usize])
    } else {
      let out = self.inner.range_read(key, range).await?;
      let mut_pair = self.hooks.mutate_on_first_range.borrow_mut().take();
      if let Some((trig_key, repl)) = mut_pair {
        self
          .inner
          .put(&trig_key, &repl, PutCond::overwrite())
          .await?;
      }
      Ok(out)
    };
    if let Some((cur_ref, _)) = &self.hooks.inflight_track {
      cur_ref.set(cur_ref.get() - 1);
    }
    res
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for SpyMemStore {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let meta = self.inner.put_stream(init, next_chunk).await?;
    self.hooks.clear_faults_on_put();
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self
      .hooks
      .get_stream_cnt
      .set(self.hooks.get_stream_cnt.get() + 1);
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ConditionalDeleteStore for SpyMemStore {
  async fn delete_if_match(&self, key: &ObjKey, expected: &ObjMeta) -> ObjResult<bool> {
    if self.hooks.delete_always_conflict.get() {
      return Ok(false);
    }
    let cur = match self.inner.head(key).await {
      Ok(m) => m,
      Err(ObjErr::NotFound) => return Ok(false),
      Err(err) => return Err(err),
    };
    if cur.version != expected.version
      || cur.epoch != expected.epoch
      || cur.etag != expected.etag
      || cur.checksum != expected.checksum
      || cur.size_byte != expected.size_byte
    {
      return Ok(false);
    }
    self.inner.delete(key).await
  }
}

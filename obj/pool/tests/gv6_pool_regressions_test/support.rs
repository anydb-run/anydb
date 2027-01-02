use core::{task::Poll, time::Duration};
use std::{
  cell::{Cell, RefCell},
  future::poll_fn,
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::Epoch;
use hio::time::sleep;

#[derive(Clone)]
pub(super) struct ControlledMeta {
  pub(super) inner: MemObjStore,
  pub(super) fail_gc_and_handoff: Rc<Cell<bool>>,
  pub(super) fail_pool_idx: Rc<Cell<bool>>,
  pub(super) fail_keylist_invalid_arg: Rc<Cell<bool>>,
  pub(super) max_keylist_chunk: Rc<Cell<usize>>,
  pub(super) scan_prefixes: Rc<RefCell<Vec<String>>>,
  pub(super) get_cnt: Rc<Cell<usize>>,
}

impl ControlledMeta {
  pub(super) fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_gc_and_handoff: Rc::new(Cell::new(false)),
      fail_pool_idx: Rc::new(Cell::new(false)),
      fail_keylist_invalid_arg: Rc::new(Cell::new(false)),
      max_keylist_chunk: Rc::new(Cell::new(0)),
      scan_prefixes: Rc::new(RefCell::new(Vec::new())),
      get_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for ControlledMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let raw = key.as_str();
    if self.fail_gc_and_handoff.get()
      && (raw.starts_with("sys/pool/gc/") || raw.starts_with("sys/pool/handoff/"))
    {
      return Err(ObjErr::Backend("injected gc/handoff meta error".into()));
    }
    if self.fail_pool_idx.get() && raw.starts_with("sys/pool/idx/") {
      return Err(ObjErr::Backend("injected pool idx meta error".into()));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get().saturating_add(1));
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
    self
      .scan_prefixes
      .borrow_mut()
      .push(req.prefix.as_ref().to_owned());
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    match req {
      ReadPageReq::Scan(scan) => {
        self
          .scan_prefixes
          .borrow_mut()
          .push(scan.prefix.as_ref().to_owned());
      }
      ReadPageReq::KeyList(keys) => {
        if keys.len() > self.max_keylist_chunk.get() {
          self.max_keylist_chunk.set(keys.len());
        }
        if self.fail_keylist_invalid_arg.get() {
          return Err(ObjErr::InvalidArg("simulated page budget exceeded".into()));
        }
      }
    }
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone)]
pub(super) struct InstrumentedDrive {
  pub(super) inner: MemObjStore,
  pub(super) get_cnt: Rc<Cell<usize>>,
  pub(super) range_cnt: Rc<Cell<usize>>,
  pub(super) put_delay_ms: Rc<Cell<u64>>,
  pub(super) get_delay_ms: Rc<Cell<u64>>,
  pub(super) inflight_puts: Rc<Cell<usize>>,
  pub(super) max_inflight_puts: Rc<Cell<usize>>,
  pub(super) gate_puts_until: Rc<Cell<usize>>,
  pub(super) corrupt_reads: Rc<Cell<bool>>,
}

impl InstrumentedDrive {
  pub(super) fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_cnt: Rc::new(Cell::new(0)),
      range_cnt: Rc::new(Cell::new(0)),
      put_delay_ms: Rc::new(Cell::new(0)),
      get_delay_ms: Rc::new(Cell::new(0)),
      inflight_puts: Rc::new(Cell::new(0)),
      max_inflight_puts: Rc::new(Cell::new(0)),
      gate_puts_until: Rc::new(Cell::new(0)),
      corrupt_reads: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for InstrumentedDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let cur = self.inflight_puts.get() + 1;
    self.inflight_puts.set(cur);
    if cur > self.max_inflight_puts.get() {
      self.max_inflight_puts.set(cur);
    }
    let gate = self.gate_puts_until.get();
    if gate > 0 {
      poll_fn(|cx| {
        if self.inflight_puts.get() >= gate {
          self.gate_puts_until.set(0);
          Poll::Ready(())
        } else {
          cx.waker().wake_by_ref();
          Poll::Pending
        }
      })
      .await;
    }
    let delay = self.put_delay_ms.get();
    if delay > 0 {
      sleep(Duration::from_millis(delay)).await;
    }
    let res = self.inner.put(key, data, cond).await;
    self
      .inflight_puts
      .set(self.inflight_puts.get().saturating_sub(1));
    res
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get().saturating_add(1));
    let delay = self.get_delay_ms.get();
    if delay > 0 {
      sleep(Duration::from_millis(delay)).await;
    }
    let mut obj = self.inner.get(key).await?;
    if self.corrupt_reads.get() && !obj.data.is_empty() {
      obj.data[0] ^= 0xff;
    }
    Ok(obj)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_cnt.set(self.range_cnt.get().saturating_add(1));
    let delay = self.get_delay_ms.get();
    if delay > 0 {
      sleep(Duration::from_millis(delay)).await;
    }
    let mut buf = self.inner.range_read(key, range).await?;
    if self.corrupt_reads.get() && !buf.is_empty() {
      buf[0] ^= 0xff;
    }
    Ok(buf)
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

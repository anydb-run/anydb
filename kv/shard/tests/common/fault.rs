//! Fault-injectable object store and pending future helpers for shard tests.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  Checksum, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::yield_now;

pub struct PendingForever;

impl Future for PendingForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

#[derive(Clone, Copy)]
enum FaultAction {
  FailOnce,
  HangForever,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuardFault {
  ReadSize,
  ReplySize,
  ReplyChecksum,
  ReplyVersion(u64),
  LostReply,
  ReadbackMissing,
  ReadbackEpoch,
  ReadbackNewOwner,
  ReadbackPayload,
  SilentDropPut,
}

pub type ClockBumpHook = Rc<RefCell<Option<(Rc<Cell<u64>>, u64)>>>;

#[derive(Clone)]
pub struct FaultObjStore {
  inner: MemObjStore,
  fence_fault: Rc<RefCell<Option<FaultAction>>>,
  put_fault: Rc<RefCell<Option<FaultAction>>>,
  pub defer_edit_reply: Rc<Cell<bool>>,
  pub guard_fault: Rc<Cell<Option<GuardFault>>>,
  pub guard_put_clock_bump: ClockBumpHook,
  after_put: Rc<Cell<Option<GuardFault>>>,
}

impl FaultObjStore {
  pub fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      fence_fault: Rc::new(RefCell::new(None)),
      put_fault: Rc::new(RefCell::new(None)),
      defer_edit_reply: Rc::new(Cell::new(false)),
      guard_fault: Rc::new(Cell::new(None)),
      guard_put_clock_bump: Rc::new(RefCell::new(None)),
      after_put: Rc::new(Cell::new(None)),
    }
  }

  pub fn arm_fence_fail_once(&self) {
    *self.fence_fault.borrow_mut() = Some(FaultAction::FailOnce);
  }

  pub fn arm_fence_hang(&self) {
    *self.fence_fault.borrow_mut() = Some(FaultAction::HangForever);
  }

  pub fn arm_put_fail_once(&self) {
    *self.put_fault.borrow_mut() = Some(FaultAction::FailOnce);
  }

  pub fn arm_put_hang(&self) {
    *self.put_fault.borrow_mut() = Some(FaultAction::HangForever);
  }

  pub fn clear_faults(&self) {
    *self.fence_fault.borrow_mut() = None;
    *self.put_fault.borrow_mut() = None;
    self.defer_edit_reply.set(false);
    self.guard_fault.set(None);
    *self.guard_put_clock_bump.borrow_mut() = None;
    self.after_put.set(None);
  }
}

impl ObjStreamStore for FaultObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let act = *self.put_fault.borrow();
    match act {
      Some(FaultAction::FailOnce) => {
        *self.put_fault.borrow_mut() = None;
        return Err(ObjErr::Backend("injected put failure".into()));
      }
      Some(FaultAction::HangForever) => {
        PendingForever.await;
      }
      None => {}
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

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let act = *self.put_fault.borrow();
    match act {
      Some(FaultAction::FailOnce) => {
        *self.put_fault.borrow_mut() = None;
        return Err(ObjErr::Backend("injected put failure".into()));
      }
      Some(FaultAction::HangForever) => {
        PendingForever.await;
      }
      None => {}
    }
    if key.as_str().ends_with("/read.guard")
      && self.guard_fault.get() == Some(GuardFault::SilentDropPut)
    {
      self.guard_fault.set(None);
      let prev_ver = match cond.match_cond {
        PutMatch::IfVersion(v) => v,
        PutMatch::IfAbsent | PutMatch::Overwrite => 0,
      };
      let epoch = cond.fence.as_ref().map_or(Epoch(1), |f| f.epoch);
      return Ok(
        ObjMeta::new(
          key.clone(),
          data.len() as u64,
          1,
          Checksum::crc32c(data),
          epoch,
          prev_ver.saturating_add(1),
        )
        .with_codec(cond.codec)
        .with_stream_class(cond.stream_class),
      );
    }
    let mut meta = self.inner.put(key, data, cond).await?;
    if key.as_str().ends_with("/read.guard") {
      if let Some((clk, delta)) = self.guard_put_clock_bump.borrow_mut().take() {
        clk.set(clk.get().saturating_add(delta));
      }
      // Only damage the acknowledgement or the readback, not the committed object.
      match self.guard_fault.take() {
        Some(GuardFault::ReplySize) => meta.size_byte += 1,
        Some(GuardFault::ReplyChecksum) => meta.checksum.value ^= 1,
        Some(GuardFault::ReplyVersion(version)) => meta.version = version,
        Some(GuardFault::LostReply) => return Err(ObjErr::Backend("lost guard reply".into())),
        Some(GuardFault::ReadSize | GuardFault::SilentDropPut) | None => {}
        fault => self.after_put.set(fault),
      }
    }
    if key.as_str().contains("/manifest.edit/") && self.defer_edit_reply.replace(false) {
      // The write is visible to a new owner, but the old flush has not completed.
      yield_now().await;
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let mut raw = self.inner.get(key).await?;
    if key.as_str().ends_with("/read.guard") {
      if self.guard_fault.get() == Some(GuardFault::ReadSize) {
        self.guard_fault.set(None);
        raw.meta.size_byte += 1;
      }
      match self.after_put.take() {
        Some(GuardFault::ReadbackMissing) => return Err(ObjErr::NotFound),
        Some(GuardFault::ReadbackEpoch) => raw.meta.epoch.0 -= 1,
        Some(GuardFault::ReadbackNewOwner) => raw.meta.epoch.0 += 1,
        Some(GuardFault::ReadbackPayload) => raw.data[12] ^= 1,
        _ => {}
      }
    }
    Ok(raw)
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
    let act = *self.fence_fault.borrow();
    match act {
      Some(FaultAction::FailOnce) => {
        *self.fence_fault.borrow_mut() = None;
        return Err(ObjErr::Backend("injected recovery fence failure".into()));
      }
      Some(FaultAction::HangForever) => {
        PendingForever.await;
      }
      None => {}
    }
    self.inner.fence_epoch(scope, epoch).await
  }
}

//! Drive and logical pool slot routing wrappers for `ObjRpcHandler`.

use std::{cell::RefCell, future::Future, rc::Rc, time::Duration};

use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjReadSession,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio_rpc::{DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL, IdemTable};

#[derive(Clone)]
pub(crate) struct DriveSlot<S> {
  pub(crate) store: S,
  pub(crate) idem: IdemTable,
  pub(crate) vol_uuid: [u8; 16],
}

/// Shared single-core handle publishing the logical pool target after cold-start validation (`IF184`).
#[derive(Clone)]
pub struct PoolSlotHandle<P> {
  pub(crate) slot: Rc<RefCell<Option<DriveSlot<P>>>>,
  idem_cap: usize,
  idem_ttl: Duration,
}

impl<P> PoolSlotHandle<P> {
  /// Creates an initially unready pool handle with default idempotency table limits.
  #[must_use]
  pub fn new() -> Self {
    Self::with_idem_cfg(DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL)
  }

  /// Creates an initially unready pool handle with explicit idempotency capacity and TTL.
  #[must_use]
  pub fn with_idem_cfg(idem_cap: usize, idem_ttl: Duration) -> Self {
    Self {
      slot: Rc::new(RefCell::new(None)),
      idem_cap,
      idem_ttl,
    }
  }

  /// Publishes `store` as the ready logical pool target for `POOL_DRIVE_ID`.
  pub fn set_pool(&self, store: P) {
    *self.slot.borrow_mut() = Some(DriveSlot {
      store,
      idem: IdemTable::new(self.idem_cap, self.idem_ttl),
      vol_uuid: [0; 16],
    });
  }

  /// Clears the logical pool target back to unready.
  pub fn clear(&self) {
    *self.slot.borrow_mut() = None;
  }

  /// Returns `true` when the logical pool target has been published.
  #[must_use]
  pub fn is_ready(&self) -> bool {
    self.slot.borrow().is_some()
  }
}

impl<P> Default for PoolSlotHandle<P> {
  fn default() -> Self {
    Self::new()
  }
}

#[derive(Clone)]
pub(crate) enum SlotStore<S, P> {
  Drive(S),
  Pool(P),
}

pub(crate) type ResolvedSlot<S, P> = (SlotStore<S, P>, IdemTable);

impl<S: ObjStore, P: ObjStore> ObjStore for SlotStore<S, P> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self {
      Self::Drive(s) => s.put(key, data, cond).await,
      Self::Pool(p) => p.put(key, data, cond).await,
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self {
      Self::Drive(s) => s.get(key).await,
      Self::Pool(p) => p.get(key).await,
    }
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self {
      Self::Drive(s) => s.range_read(key, range).await,
      Self::Pool(p) => p.range_read(key, range).await,
    }
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self {
      Self::Drive(s) => s.head(key).await,
      Self::Pool(p) => p.head(key).await,
    }
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self {
      Self::Drive(s) => s.delete(key, cond).await,
      Self::Pool(p) => p.delete(key, cond).await,
    }
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    match self {
      Self::Drive(s) => s.open_read_session(key).await,
      Self::Pool(p) => p.open_read_session(key).await,
    }
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    match self {
      Self::Drive(s) => s.range_read_with_session(session, range).await,
      Self::Pool(p) => p.range_read_with_session(session, range).await,
    }
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self {
      Self::Drive(s) => s.list_page(req).await,
      Self::Pool(p) => p.list_page(req).await,
    }
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self {
      Self::Drive(s) => s.fence_epoch(scope, epoch).await,
      Self::Pool(p) => p.fence_epoch(scope, epoch).await,
    }
  }
}

impl<S: ObjStreamStore, P: ObjStreamStore> ObjStreamStore for SlotStore<S, P> {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    match self {
      Self::Drive(s) => s.put_stream(init, next_chunk).await,
      Self::Pool(p) => p.put_stream(init, next_chunk).await,
    }
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    match self {
      Self::Drive(s) => s.get_stream(req, on_chunk).await,
      Self::Pool(p) => p.get_stream(req, on_chunk).await,
    }
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe> {
    match self {
      Self::Drive(s) => s.probe_direct_transfer(key, range).await,
      Self::Pool(p) => p.probe_direct_transfer(key, range).await,
    }
  }
}

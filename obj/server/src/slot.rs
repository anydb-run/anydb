//! Drive and logical pool slot routing wrappers for `ObjRpcHandler`.

use std::{cell::RefCell, future::Future, rc::Rc, time::Duration};

use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListCursor, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta,
  ObjReadSession, ObjResult, ObjStorageStats, ObjStore, ObjStreamStore, PackSealResult,
  PackWriteItem, PackedNeedleRef, PinnedClone, PinnedSource, PutCond, RangeSpec, ReadPage,
  ReadPageReq, StreamGetReq, StreamPutInit,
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

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    match self {
      Self::Drive(s) => s.read_page(req).await,
      Self::Pool(p) => p.read_page(req).await,
    }
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    match self {
      Self::Drive(s) => s.prefix_empty(prefix, start_after).await,
      Self::Pool(p) => p.prefix_empty(prefix, start_after).await,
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

  async fn put_packed_batch(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> ObjResult<PackSealResult> {
    match self {
      Self::Drive(s) => s.put_packed_batch(pack_key, pack_id, items, cond).await,
      Self::Pool(p) => p.put_packed_batch(pack_key, pack_id, items, cond).await,
    }
  }

  async fn get_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    match self {
      Self::Drive(s) => s.get_packed_needle_at(pack_key, needle).await,
      Self::Pool(p) => p.get_packed_needle_at(pack_key, needle).await,
    }
  }

  async fn range_read_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    match self {
      Self::Drive(s) => s.range_read_packed_needle_at(pack_key, needle, range).await,
      Self::Pool(p) => p.range_read_packed_needle_at(pack_key, needle, range).await,
    }
  }

  async fn compact_packed_volume(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    match self {
      Self::Drive(s) => {
        s.compact_packed_volume(old_pack_key, new_pack_key, new_pack_id, live_blob_ids, cond)
          .await
      }
      Self::Pool(p) => {
        p.compact_packed_volume(old_pack_key, new_pack_key, new_pack_id, live_blob_ids, cond)
          .await
      }
    }
  }

  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    match self {
      Self::Drive(s) => s.record_pack_stat_delta(total_delta, live_delta),
      Self::Pool(p) => p.record_pack_stat_delta(total_delta, live_delta),
    }
  }

  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    match self {
      Self::Drive(s) => s.record_blob_ref_delta(logical_delta, unique_delta),
      Self::Pool(p) => p.record_blob_ref_delta(logical_delta, unique_delta),
    }
  }

  async fn flush_stat_deltas(&self) {
    match self {
      Self::Drive(s) => s.flush_stat_deltas().await,
      Self::Pool(p) => p.flush_stat_deltas().await,
    }
  }

  async fn delete_empty_pack(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self {
      Self::Drive(s) => s.delete_empty_pack(key, cond).await,
      Self::Pool(p) => p.delete_empty_pack(key, cond).await,
    }
  }

  fn storage_stats(&self) -> ObjStorageStats {
    match self {
      Self::Drive(s) => s.storage_stats(),
      Self::Pool(p) => p.storage_stats(),
    }
  }

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    match self {
      Self::Drive(s) => s.max_stream_obj_bytes(),
      Self::Pool(p) => p.max_stream_obj_bytes(),
    }
  }
}

#[derive(Clone, Debug)]
pub(crate) enum SlotPinnedFile<A, B> {
  Drive(A),
  Pool(B),
}

impl<A: PinnedSource, B: PinnedSource<Duplicate = A::Duplicate>> PinnedSource
  for SlotPinnedFile<A, B>
{
  type Duplicate = A::Duplicate;

  #[inline]
  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    match self {
      Self::Drive(file) => file.clone_pinned(),
      Self::Pool(file) => file.clone_pinned(),
    }
  }
}

impl<S: ObjStreamStore, P: ObjStreamStore> ObjStreamStore for SlotStore<S, P>
where
  P::PinnedFile: PinnedSource<Duplicate = <S::PinnedFile as PinnedSource>::Duplicate>,
{
  type PinnedFile = SlotPinnedFile<S::PinnedFile, P::PinnedFile>;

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
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    match self {
      Self::Drive(s) => s
        .probe_direct_transfer(key, range)
        .await
        .map(|probe| probe.map_pinned(SlotPinnedFile::Drive)),
      Self::Pool(p) => p
        .probe_direct_transfer(key, range)
        .await
        .map(|probe| probe.map_pinned(SlotPinnedFile::Pool)),
    }
  }
}

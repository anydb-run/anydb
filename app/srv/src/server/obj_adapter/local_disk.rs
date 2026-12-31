//! Cancellation-safe `!Send` wrapper around one per-core [`DiskObjStore`].

use core::future::Future;
use std::rc::Rc;

use anydb_obj_disk::DiskObjStore;
use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjReadSession, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq,
  StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio_chan::mpmc;
use hio_exec::spawn_local;

/// Shared `!Send` wrapper around one per-core [`DiskObjStore`].
#[derive(Clone)]
pub struct LocalDiskObj {
  disk: Rc<DiskObjStore>,
}

impl LocalDiskObj {
  /// Wraps a per-core `DiskObjStore` with cancellation-safe mutation shielding.
  #[must_use]
  pub fn new(disk: DiskObjStore) -> Self {
    let disk = Rc::new(disk);
    // Safe outside an `hio` executor: both helpers return `false` when no runtime is entered,
    // and `DiskObjStore::drop` stops both background tasks cleanly.
    let _ = disk.enable_bg_compactor();
    let _ = disk.enable_bg_reclaimer();
    Self { disk }
  }

  /// Returns the bound volume UUID of the underlying disk store.
  #[must_use]
  pub fn vol_uuid(&self) -> [u8; 16] {
    self.disk.vol_uuid()
  }

  pub(in crate::server) fn formatted_here(&self) -> bool {
    self.disk.formatted_here()
  }

  async fn run_shielded_mut<T: Send + 'static, F, Fut>(&self, op: F) -> ObjResult<T>
  where
    F: FnOnce(Rc<DiskObjStore>) -> Fut + 'static,
    Fut: Future<Output = ObjResult<T>> + 'static,
  {
    let disk = Rc::clone(&self.disk);
    let (tx, rx) = mpmc::one_async::<ObjResult<T>>();
    // Shield DiskObjStore mutations from caller cancellation without holding an outer mutex
    // across `fdatasync`, so concurrent callers coalesce into `DiskObjStore::put_sync_group`
    // while `DiskObjStore` serializes `Buffered` and `put_stream` internally via `catalog_gate`.
    let _handle = spawn_local(async move {
      if tx.is_closed() {
        return;
      }
      let res = op(disk).await;
      let _ = tx.try_send(res);
    });
    rx.recv()
      .await
      .unwrap_or_else(|_| Err(ObjErr::Backend("local disk mutation task dropped".into())))
  }
}

impl ObjStore for LocalDiskObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let key = key.clone();
    let owned = data.to_vec();
    self
      .run_shielded_mut(move |disk| async move { disk.put(&key, &owned, cond).await })
      .await
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.disk.get(key).await
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.disk.range_read(key, range).await
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.disk.head(key).await
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let key = key.clone();
    self
      .run_shielded_mut(move |disk| async move { disk.delete(&key, cond).await })
      .await
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self.disk.open_read_session(key).await
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self.disk.range_read_with_session(session, range).await
  }
  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.disk.read_page(req).await
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.disk.list_page(req).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let scope = scope.to_owned();
    self
      .run_shielded_mut(move |disk| async move { disk.fence_epoch(&scope, epoch).await })
      .await
  }
  fn cluster_identity(&self) -> Option<[u8; 16]> {
    let uuid = self.vol_uuid();
    (uuid != [0; 16]).then_some(uuid)
  }
  fn max_stream_obj_bytes(&self) -> Option<u64> {
    self.disk.max_stream_obj_bytes()
  }
}

impl ObjStreamStore for LocalDiskObj {
  type PinnedFile = <DiskObjStore as ObjStreamStore>::PinnedFile;

  /// Delegates directly to `DiskObjStore::put_stream` rather than `run_shielded_mut` because
  /// `next_chunk` borrows non-`'static` caller state. Cancellation safety is maintained inside
  /// `DiskObjStore::put_stream` via its internal staging and WAL append dirty-tail guards.
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.disk.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.disk.get_stream(req, on_chunk).await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    self.disk.probe_direct_transfer(key, range).await
  }
}

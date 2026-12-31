//! Unified per-core `!Send` `ObjStore` adapter across local disk, EC pool, and peer RPC (`P02` + `IF131`).

#[cfg(feature = "role-obj")]
mod local_disk;
#[cfg(feature = "role-obj")]
mod node_drive;

use core::future::Future;
#[cfg(feature = "role-obj")]
use core::time::Duration;
use std::rc::Rc;

#[cfg(feature = "role-obj")]
use anydb_obj_heal::{ForegroundIoGuard, SharedIoBudget};
#[cfg(feature = "role-obj")]
use anydb_obj_pool::PoolCluster;
use anydb_obj_server::PeerObjClient;
#[cfg(feature = "quic-mtls")]
use anydb_obj_server::RemoteOnly;
#[cfg(feature = "role-obj")]
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
#[cfg(not(feature = "role-obj"))]
use anydb_spi_obj::UnsupportedPinned;
use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListCursor, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta,
  ObjReadSession, ObjResult, ObjStorageStats, ObjStore, ObjStreamStore, PackSealResult,
  PackWriteItem, PackedNeedleRef, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
#[cfg(feature = "role-obj")]
use anydb_spi_obj::{ReadPage, ReadPageReq};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
#[cfg(feature = "role-obj")]
pub use local_disk::LocalDiskObj;
#[cfg(feature = "role-obj")]
pub use node_drive::NodeObjDrive;

#[cfg(feature = "role-obj")]
use super::node_obj::{enter_foreground_io, read_io_cost, write_io_cost};

/// Estimates the bounded streaming window size used for foreground admission cost.
#[cfg(feature = "role-obj")]
fn stream_window_byte(chunk_byte: usize, max_inflight: usize) -> u64 {
  (chunk_byte as u64).saturating_mul(max_inflight as u64)
}

/// Metadata catalog backend backing [`PoolCluster`] (`IF195`).
#[cfg(feature = "role-obj")]
#[derive(Clone)]
pub enum NodePoolMetaStore {
  /// Single-host primary disk metadata catalog.
  Single(LocalDiskObj),
  /// Multi-host quorum-replicated metadata catalog across cross-host drives.
  Replicated(Rc<WalRepStore<NodeObjDrive>>),
}

#[cfg(feature = "role-obj")]
impl NodePoolMetaStore {
  /// Uses only the physical replicas verified by the EC layout resolver.
  pub(super) fn replicated(
    replicas: Vec<ReplicaNode<NodeObjDrive>>,
    writer_id: u64,
  ) -> ObjResult<Self> {
    let wal = WalRepStore::with_writer_id(replicas, writer_id)?
      .with_resolve_budget(Duration::from_millis(1_500));
    Ok(Self::Replicated(Rc::new(wal)))
  }

  /// Best-effort bounded fan-out of the latest committed state for `key` across all online replicas.
  pub(super) async fn sync_committed_all(&self, key: &ObjKey) -> ObjResult<()> {
    match self {
      Self::Single(_) => Ok(()),
      Self::Replicated(w) => w.sync_committed_all(key).await,
    }
  }
}

#[cfg(feature = "role-obj")]
impl ObjStore for NodePoolMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self {
      Self::Single(s) => s.put(key, data, cond).await,
      Self::Replicated(w) => w.put(key, data, cond).await,
    }
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self {
      Self::Single(s) => s.get(key).await,
      Self::Replicated(w) => w.get(key).await,
    }
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self {
      Self::Single(s) => s.range_read(key, range).await,
      Self::Replicated(w) => w.range_read(key, range).await,
    }
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self {
      Self::Single(s) => s.head(key).await,
      Self::Replicated(w) => w.head(key).await,
    }
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self {
      Self::Single(s) => s.delete(key, cond).await,
      Self::Replicated(w) => w.delete(key, cond).await,
    }
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    match self {
      Self::Single(s) => s.open_read_session(key).await,
      Self::Replicated(w) => w.open_read_session(key).await,
    }
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    match self {
      Self::Single(s) => s.range_read_with_session(session, range).await,
      Self::Replicated(w) => w.range_read_with_session(session, range).await,
    }
  }
  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    match self {
      Self::Single(s) => s.read_page(req).await,
      Self::Replicated(w) => w.read_page(req).await,
    }
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self {
      Self::Single(s) => s.list_page(req).await,
      Self::Replicated(w) => w.list_page(req).await,
    }
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self {
      Self::Single(s) => s.fence_epoch(scope, epoch).await,
      Self::Replicated(w) => w.fence_epoch(scope, epoch).await,
    }
  }
  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    match self {
      Self::Single(s) => s.record_pack_stat_delta(total_delta, live_delta),
      Self::Replicated(w) => w.record_pack_stat_delta(total_delta, live_delta),
    }
  }
  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    match self {
      Self::Single(s) => s.record_blob_ref_delta(logical_delta, unique_delta),
      Self::Replicated(w) => w.record_blob_ref_delta(logical_delta, unique_delta),
    }
  }
  async fn flush_stat_deltas(&self) {
    match self {
      Self::Single(s) => s.flush_stat_deltas().await,
      Self::Replicated(w) => w.flush_stat_deltas().await,
    }
  }
  fn storage_stats(&self) -> ObjStorageStats {
    match self {
      Self::Single(s) => s.storage_stats(),
      Self::Replicated(w) => w.storage_stats(),
    }
  }
}

/// Non-recursive server-side business target (`Local` or `Pool`) exposed via `POOL_DRIVE_ID` (`IF131`).
#[cfg(feature = "role-obj")]
#[derive(Clone)]
pub enum LocalObjTarget {
  /// Local NVMe `DiskObjStore` with its optional foreground I/O budget handle.
  Local(LocalDiskObj, Option<SharedIoBudget>),
  /// Erasure-coded `PoolCluster` with its optional foreground I/O budget handle.
  Pool(
    PoolCluster<NodeObjDrive, NodePoolMetaStore>,
    Option<SharedIoBudget>,
  ),
}

#[cfg(feature = "role-obj")]
impl LocalObjTarget {
  fn enter_foreground(&self, cost: u64) -> Option<ForegroundIoGuard> {
    match self {
      Self::Local(_, budget) | Self::Pool(_, budget) => enter_foreground_io(budget.as_ref(), cost),
    }
  }
}

#[cfg(feature = "role-obj")]
impl ObjStore for LocalObjTarget {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let _fg = self.enter_foreground(write_io_cost(data.len() as u64));
    match self {
      Self::Local(store, _) => store.put(key, data, cond).await,
      Self::Pool(pool, _) => pool.put(key, data, cond).await,
    }
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let _fg = self.enter_foreground(read_io_cost(0));
    match self {
      Self::Local(store, _) => store.get(key).await,
      Self::Pool(pool, _) => pool.get(key).await,
    }
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let _fg = self.enter_foreground(read_io_cost(range.len as u64));
    match self {
      Self::Local(store, _) => store.range_read(key, range).await,
      Self::Pool(pool, _) => pool.range_read(key, range).await,
    }
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    let _fg = self.enter_foreground(read_io_cost(0));
    match self {
      Self::Local(store, _) => store.head(key).await,
      Self::Pool(pool, _) => pool.head(key).await,
    }
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let _fg = self.enter_foreground(write_io_cost(0));
    match self {
      Self::Local(store, _) => store.delete(key, cond).await,
      Self::Pool(pool, _) => pool.delete(key, cond).await,
    }
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    let _fg = self.enter_foreground(read_io_cost(0));
    match self {
      Self::Local(store, _) => store.open_read_session(key).await,
      Self::Pool(pool, _) => pool.open_read_session(key).await,
    }
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let _fg = self.enter_foreground(read_io_cost(range.len as u64));
    match self {
      Self::Local(store, _) => store.range_read_with_session(session, range).await,
      Self::Pool(pool, _) => pool.range_read_with_session(session, range).await,
    }
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    let _fg = self.enter_foreground(read_io_cost(0));
    match self {
      Self::Local(store, _) => store.list_page(req).await,
      Self::Pool(pool, _) => pool.list_page(req).await,
    }
  }
  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    let _fg = self.enter_foreground(read_io_cost(0));
    match self {
      Self::Local(store, _) => store.prefix_empty(prefix, start_after).await,
      Self::Pool(pool, _) => pool.prefix_empty(prefix, start_after).await,
    }
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let _fg = self.enter_foreground(write_io_cost(0));
    match self {
      Self::Local(store, _) => store.fence_epoch(scope, epoch).await,
      Self::Pool(pool, _) => ObjStore::fence_epoch(pool, scope, epoch).await,
    }
  }
  fn cluster_identity(&self) -> Option<[u8; 16]> {
    match self {
      Self::Local(store, _) => store.cluster_identity(),
      Self::Pool(pool, _) => pool.cluster_identity(),
    }
  }
  async fn put_packed_batch(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> ObjResult<PackSealResult> {
    let total_bytes = items
      .iter()
      .fold(0_u64, |acc, it| acc.saturating_add(it.data.len() as u64));
    let _fg = self.enter_foreground(write_io_cost(total_bytes));
    match self {
      Self::Local(store, _) => store.put_packed_batch(pack_key, pack_id, items, cond).await,
      Self::Pool(pool, _) => pool.put_packed_batch(pack_key, pack_id, items, cond).await,
    }
  }
  async fn get_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    let _fg = self.enter_foreground(read_io_cost(u64::from(needle.len)));
    match self {
      Self::Local(store, _) => store.get_packed_needle_at(pack_key, needle).await,
      Self::Pool(pool, _) => pool.get_packed_needle_at(pack_key, needle).await,
    }
  }
  async fn range_read_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let _fg = self.enter_foreground(read_io_cost(range.len as u64));
    match self {
      Self::Local(store, _) => {
        store
          .range_read_packed_needle_at(pack_key, needle, range)
          .await
      }
      Self::Pool(pool, _) => {
        pool
          .range_read_packed_needle_at(pack_key, needle, range)
          .await
      }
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
    let _fg = self.enter_foreground(write_io_cost(0));
    match self {
      Self::Local(store, _) => {
        store
          .compact_packed_volume(old_pack_key, new_pack_key, new_pack_id, live_blob_ids, cond)
          .await
      }
      Self::Pool(pool, _) => {
        ObjStore::compact_packed_volume(
          pool,
          old_pack_key,
          new_pack_key,
          new_pack_id,
          live_blob_ids,
          cond,
        )
        .await
      }
    }
  }
  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    match self {
      Self::Local(store, _) => store.record_pack_stat_delta(total_delta, live_delta),
      Self::Pool(pool, _) => ObjStore::record_pack_stat_delta(pool, total_delta, live_delta),
    }
  }
  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    match self {
      Self::Local(store, _) => store.record_blob_ref_delta(logical_delta, unique_delta),
      Self::Pool(pool, _) => ObjStore::record_blob_ref_delta(pool, logical_delta, unique_delta),
    }
  }
  async fn flush_stat_deltas(&self) {
    match self {
      Self::Local(store, _) => store.flush_stat_deltas().await,
      Self::Pool(pool, _) => ObjStore::flush_stat_deltas(pool).await,
    }
  }
  async fn delete_empty_pack(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let _fg = self.enter_foreground(write_io_cost(0));
    match self {
      Self::Local(store, _) => store.delete_empty_pack(key, cond).await,
      Self::Pool(pool, _) => ObjStore::delete_empty_pack(pool, key, cond).await,
    }
  }
  fn storage_stats(&self) -> ObjStorageStats {
    match self {
      Self::Local(store, _) => store.storage_stats(),
      Self::Pool(pool, _) => ObjStore::storage_stats(pool),
    }
  }
}

#[cfg(feature = "role-obj")]
impl ObjStreamStore for LocalObjTarget {
  type PinnedFile = <LocalDiskObj as ObjStreamStore>::PinnedFile;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let _fg = self.enter_foreground(write_io_cost(stream_window_byte(
      init.chunk_byte,
      init.max_inflight,
    )));
    match self {
      Self::Local(store, _) => store.put_stream(init, next_chunk).await,
      Self::Pool(pool, _) => pool.put_stream(init, next_chunk).await,
    }
  }
  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let _fg = self.enter_foreground(read_io_cost(stream_window_byte(
      req.chunk_byte,
      req.max_inflight,
    )));
    match self {
      Self::Local(store, _) => store.get_stream(req, on_chunk).await,
      Self::Pool(pool, _) => pool.get_stream(req, on_chunk).await,
    }
  }
  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    let _fg = self.enter_foreground(read_io_cost(0));
    match self {
      Self::Local(store, _) => store.probe_direct_transfer(key, range).await,
      Self::Pool(pool, _) => pool.probe_direct_transfer_drive(key, range).await,
    }
  }
}

/// Static `!Send` per-core object backend switching between local disk, EC pool, and peer RPC.
#[derive(Clone)]
pub enum NodeObjStore {
  /// Local NVMe `DiskObjStore`.
  #[cfg(feature = "role-obj")]
  Local(LocalDiskObj, Option<SharedIoBudget>),
  /// Erasure-coded `PoolCluster` over local and/or remote interleaved drives (`IF131`).
  #[cfg(feature = "role-obj")]
  Pool(
    PoolCluster<NodeObjDrive, NodePoolMetaStore>,
    Option<SharedIoBudget>,
  ),
  /// Remote peer `PeerObjClient` (zero local disks opened).
  Remote(Rc<PeerObjClient<PlatDriver>>),
  /// Remote peer `PeerObjClient` over mixed plaintext/mTLS `PeerRpcConn`.
  #[cfg(feature = "quic-mtls")]
  RemotePeer(Rc<PeerObjClient<PlatDriver, RemoteOnly, PeerRpcConn<PlatDriver>>>),
}

#[cfg(feature = "role-obj")]
impl NodeObjStore {
  fn enter_foreground(&self, cost: u64) -> Option<ForegroundIoGuard> {
    match self {
      Self::Local(_, budget) | Self::Pool(_, budget) => enter_foreground_io(budget.as_ref(), cost),
      Self::Remote(_) => None,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(_) => None,
    }
  }
}

macro_rules! dispatch_node_obj {
  ($self:expr, |$s:ident| $local:expr, |$p:ident| $pool:expr, |$c:ident| $remote:expr) => {
    match $self {
      #[cfg(feature = "role-obj")]
      Self::Local($s, _) => $local,
      #[cfg(feature = "role-obj")]
      Self::Pool($p, _) => $pool,
      Self::Remote($c) => $remote,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer($c) => $remote,
    }
  };
}

impl NodeObjStore {
  /// Returns the stable local cluster identity derived from the backing volume or pool layout.
  pub fn stable_cluster_identity(&self) -> Option<[u8; 16]> {
    ObjStore::cluster_identity(self)
  }
}

impl ObjStore for NodeObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(write_io_cost(data.len() as u64));
    dispatch_node_obj!(
      self,
      |s| s.put(key, data, cond).await,
      |p| p.put(key, data, cond).await,
      |c| c.put(key, data, cond).await
    )
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(0));
    dispatch_node_obj!(self, |s| s.get(key).await, |p| p.get(key).await, |c| c
      .get(key)
      .await)
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(range.len as u64));
    dispatch_node_obj!(
      self,
      |s| s.range_read(key, range).await,
      |p| p.range_read(key, range).await,
      |c| c.range_read(key, range).await
    )
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(0));
    dispatch_node_obj!(self, |s| s.head(key).await, |p| p.head(key).await, |c| c
      .head(key)
      .await)
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(write_io_cost(0));
    dispatch_node_obj!(
      self,
      |s| s.delete(key, cond).await,
      |p| p.delete(key, cond).await,
      |c| c.delete(key, cond).await
    )
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(0));
    dispatch_node_obj!(
      self,
      |s| s.open_read_session(key).await,
      |p| p.open_read_session(key).await,
      |c| c.open_read_session(key).await
    )
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(range.len as u64));
    dispatch_node_obj!(
      self,
      |s| s.range_read_with_session(session, range).await,
      |p| p.range_read_with_session(session, range).await,
      |c| c.range_read_with_session(session, range).await
    )
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(0));
    dispatch_node_obj!(
      self,
      |s| s.list_page(req).await,
      |p| p.list_page(req).await,
      |c| c.list_page(req).await
    )
  }
  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(0));
    dispatch_node_obj!(
      self,
      |s| s.prefix_empty(prefix, start_after).await,
      |p| p.prefix_empty(prefix, start_after).await,
      |c| c.prefix_empty(prefix, start_after).await
    )
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(write_io_cost(0));
    dispatch_node_obj!(
      self,
      |s| s.fence_epoch(scope, epoch).await,
      |p| ObjStore::fence_epoch(p, scope, epoch).await,
      |c| c.fence_epoch(scope, epoch).await
    )
  }
  fn cluster_identity(&self) -> Option<[u8; 16]> {
    match self {
      #[cfg(feature = "role-obj")]
      Self::Local(store, _) => store.cluster_identity(),
      #[cfg(feature = "role-obj")]
      Self::Pool(pool, _) => pool.cluster_identity(),
      Self::Remote(_) => None,
      #[cfg(feature = "quic-mtls")]
      Self::RemotePeer(_) => None,
    }
  }
  async fn put_packed_batch(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> ObjResult<PackSealResult> {
    #[cfg(feature = "role-obj")]
    let _fg = {
      let total_bytes = items
        .iter()
        .fold(0_u64, |acc, it| acc.saturating_add(it.data.len() as u64));
      self.enter_foreground(write_io_cost(total_bytes))
    };
    dispatch_node_obj!(
      self,
      |s| s.put_packed_batch(pack_key, pack_id, items, cond).await,
      |p| p.put_packed_batch(pack_key, pack_id, items, cond).await,
      |c| c.put_packed_batch(pack_key, pack_id, items, cond).await
    )
  }
  async fn get_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(u64::from(needle.len)));
    dispatch_node_obj!(
      self,
      |s| s.get_packed_needle_at(pack_key, needle).await,
      |p| p.get_packed_needle_at(pack_key, needle).await,
      |c| c.get_packed_needle_at(pack_key, needle).await
    )
  }
  async fn range_read_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(range.len as u64));
    dispatch_node_obj!(
      self,
      |s| s.range_read_packed_needle_at(pack_key, needle, range).await,
      |p| p.range_read_packed_needle_at(pack_key, needle, range).await,
      |c| c.range_read_packed_needle_at(pack_key, needle, range).await
    )
  }
  async fn compact_packed_volume(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(write_io_cost(0));
    dispatch_node_obj!(
      self,
      |s| s
        .compact_packed_volume(old_pack_key, new_pack_key, new_pack_id, live_blob_ids, cond)
        .await,
      |p| ObjStore::compact_packed_volume(
        p,
        old_pack_key,
        new_pack_key,
        new_pack_id,
        live_blob_ids,
        cond,
      )
      .await,
      |c| c
        .compact_packed_volume(old_pack_key, new_pack_key, new_pack_id, live_blob_ids, cond)
        .await
    )
  }
  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    dispatch_node_obj!(
      self,
      |s| s.record_pack_stat_delta(total_delta, live_delta),
      |p| ObjStore::record_pack_stat_delta(p, total_delta, live_delta),
      |c| c.record_pack_stat_delta(total_delta, live_delta)
    );
  }
  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    dispatch_node_obj!(
      self,
      |s| s.record_blob_ref_delta(logical_delta, unique_delta),
      |p| ObjStore::record_blob_ref_delta(p, logical_delta, unique_delta),
      |c| c.record_blob_ref_delta(logical_delta, unique_delta)
    );
  }
  async fn flush_stat_deltas(&self) {
    dispatch_node_obj!(
      self,
      |s| s.flush_stat_deltas().await,
      |p| ObjStore::flush_stat_deltas(p).await,
      |c| c.flush_stat_deltas().await
    );
  }
  async fn delete_empty_pack(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(write_io_cost(0));
    dispatch_node_obj!(
      self,
      |s| s.delete_empty_pack(key, cond).await,
      |p| ObjStore::delete_empty_pack(p, key, cond).await,
      |c| c.delete_empty_pack(key, cond).await
    )
  }
  fn storage_stats(&self) -> ObjStorageStats {
    dispatch_node_obj!(
      self,
      |s| s.storage_stats(),
      |p| ObjStore::storage_stats(p),
      |c| c.storage_stats()
    )
  }
}

impl ObjStreamStore for NodeObjStore {
  #[cfg(feature = "role-obj")]
  type PinnedFile = <LocalDiskObj as ObjStreamStore>::PinnedFile;
  #[cfg(not(feature = "role-obj"))]
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(write_io_cost(stream_window_byte(
      init.chunk_byte,
      init.max_inflight,
    )));
    dispatch_node_obj!(
      self,
      |s| s.put_stream(init, next_chunk).await,
      |p| p.put_stream(init, next_chunk).await,
      |c| c.put_stream(init, next_chunk).await
    )
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(stream_window_byte(
      req.chunk_byte,
      req.max_inflight,
    )));
    dispatch_node_obj!(
      self,
      |s| s.get_stream(req, on_chunk).await,
      |p| p.get_stream(req, on_chunk).await,
      |c| c.get_stream(req, on_chunk).await
    )
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    #[cfg(feature = "role-obj")]
    let _fg = self.enter_foreground(read_io_cost(0));
    dispatch_node_obj!(
      self,
      |s| s.probe_direct_transfer(key, range).await,
      |p| p.probe_direct_transfer_drive(key, range).await,
      |c| c
        .probe_direct_transfer(key, range)
        .await
        .map(|probe| probe.retype_stream::<Self::PinnedFile>())
    )
  }
}

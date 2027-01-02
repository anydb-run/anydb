//! Metadata catalog and statically typed pinned file handle for [`super::NodeObjStore`].

use core::time::Duration;
use std::rc::Rc;

use anydb_obj_pool::ExtentPinGuard;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  DeleteCond, GuardedPinnedSource, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjReadSession,
  ObjResult, ObjStorageStats, ObjStore, ObjStreamStore, PinnedClone, PinnedSource, PutCond,
  RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::Epoch;

use super::{local_disk::LocalDiskObj, node_drive::NodeObjDrive};

type LocalPinned = <LocalDiskObj as ObjStreamStore>::PinnedFile;
type PoolPinned = GuardedPinnedSource<LocalPinned, ExtentPinGuard>;

/// Statically typed pinned direct-transfer handle returned by [`super::LocalObjTarget`] and
/// [`super::NodeObjStore`].
#[derive(Clone, Debug)]
pub enum NodePinnedFile {
  /// Pinned file handle from a local disk volume.
  Local(LocalPinned),
  /// Pinned file handle from an erasure-coded pool drive.
  Pool(PoolPinned),
}

impl PinnedSource for NodePinnedFile {
  type Duplicate = <LocalPinned as PinnedSource>::Duplicate;

  #[inline]
  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    match self {
      Self::Local(file) => file.clone_pinned(),
      Self::Pool(file) => file.clone_pinned(),
    }
  }
}

/// Metadata catalog backend backing [`anydb_obj_pool::PoolCluster`] (`IF195`).
#[derive(Clone)]
pub enum NodePoolMetaStore {
  /// Single-host primary disk metadata catalog.
  Single(LocalDiskObj),
  /// Multi-host quorum-replicated metadata catalog across cross-host drives.
  Replicated(Rc<WalRepStore<NodeObjDrive>>),
}

impl NodePoolMetaStore {
  /// Uses only the physical replicas verified by the EC layout resolver.
  pub(in crate::server) fn replicated(
    replicas: Vec<ReplicaNode<NodeObjDrive>>,
    writer_id: u64,
  ) -> ObjResult<Self> {
    let wal = WalRepStore::with_writer_id(replicas, writer_id)?
      .with_resolve_budget(Duration::from_millis(1_500));
    Ok(Self::Replicated(Rc::new(wal)))
  }

  /// Best-effort bounded fan-out of the latest committed state for `key` across all online replicas.
  pub(in crate::server) async fn sync_committed_all(&self, key: &ObjKey) -> ObjResult<()> {
    match self {
      Self::Single(_) => Ok(()),
      Self::Replicated(w) => w.sync_committed_all(key).await,
    }
  }
}

macro_rules! dispatch_meta_obj {
  ($self:expr, |$s:ident| $call:expr) => {
    match $self {
      Self::Single($s) => $call,
      Self::Replicated($s) => $call,
    }
  };
}

impl ObjStore for NodePoolMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    dispatch_meta_obj!(self, |s| s.put(key, data, cond).await)
  }
  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    dispatch_meta_obj!(self, |s| s.get(key).await)
  }
  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    dispatch_meta_obj!(self, |s| s.range_read(key, range).await)
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    dispatch_meta_obj!(self, |s| s.head(key).await)
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    dispatch_meta_obj!(self, |s| s.delete(key, cond).await)
  }
  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    dispatch_meta_obj!(self, |s| s.open_read_session(key).await)
  }
  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    dispatch_meta_obj!(self, |s| s.range_read_with_session(session, range).await)
  }
  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    dispatch_meta_obj!(self, |s| s.read_page(req).await)
  }
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    dispatch_meta_obj!(self, |s| s.list_page(req).await)
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    dispatch_meta_obj!(self, |s| s.fence_epoch(scope, epoch).await)
  }
  fn max_stream_obj_bytes(&self) -> Option<u64> {
    dispatch_meta_obj!(self, |s| s.max_stream_obj_bytes())
  }
  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    dispatch_meta_obj!(self, |s| s.record_pack_stat_delta(total_delta, live_delta));
  }
  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    dispatch_meta_obj!(self, |s| s
      .record_blob_ref_delta(logical_delta, unique_delta));
  }
  async fn flush_stat_deltas(&self) {
    dispatch_meta_obj!(self, |s| s.flush_stat_deltas().await);
  }
  fn storage_stats(&self) -> ObjStorageStats {
    dispatch_meta_obj!(self, |s| s.storage_stats())
  }
}

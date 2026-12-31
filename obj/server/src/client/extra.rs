//! `ObjStore` trait routing split from the peer client core.

use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjReadSession,
  ObjResult, ObjStorageStats, ObjStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond,
  RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::Epoch;
use hio_rpc::RpcConn;
use hio_trait::UdpDriver;

use super::{PeerObjClient, Target, call_with_reconnect};
use crate::proto::{ListPageReqMsg, M_PREFIX_EMPTY, SVC_OBJ};

impl<D: UdpDriver + 'static, S: ObjStore, C: RpcConn + 'static> ObjStore
  for PeerObjClient<D, S, C>
{
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self
      .put_with_idem(key, data, cond, self.alloc_idem_key())
      .await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.get(key).await
      }
      Err(remote) => self.remote_get(remote, key).await,
    }
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.range_read(key, range).await
      }
      Err(remote) => self.remote_range_read(remote, key, range).await,
    }
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.head(key).await
      }
      Err(remote) => self.remote_head(remote, key).await,
    }
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.delete(key, cond).await
      }
      Err(remote) => self.remote_delete(remote, key, &cond).await,
    }
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.open_read_session(key).await
      }
      Err(_) => Ok(ObjReadSession::fallback(key.clone())),
    }
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.range_read_with_session(session, range).await
      }
      Err(remote) => self.remote_range_read(remote, session.key(), range).await,
    }
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.fence_epoch(scope, epoch).await
      }
      Err(remote) => self.remote_fence_epoch(remote, scope, epoch).await,
    }
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.read_page(req).await
      }
      Err(remote) => self.remote_read_page(remote, req).await,
    }
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    let remote = match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        return s.prefix_empty(prefix, start_after).await;
      }
      Err(remote) => remote,
    };
    let mut msg = ListPageReqMsg {
      drive_id: 0,
      prefix: prefix.to_owned(),
      start_after: start_after.map(|c| c.as_str().to_owned()),
      limit: 1,
    };
    call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        msg.drive_id = drive_id;
        client
          .unary_read(SVC_OBJ, M_PREFIX_EMPTY, &msg, Some(remote.timeout))
          .await
      },
    )
    .await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.list_page(req).await
      }
      Err(remote) => self.remote_list_page(remote, req).await,
    }
  }

  fn cluster_identity(&self) -> Option<[u8; 16]> {
    match &self.target {
      Target::Local(s) => s.cluster_identity(),
      Target::Remote { .. } => None,
    }
  }

  async fn put_packed_batch(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> ObjResult<PackSealResult> {
    self
      .packed_put_batch_impl(pack_key, pack_id, items, cond)
      .await
  }

  async fn get_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    self.packed_get_needle_at_impl(pack_key, needle).await
  }

  async fn range_read_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self
      .packed_range_read_needle_at_impl(pack_key, needle, range)
      .await
  }

  async fn compact_packed_volume(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    self
      .packed_compact_volume_impl(old_pack_key, new_pack_key, new_pack_id, live_blob_ids, cond)
      .await
  }

  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    self.record_pack_stat_delta_impl(total_delta, live_delta);
  }

  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    self.record_blob_ref_delta_impl(logical_delta, unique_delta);
  }

  async fn flush_stat_deltas(&self) {
    self.flush_stat_deltas_impl().await;
  }

  async fn delete_empty_pack(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.packed_delete_empty_pack_impl(key, cond).await
  }

  fn storage_stats(&self) -> ObjStorageStats {
    self.storage_stats_impl()
  }
}

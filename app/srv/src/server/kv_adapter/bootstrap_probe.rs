//! Passive `KvStore` wrapper for startup bootstrap probes without on-demand shard claims.

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use core::cell::Cell;
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_tenant::TenantPlane;
use hio_exec::cold_pin;
use hlc_clock::HlcTs;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use {
  anydb_cluster_route::ClusterRouter,
  anydb_cluster_topo::TopoView,
  anydb_spi_kv::KvErr,
  anydb_spi_obj::{ListPageReq, ObjStore},
  anydb_spi_type::NodeId,
};

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use super::map_route_err;
use super::{NodeKvBackend, NodeKvTxn};
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use crate::server::obj_adapter::NodeObjStore;
use crate::{
  error::{Error, Result},
  server::admin_uds::{BootGate, ensure_startup_bootstrap_wait, spawn_bootstrap_poll_watcher},
};

/// Guards `TenantPlane::is_bootstrap_completed` checks so probing an unowned, unpersisted
/// shard returns `Ok(None)` instead of acquiring a lease during node startup (`IF146`).
#[derive(Clone)]
pub(in crate::server) struct PassiveBootstrapKv {
  inner: NodeKvBackend,
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  obj: Option<NodeObjStore>,
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  persisted_probe: Rc<Cell<Option<(u64, bool)>>>,
}

impl PassiveBootstrapKv {
  pub(in crate::server) fn new(
    inner: NodeKvBackend,
    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ))]
    obj: Option<NodeObjStore>,
  ) -> Self {
    Self {
      inner,
      #[cfg(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      obj,
      #[cfg(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      persisted_probe: Rc::new(Cell::new(None)),
    }
  }

  async fn shard_may_hold_bootstrap(&self, key: &[u8]) -> KvResult<bool> {
    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ))]
    {
      let Some(ref obj) = self.obj else {
        return Ok(true);
      };
      let (shard_opt, has_override) = probe_key_shard(&self.inner, key)?;
      if has_override {
        return Ok(true);
      }
      if let Some(sid) = shard_opt {
        if let Some((cached_sid, has_data)) = self.persisted_probe.get()
          && cached_sid == sid
        {
          return Ok(has_data);
        }
        let prefix = format!("shard/{sid}/");
        let page = obj
          .list_page(&ListPageReq::prefix(&prefix, 1))
          .await
          .map_err(|err| {
            KvErr::Unavailable(format!("probe bootstrap shard {sid} failed: {err}").into())
          })?;
        let has_data = !page.item_li.is_empty();
        self.persisted_probe.set(Some((sid, has_data)));
        return Ok(has_data);
      }
      let page = obj
        .list_page(&ListPageReq::prefix("shard/", 1))
        .await
        .map_err(|err| {
          KvErr::Unavailable(format!("probe bootstrap shards failed: {err}").into())
        })?;
      Ok(!page.item_li.is_empty())
    }
    #[cfg(not(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    )))]
    {
      // reason: key is only routed when an object-store feature is enabled
      let _ = key;
      Ok(true)
    }
  }
}

impl KvStore for PassiveBootstrapKv {
  type Txn = NodeKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    Ok(
      self
        .get_versioned(key, read_ts, deadline)
        .await?
        .map(|val| val.val),
    )
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if !self.shard_may_hold_bootstrap(key).await? {
      return Ok(None);
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn batch_get_unpinned_fast(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get_unpinned_fast(key_li, deadline).await
  }

  fn snapshot_ts(&self) -> KvResult<Option<HlcTs>> {
    self.inner.snapshot_ts()
  }

  async fn batch_get_unpinned_at(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .inner
      .batch_get_unpinned_at(key_li, read_ts, deadline)
      .await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
fn probe_key_shard(backend: &NodeKvBackend, key: &[u8]) -> KvResult<(Option<u64>, bool)> {
  let now_ms = backend.inner.now_ms.get();
  match backend.inner.client.route_key(key, now_ms) {
    Ok(target) => Ok((Some(target.shard.0), target.shard_epoch.is_some())),
    Err(anydb_cluster_route::RouteErr::NotRoutable(_)) => Ok((None, true)),
    Err(anydb_cluster_route::RouteErr::NoActiveNode) => {
      let sc = backend.inner.client.shard_count();
      let shard = ClusterRouter::new(NodeId(1), sc, TopoView::default())
        .and_then(|router| router.shard_for_key(key))
        .map_err(map_route_err)?;
      Ok((Some(shard.0), false))
    }
    Err(err) => Err(map_route_err(err)),
  }
}

/// Spawns the passive bootstrap poll watcher and awaits startup bootstrap completion.
pub(in crate::server) async fn run_passive_bootstrap_wait(
  kv_backend: &NodeKvBackend,
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  obj: Option<NodeObjStore>,
  boot_gate: &BootGate,
  multi_node: bool,
  stop: &Shutdown,
) -> Result<bool> {
  let probe_plane = Rc::new(
    TenantPlane::new(PassiveBootstrapKv::new(
      kv_backend.clone(),
      #[cfg(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      obj,
    ))
    .map_err(|err| Error::Server(format!("bootstrap probe plane init failed: {err}")))?,
  );
  spawn_bootstrap_poll_watcher(&probe_plane, boot_gate, stop)?;
  cold_pin(|| ensure_startup_bootstrap_wait(&probe_plane, multi_node, stop)).await
}

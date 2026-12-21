//! Auto-routing KV client with local short-circuit and `StaleEpoch` retry.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_hash::NodeId;
use anydb_cluster_route::{ClusterRouter, RouteErr, RouteResult};
use anydb_cluster_topo::TopoDelta;
use hio_rpc::{RpcClient, RpcErr};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};

use crate::{
  proto::{
    KvAck, KvDeleteReq, KvGetReq, KvGetResp, KvPutReq, KvRpcErr, KvScanItem, KvScanReq, KvScanResp,
    M_DELETE, M_GET, M_PUT, M_SCAN, SVC_KV, decode_err,
  },
  server::KvLocalStore,
};

type PeerMap<D> = HashMap<NodeId, Rc<RpcClient<D>>>;

/// Any-node KV RPC client short-circuiting local shards and auto-retrying stale routes.
pub struct KvRpcClient<D: UdpDriver, S> {
  router: RefCell<ClusterRouter>,
  local_store: S,
  peer_map: RefCell<PeerMap<D>>,
  timeout: Duration,
  max_retry: u32,
  local_hit_cnt: Cell<u64>,
  remote_rpc_cnt: Cell<u64>,
}

impl<D: UdpDriver + 'static, S: KvLocalStore> KvRpcClient<D, S> {
  /// Creates a routing client backed by `router` and `local_store`.
  pub fn new(
    router: ClusterRouter,
    local_store: S,
    timeout: Duration,
    max_retry: u32,
  ) -> Self {
    Self {
      router: RefCell::new(router),
      local_store,
      peer_map: RefCell::new(HashMap::new()),
      timeout,
      max_retry,
      local_hit_cnt: Cell::new(0),
      remote_rpc_cnt: Cell::new(0),
    }
  }

  /// Registers a remote peer `hio_rpc` client under `node`.
  pub fn add_peer(&self, node: NodeId, client: RpcClient<D>) {
    self.peer_map.borrow_mut().insert(node, Rc::new(client));
  }

  /// Applies an incremental topology delta to the embedded router.
  pub fn apply_delta(&self, delta: &TopoDelta, now_ms: u64) -> RouteResult<bool> {
    self.router.borrow_mut().apply_delta(delta, now_ms)
  }

  /// Number of calls served locally without `icode` or network I/O.
  pub fn local_hit_cnt(&self) -> u64 {
    self.local_hit_cnt.get()
  }

  /// Number of calls forwarded to remote peers via `hio_rpc`.
  pub fn remote_rpc_cnt(&self) -> u64 {
    self.remote_rpc_cnt.get()
  }

  /// Point read routed to the shard's owning node with `StaleEpoch` auto-retry.
  pub async fn get(&self, key: &[u8], now_ms: u64) -> RouteResult<Option<Vec<u8>>> {
    let mut router = self.router.borrow().clone();
    let res = router
      .route_with_retry_async(
        key,
        now_ms,
        self.max_retry,
        |target| async move {
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .get(target.shard, target.epoch, key)
              .await
              .map_err(map_kv_err);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self
            .peer_map
            .borrow()
            .get(&target.owner)
            .cloned()
            .ok_or_else(|| RouteErr::Transport(format!("missing peer {}", target.owner).into()))?;
          let req = KvGetReq {
            shard_id: target.shard.0,
            epoch: target.epoch.0,
            key: key.to_vec(),
          };
          let resp: KvGetResp = client
            .unary(SVC_KV, M_GET, &req, Some(self.timeout))
            .await
            .map_err(map_rpc_err)?;
          Ok(if resp.found { Some(resp.val) } else { None })
        },
        |_| async { None },
      )
      .await;
    *self.router.borrow_mut() = router;
    res
  }

  /// Point write routed to the shard's owning node with `StaleEpoch` auto-retry.
  pub async fn put(&self, key: Vec<u8>, val: Vec<u8>, now_ms: u64) -> RouteResult<()> {
    let mut router = self.router.borrow().clone();
    let key_ref = key.clone();
    let res = router
      .route_with_retry_async(
        &key_ref,
        now_ms,
        self.max_retry,
        |target| {
          let k = key.clone();
          let v = val.clone();
          async move {
            if target.is_local {
              self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
              return self
                .local_store
                .put(target.shard, target.epoch, k, v)
                .await
                .map_err(map_kv_err);
            }
            self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
            let client = self
              .peer_map
              .borrow()
              .get(&target.owner)
              .cloned()
              .ok_or_else(|| {
                RouteErr::Transport(format!("missing peer {}", target.owner).into())
              })?;
            let req = KvPutReq {
              shard_id: target.shard.0,
              epoch: target.epoch.0,
              key: k,
              val: v,
            };
            let _: KvAck = client
              .unary(SVC_KV, M_PUT, &req, Some(self.timeout))
              .await
              .map_err(map_rpc_err)?;
            Ok(())
          }
        },
        |_| async { None },
      )
      .await;
    *self.router.borrow_mut() = router;
    res
  }

  /// Tombstone delete routed to the shard's owning node with `StaleEpoch` auto-retry.
  pub async fn delete(&self, key: Vec<u8>, now_ms: u64) -> RouteResult<()> {
    let mut router = self.router.borrow().clone();
    let key_ref = key.clone();
    let res = router
      .route_with_retry_async(
        &key_ref,
        now_ms,
        self.max_retry,
        |target| {
          let k = key.clone();
          async move {
            if target.is_local {
              self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
              return self
                .local_store
                .delete(target.shard, target.epoch, k)
                .await
                .map_err(map_kv_err);
            }
            self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
            let client = self
              .peer_map
              .borrow()
              .get(&target.owner)
              .cloned()
              .ok_or_else(|| {
                RouteErr::Transport(format!("missing peer {}", target.owner).into())
              })?;
            let req = KvDeleteReq {
              shard_id: target.shard.0,
              epoch: target.epoch.0,
              key: k,
            };
            let _: KvAck = client
              .unary(SVC_KV, M_DELETE, &req, Some(self.timeout))
              .await
              .map_err(map_rpc_err)?;
            Ok(())
          }
        },
        |_| async { None },
      )
      .await;
    *self.router.borrow_mut() = router;
    res
  }

  /// Bounded scan routed by `start` key with `StaleEpoch` auto-retry.
  pub async fn scan(
    &self,
    start: &[u8],
    end: &[u8],
    reverse: bool,
    limit: u32,
    now_ms: u64,
  ) -> RouteResult<Vec<KvScanItem>> {
    let mut router = self.router.borrow().clone();
    let res = router
      .route_with_retry_async(
        start,
        now_ms,
        self.max_retry,
        |target| async move {
          let req = KvScanReq {
            shard_id: target.shard.0,
            epoch: target.epoch.0,
            start: start.to_vec(),
            end: end.to_vec(),
            reverse,
            limit,
          };
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .scan(target.shard, target.epoch, &req)
              .await
              .map_err(map_kv_err);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let client = self
            .peer_map
            .borrow()
            .get(&target.owner)
            .cloned()
            .ok_or_else(|| RouteErr::Transport(format!("missing peer {}", target.owner).into()))?;
          let resp: KvScanResp = client
            .unary(SVC_KV, M_SCAN, &req, Some(self.timeout))
            .await
            .map_err(map_rpc_err)?;
          Ok(resp.item_li)
        },
        |_| async { None },
      )
      .await;
    *self.router.borrow_mut() = router;
    res
  }
}

fn map_kv_err(err: KvRpcErr) -> RouteErr {
  match err {
    KvRpcErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    } => RouteErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    },
    other => RouteErr::Transport(other.to_string().into()),
  }
}

fn map_rpc_err(err: RpcErr) -> RouteErr {
  match err {
    RpcErr::Status { code, msg } => map_kv_err(decode_err(code, &msg)),
    other => RouteErr::Transport(other.to_string().into()),
  }
}

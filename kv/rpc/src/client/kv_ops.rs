//! Auto-routed point KV read/write/delete/scan RPC methods for [`KvRpcClient`].

use anydb_cluster_route::{RouteResult, RouteRetryErr};
use anydb_spi_type::DeadlineMs;
use hio_rpc::{CallBudget, CallOpts};
use hio_trait::UdpDriver;

use super::{
  KvRpcClient,
  err::{check_budget, client_err_to_route},
};
use crate::{
  proto::{
    IDEM_UNKNOWN, KvAck, KvDeleteReq, KvGetReq, KvGetResp, KvIdemQueryReq, KvIdemQueryResp,
    KvPutReq, KvScanItem, KvScanReq, KvScanResp, M_DELETE, M_GET, M_PUT, M_QUERY_IDEM, M_SCAN,
    SVC_KV,
  },
  server::KvLocalStore,
};

impl<D: UdpDriver + 'static, S: KvLocalStore> KvRpcClient<D, S> {
  /// Point read routed to the shard's owning node with `StaleEpoch` auto-retry.
  pub async fn get(&self, key: &[u8], now_ms: u64) -> RouteResult<Option<Vec<u8>>> {
    let budget = CallBudget::from_timeout(self.timeout);
    self.get_with_budget(key, now_ms, budget).await
  }

  /// Point read sharing an explicit monotonic `budget` across retries.
  pub async fn get_with_budget(
    &self,
    key: &[u8],
    now_ms: u64,
    budget: CallBudget,
  ) -> RouteResult<Option<Vec<u8>>> {
    self
      .exec_routed_with_retry(key, now_ms, budget, |target| async move {
        check_budget(budget)?;
        if target.is_local {
          self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
          return self
            .local_store
            .get(target.shard, target.shard_epoch, key)
            .await
            .map_err(RouteRetryErr::App);
        }
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = KvGetReq {
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          key: key.to_vec(),
        };
        let resp: KvGetResp = self
          .call_peer_unary(
            target.owner,
            SVC_KV,
            M_GET,
            &req,
            CallOpts::default().with_budget(budget),
          )
          .await?;
        Ok(if resp.found { Some(resp.val) } else { None })
      })
      .await
      .map_err(client_err_to_route)
  }

  /// Point write routed to the shard's owning node with `StaleEpoch` auto-retry.
  pub async fn put(&self, key: Vec<u8>, val: Vec<u8>, now_ms: u64) -> RouteResult<()> {
    self
      .put_with_idem(key, val, now_ms, self.alloc_idem_key())
      .await
  }

  /// Point write carrying an explicit idempotency key under one monotonic budget.
  pub async fn put_with_idem(
    &self,
    key: Vec<u8>,
    val: Vec<u8>,
    now_ms: u64,
    idem_key: u64,
  ) -> RouteResult<()> {
    let budget = CallBudget::from_timeout(self.timeout);
    let key_ref = key.clone();
    self
      .exec_routed_with_retry(&key_ref, now_ms, budget, |target| {
        let k = key.clone();
        let v = val.clone();
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .put(target.shard, target.shard_epoch, k, v)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let req = KvPutReq {
            shard_id: target.shard.0,
            epoch: target.shard_epoch.map(|e| e.0),
            key: k,
            val: v,
          };
          let _: KvAck = self
            .call_peer_unary(
              target.owner,
              SVC_KV,
              M_PUT,
              &req,
              CallOpts::default()
                .with_budget(budget)
                .with_idem_key(idem_key),
            )
            .await?;
          Ok(())
        }
      })
      .await
      .map_err(client_err_to_route)
  }

  /// Tombstone delete routed to the shard's owning node with `StaleEpoch` auto-retry.
  pub async fn delete(&self, key: Vec<u8>, now_ms: u64) -> RouteResult<()> {
    self
      .delete_with_idem(key, now_ms, self.alloc_idem_key())
      .await
  }

  /// Tombstone delete carrying an explicit idempotency key under one monotonic budget.
  pub async fn delete_with_idem(
    &self,
    key: Vec<u8>,
    now_ms: u64,
    idem_key: u64,
  ) -> RouteResult<()> {
    let budget = CallBudget::from_timeout(self.timeout);
    let key_ref = key.clone();
    self
      .exec_routed_with_retry(&key_ref, now_ms, budget, |target| {
        let k = key.clone();
        async move {
          check_budget(budget)?;
          if target.is_local {
            self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
            return self
              .local_store
              .delete(target.shard, target.shard_epoch, k)
              .await
              .map_err(RouteRetryErr::App);
          }
          self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
          let req = KvDeleteReq {
            shard_id: target.shard.0,
            epoch: target.shard_epoch.map(|e| e.0),
            key: k,
          };
          let _: KvAck = self
            .call_peer_unary(
              target.owner,
              SVC_KV,
              M_DELETE,
              &req,
              CallOpts::default()
                .with_budget(budget)
                .with_idem_key(idem_key),
            )
            .await?;
          Ok(())
        }
      })
      .await
      .map_err(client_err_to_route)
  }

  /// Queries the terminal outcome of a previously submitted idempotent write.
  pub async fn query_idem(
    &self,
    key: &[u8],
    now_ms: u64,
    idem_key: u64,
  ) -> RouteResult<KvIdemQueryResp> {
    let budget = CallBudget::from_timeout(self.timeout);
    let target = self.router.borrow().route(key, DeadlineMs(now_ms))?;
    if target.is_local {
      return Ok(KvIdemQueryResp {
        state: IDEM_UNKNOWN,
        err_code: 0,
        err_msg: String::new(),
      });
    }
    self
      .call_peer_unary(
        target.owner,
        SVC_KV,
        M_QUERY_IDEM,
        &KvIdemQueryReq { idem_key },
        CallOpts::default().with_budget(budget),
      )
      .await
      .map_err(client_err_to_route)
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
    let budget = CallBudget::from_timeout(self.timeout);
    self
      .exec_routed_with_retry(start, now_ms, budget, |target| async move {
        check_budget(budget)?;
        let req = KvScanReq {
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          start: start.to_vec(),
          end: end.to_vec(),
          reverse,
          limit,
        };
        if target.is_local {
          self.local_hit_cnt.set(self.local_hit_cnt.get() + 1);
          return self
            .local_store
            .scan(target.shard, target.shard_epoch, &req)
            .await
            .map_err(RouteRetryErr::App);
        }
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let resp: KvScanResp = self
          .call_peer_unary(
            target.owner,
            SVC_KV,
            M_SCAN,
            &req,
            CallOpts::default().with_budget(budget),
          )
          .await?;
        Ok(resp.item_li)
      })
      .await
      .map_err(client_err_to_route)
  }
}

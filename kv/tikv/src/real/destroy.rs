//! Store-wide `UnsafeDestroyRange` fan-out and target filtering.

use std::{future::Future, rc::Rc, time::Instant};

use anydb_base::{FlowError, TimeoutBudget, with_budget};
use anydb_grpc::sched::BACKGROUND_GROUP;
use anydb_kv_proto::{kvrpcpb, metapb, path};
use hio::{sync::AbortToken, try_spawn_local_in};
use ihash::{HashSet, HashSetExt};

use super::TiKvClient;
use crate::{
  backend::{DestroyReq, boxed_fut},
  error::{KvError, KvResult},
  join::JoinGuard,
  keyspace::{ContextCfg, MIN_PHYSICAL_TABLE_ID},
  transport::is_conn_gone,
  txn::ReadMode,
};

/// Maximum concurrent `UnsafeDestroyRange` requests issued per `destroy_range`.
const DESTROY_STORE_CONCURRENCY: usize = 8;
/// Placement label key naming the storage engine of a store.
const ENGINE_LABEL_KEY: &str = "engine";
/// Placement label value for TiKV stores.
const ENGINE_LABEL_TIKV: &str = "tikv";
/// Placement label value for TiFlash storage nodes.
const ENGINE_LABEL_TIFLASH: &str = "tiflash";
/// Placement label value for disaggregated TiFlash compute nodes.
const ENGINE_LABEL_TIFLASH_COMPUTE: &str = "tiflash_compute";

/// Races `fut` against the statement budget and cooperative abort token.
async fn await_with_budget<T, F>(
  fut: F,
  budget: TimeoutBudget,
  now: Instant,
  abort: &AbortToken,
) -> KvResult<T>
where
  F: Future<Output = T>,
{
  with_budget(fut, budget, now, Some(abort))
    .await
    .map_err(|err| match err {
      FlowError::Timeout(kind) => KvError::Timeout(kind),
      other => KvError::Flow(other),
    })
}

/// Decides whether `store` must receive store-wide GC destroy requests.
///
/// `Tombstone`, `tiflash`, and `tiflash_compute` stores never receive
/// `UnsafeDestroyRange`; `Up` and `Offline` TiKV stores (including stores
/// without an explicit `engine` label) must all confirm. Any unrecognized
/// store state or `engine` label is rejected so we never silently skip a store.
fn needs_gc_for_store(store: &metapb::Store) -> KvResult<bool> {
  match metapb::StoreState::try_from(store.state) {
    Ok(metapb::StoreState::Tombstone) => return Ok(false),
    Ok(metapb::StoreState::Up | metapb::StoreState::Offline) => {}
    Err(_) => return Err(KvError::RegionError("unknown store state for destroy")),
  }
  let engine = store
    .label_li
    .iter()
    .find(|label| label.key == ENGINE_LABEL_KEY)
    .map_or("", |label| label.value.as_str());
  match engine {
    ENGINE_LABEL_TIFLASH | ENGINE_LABEL_TIFLASH_COMPUTE => Ok(false),
    ENGINE_LABEL_TIKV | "" => Ok(true),
    _ => Err(KvError::RegionError(
      "unsupported store engine label for destroy",
    )),
  }
}

/// Validates and filters the PD store snapshot into deduplicated TiKV target IDs.
fn select_target_li(store_li: &[metapb::Store]) -> KvResult<Vec<u64>> {
  if store_li.is_empty() {
    return Err(KvError::RegionError("no live store addresses for destroy"));
  }
  let mut target_li = Vec::with_capacity(store_li.len());
  let mut seen_set = HashSet::with_capacity(store_li.len());
  for store in store_li {
    if needs_gc_for_store(store)? && seen_set.insert(store.id) {
      target_li.push(store.id);
    }
  }
  if target_li.is_empty() {
    return Err(KvError::RegionError("no valid tikv store for destroy"));
  }
  Ok(target_li)
}

impl TiKvClient {
  /// Validates keyspace bounds, selects live/offline TiKV stores, and fans out
  /// `UnsafeDestroyRange` with bounded concurrency.
  pub(super) async fn destroy_range_impl(&self, req: DestroyReq) -> KvResult<()> {
    self
      .keyspace
      .validate_unsafe_destroy_range(req.start(), req.end(), MIN_PHYSICAL_TABLE_ID)?;
    if let Some(kind) = req.budget().expired_kind(req.now()) {
      return Err(KvError::Timeout(kind));
    }
    if self.abort.is_aborted() {
      return Err(KvError::Flow(FlowError::Canceled));
    }

    let store_li = await_with_budget(
      self.transport.pd().get_all_store(),
      req.budget(),
      req.now(),
      &self.abort,
    )
    .await??;
    let target_li = select_target_li(&store_li)?;

    if let [store_id] = target_li.as_slice() {
      return self.destroy_store(*store_id, &req).await;
    }

    let req_rc = Rc::new(req);
    for window in target_li.chunks(DESTROY_STORE_CONCURRENCY) {
      if self.abort.is_aborted() {
        return Err(KvError::Flow(FlowError::Canceled));
      }
      let mut handle_li = JoinGuard::<KvResult<()>>::new();
      for &store_id in window {
        let client = self.clone();
        let req_ref = Rc::clone(&req_rc);
        match try_spawn_local_in(BACKGROUND_GROUP, async move {
          client.destroy_store(store_id, &req_ref).await
        }) {
          Ok(handle) => handle_li.push(handle),
          Err(_) => self.destroy_store(store_id, &req_rc).await?,
        }
      }
      while let Some(joined) = handle_li.join_next().await {
        match joined {
          Ok(Ok(())) => {}
          Ok(Err(error)) => return Err(error),
          Err(_) => return Err(KvError::RegionError("destroy range task failed")),
        }
      }
    }
    Ok(())
  }

  /// Sends one `UnsafeDestroyRange` request to `store_id` with `disk_full_allowed: true`.
  async fn destroy_store(&self, store_id: u64, req: &DestroyReq) -> KvResult<()> {
    boxed_fut(|| self.destroy_store_inner(store_id, req)).await
  }

  async fn destroy_store_inner(&self, store_id: u64, req: &DestroyReq) -> KvResult<()> {
    let conn = await_with_budget(
      self.transport.store_conn_within(store_id, req.budget()),
      req.budget(),
      Instant::now(),
      &self.abort,
    )
    .await??;
    let now = Instant::now();
    let resource_group = req
      .resource_group()
      .map(str::trim)
      .filter(|name| !name.is_empty())
      .unwrap_or_else(|| self.resource_group());
    let ctx = self.keyspace.build_context(ContextCfg {
      cluster_id: self.transport.cluster_id(),
      budget: req.budget(),
      now,
      read_mode: ReadMode::Leader,
      txn_source: 0,
      resource_group,
      not_fill_cache: true,
      disk_full_allowed: true,
      ..ContextCfg::default()
    })?;
    let call = kvrpcpb::UnsafeDestroyRangeRequest {
      context: Some(ctx),
      start_key: req.start().to_vec(),
      end_key: req.end().to_vec(),
    };
    let channel = conn.channel.as_ref();
    let resp: kvrpcpb::UnsafeDestroyRangeResponse = match await_with_budget(
      channel.unary(path::tikv::UNSAFE_DESTROY_RANGE, &call, req.budget(), now),
      req.budget(),
      now,
      &self.abort,
    )
    .await
    {
      Ok(Ok(resp)) => resp,
      Ok(Err(error)) => {
        if is_conn_gone(&error) {
          self.transport.evict_store(store_id);
        }
        return Err(error.into());
      }
      Err(error) => return Err(error),
    };
    if let Some(error) = resp.region_error.as_deref() {
      if let Some(incompatible) = error.incompatible_request.as_ref() {
        return Err(KvError::incompatible(incompatible));
      }
      return Err(KvError::RegionError("destroy range region error"));
    }
    if !resp.error.is_empty() {
      return Err(KvError::RegionError("destroy range rejected by store"));
    }
    Ok(())
  }
}

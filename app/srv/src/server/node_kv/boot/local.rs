//! Per-core local KV shard manager, lease loops, RPC server, and client router assembly.

use core::future::Future;
use std::time::Instant;

use anydb_cache_hybrid::{HybridAdmit, HybridCache};
use anydb_net::Shutdown;
use anydb_spi_type::NodeId;
use hio::PlatDriver;
use hio_exec::cold_pin;
use hio_net::NetCore as DriverNetCore;
use hio_trait::UdpDriver;

use super::{
  super::{
    super::{bootstrap::ListenerHandle, kv_adapter::NodeKvBackend, obj_adapter::NodeObjStore},
    CoreBootPlan, KvNodeMesh,
    cache_budget::CacheSubBudget,
  },
  local_steps::{
    attach_remote_kv_and_safepoint, coordinate_local_kv_ready, launch_local_kv_shards,
  },
};
use crate::{config::DaemonCfg, error::Result, role::ResolvedRoles};

pub(super) struct LocalKvTasks {
  pub(super) cache: HybridCache<PlatDriver, HybridAdmit>,
  pub(super) ctrl_h: Option<ListenerHandle>,
  pub(super) mailbox_h: Option<ListenerHandle>,
  pub(super) lease_h: Option<ListenerHandle>,
  pub(super) compact_h: Option<ListenerHandle>,
  pub(super) drain_spawned: bool,
}

#[inline(never)]
pub(super) fn close_aborted_cache<'a>(
  tasks: &'a mut LocalKvTasks,
  stop: &'a Shutdown,
) -> impl Future<Output = ()> + 'a {
  cold_pin(move || async move {
    stop.trigger();
    let pending = [
      tasks.mailbox_h.take(),
      tasks.lease_h.take(),
      tasks.compact_h.take(),
      tasks.ctrl_h.take(),
    ];
    for h in pending.into_iter().flatten() {
      let _ = h.await;
    }
    if let Err(err) = tasks.cache.close().await {
      log::warn!("hybrid cache abort close failed: {err}");
    }
  })
}

pub(super) struct LocalKvCtx<'a> {
  pub(super) cfg: &'a DaemonCfg,
  pub(super) roles: ResolvedRoles,
  pub(super) node_id: u32,
  pub(super) core_idx: usize,
  pub(super) spi_node: NodeId,
  pub(super) has_local_witness: bool,
  pub(super) lease_ttl_ms: u64,
  pub(super) sub_budget: CacheSubBudget,
  pub(super) mesh: &'a KvNodeMesh,
  pub(super) obj_store: NodeObjStore,
  pub(super) plan: CoreBootPlan,
  pub(super) boot_start: Instant,
  pub(super) stop: &'a Shutdown,
}

#[inline(never)]
pub(super) fn boot_local_kv_inner<'a, D: UdpDriver + 'static>(
  ctx: LocalKvCtx<'a>,
  net: DriverNetCore<D>,
  tasks: &'a mut LocalKvTasks,
  handles: &'a mut Vec<ListenerHandle>,
) -> impl Future<Output = Result<Option<NodeKvBackend>>> + 'a {
  cold_pin(move || async move {
    let Some(mut launched) = launch_local_kv_shards(&ctx, tasks, handles).await? else {
      return Ok(None);
    };
    let Some(coord) = coordinate_local_kv_ready(&ctx, net, &mut launched, tasks, handles).await?
    else {
      return Ok(None);
    };
    attach_remote_kv_and_safepoint(&ctx, launched, coord, handles).await
  })
}

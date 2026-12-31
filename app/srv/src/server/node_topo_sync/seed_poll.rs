//! Shared single-attempt topology seed long-poll helper (`SVC_TOPO`).

use core::{result::Result as CoreResult, time::Duration};
use std::net::SocketAddr;

use anydb_cluster_topo::TopoSnapshot;
use anydb_spi_type::NodeEndpointSet;
use hio_exec::try_now_ns;

use super::wire_to_sync_payload;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use crate::error::Error;
use crate::server::node_topo::{
  M_TOPO_SNAPSHOT, M_TOPO_WAIT_UPDATE, TopoSyncPayload, WireSnapReq, WireSyncResp,
};

/// Error outcome of one seed RPC attempt inside [`poll_topo_seed_once`].
pub(in crate::server) enum SeedRpcCallErr {
  /// Abort polling immediately and surface this error.
  #[cfg(any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  ))]
  Fatal(Error),
  /// Try the next seed; the bool marks whether the target was already retired.
  Retry(String, bool),
}

/// Outcome of one topology seed long-poll round.
pub(in crate::server) enum TopoSeedPollOutcome {
  /// A payload was received from one seed.
  Payload(Box<TopoSyncPayload>),
  /// No seed returned a usable payload.
  Failed,
}

/// Seed source abstraction consumed by [`poll_topo_seed_once`].
pub(in crate::server) trait TopoSeedPollSource {
  type Target;

  fn poll_seed_targets(&mut self, seed_addrs: &[SocketAddr]) -> Vec<Self::Target>;
  fn poll_target_in_cooldown(&self, target: &Self::Target, now_ns: u64) -> bool;
  fn observe_poll_snapshot(&mut self, snap: &TopoSnapshot);
  fn invalidate_payload_target(&mut self, _target: &Self::Target) {}

  async fn call_seed_target(
    &mut self,
    core_idx: usize,
    endpoints: Option<&NodeEndpointSet>,
    target: &Self::Target,
    method_id: u32,
    req: &WireSnapReq,
    wait_dur: Duration,
  ) -> CoreResult<WireSyncResp, SeedRpcCallErr>;
}

/// Long-polls topology seeds once with cursor rotation, cooldown skipping, lagging-seed
/// protection, and fatal-error rejection.
pub(in crate::server) async fn poll_topo_seed_once<S: TopoSeedPollSource>(
  source: &mut S,
  core_idx: usize,
  endpoints: Option<&NodeEndpointSet>,
  seed_addrs: &[SocketAddr],
  min_ver: u64,
  wait_ms: u64,
  seed_cursor: &mut usize,
) -> TopoSeedPollOutcome {
  if seed_addrs.is_empty() {
    return TopoSeedPollOutcome::Failed;
  }
  let targets = source.poll_seed_targets(seed_addrs);
  if targets.is_empty() {
    return TopoSeedPollOutcome::Failed;
  }
  let (start_idx, len, now_ns) = (
    *seed_cursor,
    targets.len(),
    try_now_ns().unwrap_or_default(),
  );
  let (mut had_transport_err, mut tried_any) = (false, false);
  let mut lag_unchanged: Option<TopoSyncPayload> = None;
  for off in 0..len {
    let idx = (start_idx + off) % len;
    let target = &targets[idx];
    if source.poll_target_in_cooldown(target, now_ns) && (off + 1 < len || tried_any) {
      continue;
    }
    tried_any = true;
    let cur_wait = if off == 0 { wait_ms } else { 0 };
    let method = if min_ver == 0 && cur_wait == 0 {
      M_TOPO_SNAPSHOT
    } else {
      M_TOPO_WAIT_UPDATE
    };
    let req = WireSnapReq {
      min_ver,
      wait_ms: cur_wait,
    };
    let wait_dur = Duration::from_millis(cur_wait.saturating_add(800));
    match source
      .call_seed_target(core_idx, endpoints, target, method, &req, wait_dur)
      .await
    {
      Ok(wire) => match wire_to_sync_payload(wire) {
        Ok(TopoSyncPayload::Unchanged { ver, shard_count }) if min_ver > 0 && ver < min_ver => {
          lag_unchanged.get_or_insert(TopoSyncPayload::Unchanged { ver, shard_count });
        }
        Ok(payload) => {
          if let TopoSyncPayload::Snapshot { ref snap, .. } = payload {
            source.observe_poll_snapshot(snap);
          }
          *seed_cursor = idx;
          return TopoSeedPollOutcome::Payload(Box::new(payload));
        }
        Err(_) => {
          source.invalidate_payload_target(target);
          had_transport_err = true;
        }
      },
      #[cfg(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-compact",
        feature = "role-cron",
        feature = "role-worker",
        feature = "dns",
        feature = "mail_send"
      ))]
      Err(SeedRpcCallErr::Fatal(err)) => {
        log::warn!("topo seed poll rejected: {err}");
        return TopoSeedPollOutcome::Failed;
      }
      Err(SeedRpcCallErr::Retry(err, retired)) => {
        log::debug!("topo seed poll retry (retired={retired}): {err}");
        had_transport_err = true;
      }
    }
  }
  match lag_unchanged {
    Some(p) if wait_ms == 0 || !had_transport_err => TopoSeedPollOutcome::Payload(Box::new(p)),
    _ => TopoSeedPollOutcome::Failed,
  }
}

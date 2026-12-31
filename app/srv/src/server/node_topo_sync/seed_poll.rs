//! Shared single-attempt topology seed long-poll helper (`SVC_TOPO`).

use core::{result::Result as CoreResult, time::Duration};
use std::{net::SocketAddr, vec::IntoIter};

use anydb_cluster_topo::TopoSnapshot;
use anydb_spi_type::NodeEndpointSet;
use hio_exec::try_now_ns;

use super::wire_to_sync_payload;
#[cfg(any(
  feature = "role-obj",
  feature = "role-consensus",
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
    feature = "role-obj",
    feature = "role-consensus",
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

/// Fast dial/RPC bound for urgent topology refreshes (`wait_ms == 0`) with multiple seeds.
pub(in crate::server::node_topo_sync) const FAST_REFRESH_RPC_TIMEOUT_MS: u64 = 100;

/// Borrowed seed poll request parameters for [`poll_topo_seed_once`].
pub(in crate::server) struct TopoSeedPollReq<'a> {
  pub(in crate::server) core_idx: usize,
  pub(in crate::server) endpoints: Option<&'a NodeEndpointSet>,
  pub(in crate::server) seed_addrs: &'a [SocketAddr],
  pub(in crate::server) min_ver: u64,
  pub(in crate::server) wait_ms: u64,
}

/// Borrowed RPC parameters for one [`TopoSeedPollSource::call_seed_target`] attempt.
pub(in crate::server) struct SeedTargetCall<'a> {
  pub(in crate::server) core_idx: usize,
  pub(in crate::server) endpoints: Option<&'a NodeEndpointSet>,
  pub(in crate::server) method_id: u32,
  pub(in crate::server) req: &'a WireSnapReq,
  pub(in crate::server) wait_dur: Duration,
}

/// Seed source abstraction consumed by [`poll_topo_seed_once`].
pub(in crate::server) trait TopoSeedPollSource {
  type Target;

  fn poll_seed_targets(&mut self, seed_addrs: &[SocketAddr]) -> Vec<Self::Target>;
  fn poll_target_in_cooldown(&self, target: &Self::Target, now_ns: u64) -> bool;
  fn poll_target_has_live(&self, _target: &Self::Target) -> bool {
    false
  }
  fn observe_poll_snapshot(&mut self, snap: &TopoSnapshot);
  fn invalidate_payload_target(&mut self, _target: &Self::Target) {}

  async fn call_seed_target(
    &mut self,
    target: &Self::Target,
    call: SeedTargetCall<'_>,
  ) -> CoreResult<WireSyncResp, SeedRpcCallErr>;
}

enum SeedOrder {
  Ring {
    start: usize,
    len: usize,
    pos: usize,
  },
  Fast(IntoIter<usize>),
}

impl Iterator for SeedOrder {
  type Item = usize;

  fn next(&mut self) -> Option<Self::Item> {
    match self {
      Self::Ring { start, len, pos } => {
        if *pos >= *len {
          return None;
        }
        let idx = (*start + *pos) % *len;
        *pos += 1;
        Some(idx)
      }
      Self::Fast(iter) => iter.next(),
    }
  }
}

/// Long-polls topology seeds once with cursor rotation, cooldown skipping, lagging-seed
/// protection, and fatal-error rejection.
pub(in crate::server) async fn poll_topo_seed_once<S: TopoSeedPollSource>(
  source: &mut S,
  poll: TopoSeedPollReq<'_>,
  seed_cursor: &mut usize,
) -> TopoSeedPollOutcome {
  let TopoSeedPollReq {
    core_idx,
    endpoints,
    seed_addrs,
    min_ver,
    wait_ms,
  } = poll;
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
  let fast_refresh = wait_ms == 0 && len > 1;
  let order = if fast_refresh {
    let mut fast_order = Vec::with_capacity(len);
    for off in 0..len {
      let idx = (start_idx + off) % len;
      if source.poll_target_has_live(&targets[idx]) {
        fast_order.push(idx);
      }
    }
    for off in 0..len {
      let idx = (start_idx + off) % len;
      if !source.poll_target_has_live(&targets[idx]) {
        fast_order.push(idx);
      }
    }
    SeedOrder::Fast(fast_order.into_iter())
  } else {
    SeedOrder::Ring {
      start: start_idx,
      len,
      pos: 0,
    }
  };
  for (pos, idx) in order.enumerate() {
    let target = &targets[idx];
    if source.poll_target_in_cooldown(target, now_ns) && (pos + 1 < len || tried_any) {
      continue;
    }
    tried_any = true;
    let cur_wait = if pos == 0 { wait_ms } else { 0 };
    let method = if min_ver == 0 && cur_wait == 0 {
      M_TOPO_SNAPSHOT
    } else {
      M_TOPO_WAIT_UPDATE
    };
    let req = WireSnapReq {
      min_ver,
      wait_ms: cur_wait,
    };
    let wait_dur = if fast_refresh {
      Duration::from_millis(FAST_REFRESH_RPC_TIMEOUT_MS)
    } else {
      Duration::from_millis(cur_wait.saturating_add(800))
    };
    match source
      .call_seed_target(
        target,
        SeedTargetCall {
          core_idx,
          endpoints,
          method_id: method,
          req: &req,
          wait_dur,
        },
      )
      .await
    {
      Ok(wire) => match wire_to_sync_payload(wire) {
        // When `cur_wait == 0`, an `Unchanged` response at `ver == min_ver` is only an
        // instant snapshot check: keep probing remaining seeds before settling on it.
        Ok(TopoSyncPayload::Unchanged { ver, shard_count })
          if min_ver > 0
            && (ver < min_ver || (cur_wait == 0 && ver == min_ver && pos + 1 < len)) =>
        {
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
        feature = "role-obj",
        feature = "role-consensus",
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

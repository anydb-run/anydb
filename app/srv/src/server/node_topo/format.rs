//! Virtual shard format validation, seed negotiation, and witness format guarding (`FD1_06`).

#[cfg(feature = "role-consensus")]
use core::cell::RefCell;
#[cfg(feature = "role-kv")]
use core::time::Duration;
#[cfg(feature = "role-kv")]
use std::{net::SocketAddr, time::Instant};

#[cfg(any(feature = "role-kv", feature = "role-consensus"))]
use anydb_net::Shutdown;
#[cfg(feature = "role-kv")]
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
#[cfg(feature = "role-kv")]
use anydb_spi_type::NodeEndpointSet;
#[cfg(all(feature = "role-kv", feature = "quic-mtls"))]
use hio::current_net_core;
#[cfg(feature = "role-kv")]
use hio_ctrl::ExpBackoff;
#[cfg(feature = "role-kv")]
use hio_exec::{Either, select, sleep, timeout};
#[cfg(all(feature = "role-kv", feature = "quic-mtls"))]
use hio_rpc::{CallOpts, ConnRpcClient};
#[cfg(all(feature = "role-kv", not(feature = "quic-mtls")))]
use hio_rpc::{CallOpts, RpcClient};
#[cfg(feature = "role-consensus")]
use {anydb_cluster_topo::WireTopoSnapshot, std::rc::Rc};

#[cfg(all(feature = "role-kv", not(feature = "quic-mtls")))]
use super::bind_client_ep_for;
#[cfg(feature = "role-consensus")]
use super::drain_batch::WireDrainBatchSnapshot;
#[cfg(feature = "role-consensus")]
use super::{
  DEFAULT_VIRTUAL_SHARD_CNT,
  state::TopoMut,
  witness::{WireTopoCmd, WitnessTopoHost, propose_topo_cmd},
};
#[cfg(feature = "role-kv")]
use super::{M_TOPO_INIT_FORMAT, SVC_TOPO};
use super::{
  ROUTE_ALG_MEMENTO_V1,
  state::{TopoMutOut, TopoState},
};
#[cfg(any(feature = "role-kv", feature = "role-consensus"))]
use super::{WireInitFormatReq, WireInitFormatResp};
#[cfg(feature = "role-kv")]
use crate::config::ensure_plain_peer_mtls_disabled;
use crate::error::{Error, Result};
#[cfg(all(feature = "role-kv", feature = "quic-mtls"))]
use crate::server::node::resolve_net_class;
#[cfg(all(feature = "role-kv", feature = "quic-mtls"))]
use crate::server::peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg};

/// Maximum supported virtual shard count in a cluster topology.
pub const MAX_VIRTUAL_SHARD_CNT: u32 = 4096;

/// Validates a candidate cluster shard format before it becomes authoritative.
pub(in crate::server) fn validate_shard_format(shard_count: u32, route_alg_ver: u16) -> Result<()> {
  if shard_count == 0 {
    return Err(Error::Invalid(String::from(
      "shard format requires shard_count greater than zero",
    )));
  }
  if shard_count > MAX_VIRTUAL_SHARD_CNT {
    return Err(Error::Invalid(format!(
      "shard format shard_count {shard_count} exceeds maximum {MAX_VIRTUAL_SHARD_CNT}"
    )));
  }
  if route_alg_ver != ROUTE_ALG_MEMENTO_V1 {
    return Err(Error::Invalid(format!(
      "shard format route_alg_ver {route_alg_ver} is unsupported"
    )));
  }
  Ok(())
}

/// Commits the cluster-wide virtual shard format once; later mismatches fail closed.
pub(super) fn exec_init_format(
  state: &mut TopoState,
  shard_count: u32,
  route_alg_ver: u16,
) -> Result<TopoMutOut> {
  validate_shard_format(shard_count, route_alg_ver)?;
  if state.format_committed {
    if state.shard_count == shard_count && state.route_alg_ver == route_alg_ver {
      return Ok(TopoMutOut::Changed(false));
    }
    return Err(Error::Invalid(format!(
      "shard format conflict: committed shard_count {} route_alg_ver {} differs from requested shard_count {shard_count} route_alg_ver {route_alg_ver}",
      state.shard_count, state.route_alg_ver
    )));
  }
  let changed = state.shard_count != shard_count;
  state.shard_count = shard_count;
  state.route_alg_ver = route_alg_ver;
  state.format_committed = true;
  if changed {
    state.wake_waiters();
  }
  Ok(TopoMutOut::Changed(changed))
}

/// Records the recovered shard format carried by a snapshot and reports whether state changed.
pub(super) fn commit_recovered_snapshot(
  state: &mut TopoState,
  shard_count: u32,
  ver_bumped: bool,
) -> bool {
  state.format_committed = true;
  let sc_changed = shard_count > 0 && state.shard_count != shard_count;
  if sc_changed {
    state.shard_count = shard_count;
  }
  ver_bumped || sc_changed
}

/// Translates a persisted `InitFormat` log command into its state mutation.
#[cfg(feature = "role-consensus")]
pub(super) fn init_format_mut(shard_count: u32, route_alg_ver: u16) -> TopoMut {
  TopoMut::InitFormat {
    shard_count,
    route_alg_ver,
  }
}

/// Persisted node incarnation high-water mark inside [`WireTopoSnapshotBlob`].
#[cfg(feature = "role-consensus")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireIncarnationHwm {
  /// Target node id.
  pub node_id: u64,
  /// Highest allocated incarnation for `node_id`.
  pub hwm: u64,
}

/// Consensus witness snapshot state blob for topology recovery.
#[cfg(feature = "role-consensus")]
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct WireTopoSnapshotBlob {
  /// Current virtual shard count.
  pub shard_count: u32,
  /// Typed topology snapshot.
  pub snap: WireTopoSnapshot,
  /// Persisted per-node incarnation high-water marks.
  pub hwm_li: Vec<WireIncarnationHwm>,
  /// Persisted retired `(shard, owner, epoch)` lease bounds across compaction.
  #[icode(default)]
  pub retired_li: Vec<(u64, u64, u64)>,
  /// Optional coordinated cluster drain batch snapshot.
  #[icode(default)]
  pub drain: Option<WireDrainBatchSnapshot>,
}

/// Witness-side guard keeping recovered cluster format aligned with explicit configuration.
#[cfg(feature = "role-consensus")]
pub(super) struct FormatGuard {
  pub(super) configured_shard_count: Option<u32>,
  pub(super) conflict: Option<String>,
}

#[cfg(feature = "role-consensus")]
impl FormatGuard {
  pub(super) fn new(configured_shard_count: Option<u32>) -> Self {
    Self {
      configured_shard_count,
      conflict: None,
    }
  }

  /// Returns the fail-closed reason when replayed state disagrees with explicit configuration.
  pub(super) fn note_recovered(&mut self, recovered_shard_count: u32) -> Option<String> {
    if self.conflict.is_some() {
      return self.conflict.clone();
    }
    let configured = self.configured_shard_count?;
    if configured == recovered_shard_count {
      return None;
    }
    let msg = format!(
      "recovered shard format conflict: witness shard_count {recovered_shard_count} differs from configured {configured}"
    );
    self.conflict = Some(msg.clone());
    Some(msg)
  }
}

#[cfg(feature = "role-consensus")]
fn format_conflict_resp(err: String) -> WireInitFormatResp {
  WireInitFormatResp {
    conflict: true,
    err,
    ..WireInitFormatResp::default()
  }
}

#[cfg(feature = "role-consensus")]
fn format_error_resp(err: String) -> WireInitFormatResp {
  WireInitFormatResp {
    err,
    ..WireInitFormatResp::default()
  }
}

#[cfg(feature = "role-consensus")]
fn format_ok_resp(h: &WitnessTopoHost) -> WireInitFormatResp {
  WireInitFormatResp {
    ok: true,
    conflict: false,
    shard_count: h.state.shard_count,
    route_alg_ver: h.state.route_alg_ver,
    err: String::new(),
  }
}

/// Serves `M_TOPO_INIT_FORMAT` on a consensus witness, committing the format only once.
#[cfg(feature = "role-consensus")]
pub(super) async fn serve_init_format(
  host: &Rc<RefCell<WitnessTopoHost>>,
  stop: &Shutdown,
  req: WireInitFormatReq,
) -> WireInitFormatResp {
  let desired = {
    let h = host.borrow();
    if let Some(msg) = &h.format.conflict {
      return format_conflict_resp(msg.clone());
    }
    if h.fenced {
      return format_error_resp(String::from("witness node is fenced"));
    }
    if h.state.format_committed {
      // A committed format is authoritative: joiners requesting `0` inherit it verbatim.
      if req.route_alg_ver != h.state.route_alg_ver {
        return format_conflict_resp(format!(
          "shard format conflict: committed route_alg_ver {} differs from requested route_alg_ver {}",
          h.state.route_alg_ver, req.route_alg_ver
        ));
      }
      if let Some(configured) = h.format.configured_shard_count
        && configured != h.state.shard_count
      {
        return format_conflict_resp(format!(
          "shard format conflict: configured shard_count {configured} differs from committed shard_count {}",
          h.state.shard_count
        ));
      }
      if req.requested_shard_count != 0 && req.requested_shard_count != h.state.shard_count {
        return format_conflict_resp(format!(
          "shard format conflict: committed shard_count {} differs from requested shard_count {}",
          h.state.shard_count, req.requested_shard_count
        ));
      }
      return format_ok_resp(&h);
    }
    if let Err(err) = validate_shard_format(req.requested_shard_count.max(1), req.route_alg_ver) {
      return format_error_resp(err.to_string());
    }
    let desired = if req.requested_shard_count != 0 {
      req.requested_shard_count
    } else {
      h.format
        .configured_shard_count
        .unwrap_or(DEFAULT_VIRTUAL_SHARD_CNT)
    };
    if let Some(configured) = h.format.configured_shard_count
      && configured != desired
    {
      return format_conflict_resp(format!(
        "shard format conflict: configured shard_count {configured} differs from requested {desired}"
      ));
    }
    desired
  };
  let cmd = WireTopoCmd::InitFormat {
    shard_count: desired,
    route_alg_ver: req.route_alg_ver,
  };
  match propose_topo_cmd(host, cmd, stop).await {
    Ok(_) => {
      let h = host.borrow();
      format_ok_resp(&h)
    }
    Err(Error::Invalid(msg)) => {
      let h = host.borrow();
      // A concurrent commit may have fixed the format while this default request raced it.
      if req.requested_shard_count == 0
        && h.state.format_committed
        && h.state.route_alg_ver == req.route_alg_ver
        && h
          .format
          .configured_shard_count
          .is_none_or(|configured| configured == h.state.shard_count)
      {
        return format_ok_resp(&h);
      }
      format_conflict_resp(msg)
    }
    Err(err) => format_error_resp(err.to_string()),
  }
}

#[cfg(feature = "role-kv")]
const INIT_FORMAT_CONN_TIMEOUT: Duration = Duration::from_millis(1_500);
#[cfg(feature = "role-kv")]
const INIT_FORMAT_RPC_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(feature = "role-kv")]
const INIT_FORMAT_BUDGET: Duration = Duration::from_secs(30);
#[cfg(feature = "role-kv")]
const INIT_FORMAT_BACKOFF_MIN: Duration = Duration::from_millis(50);
#[cfg(feature = "role-kv")]
const INIT_FORMAT_BACKOFF_MAX: Duration = Duration::from_secs(1);

/// Parameters for negotiating cluster shard format against topology seeds.
#[cfg(feature = "role-kv")]
pub(in crate::server) struct InitFormatArgs<'a> {
  pub(in crate::server) seed_addr_li: &'a [SocketAddr],
  pub(in crate::server) core_idx: usize,
  pub(in crate::server) requested_shard_count: Option<u32>,
  pub(in crate::server) route_alg_ver: u16,
  pub(in crate::server) peer_mtls: Option<&'a ResolvedPeerMtlsCfg>,
  pub(in crate::server) endpoints: Option<&'a NodeEndpointSet>,
}

#[cfg(feature = "role-kv")]
pub(in crate::server) async fn init_format_with_mtls(
  args: InitFormatArgs<'_>,
  stop: &Shutdown,
) -> Result<(u32, u16)> {
  let InitFormatArgs {
    seed_addr_li,
    core_idx,
    requested_shard_count,
    route_alg_ver,
    peer_mtls,
    endpoints,
  } = args;
  if seed_addr_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "seed_addr_li cannot be empty for init_format",
    )));
  }
  ensure_plain_peer_mtls_disabled(seed_addr_li, 2, peer_mtls, endpoints)?;
  #[cfg(feature = "quic-mtls")]
  let peer_ep = {
    let mut transport = PeerTransportCfg::from_resolved(core_idx, peer_mtls, DEFAULT_PEER_ALPN)?;
    transport.plain_cfg = transport
      .plain_cfg
      .with_handshake_timeout(INIT_FORMAT_CONN_TIMEOUT);
    let ep_cfg = transport
      .endpoint_cfg
      .clone()
      .with_handshake_timeout(INIT_FORMAT_CONN_TIMEOUT);
    transport = transport.with_endpoint_cfg(ep_cfg);
    PeerClientEndpoint::new(current_net_core(), transport)
  };
  let deadline = Instant::now() + INIT_FORMAT_BUDGET;
  let mut backoff =
    ExpBackoff::from_duration(INIT_FORMAT_BACKOFF_MIN, INIT_FORMAT_BACKOFF_MAX).state();
  let req = WireInitFormatReq {
    requested_shard_count: requested_shard_count.unwrap_or(0),
    route_alg_ver,
  };
  let mut seed_err_li: Vec<String> = vec![String::new(); seed_addr_li.len()];
  let format_err = |errs: &[String]| {
    let parts: Vec<&str> = errs
      .iter()
      .map(String::as_str)
      .filter(|s| !s.is_empty())
      .collect();
    if parts.is_empty() {
      String::from("no topology seeds reached")
    } else {
      parts.join("; ")
    }
  };
  loop {
    if stop.hit() {
      return Err(Error::Stopped);
    }
    for (idx, &seed) in seed_addr_li.iter().enumerate() {
      let rem = deadline.saturating_duration_since(Instant::now());
      if rem.is_zero() {
        break;
      }
      let conn_timeout = INIT_FORMAT_CONN_TIMEOUT.min(rem);
      #[cfg(feature = "quic-mtls")]
      let rpc = {
        let nc = resolve_net_class(seed, endpoints, 2);
        let conn = match timeout(conn_timeout, peer_ep.connect_addr(seed, nc, true)).await {
          Ok(Ok(conn)) => conn,
          Ok(Err(err @ Error::Invalid(_))) => return Err(err),
          Ok(Err(err)) => {
            seed_err_li[idx] = format!("connect `{seed}` failed: {err}");
            continue;
          }
          Err(_) => {
            seed_err_li[idx] = format!("connect `{seed}` timed out");
            continue;
          }
        };
        ConnRpcClient::new(conn)
      };
      #[cfg(not(feature = "quic-mtls"))]
      let rpc = {
        let ep = match bind_client_ep_for(core_idx, seed) {
          Ok(ep) => ep,
          Err(err) => {
            seed_err_li[idx] = err.to_string();
            continue;
          }
        };
        let conn = match timeout(conn_timeout, ep.connect(seed)).await {
          Ok(Ok(conn)) => conn,
          Ok(Err(err)) => {
            seed_err_li[idx] = format!("connect `{seed}` failed: {err}");
            continue;
          }
          Err(_) => {
            seed_err_li[idx] = format!("connect `{seed}` timed out");
            continue;
          }
        };
        RpcClient::new(conn)
      };
      let rpc_timeout = INIT_FORMAT_RPC_TIMEOUT.min(
        deadline
          .saturating_duration_since(Instant::now())
          .max(Duration::from_millis(1)),
      );
      let call = rpc.unary_with_opts::<WireInitFormatReq, WireInitFormatResp>(
        SVC_TOPO,
        M_TOPO_INIT_FORMAT,
        &req,
        CallOpts::default().with_timeout(rpc_timeout),
      );
      match select(stop.wait(), call).await {
        Either::Left(()) => return Err(Error::Stopped),
        Either::Right(Err(err)) => {
          seed_err_li[idx] = format!("init_format RPC to `{seed}` failed: {err}");
        }
        Either::Right(Ok(resp)) => {
          if resp.conflict {
            return Err(Error::Invalid(format!(
              "shard format conflict from `{seed}`: {}",
              if resp.err.is_empty() {
                "seed rejected the requested format"
              } else {
                &resp.err
              }
            )));
          }
          if !resp.ok {
            seed_err_li[idx] = if resp.err.is_empty() {
              format!("init_format rejected by `{seed}`")
            } else {
              resp.err
            };
            continue;
          }
          validate_shard_format(resp.shard_count, resp.route_alg_ver)?;
          if let Some(sc) = requested_shard_count
            && sc != resp.shard_count
          {
            return Err(Error::Invalid(format!(
              "shard format conflict: requested shard_count {sc} but `{seed}` committed {}",
              resp.shard_count
            )));
          }
          return Ok((resp.shard_count, resp.route_alg_ver));
        }
      }
    }
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      return Err(Error::Server(format!(
        "topo init_format failed across seeds: {}",
        format_err(&seed_err_li)
      )));
    }
    if let Either::Left(()) = select(stop.wait(), sleep(backoff.next_equal_jitter().min(rem))).await
    {
      return Err(Error::Stopped);
    }
  }
}

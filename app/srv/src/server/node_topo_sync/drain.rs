//! Seed-backed client helpers for coordinated cross-node cluster drain barriers (`UL1_35`).

use core::{result::Result as CoreResult, time::Duration};
use std::{net::SocketAddr, time::Instant};

use anydb_net::Shutdown;
use anydb_runtime_meta::ResolvedPeerMtlsCfg;
use anydb_spi_type::{NodeEndpointSet, offset_peer_addr};
use hio_exec::{Deadline, Either, join_all, select, timeout_at};

use super::seeds::{
  CONNECT_TIMEOUT, SeedConnCache, SeedRetry, SeedRpcOutcome, SeedUnarySpec,
  ensure_plain_peer_mtls_addrs, send_seed_unary,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::ResolvedRoles,
  server::{
    node::now_ms,
    node_kv::KvNodeMesh,
    node_topo::{
      M_TOPO_DRAIN_BATCH_BEGIN, M_TOPO_DRAIN_BATCH_REPORT,
      drain_batch::{
        WireDrainBatchBeginReq, WireDrainBatchMemberId, WireDrainBatchPhase,
        WireDrainBatchReportReq, WireDrainBatchResp,
      },
    },
  },
};

const BEGIN_RETRY_BUDGET: Duration = Duration::from_secs(10);
const INITIAL_PROBE_BUDGET: Duration = Duration::from_secs(6);
// Must exceed CONNECT_TIMEOUT (1_500ms) so one slow QUIC handshake completes
// before the probe deadline truncates it, while staying under 3_000ms.
const PROBE_ATTEMPT_BUDGET: Duration = Duration::from_millis(2_000);

/// Returns local success or the concrete local flush failure.
fn local_outcome(flushed_ok: bool, flush_err: &str) -> Result<()> {
  if flushed_ok {
    Ok(())
  } else {
    Err(Error::Server(flush_err.to_owned()))
  }
}

/// Keeps the concrete local flush failure visible when a stop interrupts the barrier.
fn stopped_err(flushed_ok: bool, flush_err: &str, message: &str) -> Error {
  if flushed_ok {
    Error::Server(message.to_owned())
  } else {
    Error::Server(flush_err.to_owned())
  }
}

/// Returns the structured stop abort while preserving any concrete local flush failure.
fn stop_outcome(flushed_ok: bool, flush_err: &str) -> Error {
  if flushed_ok {
    Error::Stopped
  } else {
    Error::Server(flush_err.to_owned())
  }
}

fn is_non_retryable_begin_err(reason: &str) -> bool {
  !reason.contains("fenced")
    && !reason.contains("leader")
    && !reason.contains("timed out")
    && !reason.contains("stopped")
    && !reason.contains("dropped")
}

/// Starts or idempotently repeats a coordinated cluster drain batch across witness seeds.
pub async fn begin_cluster_drain_to_seeds(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  batch_id: u64,
  member_li: Vec<WireDrainBatchMemberId>,
  deadline_ms: u64,
  stop: &Shutdown,
) -> Result<WireDrainBatchResp> {
  if seed_addr_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "seed_addr_li cannot be empty for cluster drain begin",
    )));
  }
  let req = WireDrainBatchBeginReq {
    batch_id,
    member_li,
    deadline_ms,
    now_ms: now_ms().max(1),
  };
  let mut cache = SeedConnCache::new();
  let mut retry = SeedRetry::new(BEGIN_RETRY_BUDGET);
  loop {
    cache.fail_until.clear();
    let fut = async {
      send_seed_unary(
        &mut cache,
        seed_addr_li,
        core_idx,
        &req,
        SeedUnarySpec {
          method_id: M_TOPO_DRAIN_BATCH_BEGIN,
          label: "cluster drain begin",
          conn_timeout: CONNECT_TIMEOUT,
          rpc_timeout: Duration::from_secs(3),
          initial_err: "no witness seeds reached",
          total_budget: None,
        },
        |resp: WireDrainBatchResp| -> SeedRpcOutcome<WireDrainBatchResp> {
          if resp.ok {
            SeedRpcOutcome::Done(resp)
          } else if is_non_retryable_begin_err(&resp.reason) {
            SeedRpcOutcome::Fatal(Error::Invalid(resp.reason))
          } else {
            SeedRpcOutcome::RetryNextInvalidate(resp.reason)
          }
        },
      )
      .await
      .map_err(|err| match err {
        Error::Server(msg) => Error::Server(format!("cluster drain begin failed: {msg}")),
        other => other,
      })
    };
    if let Some(resp) = retry.step("cluster drain begin", stop, fut).await? {
      return Ok(resp);
    }
  }
}

/// Sends one `M_TOPO_DRAIN_BATCH_REPORT` query or long-poll request across `seed_addr_li`.
pub async fn report_cluster_drain_to_seeds(
  cache: &mut SeedConnCache,
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  req: &WireDrainBatchReportReq,
) -> CoreResult<WireDrainBatchResp, String> {
  if seed_addr_li.is_empty() {
    return Err(String::from(
      "seed_addr_li cannot be empty for cluster drain report",
    ));
  }
  let rpc_timeout = Duration::from_millis(req.wait_ms.saturating_add(3_000).clamp(3_000, 15_000));
  send_seed_unary(
    cache,
    seed_addr_li,
    core_idx,
    req,
    SeedUnarySpec {
      method_id: M_TOPO_DRAIN_BATCH_REPORT,
      label: "cluster drain report",
      conn_timeout: CONNECT_TIMEOUT,
      rpc_timeout,
      initial_err: "no witness seeds reached",
      total_budget: None,
    },
    |resp: WireDrainBatchResp| -> SeedRpcOutcome<WireDrainBatchResp> {
      if resp.ok {
        SeedRpcOutcome::Done(resp)
      } else {
        SeedRpcOutcome::RetryNextInvalidate(resp.reason)
      }
    },
  )
  .await
  .map_err(|err| match err {
    Error::Server(msg) | Error::Invalid(msg) => msg,
    other => other.to_string(),
  })
}

/// Queries every seed concurrently so one unreachable or stopping witness cannot starve the rest,
/// preferring a report that matches an active batch over an immediate "not found" answer.
async fn probe_cluster_drain_seeds(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  req: &WireDrainBatchReportReq,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  endpoints: Option<&NodeEndpointSet>,
  deadline: Deadline,
) -> CoreResult<WireDrainBatchResp, String> {
  let outcomes = join_all(seed_addr_li.iter().map(|&addr| {
    let peer_mtls = peer_mtls.cloned();
    let endpoints = endpoints.cloned();
    async move {
      let mut cache = SeedConnCache::new().with_peer_mtls(peer_mtls, endpoints);
      let single = [addr];
      match timeout_at(
        deadline,
        report_cluster_drain_to_seeds(&mut cache, &single, core_idx, req),
      )
      .await
      {
        Ok(res) => res,
        Err(_) => Err(format!("cluster drain probe `{addr}` timed out")),
      }
    }
  }))
  .await;
  let mut fallback: Option<WireDrainBatchResp> = None;
  let mut last_err: Option<String> = None;
  for outcome in outcomes {
    match outcome {
      Ok(resp) if resp.found => return Ok(resp),
      Ok(resp) => {
        fallback.get_or_insert(resp);
      }
      Err(err) => {
        let replace = last_err
          .as_ref()
          .is_none_or(|prev| prev.ends_with("timed out") || !err.ends_with("timed out"));
        if replace {
          last_err = Some(err);
        }
      }
    }
  }
  if let Some(resp) = fallback {
    return Ok(resp);
  }
  Err(last_err.unwrap_or_else(|| String::from("no witness seeds reached")))
}

/// Resolved node identity and witness seeds used for coordinated cluster shutdown.
#[derive(Clone)]
pub struct ClusterDrainCtx {
  /// Cluster-wide `spi_node` identifier.
  pub spi_node_id: u64,
  /// Active member incarnation (or boot incarnation when `role-kv` is off).
  pub incarnation: u64,
  /// Consensus witness seed endpoints serving `SVC_TOPO`.
  pub seed_li: Vec<SocketAddr>,
  peer_mtls: Option<ResolvedPeerMtlsCfg>,
  endpoints: Option<NodeEndpointSet>,
}

impl ClusterDrainCtx {
  /// Runs the cross-node usage-persistence drain barrier when an active batch covers this node.
  pub async fn run_barrier(
    &self,
    flushed_ok: bool,
    flush_err: &str,
    stop: &Shutdown,
  ) -> Result<()> {
    wait_cluster_drain_barrier_with_mtls(
      ClusterDrainBarrierReq {
        seed_addr_li: &self.seed_li,
        core_idx: 0,
        node_id: self.spi_node_id,
        incarnation: self.incarnation,
        flushed_ok,
        flush_err,
      },
      self.peer_mtls.as_ref(),
      self.endpoints.as_ref(),
      stop,
    )
    .await
  }
}

/// Resolves the witness RPC endpoints serving `SVC_TOPO`.
pub fn consensus_seed_li(cfg: &DaemonCfg, roles: ResolvedRoles) -> Vec<SocketAddr> {
  let mut seed_li: Vec<SocketAddr> = Vec::new();
  for &(_, addr) in &cfg.node.consensus_peer_li {
    if !seed_li.contains(&addr) {
      seed_li.push(addr);
    }
  }
  if seed_li.is_empty() && roles.consensus {
    for peer_base in cfg
      .dir_services
      .effective_peer_listen_li(cfg.node.peer_listen)
    {
      let witness_addr = offset_peer_addr(peer_base, 2);
      if !seed_li.contains(&witness_addr) {
        seed_li.push(witness_addr);
      }
    }
  }
  seed_li
}

/// Resolves the active `(spi_node_id, incarnation, seed_li)` identity after core 0 backend boot.
pub async fn resolve_cluster_drain_ctx(
  cfg: &DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  mesh: &KvNodeMesh,
  fallback_inc: u64,
) -> ClusterDrainCtx {
  let spi_node_id = u64::from(node_id);
  let seed_li = consensus_seed_li(cfg, roles);
  #[cfg(feature = "role-kv")]
  let incarnation = if roles.kv {
    match mesh.topo.snapshot().await {
      Ok((_, snap)) => snap
        .member_li
        .iter()
        .find(|m| m.id.0 == spi_node_id)
        .map_or(fallback_inc, |m| m.incarnation),
      Err(err) => {
        log::warn!(
          "resolve_cluster_drain_ctx failed to fetch local topo snapshot for node {spi_node_id}, falling back to inc {fallback_inc}: {err}"
        );
        fallback_inc
      }
    }
  } else {
    fallback_inc
  };
  #[cfg(not(feature = "role-kv"))]
  let incarnation = {
    let _ = mesh;
    fallback_inc
  };
  ClusterDrainCtx {
    spi_node_id,
    incarnation,
    seed_li,
    peer_mtls: cfg.dir_services.peer_mtls.clone(),
    endpoints: cfg.dir_services.advertise_endpoint_li.clone(),
  }
}

/// Parameters for [`wait_cluster_drain_barrier`].
pub struct ClusterDrainBarrierReq<'a> {
  /// Consensus witness seed endpoints serving `SVC_TOPO`.
  pub seed_addr_li: &'a [SocketAddr],
  /// Caller core index for outbound QUIC endpoint binding.
  pub core_idx: usize,
  /// Cluster-level `spi_node` identifier.
  pub node_id: u64,
  /// Monotonic member or boot incarnation.
  pub incarnation: u64,
  /// Whether local final usage persistence succeeded.
  pub flushed_ok: bool,
  /// Concrete local error message when `flushed_ok == false`.
  pub flush_err: &'a str,
}

/// Checks whether `(node_id, incarnation)` belongs to an active cluster drain batch and, if so,
/// blocks backend teardown until all expected peers persist final usage (`Released`) or fail.
pub async fn wait_cluster_drain_barrier(
  req: ClusterDrainBarrierReq<'_>,
  stop: &Shutdown,
) -> Result<()> {
  wait_cluster_drain_barrier_with_mtls(req, None, None, stop).await
}

async fn wait_cluster_drain_barrier_with_mtls(
  req: ClusterDrainBarrierReq<'_>,
  peer_mtls: Option<&ResolvedPeerMtlsCfg>,
  endpoints: Option<&NodeEndpointSet>,
  stop: &Shutdown,
) -> Result<()> {
  let ClusterDrainBarrierReq {
    seed_addr_li,
    core_idx,
    node_id,
    incarnation,
    flushed_ok,
    flush_err,
  } = req;
  if seed_addr_li.is_empty() || node_id == 0 || incarnation == 0 {
    return local_outcome(flushed_ok, flush_err);
  }
  ensure_plain_peer_mtls_addrs(seed_addr_li, 2, peer_mtls, endpoints)?;
  let mut cache = SeedConnCache::new().with_peer_mtls(peer_mtls.cloned(), endpoints.cloned());
  let probe_req = WireDrainBatchReportReq {
    batch_id: 0,
    node_id,
    incarnation,
    flushed_ok,
    err: flush_err.to_owned(),
    wait_ms: 0,
    now_ms: now_ms().max(1),
  };
  let mut probe_retry = SeedRetry::new(INITIAL_PROBE_BUDGET);
  let mut resp = loop {
    if stop.hit() {
      return Err(stop_outcome(flushed_ok, flush_err));
    }
    // Bound each attempt inside the retry budget so one stalled seed cannot consume the whole
    // probe window and conceal the concrete transport failure from the retry loop.
    let attempt_budget = probe_retry.remaining().min(PROBE_ATTEMPT_BUDGET);
    let deadline = Deadline::Instant(Instant::now() + attempt_budget);
    let fut = async {
      probe_cluster_drain_seeds(
        seed_addr_li,
        core_idx,
        &probe_req,
        peer_mtls,
        endpoints,
        deadline,
      )
      .await
      .map_err(Error::Server)
    };
    match probe_retry.step("cluster drain probe", stop, fut).await {
      Ok(Some(r)) if !r.found => return local_outcome(flushed_ok, flush_err),
      Ok(Some(r)) => break r,
      Ok(None) => {}
      Err(err) => {
        if stop.hit() {
          return Err(stop_outcome(flushed_ok, flush_err));
        }
        let message = format!(
          "cluster drain probe for node {node_id} inc {incarnation} failed without a reachable witness: {err}"
        );
        log::debug!("{message}");
        return Err(stopped_err(flushed_ok, flush_err, &message));
      }
    }
  };

  loop {
    match resp.phase {
      WireDrainBatchPhase::Released => return local_outcome(flushed_ok, flush_err),
      WireDrainBatchPhase::Failed => {
        let message = format!(
          "cluster drain batch {} failed: {}",
          resp.batch_id, resp.reason
        );
        return if flushed_ok {
          Err(Error::Server(message))
        } else {
          Err(Error::Server(format!("{flush_err}; {message}")))
        };
      }
      WireDrainBatchPhase::None => {
        return Err(stopped_err(
          flushed_ok,
          flush_err,
          &format!(
            "cluster drain batch {} disappeared before release",
            resp.batch_id
          ),
        ));
      }
      WireDrainBatchPhase::Pending => {
        if stop.hit() {
          return Err(stop_outcome(flushed_ok, flush_err));
        }
        let cur_ms = now_ms().max(1);
        if cur_ms > resp.deadline_ms.saturating_add(2_000) {
          return Err(stopped_err(
            flushed_ok,
            flush_err,
            &format!(
              "cluster drain batch {} timed out waiting for peers",
              resp.batch_id
            ),
          ));
        }
        let wait_ms = resp.deadline_ms.saturating_sub(cur_ms).clamp(50, 2_500);
        let req = WireDrainBatchReportReq {
          batch_id: resp.batch_id,
          node_id,
          incarnation,
          flushed_ok,
          err: flush_err.to_owned(),
          wait_ms,
          now_ms: cur_ms,
        };
        match select(
          stop.wait(),
          report_cluster_drain_to_seeds(&mut cache, seed_addr_li, core_idx, &req),
        )
        .await
        {
          Either::Left(()) => {
            return Err(stop_outcome(flushed_ok, flush_err));
          }
          Either::Right(Ok(next)) => resp = next,
          Either::Right(Err(err)) => {
            let cur_ms = now_ms().max(1);
            let rem_ms = resp
              .deadline_ms
              .saturating_add(2_000)
              .saturating_sub(cur_ms);
            if rem_ms == 0 {
              return Err(stopped_err(
                flushed_ok,
                flush_err,
                &format!(
                  "cluster drain batch {} failed waiting for witness: {err}",
                  resp.batch_id
                ),
              ));
            }
            log::debug!(
              "cluster drain batch {} report retrying after: {err}",
              resp.batch_id
            );
            let mut retry = SeedRetry::new(Duration::from_millis(rem_ms));
            resp = loop {
              if stop.hit() {
                return Err(stop_outcome(flushed_ok, flush_err));
              }
              cache.fail_until.clear();
              let retry_now_ms = now_ms().max(1);
              let retry_req = WireDrainBatchReportReq {
                batch_id: resp.batch_id,
                node_id,
                incarnation,
                flushed_ok,
                err: flush_err.to_owned(),
                wait_ms: resp
                  .deadline_ms
                  .saturating_sub(retry_now_ms)
                  .clamp(50, 2_500),
                now_ms: retry_now_ms,
              };
              let fut = async {
                report_cluster_drain_to_seeds(&mut cache, seed_addr_li, core_idx, &retry_req)
                  .await
                  .map_err(Error::Server)
              };
              match retry.step("cluster drain report", stop, fut).await {
                Ok(Some(next)) => break next,
                Ok(None) => {}
                Err(retry_err) => {
                  if stop.hit() {
                    return Err(stop_outcome(flushed_ok, flush_err));
                  }
                  return Err(stopped_err(
                    flushed_ok,
                    flush_err,
                    &format!(
                      "cluster drain batch {} failed waiting for witness: {retry_err}",
                      resp.batch_id
                    ),
                  ));
                }
              }
            };
          }
        }
      }
    }
  }
}

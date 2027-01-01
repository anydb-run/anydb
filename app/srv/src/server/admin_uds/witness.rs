//! Witness-only `0600` local admin UDS handler and tenant admin witness forwarding.

use core::{net::SocketAddr, result::Result as CoreResult, time::Duration};
use std::path::PathBuf;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
use std::rc::Rc;

#[cfg(feature = "role-consensus")]
use anydb_admin_proto::{
  AdminUdsChallenge, current_epoch_ms, decode_uds_payload, encode_uds_frame, random_challenge_nonce,
};
use anydb_admin_proto::{AdminUdsRequest, AdminUdsResponse};
#[cfg(feature = "role-consensus")]
use anydb_net::Shutdown;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
use anydb_spi_kv::KvStore;
use anydb_spi_type::MAX_NODE_ENDPOINTS;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
use anydb_tenant::TenantPlane;
use hio_chan::{MAsyncTx, mpmc};
use hio_exec::timeout;
#[cfg(feature = "role-consensus")]
use hio_exec::{cold_pin, try_spawn_local_in};
#[cfg(feature = "role-consensus")]
use hio_trait::Shutdown as IoShutdown;

#[cfg(feature = "mail_send")]
use super::AdminMailInitCfg;
use super::AdminUdsCtrl;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
use super::BootGate;
#[cfg(feature = "role-consensus")]
use super::uds_io::{
  bind_0600_admin_uds, read_uds_frame, run_admin_uds_listener, write_all_uds, write_response_frame,
};
#[cfg(feature = "mail_send")]
use crate::server::obj_adapter::NodeObjStore;
#[cfg(feature = "role-consensus")]
use crate::{error::Error, server::sched::BACKGROUND_GROUP};
use crate::{
  error::Result,
  server::{
    bootstrap::WorkerHandle,
    node_witness::{WitnessCtrlCmd, WitnessCtrlTx},
  },
};

#[cfg(feature = "role-consensus")]
type UnixStream = hio_uds::UnixStream<hio::PlatDriver>;

/// Starts the tenant-capable admin UDS listener with optional mail post-init hooks.
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
pub(in crate::server) async fn start_admin_uds_boot<B: KvStore + Clone + 'static>(
  plane: Rc<TenantPlane<B>>,
  socket_path: PathBuf,
  node_key_path: Option<PathBuf>,
  gate: BootGate,
  #[cfg(feature = "mail_send")] mail_init: AdminMailInitCfg<NodeObjStore>,
  ctrl: AdminUdsCtrl<'_>,
) -> Result<WorkerHandle> {
  #[cfg(feature = "mail_send")]
  {
    super::tenant_uds::start_admin_uds_task_with_mail(
      plane,
      socket_path,
      node_key_path,
      gate,
      mail_init,
      ctrl,
    )
    .await
  }
  #[cfg(not(feature = "mail_send"))]
  {
    start_admin_uds_plain(plane, socket_path, node_key_path, gate, ctrl).await
  }
}

#[cfg(all(
  not(feature = "mail_send"),
  any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns"
  )
))]
async fn start_admin_uds_plain<B: KvStore + Clone + 'static>(
  plane: Rc<TenantPlane<B>>,
  socket_path: PathBuf,
  node_key_path: Option<PathBuf>,
  gate: BootGate,
  ctrl: AdminUdsCtrl<'_>,
) -> Result<WorkerHandle> {
  super::tenant_uds::start_admin_uds_task(plane, socket_path, node_key_path, gate, ctrl).await
}

fn witness_disabled(message: &str) -> AdminUdsResponse {
  AdminUdsResponse {
    ok: false,
    message: String::from(message),
    api_token: None,
  }
}

async fn send_witness_cmd<T: Send>(
  tx: &WitnessCtrlTx,
  make_cmd: impl FnOnce(MAsyncTx<mpmc::One<Result<T>>>) -> WitnessCtrlCmd,
) -> CoreResult<T, String> {
  let (reply_tx, reply_rx) = mpmc::one_async();
  if tx.send(make_cmd(reply_tx)).await.is_err() {
    return Err(String::from("witness unavailable"));
  }
  match timeout(Duration::from_secs(15), reply_rx.recv()).await {
    Ok(Ok(Ok(val))) => Ok(val),
    Ok(Ok(Err(err))) => Err(err.to_string()),
    _ => Err(String::from("witness timeout")),
  }
}

fn parse_addr(addr: &str) -> CoreResult<SocketAddr, String> {
  addr
    .trim()
    .parse::<SocketAddr>()
    .map_err(|err| format!("invalid witness addr `{addr}`: {err}"))
}

fn parse_addr_li(addr_li: Vec<String>) -> CoreResult<Vec<SocketAddr>, String> {
  if addr_li.is_empty() {
    return Err(String::from("witness endpoint list must not be empty"));
  }
  let mut out = Vec::with_capacity(addr_li.len());
  for raw in addr_li {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
      return Err(String::from("witness addr must not be empty"));
    }
    let addr = parse_addr(trimmed)?;
    if !out.contains(&addr) {
      if out.len() >= MAX_NODE_ENDPOINTS {
        return Err(format!(
          "witness endpoints exceed MAX_NODE_ENDPOINTS ({MAX_NODE_ENDPOINTS})"
        ));
      }
      out.push(addr);
    }
  }
  Ok(out)
}

/// Handles witness UDS control commands, returning disabled when no channel is attached.
pub(super) async fn handle_witness_request(
  witness_tx: Option<&WitnessCtrlTx>,
  req: AdminUdsRequest,
) -> AdminUdsResponse {
  let Some(tx) = witness_tx else {
    return witness_disabled("witness disabled");
  };
  match req {
    AdminUdsRequest::WitnessStatus => {
      match send_witness_cmd(tx, |reply| WitnessCtrlCmd::Status { reply }).await {
        Ok(st) => match sonic_rs::to_string(&st) {
          Ok(message) => AdminUdsResponse {
            ok: true,
            message,
            api_token: None,
          },
          Err(err) => witness_disabled(&format!("witness status encode failed: {err}")),
        },
        Err(err) => witness_disabled(&err),
      }
    }
    AdminUdsRequest::WitnessAddCandidate { node_id, addr } => {
      let addr = match parse_addr(&addr) {
        Ok(addr) => addr,
        Err(err) => return witness_disabled(&err),
      };
      match send_witness_cmd(tx, |reply| WitnessCtrlCmd::AddCandidate {
        peer_id: node_id,
        addr,
        reply,
      })
      .await
      {
        Ok(()) => AdminUdsResponse {
          ok: true,
          message: String::from("candidate added"),
          api_token: None,
        },
        Err(err) => witness_disabled(&err),
      }
    }
    AdminUdsRequest::WitnessAddCandidateEndpoints { node_id, addr_li } => {
      if node_id == 0 {
        return witness_disabled("cluster node_id must be non-zero");
      }
      let parsed = match parse_addr_li(addr_li) {
        Ok(list) => list,
        Err(err) => return witness_disabled(&err),
      };
      match send_witness_cmd(tx, |reply| WitnessCtrlCmd::AddCandidateEndpoints {
        peer_id: node_id,
        addr_li: parsed,
        reply,
      })
      .await
      {
        Ok(()) => AdminUdsResponse {
          ok: true,
          message: String::from("candidate added"),
          api_token: None,
        },
        Err(err) => witness_disabled(&err),
      }
    }
    AdminUdsRequest::WitnessBeginReconfig { voters, candidates } => {
      let mut candidate_addrs = Vec::with_capacity(candidates.len());
      for (node_id, addr) in candidates {
        let addr = match parse_addr(&addr) {
          Ok(addr) => addr,
          Err(err) => return witness_disabled(&err),
        };
        candidate_addrs.push((node_id, addr));
      }
      match send_witness_cmd(tx, |reply| WitnessCtrlCmd::BeginReconfig {
        target_voters: voters,
        candidate_addrs,
        reply,
      })
      .await
      {
        Ok(()) => AdminUdsResponse {
          ok: true,
          message: String::from("reconfiguration started"),
          api_token: None,
        },
        Err(err) => witness_disabled(&err),
      }
    }
    AdminUdsRequest::WitnessBeginReconfigEndpoints {
      voter_li,
      candidate_li,
    } => {
      if voter_li.is_empty() {
        return witness_disabled("voters must not be empty");
      }
      if voter_li.contains(&0) {
        return witness_disabled("cluster node_id must be non-zero");
      }
      let mut parsed_li: Vec<(u32, Vec<SocketAddr>)> = Vec::with_capacity(candidate_li.len());
      for (node_id, addr_li) in candidate_li {
        if node_id == 0 {
          return witness_disabled("cluster node_id must be non-zero");
        }
        let addrs = match parse_addr_li(addr_li) {
          Ok(list) => list,
          Err(err) => return witness_disabled(&err),
        };
        if let Some((_, existing)) = parsed_li.iter_mut().find(|(id, _)| *id == node_id) {
          for addr in addrs {
            if !existing.contains(&addr) {
              if existing.len() >= MAX_NODE_ENDPOINTS {
                return witness_disabled(&format!(
                  "witness endpoints exceed MAX_NODE_ENDPOINTS ({MAX_NODE_ENDPOINTS})"
                ));
              }
              existing.push(addr);
            }
          }
        } else {
          parsed_li.push((node_id, addrs));
        }
      }
      match send_witness_cmd(tx, |reply| WitnessCtrlCmd::BeginReconfigEndpoints {
        target_voter_li: voter_li,
        candidate_li: parsed_li,
        reply,
      })
      .await
      {
        Ok(()) => AdminUdsResponse {
          ok: true,
          message: String::from("reconfiguration started"),
          api_token: None,
        },
        Err(err) => witness_disabled(&err),
      }
    }
    _ => witness_disabled("witness-only admin uds"),
  }
}

#[cfg(feature = "role-consensus")]
async fn handle_witness_uds_client(mut stream: UnixStream, tx: WitnessCtrlTx) -> Result<()> {
  let challenge = AdminUdsChallenge {
    nonce: random_challenge_nonce().map_err(|err| Error::Server(err.to_string()))?,
    ts_ms: current_epoch_ms().map_err(|err| Error::Server(err.to_string()))?,
  };
  let ch_frame = encode_uds_frame(&challenge)
    .map_err(|err| Error::Server(format!("challenge encode failed: {err}")))?;
  write_all_uds(&mut stream, ch_frame).await?;
  let req_buf = read_uds_frame(&mut stream).await?;
  let resp = match decode_uds_payload::<AdminUdsRequest>(&req_buf) {
    Ok(req) => handle_witness_request(Some(&tx), req).await,
    Err(err) => AdminUdsResponse {
      ok: false,
      message: format!("invalid admin request: {err}"),
      api_token: None,
    },
  };
  write_response_frame(&mut stream, &resp).await?;
  let _ = stream.shutdown(IoShutdown::Both).await;
  let _ = stream.close().await;
  Ok(())
}

/// Binds the strict `0600` witness-only local admin UDS listener task.
#[cfg(feature = "role-consensus")]
pub(in crate::server) async fn start_witness_admin_uds_task(
  socket_path: PathBuf,
  stop: &Shutdown,
  witness_tx: WitnessCtrlTx,
) -> Result<WorkerHandle> {
  let listener = bind_0600_admin_uds(&socket_path).await?;
  let cleanup_path = socket_path.clone();
  let task_stop = stop.clone();
  let witness_handler = move |stream| {
    let client_tx = witness_tx.clone();
    async move { handle_witness_uds_client(stream, client_tx).await }
  };
  match try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      run_admin_uds_listener(listener, task_stop, socket_path, witness_handler).await;
    }),
  ) {
    Ok(handle) => Ok(handle),
    Err(err) => {
      let _ = hio_fs::remove_file(&*hio::current_driver(), &cleanup_path).await;
      Err(Error::Server(format!(
        "failed to spawn admin uds task: {err}"
      )))
    }
  }
}

//! Witness consensus control HTTP endpoints (`IF51`).

use core::{net::SocketAddr, result::Result as CoreResult, time::Duration};

use anydb_spi_type::MAX_NODE_ENDPOINTS;
use hio_chan::{MAsyncTx, mpmc};
use hio_exec::timeout;
use hio_http_base::vocab::StatusCode;
use hio_srv::{Ctx, Response};
use serde::Deserialize;

use super::{AdminState, OkReply, json_error, json_response, json_serialize};
use crate::{
  error::Result,
  server::node_witness::{WitnessCtrlCmd, WitnessCtrlTx},
};

#[derive(Deserialize)]
struct WitnessCandidateBody {
  node_id: u32,
  #[serde(default)]
  addr: Option<String>,
  #[serde(default)]
  addr_li: Vec<String>,
}

#[derive(Deserialize)]
struct WitnessReconfigBody {
  voters: Vec<u32>,
  #[serde(default)]
  candidates: Vec<WitnessCandidateBody>,
}

fn push_unique_addr(out: &mut Vec<SocketAddr>, raw: &str) -> CoreResult<(), String> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return Err(String::from("candidate addr must not be empty"));
  }
  let addr: SocketAddr = trimmed
    .parse()
    .map_err(|err| format!("invalid candidate addr `{trimmed}`: {err}"))?;
  if !out.contains(&addr) {
    if out.len() >= MAX_NODE_ENDPOINTS {
      return Err(format!(
        "candidate endpoints exceed MAX_NODE_ENDPOINTS ({MAX_NODE_ENDPOINTS})"
      ));
    }
    out.push(addr);
  }
  Ok(())
}

fn parse_candidate_body(
  body: WitnessCandidateBody,
) -> CoreResult<(u32, Vec<SocketAddr>, bool), String> {
  if body.node_id == 0 {
    return Err(String::from("cluster node_id must be non-zero"));
  }
  let single_legacy = body.addr.is_some() && body.addr_li.is_empty();
  let mut out = Vec::with_capacity(usize::from(body.addr.is_some()) + body.addr_li.len());
  if let Some(raw) = body.addr.as_deref() {
    push_unique_addr(&mut out, raw)?;
  }
  for raw in &body.addr_li {
    push_unique_addr(&mut out, raw)?;
  }
  if out.is_empty() {
    return Err(String::from("candidate endpoint list must not be empty"));
  }
  Ok((body.node_id, out, single_legacy))
}

async fn send_witness_cmd<T: Send>(
  tx: &WitnessCtrlTx,
  make_cmd: impl FnOnce(MAsyncTx<mpmc::One<Result<T>>>) -> WitnessCtrlCmd,
) -> CoreResult<T, Box<Response>> {
  let (reply_tx, reply_rx) = mpmc::one_async();
  if tx.send(make_cmd(reply_tx)).await.is_err() {
    return Err(Box::new(json_error(
      StatusCode::SERVICE_UNAVAILABLE,
      "witness unavailable",
    )));
  }
  match timeout(Duration::from_secs(15), reply_rx.recv()).await {
    Ok(Ok(Ok(val))) => Ok(val),
    Ok(Ok(Err(err))) => Err(Box::new(json_error(
      StatusCode::BAD_REQUEST,
      &err.to_string(),
    ))),
    _ => Err(Box::new(json_error(
      StatusCode::GATEWAY_TIMEOUT,
      "witness timeout",
    ))),
  }
}

pub(super) async fn witness_status(ctx: Ctx<AdminState>) -> Response {
  let Some(tx) = ctx.state().witness_tx.as_ref() else {
    return json_error(StatusCode::SERVICE_UNAVAILABLE, "witness disabled");
  };
  match send_witness_cmd(tx, |reply| WitnessCtrlCmd::Status { reply }).await {
    Ok(st) => match sonic_rs::to_vec(&st) {
      Ok(body) => json_response(StatusCode::OK, body),
      Err(err) => json_error(StatusCode::INTERNAL_SERVER_ERROR, &err.to_string()),
    },
    Err(resp) => *resp,
  }
}

pub(super) async fn witness_add_candidate(ctx: Ctx<AdminState>) -> Response {
  let Some(tx) = ctx.state().witness_tx.as_ref() else {
    return json_error(StatusCode::SERVICE_UNAVAILABLE, "witness disabled");
  };
  let body: WitnessCandidateBody = match sonic_rs::from_slice(ctx.body()) {
    Ok(v) => v,
    Err(err) => {
      return json_error(StatusCode::BAD_REQUEST, &err.to_string());
    }
  };
  let (node_id, addr_li, single_legacy) = match parse_candidate_body(body) {
    Ok(parsed) => parsed,
    Err(err) => return json_error(StatusCode::BAD_REQUEST, &err),
  };
  let res = if single_legacy {
    let Some(addr) = addr_li.into_iter().next() else {
      return json_error(
        StatusCode::BAD_REQUEST,
        "candidate endpoint list must not be empty",
      );
    };
    send_witness_cmd(tx, |reply| WitnessCtrlCmd::AddCandidate {
      peer_id: node_id,
      addr,
      reply,
    })
    .await
  } else {
    send_witness_cmd(tx, |reply| WitnessCtrlCmd::AddCandidateEndpoints {
      peer_id: node_id,
      addr_li,
      reply,
    })
    .await
  };
  match res {
    Ok(()) => json_serialize(StatusCode::OK, &OkReply { ok: true }),
    Err(resp) => *resp,
  }
}

pub(super) async fn witness_begin_reconfig(ctx: Ctx<AdminState>) -> Response {
  let Some(tx) = ctx.state().witness_tx.as_ref() else {
    return json_error(StatusCode::SERVICE_UNAVAILABLE, "witness disabled");
  };
  let body: WitnessReconfigBody = match sonic_rs::from_slice(ctx.body()) {
    Ok(v) => v,
    Err(err) => {
      return json_error(StatusCode::BAD_REQUEST, &err.to_string());
    }
  };
  if body.voters.is_empty() {
    return json_error(StatusCode::BAD_REQUEST, "voters must not be empty");
  }
  if body.voters.contains(&0) {
    return json_error(StatusCode::BAD_REQUEST, "cluster node_id must be non-zero");
  }
  let mut all_single_legacy = true;
  let mut merged: Vec<(u32, Vec<SocketAddr>)> = Vec::with_capacity(body.candidates.len());
  for c in body.candidates {
    let (node_id, addr_li, single_legacy) = match parse_candidate_body(c) {
      Ok(parsed) => parsed,
      Err(err) => return json_error(StatusCode::BAD_REQUEST, &err),
    };
    if !single_legacy {
      all_single_legacy = false;
    }
    if let Some((_, existing)) = merged.iter_mut().find(|(id, _)| *id == node_id) {
      all_single_legacy = false;
      for addr in addr_li {
        if !existing.contains(&addr) {
          if existing.len() >= MAX_NODE_ENDPOINTS {
            return json_error(
              StatusCode::BAD_REQUEST,
              &format!("candidate endpoints exceed MAX_NODE_ENDPOINTS ({MAX_NODE_ENDPOINTS})"),
            );
          }
          existing.push(addr);
        }
      }
    } else {
      merged.push((node_id, addr_li));
    }
  }
  let res = if all_single_legacy {
    let candidate_addrs = merged
      .into_iter()
      .filter_map(|(id, li)| li.into_iter().next().map(|addr| (id, addr)))
      .collect();
    send_witness_cmd(tx, |reply| WitnessCtrlCmd::BeginReconfig {
      target_voters: body.voters,
      candidate_addrs,
      reply,
    })
    .await
  } else {
    send_witness_cmd(tx, |reply| WitnessCtrlCmd::BeginReconfigEndpoints {
      target_voter_li: body.voters,
      candidate_li: merged,
      reply,
    })
    .await
  };
  match res {
    Ok(()) => json_serialize(StatusCode::OK, &OkReply { ok: true }),
    Err(resp) => *resp,
  }
}

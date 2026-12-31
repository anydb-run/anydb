//! Witness consensus control HTTP endpoints (`IF51`).

use core::{net::SocketAddr, result::Result as CoreResult, time::Duration};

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
  addr: String,
}

#[derive(Deserialize)]
struct WitnessReconfigBody {
  voters: Vec<u32>,
  #[serde(default)]
  candidates: Vec<WitnessCandidateBody>,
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
  let addr: SocketAddr = match body.addr.parse() {
    Ok(a) => a,
    Err(err) => {
      return json_error(StatusCode::BAD_REQUEST, &err.to_string());
    }
  };
  match send_witness_cmd(tx, |reply| WitnessCtrlCmd::AddCandidate {
    peer_id: body.node_id,
    addr,
    reply,
  })
  .await
  {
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
  let mut candidate_addrs = Vec::with_capacity(body.candidates.len());
  for c in body.candidates {
    let Ok(addr) = c.addr.parse::<SocketAddr>() else {
      return json_error(StatusCode::BAD_REQUEST, "invalid candidate addr");
    };
    candidate_addrs.push((c.node_id, addr));
  }
  match send_witness_cmd(tx, |reply| WitnessCtrlCmd::BeginReconfig {
    target_voters: body.voters,
    candidate_addrs,
    reply,
  })
  .await
  {
    Ok(()) => json_serialize(StatusCode::OK, &OkReply { ok: true }),
    Err(resp) => *resp,
  }
}

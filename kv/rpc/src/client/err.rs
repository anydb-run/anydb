//! Client-side budget and typed [`RouteRetryErr<KvRpcErr>`] helpers.

use anydb_cluster_route::{RouteErr, RouteRetryErr, TransportKind};
use anydb_spi_type::DeadlineMs;
use hio_rpc::{CallBudget, RpcErr};

use crate::{
  proto::{KvRpcErr, decode_err},
  proto_validate::deadline_ms_from_remaining,
};

pub(super) type ClientErr = RouteRetryErr<KvRpcErr>;

/// Builds a structured transport routing error.
pub(super) fn route_transport_err(kind: TransportKind, detail: impl Into<Box<str>>) -> RouteErr {
  RouteErr::Transport {
    kind,
    detail: detail.into(),
  }
}

/// Builds a structured route deadline timeout error.
pub(super) fn timeout_err() -> ClientErr {
  RouteRetryErr::Route(route_transport_err(TransportKind::Timeout, "timeout"))
}

/// Maps a client-side budget or deadline error into a structured route timeout.
pub(super) fn deadline_err(err: KvRpcErr) -> ClientErr {
  match err {
    KvRpcErr::Timeout => timeout_err(),
    other => RouteRetryErr::App(other),
  }
}

pub(super) fn check_budget(budget: CallBudget) -> Result<(), ClientErr> {
  if budget.is_expired() {
    return Err(timeout_err());
  }
  Ok(())
}

pub(super) fn deadline_from_budget(budget: CallBudget) -> Result<DeadlineMs, KvRpcErr> {
  let rem = budget.remaining().ok_or(KvRpcErr::Timeout)?;
  deadline_ms_from_remaining(rem)
}

/// Maps a routing error into the corresponding [`KvRpcErr`].
pub(crate) fn route_err_to_kv(err: RouteErr) -> KvRpcErr {
  match err {
    RouteErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    } => KvRpcErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    },
    RouteErr::Transport {
      kind: TransportKind::Timeout,
      ..
    } => KvRpcErr::Timeout,
    RouteErr::NotRoutable(_)
    | RouteErr::NoActiveNode
    | RouteErr::RetryExhausted { .. }
    | RouteErr::Transport { .. } => KvRpcErr::Unavailable(err.to_string().into()),
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}

pub(super) fn client_err_to_kv(err: ClientErr) -> KvRpcErr {
  match err {
    RouteRetryErr::App(e) => e,
    RouteRetryErr::Route(route_err) => route_err_to_kv(route_err),
  }
}

pub(super) fn map_rpc_err(err: RpcErr) -> ClientErr {
  match &err {
    RpcErr::Timeout => timeout_err(),
    RpcErr::Status { code, msg } => RouteRetryErr::App(decode_err(*code, msg)),
    RpcErr::Closed => RouteRetryErr::Route(route_transport_err(
      TransportKind::ConnectionClosed,
      "rpc closed",
    )),
    RpcErr::Draining => RouteRetryErr::Route(route_transport_err(
      TransportKind::Draining,
      "rpc peer draining",
    )),
    RpcErr::Overloaded | RpcErr::StreamLimit => RouteRetryErr::Route(route_transport_err(
      TransportKind::Overloaded,
      "rpc overloaded",
    )),
    RpcErr::Transport(_) => {
      RouteRetryErr::Route(route_transport_err(TransportKind::Other, err.to_string()))
    }
    RpcErr::Canceled | RpcErr::Codec(_) => {
      RouteRetryErr::App(KvRpcErr::Internal(err.to_string().into()))
    }
  }
}

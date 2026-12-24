//! Client-side budget and typed [`RouteRetryErr<KvRpcErr>`] helpers (zero string serialization).

use anydb_cluster_route::{RouteErr, RouteRetryErr};
use anydb_spi_type::DeadlineMs;
use hio_rpc::{CallBudget, RpcErr};

use crate::proto::{KvRpcErr, decode_err};

pub(super) type ClientErr = RouteRetryErr<KvRpcErr>;

pub(super) fn check_budget(budget: CallBudget) -> Result<(), ClientErr> {
  if budget.is_expired() {
    return Err(RouteRetryErr::App(KvRpcErr::Timeout));
  }
  Ok(())
}

pub(super) fn deadline_from_budget(budget: CallBudget) -> Result<DeadlineMs, KvRpcErr> {
  let rem = budget.remaining().ok_or(KvRpcErr::Timeout)?;
  let now_ms = hio_exec::try_now_ms()
    .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?;
  let delta_ms = u64::try_from(rem.as_millis()).unwrap_or(u64::MAX).max(1);
  Ok(DeadlineMs::new(now_ms.saturating_add(delta_ms)))
}

pub(super) fn client_err_to_kv(err: ClientErr) -> KvRpcErr {
  match err {
    RouteRetryErr::App(e) => e,
    RouteRetryErr::Route(RouteErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    }) => KvRpcErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    },
    RouteRetryErr::Route(other) => KvRpcErr::Internal(other.to_string().into()),
  }
}

pub(super) fn client_err_to_route(err: ClientErr) -> RouteErr {
  match err {
    RouteRetryErr::Route(r) => r,
    RouteRetryErr::App(KvRpcErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    }) => RouteErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    },
    RouteRetryErr::App(KvRpcErr::Timeout) => RouteErr::Transport(Box::from("timeout")),
    RouteRetryErr::App(other) => RouteErr::Transport(other.to_string().into()),
  }
}

pub(super) fn map_rpc_err(err: RpcErr) -> ClientErr {
  match err {
    RpcErr::Timeout => RouteRetryErr::App(KvRpcErr::Timeout),
    RpcErr::Status { code, msg } => RouteRetryErr::App(decode_err(code, &msg)),
    RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Draining => {
      RouteRetryErr::Route(RouteErr::Transport(err.to_string().into()))
    }
    other => RouteRetryErr::App(KvRpcErr::Internal(other.to_string().into())),
  }
}

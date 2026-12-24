//! Client-side budget and `RouteErr` <-> `KvRpcErr` mapping helpers.

use anydb_cluster_route::{RouteErr, RouteResult};
use anydb_spi_type::{DeadlineMs, NodeId, ShardId};
use hio_rpc::{CallBudget, RpcErr};

use crate::proto::{KvRpcErr, decode_err};

pub(super) fn check_budget(budget: CallBudget) -> RouteResult<()> {
  if budget.is_expired() {
    return Err(RouteErr::Transport(Box::from("__kv_err:timeout")));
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

pub(super) fn map_kv_err(err: KvRpcErr) -> RouteErr {
  let tag = match err {
    KvRpcErr::StaleEpoch {
      shard,
      expected,
      hint_owner,
    } => {
      return RouteErr::StaleEpoch {
        shard,
        expected,
        hint_owner,
      };
    }
    KvRpcErr::KeyLocked => "__kv_err:key_locked",
    KvRpcErr::Conflict => "__kv_err:conflict",
    KvRpcErr::AlreadyExists => "__kv_err:already_exists",
    KvRpcErr::KeyNotFound => "__kv_err:key_not_found",
    KvRpcErr::VersionMismatch => "__kv_err:version_mismatch",
    KvRpcErr::Timeout => "__kv_err:timeout",
    KvRpcErr::InvalidRange => "__kv_err:invalid_range",
    KvRpcErr::KeyTooLarge => "__kv_err:key_too_large",
    KvRpcErr::NotOwner { expected, actual } => {
      return RouteErr::Transport(format!("__kv_err:not_owner:{}:{}", expected.0, actual.0).into());
    }
    KvRpcErr::NotHeld(shard) => {
      return RouteErr::Transport(format!("__kv_err:not_held:{}", shard.0).into());
    }
    KvRpcErr::CdcCursorExpired {
      shard,
      cursor_ms,
      cursor_log,
      cursor_seq,
    } => {
      return RouteErr::Transport(
        format!(
          "__kv_err:cdc_expired:{}:{cursor_ms}:{cursor_log}:{cursor_seq}",
          shard.0
        )
        .into(),
      );
    }
    KvRpcErr::Unavailable(msg) => {
      return RouteErr::Transport(format!("__kv_err:unavailable:{msg}").into());
    }
    other => return RouteErr::Transport(other.to_string().into()),
  };
  RouteErr::Transport(Box::from(tag))
}

pub(super) fn route_to_kv_err(err: RouteErr) -> KvRpcErr {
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
    RouteErr::Transport(msg) => match msg.as_ref() {
      "__kv_err:key_locked" => KvRpcErr::KeyLocked,
      "__kv_err:conflict" => KvRpcErr::Conflict,
      "__kv_err:already_exists" => KvRpcErr::AlreadyExists,
      "__kv_err:key_not_found" => KvRpcErr::KeyNotFound,
      "__kv_err:version_mismatch" => KvRpcErr::VersionMismatch,
      "__kv_err:timeout" => KvRpcErr::Timeout,
      "__kv_err:invalid_range" => KvRpcErr::InvalidRange,
      "__kv_err:key_too_large" => KvRpcErr::KeyTooLarge,
      s if s.starts_with("__kv_err:not_owner:") => {
        let mut p = s["__kv_err:not_owner:".len()..].split(':');
        match (
          p.next().and_then(|v| v.parse().ok()),
          p.next().and_then(|v| v.parse().ok()),
        ) {
          (Some(e), Some(a)) => KvRpcErr::NotOwner {
            expected: NodeId(e),
            actual: NodeId(a),
          },
          _ => KvRpcErr::Internal(msg),
        }
      }
      s if s.starts_with("__kv_err:not_held:") => match s["__kv_err:not_held:".len()..].parse() {
        Ok(sh) => KvRpcErr::NotHeld(ShardId(sh)),
        Err(_) => KvRpcErr::Internal(msg),
      },
      s if s.starts_with("__kv_err:cdc_expired:") => {
        let mut p = s["__kv_err:cdc_expired:".len()..].split(':');
        match (
          p.next().and_then(|v| v.parse().ok()),
          p.next().and_then(|v| v.parse().ok()),
          p.next().and_then(|v| v.parse().ok()),
          p.next().and_then(|v| v.parse().ok()),
        ) {
          (Some(sh), Some(ms), Some(log), Some(seq)) => KvRpcErr::CdcCursorExpired {
            shard: ShardId(sh),
            cursor_ms: ms,
            cursor_log: log,
            cursor_seq: seq,
          },
          _ => KvRpcErr::Internal(msg),
        }
      }
      s if s.starts_with("__kv_err:unavailable:") => {
        KvRpcErr::Unavailable(Box::from(&s["__kv_err:unavailable:".len()..]))
      }
      _ => KvRpcErr::Internal(msg),
    },
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}

pub(super) fn map_rpc_err(err: RpcErr) -> RouteErr {
  match err {
    RpcErr::Timeout => RouteErr::Transport(Box::from("__kv_err:timeout")),
    RpcErr::Status { code, msg } => map_kv_err(decode_err(code, &msg)),
    other => RouteErr::Transport(other.to_string().into()),
  }
}

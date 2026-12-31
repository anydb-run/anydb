//! Structured shard lease acquisition error and options (`RV19_05` + `RV29_01` + `SY1_44`).

use core::{
  error::Error as CoreError, fmt, future::Future, result::Result as CoreResult, time::Duration,
};
use std::time::Instant;

use anydb_kv_rpc::KvRpcErr;
use anydb_kv_shard::RemoteLeaseClient;
use anydb_net::Shutdown;
use anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi};
use anydb_spi_type::{NodeId, ShardId};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, select, sleep};

use crate::error::{Error, Result};

const ACQUIRE_RETRY_INIT: Duration = Duration::from_millis(25);
const ACQUIRE_RETRY_MAX: Duration = Duration::from_millis(250);
const POST_HANDOFF_GRACE_MAX: Duration = Duration::from_secs(60);

/// Structured shard lease acquisition failure (`RV19_05` + `RV29_01` + `SY1_44`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcquireErr {
  /// Ownership was fenced permanently (`KvRpcErr::NotHeld`).
  Fenced { shard_id: u64, detail: String },
  /// Lease epoch moved ahead concurrently during handoff (`KvRpcErr::NotHeld`;
  /// retryable only when topology still assigns ownership to this node).
  StaleEpoch { shard_id: u64, detail: String },
  /// Active shard lease is already held by another peer node (`KvRpcErr::NotHeld`).
  HeldByPeer {
    shard_id: u64,
    owner: u64,
    detail: String,
  },
  /// Active shard lease on the witness has not expired yet (`DriverErr::LeaseActive`).
  LeaseActive { shard_id: u64, detail: String },
  /// Transient leadership, quorum, lease expiry, IO, or routing unavailability.
  Unavailable { shard_id: u64, detail: String },
  /// Non-retryable internal or invalid-argument failure.
  Internal { shard_id: u64, detail: String },
}

impl fmt::Display for AcquireErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Fenced { shard_id, detail } => write!(f, "shard `{shard_id}` acquire fenced: {detail}"),
      Self::StaleEpoch { shard_id, detail } => {
        write!(f, "shard `{shard_id}` acquire stale epoch: {detail}")
      }
      Self::HeldByPeer {
        shard_id,
        owner,
        detail,
      } => write!(f, "shard `{shard_id}` held by peer `{owner}`: {detail}"),
      Self::LeaseActive { shard_id, detail } => {
        write!(f, "shard `{shard_id}` active lease not expired: {detail}")
      }
      Self::Unavailable { shard_id, detail } => {
        write!(f, "shard `{shard_id}` acquire unavailable: {detail}")
      }
      Self::Internal { shard_id, detail } => {
        write!(f, "shard `{shard_id}` acquire failed: {detail}")
      }
    }
  }
}

impl CoreError for AcquireErr {}

impl AcquireErr {
  #[must_use]
  pub fn from_driver(shard_id: u64, err: &DriverErr) -> Self {
    let detail = err.to_string();
    match err {
      DriverErr::Fenced => Self::Fenced { shard_id, detail },
      DriverErr::StaleEpoch { .. } => Self::StaleEpoch { shard_id, detail },
      DriverErr::LeaseActive => Self::LeaseActive { shard_id, detail },
      DriverErr::NotLeader { .. }
      | DriverErr::NoQuorum
      | DriverErr::LeaseExpired
      | DriverErr::Partitioned(_)
      | DriverErr::NotRoutable(_)
      | DriverErr::Io(_) => Self::Unavailable { shard_id, detail },
      DriverErr::StaleVer { .. }
      | DriverErr::TornLog { .. }
      | DriverErr::InvalidInput(_)
      | DriverErr::NotFound(_)
      | DriverErr::Internal(_) => Self::Internal { shard_id, detail },
      _ => Self::Internal { shard_id, detail },
    }
  }

  #[must_use]
  pub fn from_srv_err(shard_id: u64, err: Error) -> Self {
    match err {
      Error::Invalid(detail) => Self::Internal { shard_id, detail },
      other => Self::Unavailable {
        shard_id,
        detail: other.to_string(),
      },
    }
  }

  #[inline]
  #[must_use]
  pub const fn is_retryable(&self) -> bool {
    matches!(self, Self::Unavailable { .. })
  }

  #[inline]
  #[must_use]
  pub const fn is_retryable_when_owner(&self, same_owner: bool) -> bool {
    matches!(self, Self::Unavailable { .. })
      || (same_owner && matches!(self, Self::StaleEpoch { .. }))
  }

  #[must_use]
  pub fn into_kv_rpc_err(self, shard: ShardId) -> KvRpcErr {
    match self {
      Self::Fenced { .. }
      | Self::StaleEpoch { .. }
      | Self::HeldByPeer { .. }
      | Self::LeaseActive { .. } => KvRpcErr::NotHeld(shard),
      Self::Unavailable { .. } => KvRpcErr::Unavailable(self.to_string().into()),
      Self::Internal { .. } => KvRpcErr::Internal(self.to_string().into()),
    }
  }
}

/// Options controlling bounded shard lease acquisition retries (`RV29_01`).
#[derive(Debug, Clone, Copy)]
pub struct AcquireLeaseOpts {
  pub shard: ShardId,
  pub self_node: NodeId,
  pub budget: Duration,
  pub retry_quorum: bool,
}

/// Acquires `opts.shard` lease with a single structured retry policy bounded by `opts.budget` (`RV29_01`).
pub async fn acquire_lease_bounded<L, T, F, Fut>(
  lease_client: &mut L,
  opts: AcquireLeaseOpts,
  stop: &Shutdown,
  mut check_owner: F,
) -> CoreResult<LeaseGrant, AcquireErr>
where
  L: LeaseSpi,
  F: FnMut(ShardId) -> Fut,
  Fut: Future<Output = Result<Option<(NodeId, T)>>>,
{
  let AcquireLeaseOpts {
    shard,
    self_node,
    budget,
    retry_quorum,
  } = opts;
  let deadline_at = Instant::now() + budget;
  let grace = budget.saturating_mul(8).min(POST_HANDOFF_GRACE_MAX);
  let mut backoff = ExpBackoff::from_duration(ACQUIRE_RETRY_INIT, ACQUIRE_RETRY_MAX).state();
  let mut not_leader_retries = 0_u8;
  let mut last_err: Option<AcquireErr> = None;
  let stop_err = |err: Option<AcquireErr>, stage: Option<String>| {
    err.unwrap_or_else(|| AcquireErr::Unavailable {
      shard_id: shard.0,
      detail: RemoteLeaseClient::<(), (), (), ()>::acquire_stop_detail(shard.0, stage.as_deref()),
    })
  };
  let timeout_err = |err: Option<AcquireErr>, stage: Option<String>| match (err, stage) {
    (Some(err), None) => err,
    (Some(err), Some(st)) if st == "begin_handoff" => err,
    (prior, st) => AcquireErr::Unavailable {
      shard_id: shard.0,
      detail: RemoteLeaseClient::<(), (), (), ()>::acquire_timeout_detail(
        shard.0,
        st.as_deref(),
        prior.as_ref().map(|e| e as &dyn fmt::Display),
      ),
    },
  };

  loop {
    if stop.hit() {
      return Err(stop_err(last_err, None));
    }

    let attempt = RemoteLeaseClient::<(), (), (), ()>::acquire_with_stage_grace(
      shard,
      deadline_at,
      grace,
      stop.wait(),
      lease_client.acquire(shard),
    )
    .await;
    let (err, is_quorum_err, not_leader_hint) = match attempt {
      Err((true, stage)) => return Err(stop_err(last_err, stage)),
      Err((false, stage)) => return Err(timeout_err(last_err, stage)),
      Ok(Ok(grant)) => return Ok(grant),
      Ok(Err(driver_err)) => {
        let quorum_err = matches!(
          driver_err,
          DriverErr::NoQuorum | DriverErr::Partitioned(_) | DriverErr::NotRoutable(_)
        );
        let nl_hint = match driver_err {
          DriverErr::NotLeader { hint } => Some(hint),
          _ => None,
        };
        (
          AcquireErr::from_driver(shard.0, &driver_err),
          quorum_err,
          nl_hint,
        )
      }
    };

    if !retry_quorum && is_quorum_err {
      return Err(err);
    }
    if let Some(hint) = not_leader_hint {
      not_leader_retries = not_leader_retries.saturating_add(1);
      if not_leader_retries > 2 {
        if let Some(owner) = hint
          && owner != self_node
        {
          return Err(AcquireErr::HeldByPeer {
            shard_id: shard.0,
            owner: owner.0,
            detail: err.to_string(),
          });
        }
        if !retry_quorum {
          return Err(err);
        }
      }
    }

    let retry_unexpired = retry_quorum
      && matches!(err, AcquireErr::LeaseActive { .. })
      && matches!(check_owner(shard).await, Ok(Some((owner, _))) if owner == self_node);
    let same_owner = if matches!(err, AcquireErr::StaleEpoch { .. }) {
      matches!(check_owner(shard).await, Ok(Some((owner, _))) if owner == self_node)
    } else {
      false
    };
    if !retry_unexpired && !err.is_retryable_when_owner(same_owner) {
      return Err(err);
    }
    last_err = Some(err);

    let rem = deadline_at.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      return Err(timeout_err(last_err, None));
    }
    let step = backoff.next_equal_jitter().min(rem);
    if matches!(select(stop.wait(), sleep(step)).await, Either::Left(())) {
      return Err(stop_err(last_err, None));
    }
  }
}

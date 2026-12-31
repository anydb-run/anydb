//! Process-local scan continuation. It never authorizes history reclamation.
//! Each page still requires server admission under the current shard lease.

use anydb_cluster_route::RouteTarget;
use anydb_spi_kv::{KeyRange, KvPair};
use anydb_spi_type::DeadlineMs;
use hio_quic_plain::PlainConn;
use hio_rpc::{CallBudget, RpcConn};
use hio_trait::UdpDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{
  ClusterTxnCoord,
  read_scan::{LATEST, ScanPageCtx},
  scan_merge::ShardMergeState,
};
use crate::{KvLocalStore, KvRpcErr};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ScanBinding {
  Detached,
  Acquire,
  Bound,
}

impl ScanBinding {
  pub(super) fn observe(
    &mut self,
    target: &mut RouteTarget,
    served: RouteTarget,
  ) -> Result<(), KvRpcErr> {
    if *self == Self::Detached {
      return Ok(());
    }
    if served.shard != target.shard
      || served.shard_epoch.is_none_or(|epoch| epoch.0 == 0)
      || (*self == Self::Bound
        && (target.owner != served.owner || target.shard_epoch != served.shard_epoch))
    {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    // Bind even a locked reply. Resolving its intent may require another RPC.
    *target = served;
    *self = Self::Bound;
    Ok(())
  }
}

enum PageState {
  Ready(ScanBinding),
  Exhausted,
  Lost,
}

/// Sequential snapshot reader tied to one coordinator and the original shard set.
/// Dropping the reader releases local state. It is not a durable reader lease.
#[must_use]
pub struct ScanCursor<'a, D: UdpDriver, S, W: WallClock, C: RpcConn = PlainConn<D>> {
  coord: &'a ClusterTxnCoord<D, S, W, C>,
  read_ts: HlcTs,
  deadline: Option<DeadlineMs>,
  original: KeyRange,
  remaining: KeyRange,
  route_li: Vec<RouteTarget>,
  merge: Option<ShardMergeState>,
  state: PageState,
  key_only: bool,
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> ClusterTxnCoord<D, S, W, C>
{
  /// Opens a forward or reverse scan with a fixed timestamp and absolute deadline.
  /// The range limit is the page size. Each RPC also retains its normal timeout.
  ///
  /// Historical timestamps fail closed because this cursor carries no reader lease; multi-page
  /// historical scans must use `SnapshotReader::scan_cursor` instead.
  pub fn scan_cursor(
    &self,
    range: KeyRange,
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<ScanCursor<'_, D, S, W, C>, KvRpcErr> {
    self.scan_cursor_inner(range, read_ts, deadline, false)
  }

  /// Opens a latest-timestamp cursor that fetches visible keys with empty values for range deletion.
  pub fn scan_keys_cursor(
    &self,
    range: KeyRange,
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> Result<ScanCursor<'_, D, S, W, C>, KvRpcErr> {
    self.scan_cursor_inner(range, read_ts, deadline, true)
  }

  fn scan_cursor_inner(
    &self,
    range: KeyRange,
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
    key_only: bool,
  ) -> Result<ScanCursor<'_, D, S, W, C>, KvRpcErr> {
    if read_ts != LATEST {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    self.client.call_budget(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvRpcErr::InvalidRange);
    }
    let (route_li, state) =
      if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
        (Vec::new(), PageState::Exhausted)
      } else {
        let route_li = self.resolve_scan(&range)?;
        if route_li.is_empty() {
          return Err(KvRpcErr::Unavailable("no shard for scan".into()));
        }
        (route_li, PageState::Ready(ScanBinding::Acquire))
      };
    let merge = if matches!(state, PageState::Ready(_)) {
      Some(ShardMergeState::new(&route_li, &range))
    } else {
      None
    };
    Ok(ScanCursor {
      coord: self,
      read_ts,
      deadline,
      original: range.clone(),
      remaining: range,
      route_li,
      merge,
      state,
      key_only,
    })
  }
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> ScanCursor<'_, D, S, W, C>
{
  fn check_scope(&self) -> Result<(), KvRpcErr> {
    // A narrowed page can hit a prefix fast path. Always check the original range.
    if self.coord.resolve_scan(&self.original)? != self.route_li {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    Ok(())
  }

  /// Returns the next page and whether another page is available.
  /// A failed or cancelled read invalidates this cursor permanently.
  pub async fn next_page(&mut self) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    let binding = match self.state {
      PageState::Exhausted => return Ok((Vec::new(), false)),
      PageState::Lost => return Err(KvRpcErr::SnapshotTooOld),
      PageState::Ready(binding) => binding,
    };
    // Mark lost before the first await. Only a complete, validated page may resume.
    self.state = PageState::Lost;
    let budget = self.coord.client.call_budget(self.deadline)?;
    self.check_scope()?;
    let Some(merge) = self.merge.as_mut() else {
      return Err(KvRpcErr::SnapshotTooOld);
    };
    let (page, more) = self
      .coord
      .next_unleased_merge_page(
        merge,
        ScanPageCtx {
          range: &self.remaining,
          read_ts: self.read_ts,
          binding,
          key_only: self.key_only,
        },
        budget,
      )
      .await?;
    self.check_scope()?;
    check_cursor_deadline(budget, self.deadline)?;
    advance_scan_range(&mut self.remaining, &page, more)?;
    self.state = if more {
      PageState::Ready(ScanBinding::Bound)
    } else {
      PageState::Exhausted
    };
    Ok((page, more))
  }
}

pub(super) fn check_cursor_deadline(
  budget: CallBudget,
  deadline: Option<DeadlineMs>,
) -> Result<(), KvRpcErr> {
  // The executor clock may advance independently of CallBudget's Instant.
  if budget.is_expired() {
    return Err(KvRpcErr::Timeout);
  }
  if let Some(deadline) = deadline
    && hio_exec::try_now_ms()
      .map_err(|_| KvRpcErr::Internal("hio runtime monotonic clock unavailable".into()))?
      >= deadline.get()
  {
    return Err(KvRpcErr::Timeout);
  }
  Ok(())
}

pub(super) fn advance_scan_range(
  range: &mut KeyRange,
  page: &[KvPair],
  more: bool,
) -> Result<(), KvRpcErr> {
  if page
    .iter()
    .any(|pair| pair.key < range.start || (!range.end.is_empty() && pair.key >= range.end))
  {
    return Err(KvRpcErr::Internal(
      "scan returned a row outside the requested page".into(),
    ));
  }
  if more {
    let last = page
      .last()
      .ok_or_else(|| KvRpcErr::Internal("empty continuation page".into()))?;
    if range.reverse {
      range.end.clone_from(&last.key);
    } else {
      range.start.clone_from(&last.key);
      range.start.push(0);
    }
    if range.end.is_empty() && range.reverse || !range.end.is_empty() && range.start >= range.end {
      return Err(KvRpcErr::Internal(
        "invalid scan continuation boundary".into(),
      ));
    }
  }
  Ok(())
}

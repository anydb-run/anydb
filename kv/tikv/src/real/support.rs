//! Small helpers shared by the real client submodules.

use core::{future::Future, pin::pin, time::Duration};
use std::time::Instant;

use anydb_base::{TimeoutBudget, strinc};
use anydb_kv_proto::{
  coprocessor,
  metapb::{Peer, PeerRole},
};
use anydb_tuple::decode_memcmp;
use hio::{Either, select, sync::AbortToken, time::sleep};

use crate::{
  backend::CoprReq,
  copr::{CoprBatch, REQ_TYPE_ANALYZE, decode_select},
  error::{KvError, KvResult},
  region::RegionMeta,
  transport::TiKvTransport,
  usage::RpcUsage,
};

/// Default client-side delay before launching one backup `StaleRead` hedge RPC.
pub(super) const STALE_HEDGE_DELAY: Duration = Duration::from_millis(10);

/// Resolves the `StaleRead` hedge delay from an optional `busy_threshold_ms` hint.
#[inline]
pub(super) fn stale_hedge_delay(busy_threshold_ms: u32) -> Duration {
  if busy_threshold_ms > 0 {
    Duration::from_millis(u64::from(busy_threshold_ms))
  } else {
    STALE_HEDGE_DELAY
  }
}

/// Returns `(primary, backup)` routable voter peers for `ReadMode::StaleRead`.
///
/// Healthy non-leader followers are preferred first (round-robined by `cursor`),
/// followed by a healthy leader, and then slow peers ordered by `health_score`.
/// `backup` always resides on a different `store_id` from `primary` when available.
pub(super) fn select_stale_peer_pair(
  transport: &TiKvTransport,
  meta: &RegionMeta,
  cursor: usize,
) -> (Option<Peer>, Option<Peer>) {
  let leader_id = meta.leader.as_ref().map(|peer| peer.id);
  let is_routable =
    |peer: &Peer| peer.store_id != 0 && !peer.is_witness && peer.role != PeerRole::Learner as i32;
  let mut candidate_li: Vec<Peer> = meta
    .peer_li
    .iter()
    .copied()
    .filter(|peer| is_routable(peer) && Some(peer.id) != leader_id)
    .collect();
  if !candidate_li.is_empty() {
    let shift = cursor % candidate_li.len();
    candidate_li.rotate_left(shift);
  }
  if let Some(leader) = meta.leader.filter(is_routable) {
    candidate_li.push(leader);
  }
  if candidate_li.is_empty() {
    return (meta.leader, None);
  }
  candidate_li.sort_by_key(|peer| {
    let score = transport.health_score(peer.store_id).unwrap_or(1);
    let is_slow = score > 1;
    let is_leader = Some(peer.id) == leader_id;
    (is_slow, is_leader, score)
  });
  let primary = candidate_li.first().copied();
  let primary_store = primary.map(|peer| peer.store_id);
  let backup = candidate_li
    .iter()
    .copied()
    .find(|peer| Some(peer.store_id) != primary_store);
  (primary, backup)
}

/// Races a primary `StaleRead` attempt against a bounded single backup hedge.
///
/// The backup RPC is launched only if `hedge_delay` elapses before `primary_fut`
/// completes or if `primary_fut` fails with a replica-specific error while the
/// statement budget and abort token still allow another attempt.
pub(super) async fn run_stale_hedge<T, E, PFut, BFut, MakeB, CanFallback>(
  hedge_delay: Duration,
  budget: TimeoutBudget,
  abort: Option<&AbortToken>,
  primary_fut: PFut,
  make_backup: Option<MakeB>,
  can_fallback: CanFallback,
) -> Result<T, E>
where
  PFut: Future<Output = Result<T, E>>,
  MakeB: FnOnce() -> BFut,
  BFut: Future<Output = Result<T, E>>,
  CanFallback: Fn(&E) -> bool,
{
  let Some(make_backup) = make_backup else {
    return primary_fut.await;
  };
  if hedge_delay.is_zero() {
    return primary_fut.await;
  }
  let now = Instant::now();
  if budget.expired_kind(now).is_some()
    || abort.is_some_and(AbortToken::is_aborted)
    || budget
      .remaining_dur(now)
      .is_some_and(|rem| rem <= hedge_delay)
  {
    return primary_fut.await;
  }

  let mut primary = pin!(primary_fut);
  let sleep_fut = pin!(sleep(hedge_delay));
  match select(primary.as_mut(), sleep_fut).await {
    Either::Left(Ok(val)) => Ok(val),
    Either::Left(Err(err)) => {
      if !can_fallback(&err) {
        return Err(err);
      }
      let now = Instant::now();
      if budget.expired_kind(now).is_some() || abort.is_some_and(AbortToken::is_aborted) {
        return Err(err);
      }
      make_backup().await
    }
    Either::Right(()) => {
      let now = Instant::now();
      if budget.expired_kind(now).is_some() || abort.is_some_and(AbortToken::is_aborted) {
        return primary.await;
      }
      let mut backup = pin!(make_backup());
      match select(primary.as_mut(), backup.as_mut()).await {
        Either::Left(Ok(val)) => Ok(val),
        Either::Left(Err(err)) => {
          if can_fallback(&err) {
            backup.await
          } else {
            Err(err)
          }
        }
        Either::Right(Ok(val)) => Ok(val),
        Either::Right(Err(err)) => {
          if can_fallback(&err) {
            primary.await
          } else {
            Err(err)
          }
        }
      }
    }
  }
}

/// Slot holding a completed [`CoprBatch`] ready for ordered merge.
pub(super) trait ReadyBatchSlot {
  /// Removes and returns the completed batch when this slot is ready.
  fn take_ready(&mut self) -> Option<CoprBatch>;
}

impl ReadyBatchSlot for Option<CoprBatch> {
  #[inline]
  fn take_ready(&mut self) -> Option<CoprBatch> {
    self.take()
  }
}

/// Merges contiguous completed region slots in scan order.
pub(super) fn drain_ready_slot_li<S: ReadyBatchSlot>(
  out: &mut CoprBatch,
  slot_li: &mut [S],
  next_emit: &mut usize,
) -> KvResult<()> {
  while let Some(slot) = slot_li.get_mut(*next_emit) {
    let Some(batch) = slot.take_ready() else {
      break;
    };
    out.merge(batch)?;
    *next_emit += 1;
  }
  Ok(())
}

/// Decodes one coprocessor response payload into `out`.
pub(super) fn decode_copr_payload(
  req: &CoprReq,
  out: &mut CoprBatch,
  data: Vec<u8>,
) -> KvResult<()> {
  if req.req_type == REQ_TYPE_ANALYZE {
    if !data.is_empty() {
      out.raw_li.push(data);
    }
  } else {
    decode_select(out, &data, &req.out_field_li)?;
  }
  Ok(())
}

/// Builds the empty accumulator of one coprocessor dispatch.
pub(crate) fn empty_copr_batch(req: &CoprReq) -> CoprBatch {
  CoprBatch {
    col_cnt: req.out_field_li.len(),
    raw_li: Vec::new(),
    region_cnt: req.task_li.len(),
    is_cache_hit: false,
    cache_last_version: 0,
    paging_size: req.paging_size,
    slow_score: 1,
    rtt_us: 0,
    usage: RpcUsage::default(),
    next_range: None,
    ..CoprBatch::default()
  }
}

/// Splits a `[start, end)` prefix range where `end == strinc(start)` into two
/// non-point sub-ranges so TiKV's coprocessor executes a range scan instead of a
/// single-key `PointRange` lookup.
///
/// TiKV's `tidb_query_common::RangesScanner` classifies a range as a point
/// get whenever `is_point(range)` holds: `range.end == prefix_next(range.start)`.
/// In `TiKV`, `prefix_next(k)` strips trailing `0xFF` bytes and increments the
/// last non-`0xFF` byte, or appends `0x00` if none exist — identical to
/// `strinc(start)`. Every full-table scan `[t<tid>_r, t<tid>_s)` and Mode A
/// scope scan satisfies `end == strinc(start)`, so TiKV treats the whole table
/// range as a point get on the bare prefix key `t<tid>_r`, misses every row key
/// `t<tid>_r || handle`, and returns 0 rows.
///
/// Splitting `[start, end)` at `mid = start || 0x00` yields
/// `[start, start || 0x00) U [start || 0x00, end)`. Neither sub-range satisfies
/// `prefix_next(sub.start) == sub.end` (since `prefix_next(start || 0x00)` is
/// `start || 0x01`, and `prefix_next(start)` is `end != start || 0x00`), while
/// their union covers the exact same bytes (including the exact key `start`).
pub(crate) fn copr_wire_range_li(start: Vec<u8>, end: Vec<u8>) -> Vec<coprocessor::KeyRange> {
  if !start.is_empty() && !end.is_empty() && strinc(&start).as_deref() == Some(end.as_slice()) {
    let mut mid = Vec::with_capacity(start.len() + 1);
    mid.extend_from_slice(&start);
    mid.push(0x00);
    return vec![
      coprocessor::KeyRange {
        start,
        end: mid.clone(),
      },
      coprocessor::KeyRange { start: mid, end },
    ];
  }
  vec![coprocessor::KeyRange { start, end }]
}

/// Decodes one PD region bound, requiring a whole memcmp-encoded key.
///
/// An empty bound is the unbounded end of the last region. Anything else must
/// be one complete memcmp group: a partial or plain key would silently shift
/// the routing cache onto the wrong interval.
pub(crate) fn decode_region_bound(raw: &[u8]) -> KvResult<Vec<u8>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  let (decoded, consumed) =
    decode_memcmp(raw).map_err(|_| KvError::RegionError("malformed region bound key"))?;
  if consumed != raw.len() {
    return Err(KvError::RegionError("trailing bytes in region bound key"));
  }
  Ok(decoded)
}

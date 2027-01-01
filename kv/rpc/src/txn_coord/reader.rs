//! Cross-request snapshot reader leases covering point reads, batch reads, and cursors.

use core::mem;
use std::collections::BTreeMap;

use anydb_cluster_route::RouteTarget;
use anydb_spi_kv::{KeyRange, KvPair, VersionedVal};
use anydb_spi_type::{DeadlineMs, NodeId, ShardId};
use hio_exec::{debug_cold_pin, join_all};
use hio_quic_plain::PlainConn;
use hio_rpc::{CallBudget, RpcConn};
use hio_trait::UdpDriver;
use hlc_clock::{HlcTs, WallClock};
use ihash::{HashMap, HashMapExt};

use super::{
  ClusterTxnCoord, INTENT_RESOLVE_MAX_RETRY,
  batch::{BatchKeyGroup, BatchShardRead, dedup_batch_keys, expand_batch_slots, fill_batch_slots},
  cursor::{ScanBinding, advance_scan_range, check_cursor_deadline},
  read_scan::{ScanPageCtx, backoff_key_locked},
  scan_merge::{SCAN_CONCURRENT_BATCH_MAX, ShardMergeState, join_bounded},
};
use crate::{
  KvLocalStore, KvRpcErr,
  client::route_err_to_kv,
  proto::KV_WIRE_VERSION,
  proto_reader::{
    KvCoverageMember, KvReaderLease, KvReaderRegReq, KvReaderReleaseReq, KvReaderRenewReq,
    KvTxnGetLeasedReq,
  },
};

const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);

type BatchLeasedGroup<'a> = (RouteTarget, KvReaderLease, BatchKeyGroup<'a>);

mod merge;
mod open;

use self::merge::scan_bound_streaming;

fn bound_route_mismatch_err(bound: RouteTarget, target: RouteTarget) -> KvRpcErr {
  if let Some(expected) = target.shard_epoch
    && bound.shard_epoch != Some(expected)
  {
    return KvRpcErr::StaleEpoch {
      shard: target.shard,
      expected,
      hint_owner: Some(target.owner),
    };
  }
  if bound.owner != target.owner {
    return KvRpcErr::NotOwner {
      expected: target.owner,
      actual: bound.owner,
    };
  }
  KvRpcErr::SnapshotTooOld
}

/// Resumable state of a cross-request historical reader; capturing it never releases leases.
#[derive(Clone, Debug)]
pub struct ReaderLeaseSnapshot {
  /// Reader identity carried across requests (`0` when not yet bound to a coordinator).
  pub reader_id: u64,
  /// Pinned snapshot timestamp.
  pub read_ts: HlcTs,
  /// Lease duration in milliseconds.
  pub ttl_ms: u64,
  /// Coverage member identity used for lease registrations.
  pub member: KvCoverageMember,
  /// Live per-shard route and lease bindings keyed by shard.
  pub active_map: HashMap<ShardId, (RouteTarget, KvReaderLease)>,
  /// Whether the captured reader already failed lease, floor, or routing validation.
  pub invalidated: bool,
  /// Monotonic millisecond timestamp of the last registration or renewal.
  pub last_renew_ms: u64,
}

impl ReaderLeaseSnapshot {
  /// Builds an unbound snapshot descriptor for `read_ts` and `ttl_ms` with no active leases.
  ///
  /// Resuming it on a coordinator assigns a fresh reader identity and coverage member.
  #[must_use]
  pub fn new(read_ts: HlcTs, ttl_ms: u64) -> Self {
    Self {
      reader_id: 0,
      read_ts,
      ttl_ms,
      member: KvCoverageMember {
        node_id: 0,
        core_id: 0,
        keyspace_id: 0,
      },
      active_map: HashMap::new(),
      invalidated: false,
      last_renew_ms: 0,
    }
  }
}

/// Cross-request historical reader maintaining per-shard [`KvReaderLease`] registrations.
#[must_use]
pub struct SnapshotReader<'a, D: UdpDriver, S, W: WallClock, C: RpcConn = PlainConn<D>> {
  coord: &'a ClusterTxnCoord<D, S, W, C>,
  read_ts: HlcTs,
  ttl_ms: u64,
  member: KvCoverageMember,
  reader_id: u64,
  lease_map: BTreeMap<ShardId, (RouteTarget, KvReaderLease)>,
  invalidated: bool,
  last_renew_ms: u64,
}

impl<
  'a,
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> SnapshotReader<'a, D, S, W, C>
{
  /// Returns `true` after any lease, floor, or routing validation failure.
  #[must_use]
  pub const fn is_invalidated(&self) -> bool {
    self.invalidated
  }

  /// Returns the active registered lease for `shard`, if registered.
  #[must_use]
  pub fn lease_for(&self, shard: ShardId) -> Option<&KvReaderLease> {
    self.lease_map.get(&shard).map(|(_, lease)| lease)
  }

  /// Explicitly registers a reader lease on the shard owning `key`.
  pub async fn register_key(
    &mut self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> Result<KvReaderLease, KvRpcErr> {
    if self.invalidated {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    if self.read_ts == LATEST {
      return Err(KvRpcErr::Internal(
        "latest read cannot register historical reader lease".into(),
      ));
    }
    let budget = self.coord.client.call_budget(deadline)?;
    let now_ms = self.coord.now_ms.get();
    let target = self
      .coord
      .client
      .route_key(key, now_ms)
      .map_err(route_err_to_kv)?;
    let (_, lease) = self.ensure_target(target, budget, now_ms).await?;
    Ok(lease)
  }

  /// Renews all currently registered per-shard reader leases.
  pub async fn renew(&mut self, deadline: Option<DeadlineMs>) -> Result<(), KvRpcErr> {
    if self.invalidated {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    if self.read_ts == LATEST || self.lease_map.is_empty() {
      return Ok(());
    }
    let budget = self.coord.client.call_budget(deadline)?;
    let renew_start_ms = self.coord.now_ms.get();
    let shard_li: Vec<ShardId> = self.lease_map.keys().copied().collect();
    for shard in shard_li {
      let Some(&(target, lease)) = self.lease_map.get(&shard) else {
        continue;
      };
      let req = KvReaderRenewReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        ttl_ms: self.ttl_ms,
      };
      match self
        .coord
        .client
        .reader_renew_with_budget(target, req, budget)
        .await
      {
        Ok(renewed) => {
          if let Some(slot) = self.lease_map.get_mut(&shard) {
            slot.1 = renewed;
          }
        }
        Err(err) => {
          self.invalidated = true;
          return Err(err);
        }
      }
    }
    self.last_renew_ms = renew_start_ms;
    Ok(())
  }

  /// Renews all registered leases once at least half of the lease TTL has elapsed.
  ///
  /// Returns `true` when a renewal was issued and `false` when the reader has no leases or
  /// the leases are not due yet.
  pub async fn renew_if_due(&mut self, deadline: Option<DeadlineMs>) -> Result<bool, KvRpcErr> {
    if self.invalidated {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    if self.read_ts == LATEST || self.lease_map.is_empty() {
      return Ok(false);
    }
    let now_ms = self.coord.now_ms.get();
    // A clock rollback renews conservatively instead of suppressing renewal.
    if now_ms >= self.last_renew_ms && now_ms - self.last_renew_ms < self.ttl_ms / 2 {
      return Ok(false);
    }
    self.renew(deadline).await?;
    Ok(true)
  }

  /// Point read at `read_ts` under a registered per-shard reader lease.
  pub async fn get(
    &mut self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self
      .get_versioned(key, deadline)
      .await
      .map(|opt| opt.map(|v| v.val))
  }

  /// Versioned point read at `read_ts` under a registered per-shard reader lease.
  pub async fn get_versioned(
    &mut self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<VersionedVal>, KvRpcErr> {
    if self.invalidated {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    if self.read_ts == LATEST {
      return self
        .coord
        .get_versioned_at(key, self.read_ts, deadline)
        .await;
    }
    let budget = self.coord.client.call_budget(deadline)?;
    let now_ms = self.coord.now_ms.get();
    let target = self
      .coord
      .client
      .route_key(key, now_ms)
      .map_err(route_err_to_kv)?;
    let (bound_target, lease) = self.ensure_target(target, budget, now_ms).await?;
    self
      .get_leased_raw(bound_target, lease, key, budget)
      .await
      .inspect_err(|_| self.invalidated = true)
  }

  /// Batch point read across shards; failure on any key fails the entire batch.
  pub async fn batch_get(
    &mut self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    if self.invalidated {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    if self.read_ts == LATEST {
      return self
        .coord
        .batch_get_at(key_li, self.read_ts, deadline)
        .await;
    }
    let budget = self.coord.client.call_budget(deadline)?;
    let now_ms = self.coord.now_ms.get();
    let (slot_uid, unique_key_li) = dedup_batch_keys(key_li);
    let mut routed_li = Vec::with_capacity(unique_key_li.len());
    for &key in &unique_key_li {
      let target = self
        .coord
        .client
        .route_key(key, now_ms)
        .map_err(route_err_to_kv)?;
      routed_li.push(target);
    }
    debug_cold_pin(|| self.ensure_targets(routed_li.iter().copied(), budget, now_ms)).await?;

    let first_shard = routed_li[0].shard;
    if routed_li.iter().all(|target| target.shard == first_shard) {
      let (target, lease) = self.bound_lease(first_shard)?;
      let mode = BatchShardRead::Leased { target, lease };
      let vals = debug_cold_pin(|| {
        self
          .coord
          .run_batch_group(&mode, &unique_key_li, budget, now_ms)
      })
      .await
      .inspect_err(|_| self.invalidated = true)?;
      if vals.len() != unique_key_li.len() {
        self.invalidated = true;
        return Err(KvRpcErr::Internal(Box::from(
          "batch_get shard result count mismatch",
        )));
      }
      return expand_batch_slots(&slot_uid, vals);
    }

    let mut group_map: BTreeMap<(NodeId, ShardId), BatchLeasedGroup<'_>> = BTreeMap::new();
    for (uid, (&key, target)) in unique_key_li.iter().zip(routed_li).enumerate() {
      let (bound_target, lease) = self.bound_lease(target.shard)?;
      group_map
        .entry((bound_target.owner, bound_target.shard))
        .or_insert((bound_target, lease, Vec::new()))
        .2
        .push((uid, key));
    }

    Box::pin(self.batch_get_leased_multi(
      group_map,
      &slot_uid,
      unique_key_li.len(),
      (budget, now_ms),
    ))
    .await
  }

  async fn batch_get_leased_multi(
    &mut self,
    group_map: BTreeMap<(NodeId, ShardId), BatchLeasedGroup<'_>>,
    slot_uid: &[usize],
    unique_len: usize,
    ctx: (CallBudget, u64),
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    let (budget, now_ms) = ctx;
    let coord = self.coord;
    let fut_li: Vec<_> = group_map
      .into_values()
      .map(|(target, lease, key_group)| async move {
        let keys: Vec<&[u8]> = key_group.iter().map(|&(_, key)| key).collect();
        let mode = BatchShardRead::Leased { target, lease };
        let vals = coord.run_batch_group(&mode, &keys, budget, now_ms).await?;
        if vals.len() != key_group.len() {
          return Err(KvRpcErr::Internal(Box::from(
            "batch_get shard result count mismatch",
          )));
        }
        let mut out = Vec::with_capacity(key_group.len());
        for ((uid, _), val) in key_group.into_iter().zip(vals) {
          out.push((uid, val));
        }
        Ok(out)
      })
      .collect();
    let res_li = join_all(fut_li).await;
    let mut unique_val_li: Vec<Option<Option<Vec<u8>>>> = vec![None; unique_len];
    for res in res_li {
      let pairs = res.inspect_err(|_| self.invalidated = true)?;
      for (uid, val) in pairs {
        let Some(slot) = unique_val_li.get_mut(uid) else {
          self.invalidated = true;
          return Err(KvRpcErr::Internal(
            "batch_get slot index out of range".into(),
          ));
        };
        if slot.is_some() {
          self.invalidated = true;
          return Err(KvRpcErr::Internal("batch_get duplicate slot result".into()));
        }
        *slot = Some(val);
      }
    }
    fill_batch_slots(slot_uid, unique_val_li)
  }

  /// Single-page logical scan across shards under per-shard reader leases.
  pub async fn scan_page(
    &mut self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    if self.invalidated {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvRpcErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok((Vec::new(), false));
    }
    if self.read_ts == LATEST {
      return self.coord.scan_page(range, self.read_ts, deadline).await;
    }
    let budget = self.coord.client.call_budget(deadline)?;
    let now_ms = self.coord.now_ms.get();
    let raw_target_li = self.coord.resolve_scan(range)?;
    if raw_target_li.is_empty() {
      return Err(KvRpcErr::Unavailable("no shard for scan".into()));
    }
    self
      .ensure_targets(raw_target_li.iter().copied(), budget, now_ms)
      .await?;
    let bound_li = raw_target_li
      .into_iter()
      .map(|target| self.bound_lease(target.shard))
      .collect::<Result<Vec<_>, _>>()?;
    Box::pin(self.scan_bound_targets(range, &bound_li, budget)).await
  }

  /// Opens a sequential forward/reverse cursor bound to this reader's per-shard leases.
  pub fn scan_cursor(
    &mut self,
    range: KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> Result<LeasedScanCursor<'_, 'a, D, S, W, C>, KvRpcErr> {
    self.scan_cursor_inner(range, deadline, false)
  }

  /// Opens a cursor under this reader's leases that fetches keys with empty values for deletion.
  pub fn scan_keys_cursor(
    &mut self,
    range: KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> Result<LeasedScanCursor<'_, 'a, D, S, W, C>, KvRpcErr> {
    self.scan_cursor_inner(range, deadline, true)
  }

  fn scan_cursor_inner(
    &mut self,
    range: KeyRange,
    deadline: Option<DeadlineMs>,
    key_only: bool,
  ) -> Result<LeasedScanCursor<'_, 'a, D, S, W, C>, KvRpcErr> {
    if self.invalidated {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    self.coord.client.call_budget(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvRpcErr::InvalidRange);
    }
    let (route_li, state) =
      if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
        (Vec::new(), CursorState::Exhausted)
      } else {
        let route_li = self.coord.resolve_scan(&range)?;
        if route_li.is_empty() {
          return Err(KvRpcErr::Unavailable("no shard for scan".into()));
        }
        (route_li, CursorState::Ready)
      };
    let (merge, bound_li) = if self.read_ts == LATEST {
      (None, route_li.clone())
    } else if matches!(&state, CursorState::Ready) {
      (Some(ShardMergeState::new(&route_li, &range)), Vec::new())
    } else {
      (None, Vec::new())
    };
    Ok(LeasedScanCursor {
      reader: self,
      deadline,
      original: range.clone(),
      remaining: range,
      route_li,
      bound_li,
      binding: ScanBinding::Acquire,
      merge,
      state,
      key_only,
    })
  }

  /// Explicitly releases all registered per-shard reader leases.
  pub async fn release(mut self) -> Result<(), KvRpcErr> {
    self.invalidated = true;
    if self.read_ts == LATEST || self.lease_map.is_empty() {
      self.lease_map.clear();
      return Ok(());
    }
    let budget = CallBudget::from_timeout(self.coord.client.timeout());
    let entries: Vec<(RouteTarget, KvReaderLease)> =
      mem::take(&mut self.lease_map).into_values().collect();
    let client = &self.coord.client;
    let release_one = |(target, lease)| async move {
      let req = KvReaderReleaseReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
      };
      client.reader_release_with_budget(target, req, budget).await
    };
    if let [entry] = entries.as_slice() {
      return release_one(*entry).await;
    }
    let res_li = join_all(entries.into_iter().map(release_one)).await;
    let mut first_err = None;
    for res in res_li {
      if let Err(err) = res {
        first_err = first_err.or(Some(err));
      }
    }
    first_err.map_or(Ok(()), Err)
  }

  /// Consumes the reader and captures a resumable snapshot without releasing server-side leases.
  #[must_use]
  pub fn into_snapshot(self) -> ReaderLeaseSnapshot {
    ReaderLeaseSnapshot {
      reader_id: self.reader_id,
      read_ts: self.read_ts,
      ttl_ms: self.ttl_ms,
      member: self.member,
      active_map: self.lease_map.into_iter().collect(),
      invalidated: self.invalidated,
      last_renew_ms: self.last_renew_ms,
    }
  }

  fn bound_lease(&mut self, shard: ShardId) -> Result<(RouteTarget, KvReaderLease), KvRpcErr> {
    if let Some(&(bound_target, lease)) = self.lease_map.get(&shard) {
      return Ok((bound_target, lease));
    }
    self.invalidated = true;
    Err(KvRpcErr::SnapshotTooOld)
  }

  fn record_lease(&mut self, served: RouteTarget, lease: KvReaderLease, now_ms: u64) {
    if self.lease_map.is_empty() {
      self.last_renew_ms = now_ms;
    }
    self.lease_map.insert(served.shard, (served, lease));
  }

  async fn ensure_targets(
    &mut self,
    targets: impl IntoIterator<Item = RouteTarget>,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<(), KvRpcErr> {
    if self.invalidated {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    let mut pending_map: BTreeMap<ShardId, RouteTarget> = BTreeMap::new();
    for target in targets {
      if let Some(&(bound, _)) = self.lease_map.get(&target.shard) {
        if bound.owner != target.owner
          || (target.shard_epoch.is_some() && bound.shard_epoch != target.shard_epoch)
        {
          self.invalidated = true;
          return Err(bound_route_mismatch_err(bound, target));
        }
        continue;
      }
      if let Some(prev) = pending_map.get_mut(&target.shard) {
        let mismatch = prev.owner != target.owner
          || (prev.shard_epoch.is_some()
            && target.shard_epoch.is_some()
            && prev.shard_epoch != target.shard_epoch);
        if mismatch {
          self.invalidated = true;
          return Err(bound_route_mismatch_err(*prev, target));
        }
        if prev.shard_epoch.is_none() && target.shard_epoch.is_some() {
          *prev = target;
        }
      } else {
        pending_map.insert(target.shard, target);
      }
    }
    if pending_map.is_empty() {
      return Ok(());
    }
    let client = &self.coord.client;
    let make_req = |target: RouteTarget| KvReaderRegReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: target.shard.0,
      epoch: target.shard_epoch.map(|e| e.0),
      reader_id: self.reader_id,
      member: self.member,
      read_ms: self.read_ts.physical_ms,
      read_log: self.read_ts.logical,
      ttl_ms: self.ttl_ms,
    };
    if pending_map.len() == 1
      && let Some(&target) = pending_map.values().next()
    {
      let (served, lease) = client
        .reader_register_routed(target, make_req(target), budget, now_ms)
        .await
        .inspect_err(|_| self.invalidated = true)?;
      self.record_lease(served, lease, now_ms);
      return Ok(());
    }
    let fut_li: Vec<_> = pending_map
      .into_values()
      .map(|target| {
        let req = make_req(target);
        async move {
          Ok::<_, KvRpcErr>(
            client
              .reader_register_routed(target, req, budget, now_ms)
              .await,
          )
        }
      })
      .collect();
    let res_li = join_bounded(fut_li, SCAN_CONCURRENT_BATCH_MAX).await?;
    let mut first_err = None;
    for res in res_li {
      match res {
        Ok((served, lease)) => self.record_lease(served, lease, now_ms),
        Err(err) => first_err = first_err.or(Some(err)),
      }
    }
    if let Some(err) = first_err {
      self.invalidated = true;
      return Err(err);
    }
    Ok(())
  }

  async fn ensure_target(
    &mut self,
    target: RouteTarget,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<(RouteTarget, KvReaderLease), KvRpcErr> {
    self.ensure_targets([target], budget, now_ms).await?;
    self.bound_lease(target.shard)
  }

  async fn get_leased_raw(
    &self,
    target: RouteTarget,
    lease: KvReaderLease,
    key: &[u8],
    budget: CallBudget,
  ) -> Result<Option<VersionedVal>, KvRpcErr> {
    let mut lock_backoff_cnt = 0_u32;
    for _ in 0..INTENT_RESOLVE_MAX_RETRY {
      if budget.is_expired() {
        return Err(KvRpcErr::Timeout);
      }
      let req = KvTxnGetLeasedReq {
        wire_ver: KV_WIRE_VERSION,
        lease,
        key: key.to_vec(),
      };
      let resp = match self
        .coord
        .client
        .txn_get_leased_with_budget(target, req, budget)
        .await
      {
        Ok(resp) => resp,
        Err(KvRpcErr::KeyLocked) => {
          backoff_key_locked(&mut lock_backoff_cnt, budget).await?;
          continue;
        }
        Err(err) => return Err(err),
      };
      if let Some(out) = self
        .coord
        .finish_txn_get_step(key, resp, budget, &mut lock_backoff_cnt)
        .await?
      {
        return Ok(out);
      }
    }
    Err(KvRpcErr::KeyLocked)
  }

  async fn scan_bound_targets(
    &mut self,
    range: &KeyRange,
    bound_li: &[(RouteTarget, KvReaderLease)],
    budget: CallBudget,
  ) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    let target_li: Vec<RouteTarget> = bound_li.iter().map(|&(target, _)| target).collect();
    let mut merge = ShardMergeState::new(&target_li, range);
    scan_bound_streaming(self.coord, &mut merge, bound_li, range.limit, budget)
      .await
      .inspect_err(|_| self.invalidated = true)
  }
}

enum CursorState {
  Ready,
  Exhausted,
  Lost,
}

/// Sequential forward/reverse scan cursor protected by [`SnapshotReader`] leases.
#[must_use]
pub struct LeasedScanCursor<'b, 'a, D: UdpDriver, S, W: WallClock, C: RpcConn = PlainConn<D>> {
  reader: &'b mut SnapshotReader<'a, D, S, W, C>,
  deadline: Option<DeadlineMs>,
  original: KeyRange,
  remaining: KeyRange,
  route_li: Vec<RouteTarget>,
  bound_li: Vec<RouteTarget>,
  binding: ScanBinding,
  merge: Option<ShardMergeState>,
  state: CursorState,
  key_only: bool,
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> LeasedScanCursor<'_, '_, D, S, W, C>
{
  fn check_scope(&mut self) -> Result<(), KvRpcErr> {
    if self.reader.coord.resolve_scan(&self.original)? != self.route_li {
      self.reader.invalidated = true;
      return Err(KvRpcErr::SnapshotTooOld);
    }
    Ok(())
  }

  /// Renews the reader leases backing this cursor once half of their TTL has elapsed.
  ///
  /// `deadline` overrides the cursor deadline when the cursor is resumed from another request.
  pub async fn renew_if_due(&mut self, deadline: Option<DeadlineMs>) -> Result<bool, KvRpcErr> {
    if matches!(self.state, CursorState::Exhausted) {
      return Ok(false);
    }
    if matches!(self.state, CursorState::Lost) {
      return Err(KvRpcErr::SnapshotTooOld);
    }
    self.reader.renew_if_due(deadline.or(self.deadline)).await
  }

  /// Returns the next page and whether another page is available.
  /// Any failure, cancellation, or lease/floor invalidation terminates the cursor.
  pub async fn next_page(&mut self) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    Box::pin(self.next_page_inner()).await
  }

  async fn next_page_inner(&mut self) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    if self.reader.invalidated {
      self.state = CursorState::Lost;
      return Err(KvRpcErr::SnapshotTooOld);
    }
    match self.state {
      CursorState::Exhausted => return Ok((Vec::new(), false)),
      CursorState::Lost => return Err(KvRpcErr::SnapshotTooOld),
      CursorState::Ready => {}
    }
    self.state = CursorState::Lost;
    let budget = self.reader.coord.client.call_budget(self.deadline)?;
    self.check_scope()?;
    let (page, more) = if self.reader.read_ts == LATEST {
      let ctx = ScanPageCtx {
        range: &self.remaining,
        read_ts: self.reader.read_ts,
        binding: self.binding,
        key_only: self.key_only,
      };
      let out = self
        .reader
        .coord
        .scan_target_page(ctx, budget, &mut self.bound_li)
        .await?;
      self.binding = ScanBinding::Bound;
      out
    } else {
      self
        .next_leased_page(budget)
        .await
        .inspect_err(|_| self.reader.invalidated = true)?
    };
    self.check_scope()?;
    check_cursor_deadline(budget, self.deadline)?;
    advance_scan_range(&mut self.remaining, &page, more)?;
    self.state = if more {
      CursorState::Ready
    } else {
      CursorState::Exhausted
    };
    Ok((page, more))
  }
}

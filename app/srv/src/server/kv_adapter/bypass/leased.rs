//! Leased historical direct-read and cancel-safe local reader-lease release bypass.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use anydb_cluster_route::RouteTarget;
use anydb_kv_rpc::{KvReaderLease, KvRpcErr, ReaderLeaseSnapshot, map_rpc_to_kv_err};
use anydb_kv_shard::{ReadGuard, ReaderRegReq, ShardErr};
use anydb_spi_kv::{KvErr, KvResult, VersionedVal, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::join_all;
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use super::{
  GuardReadCtx, LINEAR_DEDUP_LIMIT, LocalEngine, ReadOpts, ValidationMode,
  fence::{
    bound_route_mismatch_kv_err, is_route_stale_shard_err, map_register_shard_err,
    map_registered_shard_err,
  },
  local_dispatch,
  read::{
    BatchReadStep, PointReadStep, ShardGroupMap, ShardKeyGroup, read_batch_with_guard,
    read_point_with_guard,
  },
  spawn_reserve_prefetch,
};
use crate::server::{
  kv_remote::{LATEST, ReaderLeaseSlot, RemoteKvStore, RemoteKvTxn},
  node_kv_dispatch::NodeCoreKvDispatch,
};

#[derive(Clone, Copy)]
struct LeaseClock {
  route_now_ms: u64,
  mgr_now_ms: u64,
}

struct LocalSlotGuard<'s> {
  slot: &'s ReaderLeaseSlot,
  snapshot: Option<ReaderLeaseSnapshot>,
}

impl<'s> LocalSlotGuard<'s> {
  fn snapshot_mut(&mut self) -> KvResult<&mut ReaderLeaseSnapshot> {
    self
      .snapshot
      .as_mut()
      .ok_or_else(|| KvErr::Internal(Box::from("historical reader lease snapshot missing")))
  }
}

impl Drop for LocalSlotGuard<'_> {
  fn drop(&mut self) {
    if let Some(snapshot) = self.snapshot.take() {
      *self.slot.snapshot_borrow_mut() = Some(snapshot);
    }
    self.slot.release_flight();
  }
}

fn prepare_local_slot<'s>(
  store: &RemoteKvStore,
  slot: &'s ReaderLeaseSlot,
  route_now_ms: u64,
) -> KvResult<Option<LocalSlotGuard<'s>>> {
  if !slot.try_claim_flight() {
    return Ok(None);
  }
  let mut guard = LocalSlotGuard {
    slot,
    snapshot: None,
  };
  let taken = slot.snapshot_borrow_mut().take();
  let Some(mut snapshot) = taken else {
    return Err(KvErr::Internal(Box::from(
      "historical reader lease snapshot missing",
    )));
  };
  if snapshot.invalidated {
    guard.snapshot = Some(snapshot);
    return Err(KvErr::SnapshotTooOld);
  }
  if snapshot.read_ts == LATEST {
    guard.snapshot = Some(snapshot);
    return Ok(None);
  }
  if !snapshot.active_map.is_empty()
    && (route_now_ms < snapshot.last_renew_ms
      || route_now_ms - snapshot.last_renew_ms >= snapshot.ttl_ms / 2)
  {
    guard.snapshot = Some(snapshot);
    return Ok(None);
  }
  if snapshot.reader_id == 0 {
    snapshot.reader_id = store.coord.alloc_reader_id();
    snapshot.member = store.coverage_member();
    snapshot.last_renew_ms = route_now_ms;
  }
  guard.snapshot = Some(snapshot);
  Ok(Some(guard))
}

async fn ensure_local_lease_on_core(
  store: &RemoteKvStore,
  dispatch: &NodeCoreKvDispatch,
  snapshot: &mut ReaderLeaseSnapshot,
  target: RouteTarget,
  clocks: LeaseClock,
) -> KvResult<Option<(RouteTarget, KvReaderLease)>> {
  if let Some(&(bound, kv_lease)) = snapshot.active_map.get(&target.shard) {
    if bound.owner != target.owner
      || (target.shard_epoch.is_some() && bound.shard_epoch != target.shard_epoch)
    {
      snapshot.invalidated = true;
      store.client.invalidate_shard_route(target.shard);
      return Err(bound_route_mismatch_kv_err(bound, target));
    }
    if !bound.is_local {
      return Ok(None);
    }
    let Some(lease) = dispatch.mgr.lease(target.shard) else {
      store.client.invalidate_shard_route(target.shard);
      return Ok(None);
    };
    if lease.owner != dispatch.self_node {
      store.client.invalidate_shard_route(target.shard);
      return Ok(None);
    }
    return Ok(Some((bound, kv_lease)));
  }

  let Some(route_epoch) = target.shard_epoch else {
    return Ok(None);
  };
  if !target.is_local {
    return Ok(None);
  }
  let Some(lease) = dispatch.mgr.lease(target.shard) else {
    store.client.invalidate_shard_route(target.shard);
    return Ok(None);
  };
  if lease.owner != dispatch.self_node || lease.epoch != route_epoch {
    store.client.invalidate_shard_route(target.shard);
    return Ok(None);
  }
  let engine = match dispatch.mgr.engine(target.shard, clocks.mgr_now_ms) {
    Ok(eng) => eng,
    Err(err) => {
      if is_route_stale_shard_err(&err) {
        store.client.invalidate_shard_route(target.shard);
      }
      return Ok(None);
    }
  };
  if engine.epoch() != route_epoch {
    store.client.invalidate_shard_route(target.shard);
    return Ok(None);
  }

  let _reg_guard = if snapshot.read_ts != HlcTs::ZERO {
    let guard = dispatch
      .mgr
      .admit_read(
        target.shard,
        route_epoch,
        snapshot.read_ts,
        clocks.mgr_now_ms,
      )
      .map_err(|err| {
        if is_route_stale_shard_err(&err) {
          store.client.invalidate_shard_route(target.shard);
        }
        let mapped = map_register_shard_err(dispatch, target.shard, route_epoch, err);
        if matches!(mapped, KvErr::SnapshotTooOld) {
          snapshot.invalidated = true;
        }
        mapped
      })?;
    if snapshot.read_ts != LATEST {
      dispatch
        .local_store
        .observe_read_ts(snapshot.read_ts)
        .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
    }
    match dispatch.mgr.try_reserve_read_cached(&guard) {
      Ok(true) => {
        spawn_reserve_prefetch(dispatch, target.shard, &guard);
      }
      Ok(false) => return Ok(None),
      Err(err) => {
        if is_route_stale_shard_err(&err) {
          store.client.invalidate_shard_route(target.shard);
        }
        let mapped = map_register_shard_err(dispatch, target.shard, route_epoch, err);
        if !matches!(mapped, KvErr::StaleEpoch { .. }) {
          snapshot.invalidated = true;
        }
        return Err(mapped);
      }
    }
    Some(guard)
  } else {
    None
  };

  let shard_req = ReaderRegReq {
    shard: target.shard,
    epoch: route_epoch,
    reader_id: snapshot.reader_id,
    member: snapshot.member.into_shard(),
    read_ts: snapshot.read_ts,
    ttl_ms: snapshot.ttl_ms,
  };
  match dispatch.mgr.register_reader(&shard_req).await {
    Ok(reg) => {
      let kv_lease = KvReaderLease::from_shard(reg);
      if snapshot.active_map.is_empty() {
        snapshot.last_renew_ms = clocks.route_now_ms;
      }
      snapshot.active_map.insert(target.shard, (target, kv_lease));
      Ok(Some((target, kv_lease)))
    }
    Err(
      ShardErr::ShardNotHeld(_)
      | ShardErr::Draining(_)
      | ShardErr::LeaseExpired(_)
      | ShardErr::Fenced { .. },
    ) => {
      store.client.invalidate_shard_route(target.shard);
      Ok(None)
    }
    Err(err) => {
      let mapped = map_register_shard_err(dispatch, target.shard, route_epoch, err);
      if matches!(mapped, KvErr::SnapshotTooOld) {
        snapshot.invalidated = true;
      }
      Err(mapped)
    }
  }
}

fn admit_registered_on_core(
  store: &RemoteKvStore,
  dispatch: &NodeCoreKvDispatch,
  snapshot: &mut ReaderLeaseSnapshot,
  kv_lease: KvReaderLease,
  mgr_now_ms: u64,
) -> KvResult<Option<(LocalEngine, ReadGuard)>> {
  let shard = ShardId(kv_lease.shard_id);
  let engine = match dispatch.mgr.engine(shard, mgr_now_ms) {
    Ok(eng) => eng,
    Err(err) => {
      if is_route_stale_shard_err(&err) {
        store.client.invalidate_shard_route(shard);
      }
      snapshot.invalidated = true;
      return Err(map_registered_shard_err(dispatch, shard, err));
    }
  };
  if kv_lease.epoch != engine.epoch().0 {
    store.client.invalidate_shard_route(shard);
    snapshot.invalidated = true;
    return Err(map_rpc_to_kv_err(
      KvRpcErr::StaleEpoch {
        shard,
        expected: engine.epoch(),
        hint_owner: dispatch.mgr.lease(shard).map(|l| l.owner),
      },
      Epoch::new(0),
    ));
  }
  let shard_lease = kv_lease.into_shard();
  let guard = match dispatch.mgr.admit_registered_read(&shard_lease, mgr_now_ms) {
    Ok(g) => g,
    Err(err) => {
      if is_route_stale_shard_err(&err) {
        store.client.invalidate_shard_route(shard);
      }
      snapshot.invalidated = true;
      return Err(map_registered_shard_err(dispatch, shard, err));
    }
  };
  if snapshot.read_ts != LATEST && snapshot.read_ts != HlcTs::ZERO {
    dispatch
      .local_store
      .observe_read_ts(snapshot.read_ts)
      .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;
    match dispatch.mgr.try_reserve_read_cached(&guard) {
      Ok(true) => spawn_reserve_prefetch(dispatch, shard, &guard),
      Ok(false) => return Ok(None),
      Err(err) => {
        if is_route_stale_shard_err(&err) {
          store.client.invalidate_shard_route(shard);
        }
        snapshot.invalidated = true;
        return Err(map_registered_shard_err(dispatch, shard, err));
      }
    }
  }
  Ok(Some((engine, guard)))
}

/// Zero-copy same-core direct bypass for leased point reads (`get_versioned(Some(ts))` and `KvTxn::get`).
pub(in crate::server::kv_adapter) async fn direct_leased_get_versioned(
  store: &RemoteKvStore,
  slot: &ReaderLeaseSlot,
  key: &[u8],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Option<VersionedVal>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  let route_now_ms = store.refresh_now()?;
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let Some(mut snap_guard) = prepare_local_slot(store, slot, route_now_ms)? else {
    return Ok(None);
  };
  let Ok(target) = store.client.route_key(key, route_now_ms) else {
    return Ok(None);
  };
  let snapshot = snap_guard.snapshot_mut()?;
  let Some((_, kv_lease)) = ensure_local_lease_on_core(
    store,
    dispatch,
    snapshot,
    target,
    LeaseClock {
      route_now_ms,
      mgr_now_ms,
    },
  )
  .await?
  else {
    return Ok(None);
  };
  let read_ts = snapshot.read_ts;
  let Some((engine, guard)) =
    admit_registered_on_core(store, dispatch, snapshot, kv_lease, mgr_now_ms)?
  else {
    return Ok(None);
  };
  let ctx = GuardReadCtx {
    store,
    dispatch,
    engine: &engine,
    guard: &guard,
    opts: ReadOpts {
      read_ts,
      deadline,
      mode: ValidationMode::Registered,
    },
  };
  match read_point_with_guard(&ctx, key).await {
    Ok(PointReadStep::Hit(val)) => {
      store.client.record_local_hit();
      Ok(Some(val))
    }
    Ok(PointReadStep::Fallback) => Ok(None),
    Err(err) => {
      if matches!(err, KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. }) {
        store.client.invalidate_shard_route(target.shard);
      }
      snapshot.invalidated = true;
      Err(err)
    }
  }
}

/// Zero-copy same-core direct bypass for leased transaction `batch_get`.
pub(in crate::server::kv_adapter) async fn direct_txn_batch_get(
  txn: &RemoteKvTxn,
  key_li: &[&[u8]],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  direct_leased_batch_get_inner(
    &txn.store,
    Some(&txn.write_map),
    &txn.reader,
    key_li,
    deadline,
  )
  .await
}

/// Zero-copy same-core direct bypass for leased one-shot `batch_get`.
pub(in crate::server::kv_adapter) async fn direct_leased_batch_get(
  store: &RemoteKvStore,
  slot: &ReaderLeaseSlot,
  key_li: &[&[u8]],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  direct_leased_batch_get_inner(store, None, slot, key_li, deadline).await
}

async fn direct_leased_batch_get_inner(
  store: &RemoteKvStore,
  write_map: Option<&BTreeMap<Vec<u8>, WriteItem>>,
  slot: &ReaderLeaseSlot,
  key_li: &[&[u8]],
  deadline: Option<DeadlineMs>,
) -> KvResult<Option<Vec<Option<Vec<u8>>>>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  if key_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  if key_li.len() == 1 {
    let key = key_li[0];
    if let Some(item) = write_map.and_then(|map| map.get(key)) {
      let val = match &item.op {
        WriteOp::Put(v) => Some(v.clone()),
        WriteOp::Delete => None,
      };
      return Ok(Some(vec![val]));
    }
    return Ok(
      direct_leased_get_versioned(store, slot, key, deadline)
        .await?
        .map(|opt| vec![opt.map(|v| v.val)]),
    );
  }

  enum SlotSrc {
    Staged(Option<Vec<u8>>),
    Remote(usize),
  }

  let mut slot_src = Vec::with_capacity(key_li.len());
  let mut unique_keys: Vec<&[u8]> = Vec::with_capacity(key_li.len());
  let mut unique_map =
    (key_li.len() > LINEAR_DEDUP_LIMIT).then(|| HashMap::with_capacity(key_li.len()));
  for &key in key_li {
    if let Some(item) = write_map.and_then(|map| map.get(key)) {
      let local_val = match &item.op {
        WriteOp::Put(v) => Some(v.clone()),
        WriteOp::Delete => None,
      };
      slot_src.push(SlotSrc::Staged(local_val));
      continue;
    }
    let existing = if let Some(map) = &unique_map {
      map.get(key).copied()
    } else {
      unique_keys.iter().position(|&k| k == key)
    };
    if let Some(uid) = existing {
      slot_src.push(SlotSrc::Remote(uid));
      continue;
    }
    let uid = unique_keys.len();
    if let Some(map) = &mut unique_map {
      map.insert(key, uid);
    }
    unique_keys.push(key);
    slot_src.push(SlotSrc::Remote(uid));
  }

  let mut unique_val_li: Vec<Option<Option<Vec<u8>>>> = vec![None; unique_keys.len()];
  let mut fallback_keys: Vec<(usize, &[u8])> = Vec::new();
  if !unique_keys.is_empty() {
    let route_now_ms = store.refresh_now()?;
    let mgr_now_ms = dispatch
      .mgr
      .try_current_now_ms()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let handled_any_local = {
      let Some(mut snap_guard) = prepare_local_slot(store, slot, route_now_ms)? else {
        return Ok(None);
      };
      let mut group_map: ShardGroupMap<'_> = BTreeMap::new();
      for (uid, &key) in unique_keys.iter().enumerate() {
        let Ok(target) = store.client.route_key(key, route_now_ms) else {
          return Ok(None);
        };
        group_map
          .entry((target.owner, target.shard))
          .or_insert_with(|| ShardKeyGroup {
            target,
            keys: Vec::new(),
          })
          .keys
          .push((uid, key));
      }

      let snapshot = snap_guard.snapshot_mut()?;
      let read_ts = snapshot.read_ts;
      let mut local_ran = false;
      for (
        _,
        ShardKeyGroup {
          target,
          keys: key_group,
        },
      ) in group_map
      {
        let Some((_, kv_lease)) = ensure_local_lease_on_core(
          store,
          dispatch,
          snapshot,
          target,
          LeaseClock {
            route_now_ms,
            mgr_now_ms,
          },
        )
        .await?
        else {
          fallback_keys.extend(key_group);
          continue;
        };
        let Some((engine, guard)) =
          admit_registered_on_core(store, dispatch, snapshot, kv_lease, mgr_now_ms)?
        else {
          fallback_keys.extend(key_group);
          continue;
        };
        local_ran = true;
        let shard_keys: Vec<&[u8]> = key_group.iter().map(|&(_, k)| k).collect();
        let ctx = GuardReadCtx {
          store,
          dispatch,
          engine: &engine,
          guard: &guard,
          opts: ReadOpts {
            read_ts,
            deadline,
            mode: ValidationMode::Registered,
          },
        };
        match read_batch_with_guard(&ctx, &shard_keys).await {
          Ok(BatchReadStep::Hit(vals)) => {
            store.client.record_local_hit();
            for ((uid, _), val) in key_group.into_iter().zip(vals) {
              unique_val_li[uid] = Some(val);
            }
          }
          Ok(BatchReadStep::Fallback) => {
            fallback_keys.extend(key_group);
          }
          Err(err) => {
            if matches!(err, KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. }) {
              store.client.invalidate_shard_route(target.shard);
            }
            snapshot.invalidated = true;
            return Err(err);
          }
        }
      }
      local_ran
    };
    if !handled_any_local {
      return Ok(None);
    }
  }

  if !fallback_keys.is_empty() {
    let rem_refs: Vec<&[u8]> = fallback_keys.iter().map(|&(_, k)| k).collect();
    let rem_vals = slot.batch_get(&store.coord, &rem_refs, deadline).await?;
    if rem_vals.len() != fallback_keys.len() {
      return Err(KvErr::Internal(Box::from(
        "txn local bypass fallback count mismatch",
      )));
    }
    for ((uid, _), val) in fallback_keys.into_iter().zip(rem_vals) {
      unique_val_li[uid] = Some(val);
    }
  }

  let mut rem_cnt = vec![0_usize; unique_keys.len()];
  for src in &slot_src {
    if let SlotSrc::Remote(uid) = *src {
      rem_cnt[uid] = rem_cnt[uid].saturating_add(1);
    }
  }
  let missing_err = || KvErr::Internal(Box::from("txn local bypass batch_get missing slot"));
  let mut out = Vec::with_capacity(key_li.len());
  for src in slot_src {
    match src {
      SlotSrc::Staged(val) => out.push(val),
      SlotSrc::Remote(uid) => {
        let cnt = rem_cnt.get_mut(uid).ok_or_else(missing_err)?;
        if *cnt == 0 {
          return Err(missing_err());
        }
        *cnt -= 1;
        let slot = unique_val_li.get_mut(uid).ok_or_else(missing_err)?;
        let val = if *cnt == 0 { slot.take() } else { slot.clone() }.ok_or_else(missing_err)?;
        out.push(val);
      }
    }
  }
  Ok(Some(out))
}

struct LocalReleaseGuard<'s> {
  slot: &'s ReaderLeaseSlot,
  snapshot: Option<ReaderLeaseSnapshot>,
  released: Rc<RefCell<Vec<ShardId>>>,
}

impl Drop for LocalReleaseGuard<'_> {
  fn drop(&mut self) {
    if let Some(mut snapshot) = self.snapshot.take() {
      let released = self.released.borrow();
      for shard in released.iter() {
        snapshot.active_map.remove(shard);
      }
      *self.slot.snapshot_borrow_mut() = Some(snapshot);
    }
    self.slot.release_flight();
  }
}

/// Releases same-core local reader leases directly via `ShardMgr::release_reader` without RPC boxing.
///
/// Entries remain in `snapshot.active_map` until their `.await` completes so cancellation
/// preserves unreleased leases for fallback/background cleanup.
pub(in crate::server::kv_adapter) async fn release_local_reader_leases(
  store: &RemoteKvStore,
  slot: &ReaderLeaseSlot,
) -> Option<KvErr> {
  let dispatch = local_dispatch(store)?;
  if !slot.try_claim_flight() {
    return None;
  }
  let released = Rc::new(RefCell::new(Vec::new()));
  let mut guard = LocalReleaseGuard {
    slot,
    snapshot: None,
    released: Rc::clone(&released),
  };
  let mut snapshot = { slot.snapshot_borrow_mut().take()? };
  if snapshot.active_map.is_empty() {
    guard.snapshot = Some(snapshot);
    return None;
  }
  let mut local_leases: Vec<(ShardId, KvReaderLease)> = Vec::new();
  for (&shard, &(bound, kv_lease)) in &snapshot.active_map {
    if bound.is_local {
      if dispatch
        .mgr
        .lease(shard)
        .is_some_and(|l| l.owner == dispatch.self_node)
      {
        local_leases.push((shard, kv_lease));
      } else {
        store.client.invalidate_shard_route(shard);
      }
    }
  }
  if local_leases.is_empty() {
    guard.snapshot = Some(snapshot);
    return None;
  }
  snapshot.invalidated = true;
  guard.snapshot = Some(snapshot);

  let release_one = |(shard, kv_lease): (ShardId, KvReaderLease)| {
    let released = Rc::clone(&released);
    async move {
      let now_ms = dispatch
        .mgr
        .try_current_now_ms()
        .map_err(|err| KvErr::Internal(err.to_string().into()))?;
      if let Err(err) = dispatch.mgr.engine(shard, now_ms) {
        if is_route_stale_shard_err(&err) {
          store.client.invalidate_shard_route(shard);
        }
        return Err(map_registered_shard_err(dispatch, shard, err));
      }
      store.client.record_local_hit();
      match dispatch.mgr.release_reader(&kv_lease.into_shard()).await {
        Ok(()) => {
          released.borrow_mut().push(shard);
          Ok(())
        }
        Err(err) => {
          if is_route_stale_shard_err(&err) {
            store.client.invalidate_shard_route(shard);
          }
          Err(map_registered_shard_err(dispatch, shard, err))
        }
      }
    }
  };

  if let [single] = local_leases.as_slice() {
    return release_one(*single).await.err();
  }
  let res_li = join_all(local_leases.into_iter().map(release_one)).await;
  res_li.into_iter().find_map(Result::err)
}

//! Cross-node 2PC transaction coordinator over [`ClusterRouter`] and [`KvRpcClient`].

mod read_scan;

pub use self::read_scan::{map_rpc_to_kv_err, scan_map_into_batch};

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
  time::Duration,
};
use std::{
  collections::BTreeMap,
  process, ptr,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_spi_kv::{CommitRes, KvErr, KvResult, ShardFence, WriteCond, WriteItem};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio_exec::{JoinHandle, sleep, spawn_local};
use hio_rpc::CallBudget;
use hio_trait::UdpDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};

use crate::{
  client::KvRpcClient,
  proto::{KvRpcErr, KvTxnCommitReq, KvTxnPrepareItem, KvTxnPrepareReq},
  server::KvLocalStore,
};

type ShardPrepareGroup = (bool, ShardFence, Vec<KvTxnPrepareItem>);

const DEFAULT_LOCK_TTL_MS: u64 = 5_000;
const BG_RETRY_MAX: u32 = 8;
const BG_RETRY_DELAY: Duration = Duration::from_millis(10);
const INTENT_RESOLVE_MAX_RETRY: u32 = 8;

thread_local! {
  static COORD_INSTANCE_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn splitmix64(mut x: u64) -> u64 {
  x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
  x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
  x ^ (x >> 31)
}

fn new_txn_salt(self_node: NodeId) -> u64 {
  let seq = COORD_INSTANCE_SEQ.with(|cell| {
    let next = cell.get().wrapping_add(1);
    cell.set(next);
    next
  });
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u64, |dur| {
      u64::try_from(dur.as_nanos()).unwrap_or_else(|_| dur.as_secs().wrapping_mul(1_000_000_007))
    });
  let stack_marker = 0_u8;
  let addr = ptr::from_ref(&stack_marker) as usize as u64;
  let pid = u64::from(process::id());
  let mixed = splitmix64(nanos ^ seq.rotate_left(17))
    ^ splitmix64(addr ^ pid.rotate_left(33))
    ^ splitmix64(self_node.0);
  mixed.max(1)
}

/// Merges two write preconditions for the same key within one transaction.
pub fn merge_write_cond(prev: WriteCond, next: WriteCond) -> KvResult<WriteCond> {
  match (prev, next) {
    (WriteCond::None, cond) | (cond, WriteCond::None) => Ok(cond),
    (a, b) if a == b => Ok(a),
    _ => Err(KvErr::Conflict),
  }
}

/// Structured commit context preserving original transaction identity, snapshot, locks, fences, and budget.
#[derive(Debug, Clone)]
pub struct TxnCommitCtx {
  /// Caller-assigned transaction identifier.
  pub txn_id: u64,
  /// Original transaction snapshot start timestamp.
  pub start_ts: HlcTs,
  /// Per-key pessimistic lock timestamps overriding `start_ts` during conflict checks.
  pub lock_ts_map: BTreeMap<Vec<u8>, HlcTs>,
  /// Per-shard ownership and epoch fences validated prior to and during commit.
  pub fence_li: Vec<ShardFence>,
  /// Write mutations to apply atomically.
  pub item_li: Vec<WriteItem>,
  /// Low-byte CDC anti-loop origin tag.
  pub txn_source: u8,
  /// Optional monotonic runtime deadline bounding the entire commit.
  pub deadline: Option<DeadlineMs>,
}

/// Controlled crash-stage injection points for deterministic coordinator failover testing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordFault {
  /// Simulates coordinator crash immediately after all participants prewrite, before primary commit.
  KillAfterPrewrite,
  /// Simulates coordinator crash immediately after durable primary commit, before any secondary commit.
  KillAfterPrimaryCommit,
  /// Simulates coordinator crash after committing the first `usize` secondary shards.
  KillMidSecondary(usize),
}

async fn join_concurrent<F: Future>(fut_li: Vec<F>) -> Vec<F::Output> {
  let len = fut_li.len();
  let mut slot_li: Vec<Option<Pin<Box<F>>>> = fut_li.into_iter().map(|f| Some(Box::pin(f))).collect();
  let mut out_li: Vec<Option<F::Output>> = (0..len).map(|_| None).collect();
  let mut done = 0_usize;

  poll_fn(|cx| {
    for (idx, slot) in slot_li.iter_mut().enumerate() {
      let Some(fut) = slot.as_mut() else {
        continue;
      };
      if let Poll::Ready(res) = fut.as_mut().poll(cx) {
        out_li[idx] = Some(res);
        *slot = None;
        done += 1;
      }
    }
    if done == len {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;

  out_li.into_iter().flatten().collect()
}

/// Cross-node 2PC transaction coordinator with single-bucket local fast path and crash recovery.
pub struct ClusterTxnCoord<D: UdpDriver, S, W: WallClock> {
  client: Rc<KvRpcClient<D, S>>,
  clock: Rc<HlcClock<W>>,
  now_ms: Rc<Cell<u64>>,
  lock_ttl_ms: u64,
  txn_salt: u64,
  sequential_ids: bool,
  next_txn_id: Cell<u64>,
  bg_handles: RefCell<Vec<JoinHandle<()>>>,
  single_bucket_fast_cnt: Cell<u64>,
  cross_shard_2pc_cnt: Cell<u64>,
}

impl<D: UdpDriver + 'static, S: KvLocalStore + 'static, W: WallClock + 'static>
  ClusterTxnCoord<D, S, W>
{
  /// Builds a coordinator using `client` for routing/RPC and `clock` for HLC timestamps.
  pub fn new(client: Rc<KvRpcClient<D, S>>, clock: Rc<HlcClock<W>>, now_ms: Rc<Cell<u64>>) -> Self {
    let txn_salt = new_txn_salt(client.self_node());
    Self {
      client,
      clock,
      now_ms,
      lock_ttl_ms: DEFAULT_LOCK_TTL_MS,
      txn_salt,
      sequential_ids: false,
      next_txn_id: Cell::new(1),
      bg_handles: RefCell::new(Vec::new()),
      single_bucket_fast_cnt: Cell::new(0),
      cross_shard_2pc_cnt: Cell::new(0),
    }
  }

  /// Overrides the prewrite intent TTL in milliseconds.
  #[must_use]
  pub const fn with_lock_ttl_ms(mut self, lock_ttl_ms: u64) -> Self {
    self.lock_ttl_ms = lock_ttl_ms;
    self
  }

  /// Overrides the starting transaction id (useful when simulating coordinator replacement).
  #[must_use]
  pub fn with_next_txn_id(mut self, next_txn_id: u64) -> Self {
    self.sequential_ids = true;
    self.next_txn_id.set(next_txn_id);
    self
  }

  /// Allocates a globally unique non-zero transaction identifier for this coordinator.
  pub fn alloc_txn_id(&self) -> u64 {
    let seq = self.next_txn_id.get();
    self.next_txn_id.set(seq.saturating_add(1).max(1));
    if self.sequential_ids {
      seq
    } else {
      splitmix64(self.txn_salt ^ seq).max(1)
    }
  }

  /// Number of single-bucket local fast-path transactions committed without RPCs.
  pub fn single_bucket_fast_cnt(&self) -> u64 {
    self.single_bucket_fast_cnt.get()
  }

  /// Number of multi-shard / remote transactions executed through 2PC.
  pub fn cross_shard_2pc_cnt(&self) -> u64 {
    self.cross_shard_2pc_cnt.get()
  }

  /// Awaits all currently spawned background secondary-commit tasks.
  pub async fn wait_background(&self) {
    let handles: Vec<JoinHandle<()>> = self.bg_handles.borrow_mut().drain(..).collect();
    for h in handles {
      let _ = h.await;
    }
  }

  /// Executes a transaction batch with single-bucket fast path or durable cross-node 2PC.
  pub async fn commit_items(&self, ctx: TxnCommitCtx) -> Result<CommitRes, KvRpcErr> {
    self.commit_items_with_fault(ctx, None).await
  }

  /// Executes a transaction batch with optional deterministic coordinator crash injection.
  pub async fn commit_items_with_fault(
    &self,
    ctx: TxnCommitCtx,
    fault: Option<CoordFault>,
  ) -> Result<CommitRes, KvRpcErr> {
    let budget = self.client.call_budget(ctx.deadline)?;
    let now_ms = self.now_ms.get();

    if ctx.fence_li.is_empty() {
      return Err(KvRpcErr::StaleEpoch {
        shard: ShardId(0),
        expected: Epoch(0),
        hint_owner: None,
      });
    }
    let mut fence_map: BTreeMap<ShardId, ShardFence> = BTreeMap::new();
    for &fence in &ctx.fence_li {
      if let Some(prev) = fence_map.insert(fence.shard, fence)
        && prev != fence
      {
        return Err(KvRpcErr::StaleEpoch {
          shard: fence.shard,
          expected: prev.epoch,
          hint_owner: Some(prev.owner),
        });
      }
    }

    if ctx.item_li.is_empty() {
      for fence in fence_map.values() {
        let target = self
          .client
          .route_shard(fence.shard, now_ms)
          .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
        if fence.owner != target.owner {
          return Err(KvRpcErr::NotOwner {
            expected: target.owner,
            actual: fence.owner,
          });
        }
        if let Some(expected_ep) = target.shard_epoch
          && fence.epoch != expected_ep
        {
          return Err(KvRpcErr::StaleEpoch {
            shard: fence.shard,
            expected: expected_ep,
            hint_owner: Some(target.owner),
          });
        }
      }
      return Ok(CommitRes {
        commit_ts: ctx.start_ts,
      });
    }

    // Merge duplicate keys preserving preconditions (`merge_write_cond`) before prepare.
    let mut merged: BTreeMap<Vec<u8>, WriteItem> = BTreeMap::new();
    for item in ctx.item_li {
      if let Some(prev) = merged.get_mut(&item.key) {
        let next_cond = merge_write_cond(prev.cond, item.cond).map_err(|_| KvRpcErr::Conflict)?;
        prev.op = item.op;
        prev.cond = next_cond;
      } else {
        merged.insert(item.key.clone(), item);
      }
    }

    let mut shard_groups: BTreeMap<ShardId, ShardPrepareGroup> = BTreeMap::new();
    let mut primary_key: Option<Vec<u8>> = None;
    let mut primary_fence_opt: Option<ShardFence> = None;

    for (k, item) in merged {
      let target = self
        .client
        .route_key(&k, now_ms)
        .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
      let Some(&fence) = fence_map.get(&target.shard) else {
        return Err(KvRpcErr::StaleEpoch {
          shard: target.shard,
          expected: target.shard_epoch.unwrap_or(Epoch(0)),
          hint_owner: Some(target.owner),
        });
      };
      if fence.owner != target.owner {
        return Err(KvRpcErr::NotOwner {
          expected: target.owner,
          actual: fence.owner,
        });
      }
      if let Some(expected_ep) = target.shard_epoch
        && fence.epoch != expected_ep
      {
        return Err(KvRpcErr::StaleEpoch {
          shard: target.shard,
          expected: expected_ep,
          hint_owner: Some(target.owner),
        });
      }

      if primary_key.is_none() {
        primary_key = Some(k.clone());
        primary_fence_opt = Some(fence);
      }
      let conflict_ts = ctx.lock_ts_map.get(&k).copied().unwrap_or(ctx.start_ts);
      let prep = KvTxnPrepareItem::from_parts(k, item.op, item.cond, ctx.txn_source, conflict_ts);
      shard_groups
        .entry(target.shard)
        .or_insert((target.is_local, fence, Vec::new()))
        .2
        .push(prep);
    }

    let primary_key = primary_key.ok_or_else(|| KvRpcErr::Internal("missing primary key".into()))?;
    let primary_fence =
      primary_fence_opt.ok_or_else(|| KvRpcErr::Internal("missing primary fence".into()))?;
    let txn_id = ctx.txn_id;
    let start_ts = ctx.start_ts;
    let _ = self.clock.observe(start_ts);

    // Fast path: single local bucket executes directly with zero remote RPCs.
    if shard_groups.len() == 1
      && let Some((shard, (true, fence, items))) = shard_groups.iter().next()
    {
      if budget.is_expired() {
        return Err(KvRpcErr::Timeout);
      }
      self
        .single_bucket_fast_cnt
        .set(self.single_bucket_fast_cnt.get().saturating_add(1));
      let commit_ts = self
        .clock
        .now()
        .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
      let req = KvTxnPrepareReq {
        shard_id: shard.0,
        epoch: Some(fence.epoch.0),
        txn_id,
        start_ms: start_ts.physical_ms,
        start_log: start_ts.logical,
        primary_key,
        is_primary: true,
        lock_ttl_ms: self.lock_ttl_ms,
        item_li: items.clone(),
      };
      let resp = self
        .client
        .local_store()
        .txn_single_commit(*shard, Some(fence.epoch), req, commit_ts)
        .await?;
      return Ok(CommitRes {
        commit_ts: HlcTs::new(resp.commit_ms, resp.commit_log),
      });
    }

    // Cross-shard / remote 2PC path.
    self
      .cross_shard_2pc_cnt
      .set(self.cross_shard_2pc_cnt.get().saturating_add(1));

    let mut prep_route_li: Vec<(Vec<u8>, ShardFence)> = Vec::with_capacity(shard_groups.len());
    let mut prep_fut_li = Vec::with_capacity(shard_groups.len());

    for (shard_id, (_, fence, items)) in shard_groups {
      let route_key = items[0].key.clone();
      prep_route_li.push((route_key.clone(), fence));
      let is_primary = shard_id == primary_fence.shard;
      let pkey = primary_key.clone();
      let client = &self.client;
      prep_fut_li.push(async move {
        let resp = client
          .txn_prepare_fenced(
            fence.owner,
            fence.shard,
            fence.epoch,
            KvTxnPrepareReq {
              shard_id: fence.shard.0,
              epoch: Some(fence.epoch.0),
              txn_id,
              start_ms: start_ts.physical_ms,
              start_log: start_ts.logical,
              primary_key: pkey,
              is_primary,
              lock_ttl_ms: self.lock_ttl_ms,
              item_li: items,
            },
            budget,
          )
          .await?;
        Ok::<_, KvRpcErr>((route_key, fence, resp))
      });
    }

    let prep_res_li = join_concurrent(prep_fut_li).await;
    let mut prepared_shards = Vec::with_capacity(prep_res_li.len());
    let mut prep_err: Option<KvRpcErr> = None;
    for res in prep_res_li {
      match res {
        Ok((rk, fence, resp)) => {
          let obs = HlcTs::new(resp.observed_ms, resp.observed_log);
          if let Err(err) = self.clock.observe(obs) {
            if prep_err.is_none() {
              prep_err = Some(KvRpcErr::Internal(err.to_string().into()));
            }
          } else {
            prepared_shards.push((rk, fence));
          }
        }
        Err(err) => {
          if prep_err.is_none() {
            prep_err = Some(err);
          }
        }
      }
    }

    let cleanup_budget = CallBudget::from_timeout(self.client.timeout());
    if let Some(err) = prep_err {
      self
        .abort_primary_then_secondaries(
          &ReconcileCtx {
            primary_key: &primary_key,
            txn_id,
            start_ts,
            prepared_shards: &prepared_shards,
            primary_shard: primary_fence.shard,
          },
          cleanup_budget,
        )
        .await;
      return Err(err);
    }

    if fault == Some(CoordFault::KillAfterPrewrite) {
      return Err(KvRpcErr::Internal(
        "injected coordinator kill after prewrite".into(),
      ));
    }

    // Phase 2: Primary commit is the single atomic commit point.
    let commit_ts = self
      .clock
      .now()
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    let mut final_commit_ts = commit_ts;
    if let Err(err) = self
      .client
      .txn_commit_fenced(
        primary_fence.owner,
        primary_fence.shard,
        primary_fence.epoch,
        KvTxnCommitReq {
          shard_id: primary_fence.shard.0,
          epoch: Some(primary_fence.epoch.0),
          txn_id,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          commit_ms: commit_ts.physical_ms,
          commit_log: commit_ts.logical,
        },
        budget,
      )
      .await
    {
      match self
        .reconcile_primary_err(
          &ReconcileCtx {
            primary_key: &primary_key,
            txn_id,
            start_ts,
            prepared_shards: &prepared_shards,
            primary_shard: primary_fence.shard,
          },
          cleanup_budget,
        )
        .await
      {
        Ok(Some(actual_ts)) => {
          final_commit_ts = actual_ts;
        }
        Ok(None) | Err(()) => return Err(err),
      }
    }

    if fault == Some(CoordFault::KillAfterPrimaryCommit) {
      return Err(KvRpcErr::Internal(
        "injected coordinator kill after primary commit".into(),
      ));
    }

    // Phase 3: Advance secondary commits concurrently.
    let secondary_routes: Vec<Vec<u8>> = prep_route_li
      .into_iter()
      .filter(|(_, fence)| fence.shard != primary_fence.shard)
      .map(|(rk, _)| rk)
      .collect();

    if fault.is_none() {
      let mut sec_fut_li = Vec::with_capacity(secondary_routes.len());
      for rk in secondary_routes {
        let client = &self.client;
        let now_cell = &self.now_ms;
        sec_fut_li.push(async move {
          for _ in 0..BG_RETRY_MAX {
            let cur_ms = now_cell.get();
            let res = client
              .txn_commit(
                &rk,
                KvTxnCommitReq {
                  shard_id: 0,
                  epoch: None,
                  txn_id,
                  start_ms: start_ts.physical_ms,
                  start_log: start_ts.logical,
                  commit_ms: final_commit_ts.physical_ms,
                  commit_log: final_commit_ts.logical,
                },
                cur_ms,
              )
              .await;
            if res.is_ok() {
              return Ok(());
            }
            if matches!(res, Err(KvRpcErr::Conflict)) {
              return Err(KvRpcErr::Conflict);
            }
            sleep(BG_RETRY_DELAY).await;
          }
          Ok(())
        });
      }
      for res in join_concurrent(sec_fut_li).await {
        res?;
      }
      return Ok(CommitRes {
        commit_ts: final_commit_ts,
      });
    }

    let limit = match fault {
      Some(CoordFault::KillMidSecondary(n)) => n.min(secondary_routes.len()),
      _ => secondary_routes.len(),
    };
    let sec_conflict = Rc::new(Cell::new(false));

    for rk in secondary_routes.into_iter().take(limit) {
      let client = Rc::clone(&self.client);
      let now_cell = Rc::clone(&self.now_ms);
      let conflict_flag = Rc::clone(&sec_conflict);
      let handle = spawn_local(async move {
        for _ in 0..BG_RETRY_MAX {
          let cur_ms = now_cell.get();
          let res = client
            .txn_commit(
              &rk,
              KvTxnCommitReq {
                shard_id: 0,
                epoch: None,
                txn_id,
                start_ms: start_ts.physical_ms,
                start_log: start_ts.logical,
                commit_ms: final_commit_ts.physical_ms,
                commit_log: final_commit_ts.logical,
              },
              cur_ms,
            )
            .await;
          if res.is_ok() {
            return;
          }
          if matches!(res, Err(KvRpcErr::Conflict)) {
            conflict_flag.set(true);
            return;
          }
          sleep(BG_RETRY_DELAY).await;
        }
      });
      self.bg_handles.borrow_mut().push(handle);
    }

    if let Some(CoordFault::KillMidSecondary(_)) = fault {
      self.wait_background().await;
      if sec_conflict.get() {
        return Err(KvRpcErr::Conflict);
      }
      return Err(KvRpcErr::Internal(
        "injected coordinator kill mid-secondary commit".into(),
      ));
    }

    Ok(CommitRes {
      commit_ts: final_commit_ts,
    })
  }
}

struct IntentLockRef<'a> {
  key: &'a [u8],
  txn_id: u64,
  start_ts: HlcTs,
  primary_key: &'a [u8],
  expire_ms: u64,
}

struct ReconcileCtx<'a> {
  primary_key: &'a [u8],
  txn_id: u64,
  start_ts: HlcTs,
  prepared_shards: &'a [(Vec<u8>, ShardFence)],
  primary_shard: ShardId,
}

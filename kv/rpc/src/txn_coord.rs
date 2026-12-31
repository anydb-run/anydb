//! Cross-node 2PC transaction coordinator over [`ClusterRouter`] and [`KvRpcClient`].

mod batch;
mod cursor;
mod read_scan;
mod reader;
mod scan_merge;
mod scan_unleased;

use core::{
  cell::{Cell, RefCell},
  ptr,
};
use std::{
  collections::{BTreeMap, VecDeque},
  rc::Rc,
};

use anydb_spi_kv::{CommitRes, ShardFence, WriteItem};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_ctrl::ExpBackoff;
use hio_exec::{
  join_all,
  salt::{instance_salt, splitmix64},
  sleep,
};
use hio_quic_plain::PlainConn;
use hio_rpc::{CallBudget, RpcConn};
use hio_trait::UdpDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};
use ihash::{HashMap, HashMapExt};

pub use self::{
  cursor::ScanCursor,
  read_scan::{map_rpc_to_kv_err, scan_map_into_batch},
  reader::{LeasedScanCursor, ReaderLeaseSnapshot, SnapshotReader},
};
use crate::{
  client::KvRpcClient,
  proto::{
    KV_WIRE_VERSION, KvRpcErr, KvTxnCleanupReq, KvTxnCleanupResp, KvTxnCommitReq,
    KvTxnConfirmShardsReq, KvTxnPrepareItem, KvTxnPrepareReq, KvTxnRegisterShardsReq,
  },
  proto_reader::KvCoverageMember,
  server::KvLocalStore,
};

type ShardPrepareGroup = (bool, ShardFence, Vec<KvTxnPrepareItem>);
type PendingConfirmKey = (u64, HlcTs);

const PENDING_CONFIRM_CAP: usize = 4096;

struct PendingConfirmEntry {
  primary_key: Vec<u8>,
  txn_id: u64,
  start_ts: HlcTs,
  shard_li: Vec<u64>,
}

struct PendingConfirmQueue {
  order: VecDeque<PendingConfirmKey>,
  entries: HashMap<PendingConfirmKey, PendingConfirmEntry>,
}

impl PendingConfirmQueue {
  fn new() -> Self {
    Self {
      order: VecDeque::new(),
      entries: HashMap::new(),
    }
  }

  fn len(&self) -> usize {
    self.entries.len()
  }

  fn evict_oldest(&mut self) {
    while let Some(key) = self.order.pop_front() {
      if self.entries.remove(&key).is_some() {
        return;
      }
    }
  }

  fn push(&mut self, entry: PendingConfirmEntry) {
    let key = (entry.txn_id, entry.start_ts);
    if let Some(existing) = self.entries.get_mut(&key) {
      for &shard_id in &entry.shard_li {
        if !existing.shard_li.contains(&shard_id) {
          existing.shard_li.push(shard_id);
        }
      }
      return;
    }
    if self.entries.len() >= PENDING_CONFIRM_CAP {
      self.evict_oldest();
    }
    self.entries.insert(key, entry);
    self.order.push_back(key);
  }

  fn pop_front(&mut self) -> Option<PendingConfirmEntry> {
    while let Some(key) = self.order.pop_front() {
      if let Some(entry) = self.entries.remove(&key) {
        return Some(entry);
      }
    }
    None
  }
}

async fn commit_secondary_with_retry<
  D: UdpDriver + 'static,
  S: KvLocalStore,
  C: RpcConn + 'static,
>(
  client: &KvRpcClient<D, S, C>,
  now_ms: &Cell<u64>,
  rk: &[u8],
  txn_id: u64,
  start_ts: HlcTs,
  commit_ts: HlcTs,
) -> (bool, bool) {
  for attempt in 0..BG_RETRY_MAX {
    let cur_ms = now_ms.get();
    let res = client
      .txn_commit(
        rk,
        KvTxnCommitReq {
          shard_id: 0,
          epoch: None,
          txn_id,
          start_ms: start_ts.physical_ms,
          start_log: start_ts.logical,
          commit_ms: commit_ts.physical_ms,
          commit_log: commit_ts.logical,
        },
        cur_ms,
      )
      .await;
    if res.is_ok() {
      return (true, false);
    }
    if matches!(res, Err(KvRpcErr::Conflict)) {
      return (false, true);
    }
    sleep(BG_RETRY_POLICY.equal_jitter_delay(attempt)).await;
  }
  (false, false)
}

const DEFAULT_LOCK_TTL_MS: u64 = 5_000;
const BG_RETRY_MAX: u32 = 8;
const BG_RETRY_POLICY: ExpBackoff = ExpBackoff::new(10_000, 80_000, 3);
const INTENT_RESOLVE_MAX_RETRY: u32 = 8;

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

/// Cross-node 2PC transaction coordinator with single-bucket local fast path and crash recovery.
pub struct ClusterTxnCoord<D: UdpDriver, S, W: WallClock, C: RpcConn = PlainConn<D>> {
  client: Rc<KvRpcClient<D, S, C>>,
  clock: Rc<HlcClock<W>>,
  now_ms: Rc<Cell<u64>>,
  lock_ttl_ms: u64,
  txn_salt: u64,
  coverage_member: KvCoverageMember,
  sequential_ids: bool,
  next_txn_id: Cell<u64>,
  next_reader_id: Cell<u64>,
  single_bucket_fast_cnt: Cell<u64>,
  cross_shard_2pc_cnt: Cell<u64>,
  pending_confirm_q: RefCell<PendingConfirmQueue>,
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> ClusterTxnCoord<D, S, W, C>
{
  /// Builds a coordinator using `client` for routing/RPC and `clock` for HLC timestamps.
  pub fn new(
    client: Rc<KvRpcClient<D, S, C>>,
    clock: Rc<HlcClock<W>>,
    now_ms: Rc<Cell<u64>>,
  ) -> Self {
    let self_node = client.self_node();
    let txn_salt = instance_salt(client.next_coord_seq() ^ self_node.0.rotate_left(23));
    Self {
      client,
      clock,
      now_ms,
      lock_ttl_ms: DEFAULT_LOCK_TTL_MS,
      txn_salt,
      coverage_member: KvCoverageMember {
        node_id: self_node.0,
        core_id: 0,
        keyspace_id: 0,
      },
      sequential_ids: false,
      next_txn_id: Cell::new(1),
      next_reader_id: Cell::new(1),
      single_bucket_fast_cnt: Cell::new(0),
      cross_shard_2pc_cnt: Cell::new(0),
      pending_confirm_q: RefCell::new(PendingConfirmQueue::new()),
    }
  }

  /// Configures the coverage member identity used when registering historical reader leases.
  #[must_use]
  pub const fn with_coverage_member(mut self, member: KvCoverageMember) -> Self {
    self.coverage_member = member;
    self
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
      let self_addr = ptr::from_ref(self) as usize as u64;
      splitmix64(self.txn_salt ^ self_addr.rotate_left(19) ^ seq).max(1)
    }
  }

  /// Allocates a unique non-zero reader identity for cross-request snapshot leases.
  pub fn alloc_reader_id(&self) -> u64 {
    let seq = self.next_reader_id.get();
    self.next_reader_id.set(seq.saturating_add(1).max(1));
    let self_addr = ptr::from_ref(self) as usize as u64;
    splitmix64(self.txn_salt ^ self_addr.rotate_left(13) ^ seq).max(1)
  }

  /// Number of single-bucket local fast-path transactions committed without RPCs.
  pub fn single_bucket_fast_cnt(&self) -> u64 {
    self.single_bucket_fast_cnt.get()
  }

  fn observe_decision(&self, txn_id: u64, commit_ts: HlcTs) {
    // The decision is durable. A subsequent local clock failure must never
    // turn it into an apparent failed write that callers might replay.
    if self.clock.last() < commit_ts
      && let Err(err) = self.clock.observe(commit_ts)
    {
      self.client.warn(format_args!(
        "cannot merge committed timestamp {commit_ts:?} for transaction {txn_id}: {err}"
      ));
    }
  }

  /// Number of multi-shard / remote transactions executed through 2PC.
  pub fn cross_shard_2pc_cnt(&self) -> u64 {
    self.cross_shard_2pc_cnt.get()
  }

  /// Executes a transaction batch with single-bucket fast path or durable cross-node 2PC.
  pub async fn commit_items(&self, ctx: TxnCommitCtx) -> Result<CommitRes, KvRpcErr> {
    // Heap-box the 2PC state machine so callers nesting `select!` or coordinator failover
    // stay well within the 2 MiB default thread stack.
    Box::pin(self.commit_items_inner(ctx)).await
  }

  async fn commit_items_inner(&self, ctx: TxnCommitCtx) -> Result<CommitRes, KvRpcErr> {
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

    // Merge duplicate keys preserving preconditions (`WriteCond::merge`) before prepare.
    let mut merged: BTreeMap<Vec<u8>, WriteItem> = BTreeMap::new();
    for item in ctx.item_li {
      if let Some(prev) = merged.get_mut(&item.key) {
        let next_cond = prev.cond.merge(item.cond).map_err(|_| KvRpcErr::Conflict)?;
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

    let primary_key =
      primary_key.ok_or_else(|| KvRpcErr::Internal("missing primary key".into()))?;
    let primary_fence =
      primary_fence_opt.ok_or_else(|| KvRpcErr::Internal("missing primary fence".into()))?;
    let txn_id = ctx.txn_id;
    let start_ts = ctx.start_ts;
    self
      .clock
      .observe(start_ts)
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;

    // Fast path: single local bucket executes directly with zero remote RPCs.
    if shard_groups.len() == 1
      && let Some((shard, (true, fence, items))) = shard_groups.iter().next()
    {
      if budget.is_expired() {
        return Err(KvRpcErr::Timeout);
      }
      let floor = self
        .client
        .local_store()
        .local_commit_floor(*shard, fence.epoch)?;
      if floor > self.clock.last() {
        self
          .clock
          .observe(floor)
          .map_err(|err| KvRpcErr::Internal(err.to_string().into()))?;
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
      let actual = HlcTs::new(resp.commit_ms, resp.commit_log);
      self.observe_decision(txn_id, actual);
      return Ok(CommitRes { commit_ts: actual });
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

    let prep_res_li = join_all(prep_fut_li).await;
    let mut prepared_shards = Vec::with_capacity(prep_res_li.len());
    let mut prep_err: Option<KvRpcErr> = None;
    for res in prep_res_li {
      match res {
        Ok((rk, fence, resp)) => {
          // The participant is already durable even when our clock cannot
          // absorb its timestamp. Include it in primary-led cleanup.
          prepared_shards.push((rk, fence));
          let obs = HlcTs::new(resp.observed_ms, resp.observed_log);
          if let Err(err) = self.clock.observe(obs)
            && prep_err.is_none()
          {
            prep_err = Some(KvRpcErr::Internal(err.to_string().into()));
          }
        }
        Err(err) => {
          if prep_err.is_none() {
            prep_err = Some(err);
          }
        }
      }
    }

    if prep_err.is_none() {
      let secondary_shard_li: Vec<u64> = prepared_shards
        .iter()
        .filter(|(_, fence)| fence.shard != primary_fence.shard)
        .map(|(_, fence)| fence.shard.0)
        .collect();
      if !secondary_shard_li.is_empty()
        && let Err(err) = self
          .client
          .txn_register_shards_fenced(
            primary_fence.owner,
            primary_fence.shard,
            primary_fence.epoch,
            KvTxnRegisterShardsReq {
              wire_ver: KV_WIRE_VERSION,
              shard_id: primary_fence.shard.0,
              epoch: Some(primary_fence.epoch.0),
              txn_id,
              start_ms: start_ts.physical_ms,
              start_log: start_ts.logical,
              shard_li: secondary_shard_li,
            },
            budget,
          )
          .await
      {
        self
          .abort_primary_then_secondaries(
            &ReconcileCtx {
              primary_key: &primary_key,
              txn_id,
              start_ts,
              prepared_shards: &prepared_shards,
              primary_shard: primary_fence.shard,
            },
            CallBudget::from_timeout(self.client.timeout()),
          )
          .await;
        return Err(err);
      }
    }

    let stamp = match prep_err {
      Some(err) => Err(err),
      None => self
        .clock
        .now()
        .map_err(|err| KvRpcErr::Internal(err.to_string().into())),
    };
    let commit_ts = match stamp {
      Ok(ts) => ts,
      Err(err) => {
        if !prepared_shards.is_empty()
          || matches!(err, KvRpcErr::Timeout | KvRpcErr::Unavailable(_))
        {
          self
            .abort_primary_then_secondaries(
              &ReconcileCtx {
                primary_key: &primary_key,
                txn_id,
                start_ts,
                prepared_shards: &prepared_shards,
                primary_shard: primary_fence.shard,
              },
              CallBudget::from_timeout(self.client.timeout()),
            )
            .await;
        }
        return Err(err);
      }
    };

    // Phase 2: Primary commit is the single atomic commit point.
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
          CallBudget::from_timeout(self.client.timeout()),
        )
        .await
      {
        Ok(Some(actual_ts)) => {
          final_commit_ts = actual_ts;
        }
        Ok(None) => return Err(err),
        Err(()) => return Err(KvRpcErr::Undetermined),
      }
    }

    self.observe_decision(txn_id, final_commit_ts);
    // Phase 3: Advance secondary commits concurrently.
    let secondary_routes: Vec<(Vec<u8>, u64)> = prep_route_li
      .into_iter()
      .filter(|(_, fence)| fence.shard != primary_fence.shard)
      .map(|(rk, fence)| (rk, fence.shard.0))
      .collect();

    let mut sec_fut_li = Vec::with_capacity(secondary_routes.len());
    for (rk, shard_id) in secondary_routes {
      let client = &self.client;
      let now_cell = &self.now_ms;
      sec_fut_li.push(async move {
        let (confirmed, conflict) = commit_secondary_with_retry(
          client,
          now_cell,
          &rk,
          txn_id,
          start_ts,
          final_commit_ts,
        )
        .await;
        if conflict {
          client.warn(format_args!(
            "2PC phase-3 secondary commit returned Conflict after durable primary commit: txn_id={txn_id}"
          ));
        }
        (shard_id, confirmed)
      });
    }
    for (shard_id, confirmed) in join_all(sec_fut_li).await {
      if confirmed {
        self.queue_pending_confirm(&primary_key, txn_id, start_ts, shard_id);
      }
    }
    Ok(CommitRes {
      commit_ts: final_commit_ts,
    })
  }

  /// Coalesces one confirmed secondary shard into the bounded deferred confirmation queue.
  pub(super) fn queue_pending_confirm(
    &self,
    primary_key: &[u8],
    txn_id: u64,
    start_ts: HlcTs,
    shard_id: u64,
  ) {
    self
      .pending_confirm_q
      .borrow_mut()
      .push(PendingConfirmEntry {
        primary_key: primary_key.to_vec(),
        txn_id,
        start_ts,
        shard_li: vec![shard_id],
      });
  }

  /// Number of deferred participant confirmation entries waiting to be flushed.
  pub fn pending_confirm_cnt(&self) -> usize {
    self.pending_confirm_q.borrow().len()
  }

  /// Attempts one bounded round of deferred confirmations, moving failed entries to the tail.
  pub async fn flush_pending_confirmations(&self, budget: CallBudget) -> Result<(), KvRpcErr> {
    let round_cnt = self.pending_confirm_q.borrow().len();
    let mut first_err: Option<KvRpcErr> = None;
    for _ in 0..round_cnt {
      if budget.is_expired() {
        if first_err.is_none() {
          first_err = Some(KvRpcErr::Timeout);
        }
        break;
      }
      let next = self.pending_confirm_q.borrow_mut().pop_front();
      let Some(entry) = next else {
        break;
      };
      let req = KvTxnConfirmShardsReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: None,
        txn_id: entry.txn_id,
        start_ms: entry.start_ts.physical_ms,
        start_log: entry.start_ts.logical,
        confirmed_shard_li: entry.shard_li.clone(),
      };
      let res = self
        .client
        .txn_confirm_shards_with_budget(&entry.primary_key, req, self.now_ms.get(), budget)
        .await;
      if let Err(err) = res {
        if first_err.is_none() {
          first_err = Some(err);
        }
        self.pending_confirm_q.borrow_mut().push(entry);
      }
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Flushes deferred confirmations, then runs bounded cleanup on `shard`.
  pub async fn cleanup_txns_on_shard(
    &self,
    shard: ShardId,
    safe_ts: HlcTs,
    absorbed_seq: Option<u64>,
    batch_limit: u32,
    budget: CallBudget,
  ) -> Result<KvTxnCleanupResp, KvRpcErr> {
    self.flush_pending_confirmations(budget).await?;
    let now_ms = self.now_ms.get();
    let target = self
      .client
      .route_shard(shard, now_ms)
      .map_err(|err| KvRpcErr::Internal(err.to_string().into()))?;
    let req = KvTxnCleanupReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: shard.0,
      epoch: target.shard_epoch.map(|epoch| epoch.0),
      safe_ms: safe_ts.physical_ms,
      safe_log: safe_ts.logical,
      absorbed_seq,
      batch_limit,
    };
    self
      .client
      .txn_cleanup_shard_with_budget(target, req, budget, now_ms)
      .await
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

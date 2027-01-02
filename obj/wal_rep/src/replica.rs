//! Linearizable quorum replication, tombstones, version-bound payloads, and read-repair.

mod discover;
mod extra;

use std::{cell::RefCell, ops::ControlFlow, rc::Rc, time::Duration};

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjResult, ObjStore, PutCond,
};
use anydb_spi_type::Epoch;
pub(crate) use extra::{MetaWrite, PayloadWrite};
use hio_ctrl::KeyedCooldown;
use hio_exec::{timeout, try_now_ns};
use ihash::{HashSet, HashSetExt, hash128};

use crate::{
  gc::WalGcState,
  quorum::{KeyGate, race_slice},
  record::{RecordKind, SlotState, StateEntry, WriteVer, blob_key, meta_key, unary_etag},
  slot::{SlotRepair, repair_slot_on},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RepairOutcome {
  Confirmed,
  Superseded(StateEntry),
}

pub(crate) struct CommittedRepair<'a> {
  pub(crate) entry: StateEntry,
  pub(crate) committed_digest: Option<[u8; 16]>,
  pub(crate) holders: &'a [usize],
  pub(crate) payload: Option<&'a [u8]>,
  pub(crate) is_inline: bool,
}

impl<'a> CommittedRepair<'a> {
  pub(crate) const fn tombstone(entry: StateEntry, holders: &'a [usize]) -> Self {
    Self {
      entry,
      committed_digest: None,
      holders,
      payload: None,
      is_inline: false,
    }
  }

  pub(crate) const fn external(
    entry: StateEntry,
    committed_digest: Option<[u8; 16]>,
    holders: &'a [usize],
  ) -> Self {
    Self {
      entry,
      committed_digest,
      holders,
      payload: None,
      is_inline: false,
    }
  }

  pub(crate) const fn inline(
    entry: StateEntry,
    committed_digest: Option<[u8; 16]>,
    holders: &'a [usize],
    payload: &'a [u8],
  ) -> Self {
    Self {
      entry,
      committed_digest,
      holders,
      payload: Some(payload),
      is_inline: true,
    }
  }
}

struct RepairCtx<'a> {
  mkey: &'a ObjKey,
  bkey: &'a ObjKey,
  entry: StateEntry,
  committed_digest: Option<[u8; 16]>,
  data: Option<&'a [u8]>,
  is_inline: bool,
  quorum: usize,
  need_quorum: bool,
  reserve_targets: usize,
}

const DEFAULT_RESOLVE_BUDGET: Duration = Duration::from_millis(100);
const DEFAULT_REPLICA_COOLDOWN: Duration = Duration::from_millis(2_500);
const COOLDOWN_FAILURE_THRESHOLD: u32 = 2;

pub(crate) type OnlineList<B> = Vec<(usize, B)>;

pub(crate) struct OnlineSnapshot<B> {
  pub(crate) quorum: usize,
  pub(crate) online: OnlineList<B>,
  pub(crate) skipped_cooled: bool,
}

/// Single storage replica participating in a WAL/Manifest quorum group.
#[derive(Debug, Clone)]
pub struct ReplicaNode<B> {
  /// Stable identifier unique within this quorum group.
  pub id: Box<str>,
  /// Whether this replica is currently reachable.
  pub online: bool,
  /// Backing per-core object store handle.
  pub store: B,
}

impl<B> ReplicaNode<B> {
  /// Creates an online replica node.
  pub fn new(id: impl Into<Box<str>>, store: B) -> Self {
    Self {
      id: id.into(),
      online: true,
      store,
    }
  }
}

pub(crate) struct WalRepState<B> {
  pub(crate) replica_li: Vec<ReplicaNode<B>>,
  pub(crate) cooldowns: KeyedCooldown<usize, ()>,
  pub(crate) quorum: usize,
  pub(crate) writer_id: u64,
  pub(crate) attempt_seq: u64,
  pub(crate) checksum_alg: ChecksumAlg,
  pub(crate) resolve_budget: Duration,
  pub(crate) cooldown_dur: Duration,
  pub(crate) gate: KeyGate,
}

/// Quorum-replicated [`ObjStore`] with version-bound payloads, tombstones, and read-repair.
#[derive(Clone)]
pub struct WalRepStore<B> {
  pub(crate) state: Rc<RefCell<WalRepState<B>>>,
  pub(crate) gc_state: Rc<RefCell<WalGcState>>,
}

pub(crate) struct DiscoverRes {
  pub(crate) max_seq: u64,
  pub(crate) max_epoch: Epoch,
  pub(crate) best_committed: Option<StateEntry>,
  pub(crate) best_committed_digest: Option<[u8; 16]>,
  pub(crate) best_committed_data: Option<Vec<u8>>,
  pub(crate) committed_holders: Vec<usize>,
  pub(crate) lagging: Vec<usize>,
}

pub(crate) struct SlotSnapshot {
  pub(crate) state: SlotState,
  pub(crate) committed_digest: Option<[u8; 16]>,
  pub(crate) prepared_digest: Option<[u8; 16]>,
  pub(crate) slot_ver: u64,
}

impl<B> WalRepStore<B> {
  /// Validates an odd replica group of size `>= 3` with unique node IDs and non-zero `writer_id`.
  pub fn with_writer_id(replica_li: Vec<ReplicaNode<B>>, writer_id: u64) -> ObjResult<Self> {
    if writer_id == 0 {
      return Err(ObjErr::InvalidArg(
        "wal replica writer_id must be non-zero".into(),
      ));
    }
    let cnt = replica_li.len();
    if cnt < 3 || cnt % 2 == 0 {
      return Err(ObjErr::Backend(
        "wal replica count must be odd and >= 3".into(),
      ));
    }
    let mut seen = HashSet::with_capacity(cnt);
    for node in &replica_li {
      if node.id.is_empty() || !seen.insert(node.id.clone()) {
        return Err(ObjErr::Backend("duplicate or empty replica id".into()));
      }
    }
    Ok(Self {
      state: Rc::new(RefCell::new(WalRepState {
        replica_li,
        cooldowns: KeyedCooldown::with_max_keys(cnt),
        quorum: cnt / 2 + 1,
        writer_id,
        attempt_seq: 0,
        checksum_alg: ChecksumAlg::default(),
        resolve_budget: DEFAULT_RESOLVE_BUDGET,
        cooldown_dur: DEFAULT_REPLICA_COOLDOWN,
        gate: KeyGate::default(),
      })),
      gc_state: Rc::new(RefCell::new(WalGcState::new(cnt))),
    })
  }

  /// Overrides the checksum algorithm used for newly written payloads.
  pub fn with_checksum_alg(self, alg: ChecksumAlg) -> Self {
    self.state.borrow_mut().checksum_alg = alg;
    self
  }

  /// Overrides the bounded time budget for probing unresolved prepared entries on slow peers.
  pub fn with_resolve_budget(self, budget: Duration) -> Self {
    self.state.borrow_mut().resolve_budget = budget;
    self
  }

  /// Overrides the temporary cooldown duration applied after consecutive replica failures.
  pub fn with_cooldown(self, cooldown: Duration) -> Self {
    self.state.borrow_mut().cooldown_dur = cooldown;
    self
  }

  /// Quorum size required to acknowledge writes, reads, deletes, and fencing transitions.
  pub fn quorum(&self) -> usize {
    self.state.borrow().quorum
  }

  pub(crate) fn replica_cnt(&self) -> usize {
    self.state.borrow().replica_li.len()
  }

  pub(crate) fn resolve_budget(&self) -> Duration {
    self.state.borrow().resolve_budget
  }

  /// Marks a replica node online or offline by ID.
  pub fn set_online(&self, id: &str, online: bool) -> bool {
    let mut state = self.state.borrow_mut();
    for idx in 0..state.replica_li.len() {
      if state.replica_li[idx].id.as_ref() == id {
        state.replica_li[idx].online = online;
        state.cooldowns.remove(&idx);
        return true;
      }
    }
    false
  }

  pub(crate) fn record_replica_success(&self, rep_idx: usize) {
    self.state.borrow_mut().cooldowns.remove(&rep_idx);
  }

  pub(crate) fn record_replica_timeout(&self, rep_idx: usize) {
    let mut state = self.state.borrow_mut();
    let cooldown = state.cooldown_dur;
    if rep_idx < state.replica_li.len()
      && let Ok(now_ns) = try_now_ns()
    {
      state
        .cooldowns
        .record_failure(rep_idx, COOLDOWN_FAILURE_THRESHOLD, cooldown, (), now_ns);
    }
  }

  pub(crate) fn record_replica_outcome<T>(&self, rep_idx: usize, res: &ObjResult<T>) {
    match res {
      Ok(_) => self.record_replica_success(rep_idx),
      Err(err) if is_unhealthy_replica_err(err) => self.record_replica_timeout(rep_idx),
      Err(_) => self.record_replica_success(rep_idx),
    }
  }

  pub(crate) fn snapshot_online_meta(&self) -> OnlineSnapshot<B>
  where
    B: Clone,
  {
    let state = self.state.borrow();
    let now_ns = try_now_ns().ok();
    let quorum = state.quorum;
    let mut active = Vec::with_capacity(state.replica_li.len());
    let mut cooled: Vec<(usize, B, u64)> = Vec::new();
    for (idx, node) in state.replica_li.iter().enumerate() {
      if !node.online {
        continue;
      }
      if let Some(now) = now_ns
        && let Some(until) = state.cooldowns.active(&idx, now).and_then(|e| e.until_ns())
      {
        cooled.push((idx, node.store.clone(), until));
        continue;
      }
      active.push((idx, node.store.clone()));
    }
    if active.len() >= quorum {
      return OnlineSnapshot {
        quorum,
        online: active,
        skipped_cooled: !cooled.is_empty(),
      };
    }
    cooled.sort_unstable_by_key(|(_, _, until)| *until);
    for (idx, store, _) in cooled {
      active.push((idx, store));
    }
    OnlineSnapshot {
      quorum,
      online: active,
      skipped_cooled: false,
    }
  }

  pub(crate) fn snapshot_online(&self) -> (usize, OnlineList<B>)
  where
    B: Clone,
  {
    let snap = self.snapshot_online_meta();
    (snap.quorum, snap.online)
  }

  pub(crate) fn cooled_online_fallback(&self, queried: &OnlineList<B>) -> OnlineList<B>
  where
    B: Clone,
  {
    let state = self.state.borrow();
    state
      .replica_li
      .iter()
      .enumerate()
      .filter(|(idx, node)| node.online && !queried.iter().any(|(q, _)| q == idx))
      .map(|(idx, node)| (idx, node.store.clone()))
      .collect()
  }

  pub(crate) fn snapshot_cfg(&self) -> ((u64, u64), ChecksumAlg, KeyGate) {
    let mut state = self.state.borrow_mut();
    let attempt = state.attempt_seq;
    state.attempt_seq = attempt.saturating_add(1);
    (
      (state.writer_id, attempt),
      state.checksum_alg,
      state.gate.clone(),
    )
  }

  /// Returns `(tracked_key_cnt, queued_waiter_cnt)` for the per-key write gate.
  pub fn key_gate_stats(&self) -> (usize, usize) {
    self.state.borrow().gate.stats()
  }
}

pub(crate) const fn is_unhealthy_replica_err(err: &ObjErr) -> bool {
  matches!(
    err,
    ObjErr::RpcTransient(_)
      | ObjErr::RpcTransport(_)
      | ObjErr::PeerDraining
      | ObjErr::Backend(_)
      | ObjErr::Io(_)
  )
}

pub(crate) fn next_write_ver(cond: &PutCond, disc: &DiscoverRes, writer: (u64, u64)) -> WriteVer {
  WriteVer {
    epoch: cond.fence.as_ref().map_or(disc.max_epoch, |f| f.epoch),
    seq: disc.max_seq.saturating_add(1),
    writer_id: writer.0,
    attempt_seq: writer.1,
  }
}

async fn fetch_verified_blob_on<B: ObjStore>(
  store: B,
  bkey: ObjKey,
  checksum: Checksum,
) -> ObjResult<Vec<u8>> {
  let obj = store.get(&bkey).await?;
  checksum.verify(&obj.data)?;
  Ok(obj.data)
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  async fn fetch_verified_blob_batch(
    &self,
    batch: OnlineList<B>,
    preferred: &[usize],
    bkey: &ObjKey,
    checksum: Checksum,
  ) -> ObjResult<Vec<u8>> {
    self
      .race_preferred_batches(
        batch,
        preferred,
        |store| fetch_verified_blob_on(store, bkey.clone(), checksum),
        |_| ControlFlow::Continue(()),
        "wal committed blob unavailable",
      )
      .await
  }

  pub(crate) async fn fetch_verified_blob(
    &self,
    key: &ObjKey,
    entry: StateEntry,
    preferred: &[usize],
  ) -> ObjResult<Vec<u8>> {
    let snap = self.snapshot_online_meta();
    let bkey = blob_key(key, entry.ver)?;
    let fallback = if snap.skipped_cooled {
      Some(self.cooled_online_fallback(&snap.online))
    } else {
      None
    };
    let res = self
      .fetch_verified_blob_batch(snap.online, preferred, &bkey, entry.checksum)
      .await;
    if matches!(res, Err(ObjErr::QuorumUnavailable(_)))
      && let Some(fb) = fallback
      && !fb.is_empty()
    {
      return self
        .fetch_verified_blob_batch(fb, preferred, &bkey, entry.checksum)
        .await;
    }
    res
  }

  /// Best-effort bounded fan-out of the latest committed state for `key` to all
  /// online replicas that do not yet hold it.
  pub async fn sync_committed_all(&self, key: &ObjKey) -> ObjResult<()> {
    let disc = self.discover_quorum(key).await?;
    if let Some(entry) = disc.best_committed {
      let budget = self.resolve_budget().max(Duration::from_millis(250));
      let is_inline = disc.best_committed_data.is_some();
      let _ = timeout(
        budget,
        self.repair_committed(
          key,
          CommittedRepair {
            entry,
            committed_digest: disc.best_committed_digest,
            holders: &disc.committed_holders,
            payload: disc.best_committed_data.as_deref(),
            is_inline,
          },
        ),
      )
      .await;
    }
    Ok(())
  }

  async fn repair_batch(
    &self,
    batch: &[(usize, B)],
    ctx: &RepairCtx<'_>,
    confirmed: &mut usize,
  ) -> Option<StateEntry> {
    let total = batch.len();
    let mut done = 0_usize;
    let mut superseded: Option<StateEntry> = None;
    let _ = race_slice(
      batch,
      |_, (_, store)| {
        let mkey = ctx.mkey;
        let bkey = ctx.bkey;
        let entry = ctx.entry;
        let committed_digest = ctx.committed_digest;
        let data = ctx.data;
        let is_inline = ctx.is_inline;
        async move {
          if !is_inline && let Some(bytes) = data {
            match store
              .put(bkey, bytes, PutCond::if_absent().with_codec(CodecKind::Raw))
              .await
            {
              Ok(_) => {}
              Err(ObjErr::AlreadyExists) => {
                let existing = store.get(bkey).await?;
                entry.checksum.verify(&existing.data)?;
              }
              Err(err) => return Err(err),
            }
          }
          repair_slot_on(
            store,
            mkey,
            entry,
            committed_digest,
            is_inline.then_some(data).flatten(),
          )
          .await
        }
      },
      |idx, r| {
        done += 1;
        self.record_replica_outcome(batch[idx].0, &r);
        match r {
          Ok(SlotRepair::Confirmed) => {
            *confirmed += 1;
            if ctx.need_quorum && *confirmed >= ctx.quorum {
              return ControlFlow::Break(());
            }
          }
          Ok(SlotRepair::Superseded(newer)) => {
            if superseded.is_none_or(|cur| newer.ver > cur.ver) {
              superseded = Some(newer);
            }
            return ControlFlow::Break(());
          }
          Ok(SlotRepair::Unconfirmed) | Err(_) => {}
        }
        if ctx.need_quorum && *confirmed + (total - done) + ctx.reserve_targets < ctx.quorum {
          return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
      },
    )
    .await;
    superseded
  }

  pub(crate) async fn repair_committed(
    &self,
    key: &ObjKey,
    req: CommittedRepair<'_>,
  ) -> ObjResult<RepairOutcome> {
    let CommittedRepair {
      entry,
      committed_digest,
      holders,
      payload,
      is_inline,
    } = req;
    let snap = self.snapshot_online_meta();
    let (quorum, online, skipped_cooled) = (snap.quorum, snap.online, snap.skipped_cooled);
    let holder_set: HashSet<usize> = holders.iter().copied().collect();
    let mut confirmed = online
      .iter()
      .filter(|(idx, _)| holder_set.contains(idx))
      .count();
    let targets: Vec<(usize, B)> = online
      .iter()
      .filter(|(idx, _)| !holder_set.contains(idx))
      .cloned()
      .collect();
    let cooled = if skipped_cooled {
      self.cooled_online_fallback(&online)
    } else {
      Vec::new()
    };
    let need_quorum = confirmed < quorum;
    if targets.is_empty() && (!need_quorum || cooled.is_empty()) {
      return if !need_quorum {
        Ok(RepairOutcome::Confirmed)
      } else {
        Err(ObjErr::QuorumUnavailable(
          "wal quorum unreachable for repair",
        ))
      };
    }
    if need_quorum && confirmed + targets.len() + cooled.len() < quorum {
      return Err(ObjErr::QuorumUnavailable(
        "wal quorum unreachable for repair",
      ));
    }
    let fetched_payload = if entry.kind == RecordKind::Live && payload.is_none() && !is_inline {
      Some(self.fetch_verified_blob(key, entry, holders).await?)
    } else {
      None
    };
    let data = if entry.kind == RecordKind::Live {
      payload.or(fetched_payload.as_deref())
    } else {
      None
    };
    let committed_digest = if entry.kind == RecordKind::Tombstone {
      None
    } else {
      committed_digest.or_else(|| {
        data.and_then(|bytes| {
          if is_inline || unary_etag(bytes, entry.ver.seq) == entry.etag {
            Some(hash128(bytes).to_le_bytes())
          } else {
            None
          }
        })
      })
    };

    let mkey = meta_key(key)?;
    let bkey = blob_key(key, entry.ver)?;
    let ctx = RepairCtx {
      mkey: &mkey,
      bkey: &bkey,
      entry,
      committed_digest,
      data,
      is_inline,
      quorum,
      need_quorum,
      reserve_targets: cooled.len(),
    };
    if !targets.is_empty()
      && let Some(newer) = self.repair_batch(&targets, &ctx, &mut confirmed).await
    {
      return Ok(RepairOutcome::Superseded(newer));
    }
    if need_quorum && confirmed < quorum && !cooled.is_empty() && confirmed + cooled.len() >= quorum
    {
      let fb_ctx = RepairCtx {
        reserve_targets: 0,
        ..ctx
      };
      if let Some(newer) = self.repair_batch(&cooled, &fb_ctx, &mut confirmed).await {
        return Ok(RepairOutcome::Superseded(newer));
      }
    }

    if !need_quorum || confirmed >= quorum {
      Ok(RepairOutcome::Confirmed)
    } else {
      Err(ObjErr::QuorumUnavailable("wal quorum repair failed"))
    }
  }
}

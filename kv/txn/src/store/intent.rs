//! Durable 2PC intent resolution helpers and per-core serialization gates for [`LsmKvStore`].

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_kv_lsm::{GatePermit, WriteGates};
use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::ShardId;
use hio_exec::cold_stack;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};
use ihash::HashMap;

use super::{
  LsmKvStore, MAX_PENDING_CONFIRM_Q, PENDING_CONFIRM_AUTO_BATCH, PENDING_CONFIRM_DRAIN_THRESHOLD,
  PENDING_CONFIRM_FAIL_BACKOFF, PendingConfirm,
};
use crate::{
  mvcc::{
    MvccKeyBuf, decode_intent_key_slice, decode_mvcc_key_slice, decode_mvcc_val, decode_txn_key,
    encode_txn_key, is_meta_key, next_raw_key, txn_key_end,
  },
  participant::{IntentRecord, TxnDecision, TxnStatus, map_lsm_err, read_txn_raw},
  participant_cleanup::{
    ConfirmStatus, participant_confirm_shards_with_gate, read_txn_cleanup_floor, read_txn_track_raw,
  },
  participant_codec::decode_intent_record_with_flag,
  participant_resolve::{
    UnlockGateReq, participant_abort_with_gate, participant_commit_with_gate, participant_status,
    participant_unlock_with_gate,
  },
};

type TxnWalKey = (u64, u64, u64, u32);

/// Per-store gates shared with the WAL until the corresponding batch is visible.
#[derive(Clone, Default)]
pub struct KeyGateMgr {
  inner: WriteGates,
  wal_seq: Rc<RefCell<HashMap<TxnWalKey, u64>>>,
}

impl KeyGateMgr {
  /// Creates an isolated set of transaction and key gates.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  #[inline]
  fn txn_wal_key(shard_id: u64, txn_id: u64, start_ts: HlcTs) -> TxnWalKey {
    (shard_id, txn_id, start_ts.physical_ms, start_ts.logical)
  }

  pub(crate) fn record_txn_wal_seq(&self, shard_id: u64, txn_id: u64, start_ts: HlcTs, seq: u64) {
    self
      .wal_seq
      .borrow_mut()
      .insert(Self::txn_wal_key(shard_id, txn_id, start_ts), seq);
  }

  pub(crate) fn txn_wal_seq(&self, shard_id: u64, txn_id: u64, start_ts: HlcTs) -> Option<u64> {
    self
      .wal_seq
      .borrow()
      .get(&Self::txn_wal_key(shard_id, txn_id, start_ts))
      .copied()
  }

  pub(crate) fn clear_txn_wal_seq(&self, shard_id: u64, txn_id: u64, start_ts: HlcTs) {
    self
      .wal_seq
      .borrow_mut()
      .remove(&Self::txn_wal_key(shard_id, txn_id, start_ts));
  }

  pub(crate) async fn acquire_txn_gate(
    &self,
    shard_id: u64,
    txn_id: u64,
    start_ts: HlcTs,
  ) -> GatePermit {
    self
      .inner
      .acquire_txn_gate(shard_id, txn_id, (start_ts.physical_ms, start_ts.logical))
      .await
  }

  /// Acquires an exclusive serialization gate for a single `(shard_id, key)` without vec alloc.
  pub async fn acquire_key_gate(&self, shard_id: u64, key: &[u8]) -> GatePermit {
    self.inner.acquire_key_gate(shard_id, key).await
  }

  /// Acquires exclusive serialization gates from borrowed slices in sorted key order.
  pub async fn acquire_key_gate_slices(
    &self,
    shard_id: u64,
    sorted_key_li: &[&[u8]],
  ) -> Vec<GatePermit> {
    self
      .inner
      .acquire_key_gate_slices(shard_id, sorted_key_li)
      .await
  }

  /// Acquires exclusive serialization gates in sorted key order.
  pub async fn acquire_key_gate_li(
    &self,
    shard_id: u64,
    sorted_key_li: &[Vec<u8>],
  ) -> Vec<GatePermit> {
    self
      .inner
      .acquire_key_gate_li(shard_id, sorted_key_li)
      .await
  }
}

#[derive(Default)]
pub(super) struct ConfirmDrainGate {
  active: Cell<bool>,
  next_waiter_id: Cell<u64>,
  waiters: RefCell<Vec<(u64, Waker)>>,
}

pub(super) struct ConfirmDrainGuard<'a>(&'a ConfirmDrainGate);

impl Drop for ConfirmDrainGuard<'_> {
  fn drop(&mut self) {
    self.0.active.set(false);
    let wake_li: Vec<Waker> = self
      .0
      .waiters
      .borrow_mut()
      .drain(..)
      .map(|(_, w)| w)
      .collect();
    for w in wake_li {
      w.wake();
    }
  }
}

pub(super) struct AcquireConfirmDrain<'a> {
  gate: &'a ConfirmDrainGate,
  waiter_id: u64,
  acquired: bool,
}

impl Drop for AcquireConfirmDrain<'_> {
  fn drop(&mut self) {
    if !self.acquired {
      self
        .gate
        .waiters
        .borrow_mut()
        .retain(|(id, _)| *id != self.waiter_id);
    }
  }
}

impl<'a> Future for AcquireConfirmDrain<'a> {
  type Output = ConfirmDrainGuard<'a>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if !self.gate.active.get() {
      self.gate.active.set(true);
      self.acquired = true;
      self
        .gate
        .waiters
        .borrow_mut()
        .retain(|(id, _)| *id != self.waiter_id);
      return Poll::Ready(ConfirmDrainGuard(self.gate));
    }
    let mut waiters = self.gate.waiters.borrow_mut();
    if let Some((_, slot)) = waiters.iter_mut().find(|(id, _)| *id == self.waiter_id) {
      if !slot.will_wake(cx.waker()) {
        *slot = cx.waker().clone();
      }
    } else {
      waiters.push((self.waiter_id, cx.waker().clone()));
    }
    Poll::Pending
  }
}

impl ConfirmDrainGate {
  pub(super) fn try_acquire(&self) -> Option<ConfirmDrainGuard<'_>> {
    if self.active.get() {
      return None;
    }
    self.active.set(true);
    Some(ConfirmDrainGuard(self))
  }

  pub(super) fn acquire(&self) -> AcquireConfirmDrain<'_> {
    let waiter_id = self.next_waiter_id.get().wrapping_add(1);
    self.next_waiter_id.set(waiter_id);
    AcquireConfirmDrain {
      gate: self,
      waiter_id,
      acquired: false,
    }
  }
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
  pub(super) fn push_pending_confirm(&self, item: PendingConfirm) {
    let (primary_shard, txn_id, start_ts, confirmed_shard_li) = item;
    let mut q = self.shared.pending_confirm_q.borrow_mut();
    if let Some((_, _, _, existing)) = q
      .iter_mut()
      .find(|(ps, id, ts, _)| *ps == primary_shard && *id == txn_id && *ts == start_ts)
    {
      for sid in confirmed_shard_li {
        if !existing.contains(&sid) {
          existing.push(sid);
        }
      }
      return;
    }
    while q.len() >= MAX_PENDING_CONFIRM_Q {
      if let Some((_, _, evicted_ts, _)) = q.pop_front() {
        let next_max = self
          .shared
          .confirm_overflow_max_ts
          .get()
          .map_or(evicted_ts, |prev| prev.max(evicted_ts));
        self.shared.confirm_overflow_max_ts.set(Some(next_max));
      }
    }
    q.push_back((primary_shard, txn_id, start_ts, confirmed_shard_li));
  }
}

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
  pub(super) async fn maybe_drain_pending_confirms(&self) {
    if self.shared.pending_confirm_q.borrow().len() < PENDING_CONFIRM_DRAIN_THRESHOLD {
      return;
    }
    let backoff = self.shared.confirm_backoff_left.get();
    if backoff > 0 {
      self.shared.confirm_backoff_left.set(backoff - 1);
      return;
    }
    let Some(_drain_guard) = self.shared.confirm_drain_gate.try_acquire() else {
      return;
    };
    self
      .drain_pending_confirms_bounded(PENDING_CONFIRM_AUTO_BATCH)
      .await;
  }

  pub(super) async fn drain_pending_confirms_for_cleanup(&self) {
    self.shared.confirm_backoff_left.set(0);
    let batch_len = self.shared.pending_confirm_q.borrow().len();
    if batch_len > 0 {
      self.drain_pending_confirms_bounded(batch_len).await;
    }
  }

  async fn drain_pending_confirms_bounded(&self, max_steps: usize) {
    for _ in 0..max_steps {
      let Some((primary_shard, txn_id, start_ts, confirmed_shard_li)) =
        self.shared.pending_confirm_q.borrow().front().cloned()
      else {
        break;
      };
      match participant_confirm_shards_with_gate(
        &self.shared.shard_li[primary_shard],
        txn_id,
        start_ts,
        &confirmed_shard_li,
        &self.shared.key_gates,
      )
      .await
      {
        Ok(ConfirmStatus::PendingOthers { .. }) => {
          let mut q = self.shared.pending_confirm_q.borrow_mut();
          if let Some(pos) = q
            .iter()
            .position(|(ps, id, ts, _)| *ps == primary_shard && *id == txn_id && *ts == start_ts)
          {
            q[pos].3.retain(|sid| !confirmed_shard_li.contains(sid));
            if q[pos].3.is_empty() {
              q.remove(pos);
            }
          }
          self.shared.confirm_backoff_left.set(0);
        }
        Ok(ConfirmStatus::AllConfirmed | ConfirmStatus::AlreadyCleaned)
        | Err(KvErr::KeyNotFound) => {
          let mut q = self.shared.pending_confirm_q.borrow_mut();
          if let Some(pos) = q
            .iter()
            .position(|(ps, id, ts, _)| *ps == primary_shard && *id == txn_id && *ts == start_ts)
          {
            q.remove(pos);
          }
          self.shared.confirm_backoff_left.set(0);
        }
        Err(_err) => {
          // Keep the front entry in the shared queue for cancel-safe retry and stop this round.
          self
            .shared
            .confirm_backoff_left
            .set(PENDING_CONFIRM_FAIL_BACKOFF);
          break;
        }
      }
    }
  }

  /// Reconciles primary `TxnTrackRecord` entries up to `max_safe_ts` when the in-memory
  /// confirmation queue reached capacity and evicted older entries.
  pub(super) async fn reconcile_overflow_confirms(&self, max_safe_ts: HlcTs) -> KvResult<()> {
    let Some(overflow_ts) = self.shared.confirm_overflow_max_ts.get() else {
      return Ok(());
    };
    let limit_ts = overflow_ts.min(max_safe_ts);
    let scan_end = txn_key_end();
    for primary_idx in 0..self.shared.shard_li.len() {
      let primary_eng = &self.shared.shard_li[primary_idx];
      let mut cursor = encode_txn_key(HlcTs::ZERO, 0);
      loop {
        let rows = cold_stack(primary_eng.scan(&cursor, &scan_end, false, 256))
          .await
          .map_err(map_lsm_err)?;
        let row_cnt = rows.len();
        if row_cnt == 0 {
          break;
        }
        let mut last_key = Vec::new();
        let mut reached_limit = false;
        for (raw_k, _raw_v) in rows {
          last_key = raw_k;
          let Some((start_ts, txn_id)) = decode_txn_key(&last_key) else {
            continue;
          };
          if start_ts > limit_ts {
            reached_limit = true;
            break;
          }
          let Some(rec) = read_txn_raw(primary_eng, start_ts, txn_id).await? else {
            continue;
          };
          if !rec.is_primary || matches!(rec.decision, TxnDecision::Pending) {
            continue;
          }
          let Some(track) = read_txn_track_raw(primary_eng, start_ts, txn_id).await? else {
            continue;
          };
          if track.pending_shard_li.is_empty() {
            continue;
          }
          let mut confirmed = Vec::new();
          for &sid in &track.pending_shard_li {
            if sid == primary_eng.shard_id() {
              confirmed.push(sid);
              continue;
            }
            let Some(&sec_idx) = self.shared.shard_map.get(&ShardId::new(sid)) else {
              continue;
            };
            let sec_eng = &self.shared.shard_li[sec_idx];
            let ok = match rec.decision {
              TxnDecision::Committed { commit_ts } => {
                match participant_commit_with_gate(
                  sec_eng,
                  &self.shared.clock,
                  txn_id,
                  start_ts,
                  commit_ts,
                  &self.shared.key_gates,
                )
                .await
                {
                  Ok(_) => true,
                  Err(KvErr::Conflict) => matches!(
                    participant_status(sec_eng, txn_id, start_ts).await?,
                    TxnStatus::Committed { commit_ts: actual } if actual == commit_ts
                  ),
                  Err(KvErr::KeyNotFound) => read_txn_cleanup_floor(sec_eng)
                    .await?
                    .is_some_and(|f| f.safe_ts >= start_ts),
                  Err(err) => return Err(err),
                }
              }
              TxnDecision::Aborted => {
                match participant_abort_with_gate(
                  sec_eng,
                  txn_id,
                  start_ts,
                  &rec.primary_key,
                  &self.shared.key_gates,
                )
                .await
                {
                  Ok(()) => true,
                  Err(KvErr::Conflict) => matches!(
                    participant_status(sec_eng, txn_id, start_ts).await?,
                    TxnStatus::Aborted | TxnStatus::Unknown
                  ),
                  Err(err) => return Err(err),
                }
              }
              TxnDecision::Pending => false,
            };
            if ok {
              confirmed.push(sid);
            }
          }
          if !confirmed.is_empty() {
            participant_confirm_shards_with_gate(
              primary_eng,
              txn_id,
              start_ts,
              &confirmed,
              &self.shared.key_gates,
            )
            .await
            .map(|_| ())?;
          }
        }
        if reached_limit || row_cnt < 256 {
          break;
        }
        let Some(next) = next_raw_key(last_key) else {
          break;
        };
        cursor = next;
      }
    }
    if overflow_ts <= max_safe_ts {
      self.shared.confirm_overflow_max_ts.set(None);
    }
    Ok(())
  }

  async fn confirm_secondary_shard(
    &self,
    primary_shard: usize,
    shard_idx: usize,
    intent: &IntentRecord,
  ) {
    if shard_idx == primary_shard {
      return;
    }
    let sid = self.shared.shard_li[shard_idx].shard_id();
    if participant_confirm_shards_with_gate(
      &self.shared.shard_li[primary_shard],
      intent.txn_id,
      intent.start_ts,
      &[sid],
      &self.shared.key_gates,
    )
    .await
    .is_err()
    {
      self.push_pending_confirm((primary_shard, intent.txn_id, intent.start_ts, vec![sid]));
    }
  }

  async fn unlock_key(
    &self,
    shard_idx: usize,
    key: &[u8],
    intent: &IntentRecord,
    decision: TxnDecision,
  ) -> KvResult<()> {
    let keys = [key.to_vec()];
    participant_unlock_with_gate(
      &self.shared.shard_li[shard_idx],
      &self.shared.clock,
      UnlockGateReq {
        txn_id: intent.txn_id,
        start_ts: intent.start_ts,
        key_li: &keys,
        decision_hint: Some(decision),
      },
      &self.shared.key_gates,
    )
    .await
  }

  async fn abort_primary_and_unlock(
    &self,
    primary_shard: usize,
    shard_idx: usize,
    key: &[u8],
    intent: &IntentRecord,
  ) -> KvResult<()> {
    match participant_abort_with_gate(
      &self.shared.shard_li[primary_shard],
      intent.txn_id,
      intent.start_ts,
      &intent.primary_key,
      &self.shared.key_gates,
    )
    .await
    {
      Ok(()) => {
        self
          .unlock_key(shard_idx, key, intent, TxnDecision::Aborted)
          .await?;
        self
          .confirm_secondary_shard(primary_shard, shard_idx, intent)
          .await;
        Ok(())
      }
      Err(KvErr::Conflict) => {
        match participant_status(
          &self.shared.shard_li[primary_shard],
          intent.txn_id,
          intent.start_ts,
        )
        .await?
        {
          TxnStatus::Committed { commit_ts } => {
            self
              .unlock_key(shard_idx, key, intent, TxnDecision::Committed { commit_ts })
              .await?;
          }
          TxnStatus::Aborted => {
            self
              .unlock_key(shard_idx, key, intent, TxnDecision::Aborted)
              .await?;
          }
          TxnStatus::Unknown => {
            let floor = read_txn_cleanup_floor(&self.shared.shard_li[primary_shard]).await?;
            if floor.is_some_and(|f| f.safe_ts >= intent.start_ts) {
              return Err(KvErr::Conflict);
            }
            self
              .unlock_key(shard_idx, key, intent, TxnDecision::Aborted)
              .await?;
          }
          TxnStatus::Pending { .. } => return Err(KvErr::KeyLocked),
        }
        self
          .confirm_secondary_shard(primary_shard, shard_idx, intent)
          .await;
        Ok(())
      }
      Err(err) => Err(err),
    }
  }

  pub(super) async fn resolve_intent(
    &self,
    shard_idx: usize,
    key: &[u8],
    intent: &IntentRecord,
  ) -> KvResult<()> {
    let primary_shard = self.shard_for(&intent.primary_key)?;
    let status = participant_status(
      &self.shared.shard_li[primary_shard],
      intent.txn_id,
      intent.start_ts,
    )
    .await?;
    match status {
      TxnStatus::Committed { commit_ts } => {
        self
          .unlock_key(shard_idx, key, intent, TxnDecision::Committed { commit_ts })
          .await?;
        self
          .confirm_secondary_shard(primary_shard, shard_idx, intent)
          .await;
        Ok(())
      }
      TxnStatus::Aborted => {
        self
          .unlock_key(shard_idx, key, intent, TxnDecision::Aborted)
          .await?;
        self
          .confirm_secondary_shard(primary_shard, shard_idx, intent)
          .await;
        Ok(())
      }
      TxnStatus::Pending { expire_ms, .. } => {
        let now_ms = self
          .shared
          .clock
          .now()
          .map_err(|e| KvErr::Internal(e.to_string().into()))?
          .physical_ms;
        if now_ms < expire_ms || now_ms < intent.expire_ms {
          return Err(KvErr::KeyLocked);
        }
        self
          .abort_primary_and_unlock(primary_shard, shard_idx, key, intent)
          .await
      }
      TxnStatus::Unknown => {
        let floor = read_txn_cleanup_floor(&self.shared.shard_li[primary_shard]).await?;
        if floor.is_some_and(|f| f.safe_ts >= intent.start_ts) {
          return Err(KvErr::Conflict);
        }
        let now_ms = self
          .shared
          .clock
          .now()
          .map_err(|e| KvErr::Internal(e.to_string().into()))?
          .physical_ms;
        if now_ms < intent.expire_ms {
          return Err(KvErr::KeyLocked);
        }
        self
          .abort_primary_and_unlock(primary_shard, shard_idx, key, intent)
          .await
      }
    }
  }

  /// Performs a single-seek co-located MVCC point lookup (intent + committed versions).
  pub(super) async fn resolve_and_point_read(
    &self,
    shard_idx: usize,
    key: &[u8],
    read_ts: HlcTs,
  ) -> KvResult<Option<(HlcTs, Option<Vec<u8>>)>> {
    let shard = &self.shared.shard_li[shard_idx];
    let mut start = MvccKeyBuf::user_prefix(key);
    let end = MvccKeyBuf::user_end(key);
    let mut cursor_buf: Option<Vec<u8>> = None;
    let mut seek_built = false;
    loop {
      let cur = match cursor_buf.as_deref() {
        Some(raw) => raw,
        None => start.as_slice(),
      };
      let rows = cold_stack(shard.scan_latest_by_prefix(key, cur, end.as_slice(), 2))
        .await
        .map_err(map_lsm_err)?;
      let row_cnt = rows.len();
      if row_cnt == 0 {
        return Ok(None);
      }
      let mut last_raw = Vec::new();
      let mut resolve_retry = false;
      let mut seek_retry = false;
      for (raw_k, mut raw_v) in rows {
        last_raw = raw_k;
        if is_meta_key(&last_raw) {
          if decode_intent_key_slice(&last_raw) == Some(key) {
            let (mut intent, pk_in_txn) = decode_intent_record_with_flag(&raw_v)?;
            if intent.start_ts <= read_ts {
              if pk_in_txn
                && intent.primary_key.is_empty()
                && let Some(txn) = read_txn_raw(shard, intent.start_ts, intent.txn_id).await?
              {
                intent.primary_key = txn.primary_key;
              }
              self.resolve_intent(shard_idx, key, &intent).await?;
              resolve_retry = true;
              break;
            }
          }
          continue;
        }
        let Some((uk, ver_ts)) = decode_mvcc_key_slice(&last_raw) else {
          continue;
        };
        if uk != key {
          continue;
        }
        if ver_ts <= read_ts {
          let val_len = match decode_mvcc_val(&raw_v) {
            Some(Some(val)) => Some(val.len()),
            Some(None) => None,
            None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
          };
          let val = val_len.map(|len| {
            raw_v.truncate(len);
            raw_v
          });
          return Ok(Some((ver_ts, val)));
        }
        // Snapshot `read_ts` precedes newer committed versions; seek directly to `read_ts`.
        if !seek_built {
          start.set_mvcc_ts(read_ts);
          seek_built = true;
          let should_seek = match cursor_buf.as_deref() {
            Some(buf) => shard.key_domain().cmp_keys(buf, start.as_slice()).is_lt(),
            None => true,
          };
          if should_seek {
            cursor_buf = None;
            seek_retry = true;
            break;
          }
        }
      }
      if resolve_retry {
        cursor_buf = None;
        if seek_built {
          start = MvccKeyBuf::user_prefix(key);
          seek_built = false;
        }
        continue;
      }
      if seek_retry {
        continue;
      }
      if row_cnt < 2 {
        return Ok(None);
      }
      let Some(next) = next_raw_key(last_raw) else {
        return Ok(None);
      };
      if !shard.key_domain().cmp_keys(&next, end.as_slice()).is_lt() {
        return Ok(None);
      }
      cursor_buf = Some(next);
    }
  }
}

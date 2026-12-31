//! Durable 2PC intent resolution helpers and per-core serialization gates for [`LsmKvStore`].

use core::{cell::RefCell, mem::take};
use std::rc::Rc;

use anydb_kv_lsm::{GatePermit, WriteGates};
use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_exec::cold_stack;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};
use ihash::HashMap;

use super::LsmKvStore;
use crate::{
  mvcc::{
    decode_intent_key_slice, decode_mvcc_key_slice, decode_mvcc_val, encode_mvcc_key,
    encode_user_end, encode_user_prefix, is_meta_key, next_raw_key,
  },
  participant::{IntentRecord, TxnDecision, TxnStatus, map_lsm_err, read_txn_raw},
  participant_cleanup::{participant_confirm_shards_with_gate, read_txn_cleanup_floor},
  participant_codec::decode_intent_record_with_flag,
  participant_resolve::{
    UnlockGateReq, participant_abort_with_gate, participant_status, participant_unlock_with_gate,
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

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
  pub(super) async fn drain_pending_confirms(&self) {
    let queued = take(&mut *self.shared.pending_confirm_q.borrow_mut());
    for (primary_shard, txn_id, start_ts, confirmed_shard_li) in queued {
      let _ = participant_confirm_shards_with_gate(
        &self.shared.shard_li[primary_shard],
        txn_id,
        start_ts,
        &confirmed_shard_li,
        &self.shared.key_gates,
      )
      .await;
    }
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
    let _ = participant_confirm_shards_with_gate(
      &self.shared.shard_li[primary_shard],
      intent.txn_id,
      intent.start_ts,
      &[sid],
      &self.shared.key_gates,
    )
    .await;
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
    let start = encode_user_prefix(key);
    let end = encode_user_end(key);
    let seek_ts = encode_mvcc_key(key, read_ts);
    let mut cursor = start.clone();
    loop {
      let rows = cold_stack(shard.scan(&cursor, &end, false, 2))
        .await
        .map_err(map_lsm_err)?;
      let row_cnt = rows.len();
      if row_cnt == 0 {
        return Ok(None);
      }
      let mut last_raw = Vec::new();
      let mut resolve_retry = false;
      let mut seek_retry = false;
      for (raw_k, raw_v) in rows {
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
          let val = decode_mvcc_val(&raw_v)
            .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc val")))?
            .map(<[u8]>::to_vec);
          return Ok(Some((ver_ts, val)));
        }
        // Snapshot `read_ts` precedes newer committed versions; seek directly to `read_ts`.
        if shard.key_domain().cmp_keys(&cursor, &seek_ts).is_lt() {
          cursor.clone_from(&seek_ts);
          seek_retry = true;
          break;
        }
      }
      if resolve_retry {
        cursor.clone_from(&start);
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
      if !shard.key_domain().cmp_keys(&next, &end).is_lt() {
        return Ok(None);
      }
      cursor = next;
    }
  }
}

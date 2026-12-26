//! Durable 2PC intent resolution helpers and per-core serialization gates for [`LsmKvStore`].

use core::cell::RefCell;
use std::rc::Rc;

use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_exec::cold_stack;
use hio_sync::Semaphore;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};
use ihash::{HashMap, HashMapExt};

use super::LsmKvStore;
use crate::{
  mvcc::{
    decode_intent_key_slice, decode_mvcc_key_slice, decode_mvcc_val, encode_mvcc_key,
    encode_user_end, encode_user_prefix,
  },
  participant::{IntentRecord, TxnDecision, TxnStatus, map_lsm_err, read_txn_raw},
  participant_codec::decode_intent_record_with_flag,
  participant_resolve::{
    UnlockGateReq, participant_abort_with_gate, participant_status, participant_unlock_with_gate,
  },
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum GateKey {
  Txn {
    shard_id: u64,
    txn_id: u64,
    start_ms: u64,
    start_log: u32,
  },
  Key {
    shard_id: u64,
    key: Vec<u8>,
  },
}

type GateMap = HashMap<GateKey, Rc<Semaphore>>;

/// RAII permit holding a per-core serialization gate for a transaction or `(shard, key)`.
pub struct GatePermit {
  map: Rc<RefCell<GateMap>>,
  key: GateKey,
  sem: Option<Rc<Semaphore>>,
}

impl Drop for GatePermit {
  fn drop(&mut self) {
    if let Some(sem) = self.sem.take() {
      sem.add_permit(1);
      drop(sem);
    }
    let mut m = self.map.borrow_mut();
    if m.get(&self.key).is_some_and(|s| Rc::strong_count(s) == 1) {
      m.remove(&self.key);
    }
  }
}

/// Explicit per-store serialization gate manager isolating transactions and `(shard, key)` ops.
#[derive(Clone, Default)]
pub struct KeyGateMgr {
  map: Rc<RefCell<GateMap>>,
}

impl KeyGateMgr {
  /// Creates an empty isolated per-core gate manager.
  #[must_use]
  pub fn new() -> Self {
    Self {
      map: Rc::new(RefCell::new(HashMap::new())),
    }
  }

  async fn acquire(&self, key: GateKey) -> GatePermit {
    let map = Rc::clone(&self.map);
    let sem = {
      let mut m = map.borrow_mut();
      Rc::clone(
        m.entry(key.clone())
          .or_insert_with(|| Rc::new(Semaphore::new(1))),
      )
    };
    if let Ok(permit) = sem.acquire(1).await {
      permit.forget();
    }
    GatePermit {
      map,
      key,
      sem: Some(sem),
    }
  }

  pub(crate) async fn acquire_txn_gate(
    &self,
    shard_id: u64,
    txn_id: u64,
    start_ts: HlcTs,
  ) -> GatePermit {
    self
      .acquire(GateKey::Txn {
        shard_id,
        txn_id,
        start_ms: start_ts.physical_ms,
        start_log: start_ts.logical,
      })
      .await
  }

  /// Acquires exclusive `(shard_id, key)` serialization gates in sorted key order.
  pub async fn acquire_key_gate_li(
    &self,
    shard_id: u64,
    sorted_key_li: &[Vec<u8>],
  ) -> Vec<GatePermit> {
    let mut guard_li = Vec::with_capacity(sorted_key_li.len());
    for key in sorted_key_li {
      guard_li.push(
        self
          .acquire(GateKey::Key {
            shard_id,
            key: key.clone(),
          })
          .await,
      );
    }
    guard_li
  }
}

// Un-gated legacy gate wrappers removed; every store and participant caller owns an explicit `KeyGateMgr`.

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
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
          .await
      }
      Err(KvErr::Conflict) => {
        let TxnStatus::Committed { commit_ts } = participant_status(
          &self.shared.shard_li[primary_shard],
          intent.txn_id,
          intent.start_ts,
        )
        .await?
        else {
          return Err(KvErr::KeyLocked);
        };
        self
          .unlock_key(shard_idx, key, intent, TxnDecision::Committed { commit_ts })
          .await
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
          .await
      }
      TxnStatus::Aborted => {
        self
          .unlock_key(shard_idx, key, intent, TxnDecision::Aborted)
          .await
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
    loop {
      let rows = cold_stack(shard.scan(&start, &end, false, 2))
        .await
        .map_err(map_lsm_err)?;
      let mut iter = rows.into_iter();
      let Some((k0, v0)) = iter.next() else {
        return Ok(None);
      };
      let mut data_row = if decode_intent_key_slice(&k0) == Some(key) {
        let (mut intent, pk_in_txn) = decode_intent_record_with_flag(&v0)?;
        if intent.start_ts <= read_ts {
          if pk_in_txn
            && intent.primary_key.is_empty()
            && let Some(txn) = read_txn_raw(shard, intent.start_ts, intent.txn_id).await?
          {
            intent.primary_key = txn.primary_key;
          }
          self.resolve_intent(shard_idx, key, &intent).await?;
          continue;
        }
        iter.next()
      } else {
        Some((k0, v0))
      };

      let Some((raw_k, raw_v)) = data_row.take() else {
        return Ok(None);
      };
      let (uk, ver_ts) = decode_mvcc_key_slice(&raw_k)
        .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
      if uk == key && ver_ts <= read_ts {
        let val = decode_mvcc_val(&raw_v)
          .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc val")))?
          .map(<[u8]>::to_vec);
        return Ok(Some((ver_ts, val)));
      }
      if uk != key {
        return Ok(None);
      }

      // Snapshot `read_ts` precedes newer committed versions; seek directly to `read_ts`.
      let ts_start = encode_mvcc_key(key, read_ts);
      let ts_rows = cold_stack(shard.scan(&ts_start, &end, false, 1))
        .await
        .map_err(map_lsm_err)?;
      let Some((raw_k, raw_v)) = ts_rows.into_iter().next() else {
        return Ok(None);
      };
      let (uk, ver_ts) = decode_mvcc_key_slice(&raw_k)
        .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc key")))?;
      if uk != key {
        return Ok(None);
      }
      let val = decode_mvcc_val(&raw_v)
        .ok_or_else(|| KvErr::Internal(Box::from("corrupt mvcc val")))?
        .map(<[u8]>::to_vec);
      return Ok(Some((ver_ts, val)));
    }
  }
}

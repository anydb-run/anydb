//! Durable 2PC intent resolution helpers and per-core serialization gates for [`LsmKvStore`].

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};
use std::rc::Rc;

use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_obj::ObjStore;
use hio_sync::Semaphore;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};
use ihash::{HashMap, HashMapExt};

use super::LsmKvStore;
use crate::{
  participant::{IntentRecord, TxnDecision, TxnStatus},
  participant_resolve::{
    participant_abort_with_gate, participant_status, participant_unlock_with_gate,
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

thread_local! {
  // Transitional fallback only for legacy un-gated free functions called by external crates
  // until `ShardKvStore` (`kv/rpc`) passes its own `KeyGateMgr` in Stage C.
  static LEGACY_GATE_MGR: KeyGateMgr = KeyGateMgr::new();
}

pub(crate) async fn acquire_txn_gate(
  gate: Option<&KeyGateMgr>,
  shard_id: u64,
  txn_id: u64,
  start_ts: HlcTs,
) -> GatePermit {
  match gate {
    Some(g) => g.acquire_txn_gate(shard_id, txn_id, start_ts).await,
    None => {
      let g = LEGACY_GATE_MGR.with(KeyGateMgr::clone);
      g.acquire_txn_gate(shard_id, txn_id, start_ts).await
    }
  }
}

pub(crate) async fn acquire_key_gate_li_in(
  gate: Option<&KeyGateMgr>,
  shard_id: u64,
  sorted_key_li: &[Vec<u8>],
) -> Vec<GatePermit> {
  match gate {
    Some(g) => g.acquire_key_gate_li(shard_id, sorted_key_li).await,
    None => {
      let g = LEGACY_GATE_MGR.with(KeyGateMgr::clone);
      g.acquire_key_gate_li(shard_id, sorted_key_li).await
    }
  }
}

/// Acquires per-core exclusive `(shard_id, key)` serialization gates in sorted key order.
pub async fn acquire_key_gate_li(shard_id: u64, sorted_key_li: &[Vec<u8>]) -> Vec<GatePermit> {
  acquire_key_gate_li_in(None, shard_id, sorted_key_li).await
}

/// Polls a batch of `!Send` local futures concurrently to completion without requiring `'static`.
pub async fn join_concurrent<F: Future>(fut_li: Vec<F>) -> Vec<F::Output> {
  type PendingFut<T> = (usize, Pin<Box<T>>);
  let len = fut_li.len();
  let mut pending: Vec<PendingFut<F>> = fut_li
    .into_iter()
    .enumerate()
    .map(|(i, f)| (i, Box::pin(f)))
    .collect();
  let mut out_li: Vec<Option<F::Output>> = (0..len).map(|_| None).collect();

  poll_fn(|cx| {
    let mut i = 0;
    while i < pending.len() {
      if let Poll::Ready(res) = pending[i].1.as_mut().poll(cx) {
        let (idx, _) = pending.swap_remove(i);
        out_li[idx] = Some(res);
      } else {
        i += 1;
      }
    }
    if pending.is_empty() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;

  out_li.into_iter().flatten().collect()
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
  async fn unlock_key(
    &self,
    shard_idx: usize,
    key: &[u8],
    intent: &IntentRecord,
    decision: TxnDecision,
  ) -> KvResult<()> {
    participant_unlock_with_gate(
      &self.shared.shard_li[shard_idx],
      intent.txn_id,
      intent.start_ts,
      &[key.to_vec()],
      Some(decision),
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
}

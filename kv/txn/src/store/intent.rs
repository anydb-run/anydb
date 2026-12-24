//! Durable 2PC intent resolution helpers and per-core serialization gates for [`LsmKvStore`].

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{collections::VecDeque, rc::Rc};

use anydb_spi_kv::{KvErr, KvResult};
use anydb_spi_obj::ObjStore;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};
use ihash::{HashMap, HashMapExt};

use super::LsmKvStore;
use crate::participant::{
  IntentRecord, TxnDecision, TxnStatus, participant_abort, participant_status, participant_unlock,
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

struct GateSlot {
  locked: bool,
  next_id: u64,
  waiter_li: VecDeque<(u64, Waker)>,
}

type GateMap = HashMap<GateKey, GateSlot>;

/// RAII permit holding a per-core serialization gate for a transaction or `(shard, key)`.
pub struct GatePermit {
  map: Rc<RefCell<GateMap>>,
  key: GateKey,
}

impl Drop for GatePermit {
  fn drop(&mut self) {
    let to_wake = {
      let mut m = self.map.borrow_mut();
      if let Some(slot) = m.get_mut(&self.key) {
        slot.locked = false;
        if slot.waiter_li.is_empty() {
          m.remove(&self.key);
          None
        } else {
          slot.waiter_li.front().map(|(_, w)| w.clone())
        }
      } else {
        None
      }
    };
    if let Some(waker) = to_wake {
      waker.wake();
    }
  }
}

struct GateAcquire {
  map: Rc<RefCell<GateMap>>,
  key: GateKey,
  waiter_id: Option<u64>,
  acquired: bool,
}

impl Future for GateAcquire {
  type Output = GatePermit;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let mut m = this.map.borrow_mut();
    if let Some(slot) = m.get_mut(&this.key) {
      let is_front = match this.waiter_id {
        None => slot.waiter_li.is_empty(),
        Some(id) => slot.waiter_li.front().is_some_and(|(fid, _)| *fid == id),
      };
      if !slot.locked && is_front {
        if this.waiter_id.take().is_some() {
          let _ = slot.waiter_li.pop_front();
        }
        slot.locked = true;
        this.acquired = true;
        return Poll::Ready(GatePermit {
          map: Rc::clone(&this.map),
          key: this.key.clone(),
        });
      }
      match this.waiter_id {
        None => {
          let id = slot.next_id;
          slot.next_id = slot.next_id.wrapping_add(1);
          this.waiter_id = Some(id);
          slot.waiter_li.push_back((id, cx.waker().clone()));
        }
        Some(id) => {
          if let Some((_, waker)) = slot.waiter_li.iter_mut().find(|(wid, _)| *wid == id) {
            if !waker.will_wake(cx.waker()) {
              waker.clone_from(cx.waker());
            }
          } else {
            slot.waiter_li.push_back((id, cx.waker().clone()));
          }
        }
      }
      return Poll::Pending;
    }

    m.insert(
      this.key.clone(),
      GateSlot {
        locked: true,
        next_id: 1,
        waiter_li: VecDeque::new(),
      },
    );
    this.acquired = true;
    Poll::Ready(GatePermit {
      map: Rc::clone(&this.map),
      key: this.key.clone(),
    })
  }
}

impl Drop for GateAcquire {
  fn drop(&mut self) {
    if self.acquired {
      return;
    }
    let Some(id) = self.waiter_id.take() else {
      return;
    };
    let to_wake = {
      let mut m = self.map.borrow_mut();
      if let Some(slot) = m.get_mut(&self.key) {
        let was_front = slot.waiter_li.front().is_some_and(|(fid, _)| *fid == id);
        slot.waiter_li.retain(|(wid, _)| *wid != id);
        if !slot.locked && slot.waiter_li.is_empty() {
          m.remove(&self.key);
          None
        } else if was_front && !slot.locked {
          slot.waiter_li.front().map(|(_, w)| w.clone())
        } else {
          None
        }
      } else {
        None
      }
    };
    if let Some(waker) = to_wake {
      waker.wake();
    }
  }
}

thread_local! {
  static GATE_MAP: Rc<RefCell<GateMap>> = Rc::new(RefCell::new(HashMap::new()));
}

fn acquire_gate(key: GateKey) -> GateAcquire {
  GATE_MAP.with(|map| GateAcquire {
    map: Rc::clone(map),
    key,
    waiter_id: None,
    acquired: false,
  })
}

pub(crate) async fn acquire_txn_gate(shard_id: u64, txn_id: u64, start_ts: HlcTs) -> GatePermit {
  acquire_gate(GateKey::Txn {
    shard_id,
    txn_id,
    start_ms: start_ts.physical_ms,
    start_log: start_ts.logical,
  })
  .await
}

/// Acquires per-core exclusive `(shard_id, key)` serialization gates in sorted key order.
pub async fn acquire_key_gate_li(
  shard_id: u64,
  sorted_key_li: &[Vec<u8>],
) -> Vec<GatePermit> {
  let mut guard_li = Vec::with_capacity(sorted_key_li.len());
  for key in sorted_key_li {
    guard_li.push(
      acquire_gate(GateKey::Key {
        shard_id,
        key: key.clone(),
      })
      .await,
    );
  }
  guard_li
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
    participant_unlock(
      &self.shared.shard_li[shard_idx],
      &self.shared.clock,
      intent.txn_id,
      intent.start_ts,
      &[key.to_vec()],
      Some(decision),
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
    match participant_abort(
      &self.shared.shard_li[primary_shard],
      intent.txn_id,
      intent.start_ts,
      &intent.primary_key,
    )
    .await
    {
      Ok(()) => self.unlock_key(shard_idx, key, intent, TxnDecision::Aborted).await,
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
        self.unlock_key(shard_idx, key, intent, TxnDecision::Aborted).await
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

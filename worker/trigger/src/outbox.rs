//! Transactional outbox contract and `KvStore`-backed ordered implementation.

use std::{
  cell::RefCell,
  future::Future,
  rc::Rc,
};

use anydb_kv_spi::{KeyRange, KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_worker_spi::{FnPath, TriggerEvent, TriggerSource};
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};
use serde::{Deserialize, Serialize};

use crate::error::{TriggerErr, TriggerResult};

const OUTBOX_PREFIX: &str = "trg/outbox/";
const OUTBOX_END: &str = "trg/outboy/";

/// Durable trigger delivery item staged inside the originating transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxItem {
  /// Committed trigger event envelope.
  pub event: TriggerEvent,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target worker function path.
  pub target_path: FnPath,
  /// Suppresses `ErrorSink` recursion when `true`.
  pub is_alert_rule: bool,
  /// Earliest Unix millisecond timestamp eligible for delivery.
  pub next_attempt_ms: u64,
  /// Maximum delivery attempts before terminal failure.
  pub max_retry: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct SerOutbox {
  event_id: u64,
  source_kind: u8,
  source_path: String,
  event_kind: String,
  ts_ms: u64,
  ts_logical: u32,
  attempt: u32,
  payload: Vec<u8>,
  tenant_id: u64,
  mod_name: String,
  sub_path: String,
  version: Option<String>,
  is_alert_rule: bool,
  next_attempt_ms: u64,
  max_retry: u32,
  base_backoff_ms: u64,
}

impl From<&OutboxItem> for SerOutbox {
  fn from(i: &OutboxItem) -> Self {
    let source_kind = match i.event.source {
      TriggerSource::Pg => 0,
      TriggerSource::Kv => 1,
      TriggerSource::Cron => 2,
      TriggerSource::Manual => 3,
    };
    Self {
      event_id: i.event.event_id,
      source_kind,
      source_path: i.event.source_path.as_ref().to_owned(),
      event_kind: i.event.event_kind.as_ref().to_owned(),
      ts_ms: i.event.ts.physical_ms,
      ts_logical: i.event.ts.logical,
      attempt: i.event.attempt,
      payload: i.event.payload.clone(),
      tenant_id: i.tenant_id,
      mod_name: i.target_path.module.as_ref().to_owned(),
      sub_path: i.target_path.sub_path.as_ref().to_owned(),
      version: i.target_path.version.as_deref().map(str::to_owned),
      is_alert_rule: i.is_alert_rule,
      next_attempt_ms: i.next_attempt_ms,
      max_retry: i.max_retry,
      base_backoff_ms: i.base_backoff_ms,
    }
  }
}

impl SerOutbox {
  fn into_item(self) -> OutboxItem {
    let source = match self.source_kind {
      0 => TriggerSource::Pg,
      1 => TriggerSource::Kv,
      2 => TriggerSource::Cron,
      _ => TriggerSource::Manual,
    };
    OutboxItem {
      event: TriggerEvent {
        event_id: self.event_id,
        source,
        source_path: self.source_path.into_boxed_str(),
        event_kind: self.event_kind.into_boxed_str(),
        ts: HlcTs::new(self.ts_ms, self.ts_logical),
        attempt: self.attempt,
        payload: self.payload,
      },
      tenant_id: self.tenant_id,
      target_path: FnPath {
        tenant_id: self.tenant_id,
        module: self.mod_name.into_boxed_str(),
        sub_path: self.sub_path.into_boxed_str(),
        version: self.version.map(String::into_boxed_str),
      },
      is_alert_rule: self.is_alert_rule,
      next_attempt_ms: self.next_attempt_ms,
      max_retry: self.max_retry,
      base_backoff_ms: self.base_backoff_ms,
    }
  }
}

fn outbox_key(next_attempt_ms: u64, tenant_id: u64, event_id: u64) -> Vec<u8> {
  format!("{OUTBOX_PREFIX}{next_attempt_ms:020}/{tenant_id:020}/{event_id:020}").into_bytes()
}

fn outbox_end_key(now_ms: u64) -> Vec<u8> {
  match now_ms.checked_add(1) {
    Some(next) => format!("{OUTBOX_PREFIX}{next:020}/").into_bytes(),
    None => OUTBOX_END.as_bytes().to_vec(),
  }
}

fn encode_item(item: &OutboxItem) -> TriggerResult<Vec<u8>> {
  sonic_rs::to_vec(&SerOutbox::from(item)).map_err(|e| TriggerErr::Codec(e.to_string().into()))
}

fn decode_item(raw: &[u8]) -> TriggerResult<OutboxItem> {
  let ser: SerOutbox =
    sonic_rs::from_slice(raw).map_err(|e| TriggerErr::Codec(e.to_string().into()))?;
  Ok(ser.into_item())
}

/// `!Send` transactional trigger outbox contract.
pub trait TriggerOutbox {
  /// Stages an outbox item inside the caller's active transaction.
  fn enqueue_in_txn<T: KvTxn>(&self, txn: &mut T, item: &OutboxItem) -> TriggerResult<()>;

  /// Polls items with `next_attempt_ms <= now_ms` ordered by schedule time.
  fn poll_ready(
    &self,
    now_ms: u64,
    limit: usize,
  ) -> impl Future<Output = TriggerResult<Vec<OutboxItem>>>;

  /// Idempotently claims an event identifier before delivery; returns `true` when newly claimed.
  fn claim(&self, _item: &OutboxItem) -> TriggerResult<bool> {
    Ok(true)
  }

  /// Releases a claimed event identifier after a retryable or failed terminal attempt.
  fn release(&self, _item: &OutboxItem) {}

  /// Returns the earliest scheduled delivery timestamp still pending, if any.
  fn next_due_ms(&self) -> impl Future<Output = TriggerResult<Option<u64>>> {
    async move { Ok(None) }
  }

  /// Deletes a completed or terminally failed outbox item.
  fn ack(&self, item: &OutboxItem) -> impl Future<Output = TriggerResult<()>>;

  /// Atomically moves a retryable item to its next backoff slot.
  fn reschedule(
    &self,
    item: &OutboxItem,
    next_attempt_ms: u64,
    next_attempt: u32,
  ) -> impl Future<Output = TriggerResult<()>>;
}

struct ClaimSet {
  inner: HashSet<(u64, u64)>,
}

impl ClaimSet {
  fn new() -> Self {
    Self {
      inner: HashSet::new(),
    }
  }

  fn insert(&mut self, tenant_id: u64, event_id: u64) -> bool {
    self.inner.insert((tenant_id, event_id))
  }

  fn remove(&mut self, tenant_id: u64, event_id: u64) {
    self.inner.remove(&(tenant_id, event_id));
  }
}

/// `KvStore`-backed ordered outbox implementation.
#[derive(Clone)]
pub struct KvTriggerOutbox<S> {
  store: S,
  claimed: Rc<RefCell<ClaimSet>>,
}

impl<S: KvStore> KvTriggerOutbox<S> {
  /// Wraps a shard `KvStore` handle.
  pub fn new(store: S) -> Self {
    Self {
      store,
      claimed: Rc::new(RefCell::new(ClaimSet::new())),
    }
  }
}

impl<S: KvStore> TriggerOutbox for KvTriggerOutbox<S> {
  fn enqueue_in_txn<T: KvTxn>(&self, txn: &mut T, item: &OutboxItem) -> TriggerResult<()> {
    let val = encode_item(item)?;
    txn
      .put(
        outbox_key(item.next_attempt_ms, item.tenant_id, item.event.event_id),
        val,
      )
      .map_err(|e| TriggerErr::Store(e.to_string().into()))
  }

  async fn poll_ready(&self, now_ms: u64, limit: usize) -> TriggerResult<Vec<OutboxItem>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let range = KeyRange::forward(OUTBOX_PREFIX.as_bytes(), outbox_end_key(now_ms), limit);
    let pair_li = self
      .store
      .scan(&range, None, None)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    let mut out = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      let item = decode_item(&pair.val)?;
      if self.claim(&item)? {
        out.push(item);
      }
    }
    Ok(out)
  }

  fn claim(&self, item: &OutboxItem) -> TriggerResult<bool> {
    Ok(self.claimed.borrow_mut().insert(item.tenant_id, item.event.event_id))
  }

  fn release(&self, item: &OutboxItem) {
    self.claimed.borrow_mut().remove(item.tenant_id, item.event.event_id);
  }

  async fn next_due_ms(&self) -> TriggerResult<Option<u64>> {
    let range = KeyRange::forward(OUTBOX_PREFIX.as_bytes(), OUTBOX_END.as_bytes(), 1);
    let pair_li = self
      .store
      .scan(&range, None, None)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    match pair_li.first() {
      Some(pair) => Ok(Some(decode_item(&pair.val)?.next_attempt_ms)),
      None => Ok(None),
    }
  }

  async fn ack(&self, item: &OutboxItem) -> TriggerResult<()> {
    let del = WriteItem {
      key: outbox_key(item.next_attempt_ms, item.tenant_id, item.event.event_id),
      op: WriteOp::Delete,
      cond: WriteCond::None,
    };
    self
      .store
      .write_batch(&[del], None)
      .await
      .map(|_| ())
      .map_err(|e| TriggerErr::Store(e.to_string().into()))
  }

  async fn reschedule(
    &self,
    item: &OutboxItem,
    next_attempt_ms: u64,
    next_attempt: u32,
  ) -> TriggerResult<()> {
    let mut next = item.clone();
    next.next_attempt_ms = next_attempt_ms;
    next.event.attempt = next_attempt;
    let val = encode_item(&next)?;
    let ops = [
      WriteItem {
        key: outbox_key(item.next_attempt_ms, item.tenant_id, item.event.event_id),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
      WriteItem {
        key: outbox_key(next_attempt_ms, item.tenant_id, item.event.event_id),
        op: WriteOp::Put(val),
        cond: WriteCond::None,
      },
    ];
    self
      .store
      .write_batch(&ops, None)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    self.release(item);
    Ok(())
  }
}

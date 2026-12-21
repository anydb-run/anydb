//! Scalar storage accounting for physical HNSW graph rows.
//!
//! HNSW graph transactions commit outside the SQL transaction, so every
//! committed mutation under the index prefix reports its exact key+value byte
//! delta here. Reads made while preparing a write record the old width of each
//! physical key, and only keys still unknown fall back to one batched snapshot
//! read, so deletes never issue per-key remote reads.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_kv::{GetReq, MutOp, ReadMode};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{HnswUsageSink, KvClient, KvHnswIndex, MutationEntry, REQUEST_SOURCE, RowPair};
use crate::Result;

/// Encoded physical bytes of one HNSW sidecar key/value pair.
///
/// This mirrors `anydb_store::sidecar_object_byte` without introducing a crate
/// dependency from the index layer back into the table store.
#[inline]
fn hnsw_object_byte(key: &[u8], value: &[u8]) -> u64 {
  let byte = key.len().saturating_add(value.len());
  u64::try_from(byte).unwrap_or(u64::MAX)
}

/// One registered ambient sink and the prefix it applies to.
type AmbientSink = (u64, Vec<u8>, HnswUsageSink);

thread_local! {
  /// Per-core ambient sink registry used when a caller cannot pass a sink,
  /// such as the online DDL executor that constructs its own index instance.
  static AMBIENT_SINK_LI: RefCell<Vec<AmbientSink>> = const { RefCell::new(Vec::new()) };
  /// Process-local identifier source for registered ambient sinks.
  static NEXT_SINK_ID: Cell<u64> = const { Cell::new(1) };
}

/// Clones the most recently registered ambient sink matching `prefix`.
pub(super) fn ambient_sink(prefix: &[u8]) -> Option<HnswUsageSink> {
  AMBIENT_SINK_LI.with(|sink_li| {
    sink_li
      .borrow()
      .iter()
      .rev()
      .find(|(_, registered, _)| registered.as_slice() == prefix)
      .map(|(_, _, sink)| Rc::clone(sink))
  })
}

impl<B: KvClient> KvHnswIndex<B> {
  /// Registers an ambient usage sink for graph writes under `prefix`.
  ///
  /// The returned identifier must be passed to [`Self::unregister_usage_sink`].
  pub fn register_usage_sink(prefix: Vec<u8>, sink: Rc<dyn Fn(i64, u64)>) -> u64 {
    let id = NEXT_SINK_ID.with(|next| {
      let id = next.get();
      next.set(id.wrapping_add(1));
      id
    });
    AMBIENT_SINK_LI.with(|sink_li| sink_li.borrow_mut().push((id, prefix, sink)));
    id
  }

  /// Removes one ambient usage sink registered under `id`.
  pub fn unregister_usage_sink(id: u64) {
    AMBIENT_SINK_LI.with(|sink_li| {
      sink_li
        .borrow_mut()
        .retain(|(entry_id, ..)| *entry_id != id);
    });
  }

  /// Takes the signed graph byte delta and newest commit timestamp buffered by
  /// this index since the previous take.
  #[must_use]
  pub fn take_usage_delta(&self) -> (i64, u64) {
    let delta = self.usage_delta.replace(0);
    let commit_ts = self.usage_ts.replace(0);
    if delta == 0 {
      (0, 0)
    } else {
      (delta, commit_ts)
    }
  }

  /// Clears observed old widths before one atomic write attempt.
  pub(super) fn clear_observed(&self) {
    self.observed_byte.borrow_mut().clear();
  }

  /// Records the old encoded width of one batched snapshot read.
  pub(super) fn observe_get(&self, key_li: &[Vec<u8>], value_li: &[Option<Vec<u8>>]) {
    let mut observed = self.observed_byte.borrow_mut();
    for (key, value) in key_li.iter().zip(value_li) {
      let width = value.as_deref().map_or(0, |raw| hnsw_object_byte(key, raw));
      observed.insert(key.clone(), width);
    }
  }

  /// Records the old encoded width of every row observed by a scan.
  pub(super) fn observe_pairs(&self, pair_li: &[RowPair]) {
    let mut observed = self.observed_byte.borrow_mut();
    for (key, value) in pair_li {
      observed.insert(key.clone(), hnsw_object_byte(key, value));
    }
  }

  /// Forwards or buffers one committed graph byte delta.
  pub(super) fn record_committed_usage(&self, delta: i64, commit_ts: u64) {
    if delta == 0 {
      return;
    }
    if let Some(sink) = &self.usage_sink {
      sink(delta, commit_ts);
      return;
    }
    self
      .usage_delta
      .set(self.usage_delta.get().saturating_add(delta));
    self.usage_ts.set(commit_ts);
  }

  /// Computes the exact key+value byte delta of `mutation_li` under this
  /// index prefix from the current snapshot.
  pub(super) async fn commit_usage_delta(
    &self,
    mutation_li: &[MutationEntry],
    start_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let mut missing_li = Vec::new();
    {
      let observed = self.observed_byte.borrow();
      let mut missing_set: HashSet<Vec<u8>> = HashSet::new();
      for mutation in mutation_li {
        if !mutation.key.starts_with(&self.prefix)
          || matches!(mutation.op, MutOp::Lock | MutOp::SharedLock)
        {
          continue;
        }
        if !observed.contains_key(&mutation.key) && missing_set.insert(mutation.key.clone()) {
          missing_li.push(mutation.key.clone());
        }
      }
    }
    if !missing_li.is_empty() {
      let value_li = self
        .backend
        .get(GetReq {
          key_li: missing_li.clone(),
          ts: start_ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
        })
        .await?;
      self.observe_get(&missing_li, &value_li);
    }
    let observed = self.observed_byte.borrow();
    let mut updated: HashMap<Vec<u8>, u64> = HashMap::with_capacity(mutation_li.len());
    let mut delta = 0_i64;
    for mutation in mutation_li {
      if !mutation.key.starts_with(&self.prefix) {
        continue;
      }
      let after = match mutation.op {
        MutOp::Put => hnsw_object_byte(&mutation.key, &mutation.value),
        MutOp::Delete => 0,
        MutOp::Lock | MutOp::SharedLock => continue,
      };
      let before = updated
        .get(&mutation.key)
        .copied()
        .or_else(|| observed.get(&mutation.key).copied())
        .unwrap_or(0);
      let after_i = i64::try_from(after).unwrap_or(i64::MAX);
      let before_i = i64::try_from(before).unwrap_or(i64::MAX);
      delta = delta.saturating_add(after_i.saturating_sub(before_i));
      updated.insert(mutation.key.clone(), after);
    }
    Ok(delta)
  }
}

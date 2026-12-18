//! Shared bounded fan-out helpers for transactional write and cleanup RPCs.

use core::{future::Future, mem::take};
use std::rc::Rc;

use anydb_base::{FlowError, TimeoutBudget};
use anydb_kv_proto::kvrpcpb;
use ihash::{HashSet, HashSetExt};

use super::{REGION_REGROUP_MAX, RegionKeyLi, TiKvClient, step_regroup};
use crate::{
  error::{KvError, KvResult},
  join::{FanoutError, FanoutStep},
  region::RegionMeta,
};

/// Error messages identifying one fan-out caller on spawn or task failure.
#[derive(Clone, Copy)]
pub(super) struct FanoutLabel {
  pub(super) spawn_msg: &'static str,
  pub(super) task_msg: &'static str,
}

/// Maps a scheduler-level fan-out error onto the client error vocabulary.
#[inline]
pub(super) fn map_fanout_err(err: FanoutError, label: FanoutLabel) -> KvError {
  match err {
    FanoutError::SpawnFailed => KvError::RegionError(label.spawn_msg),
    FanoutError::TaskFailed => KvError::RegionError(label.task_msg),
    FanoutError::Aborted => KvError::Flow(FlowError::Canceled),
  }
}

/// Whether a fan-out round should keep draining already in-flight siblings on error.
///
/// When the first failure is a regroupable `RegionError`, draining the
/// already-dispatched siblings collects every succeeded region into `done_set`
/// so the regroup round never resends already-committed or rolled-back keys.
#[inline]
pub(super) fn should_drain_err(failure: &Option<KvError>, regrouped: u32) -> bool {
  failure
    .as_ref()
    .is_some_and(|err| matches!(err, KvError::RegionError(_)))
    && regrouped < REGION_REGROUP_MAX
}

/// Encoded payload bytes of one region key list.
#[inline]
pub(super) fn key_byte_cnt(key_li: &[Vec<u8>]) -> usize {
  key_li
    .iter()
    .fold(0_usize, |acc, key| acc.saturating_add(key.len()))
}

/// Encoded payload bytes of one region mutation list.
#[inline]
pub(super) fn mutation_byte_cnt(mutation_li: &[kvrpcpb::Mutation]) -> usize {
  mutation_li.iter().fold(0_usize, |acc, mutation| {
    acc
      .saturating_add(mutation.key.len())
      .saturating_add(mutation.value.len())
  })
}

/// Executes one round of per-region `KvResult<()>` requests under bounded fan-out.
///
/// Single-region batches execute inline without spawning a task. Multi-region
/// batches preserve input order on admission, record every succeeded region into
/// `done_set` even when a sibling failed earlier, and surface the first error.
pub(super) async fn run_key_unit_fanout<Spawn, Fut>(
  client: &TiKvClient,
  group_li: RegionKeyLi,
  done_set: &mut HashSet<Vec<u8>>,
  regrouped: u32,
  label: FanoutLabel,
  mut run_region: Spawn,
) -> KvResult<Option<KvError>>
where
  Spawn: FnMut(Rc<RegionMeta>, Vec<Vec<u8>>) -> Fut,
  Fut: Future<Output = KvResult<()>> + 'static,
{
  if group_li.len() <= 1 {
    for (meta, key_li) in group_li {
      let sent_li = key_li.clone();
      if let Err(err) = run_region(meta, key_li).await {
        return Ok(Some(err));
      }
      done_set.extend(sent_li);
    }
    return Ok(None);
  }

  let mut sent_li_li: Vec<Vec<Vec<u8>>> =
    group_li.iter().map(|(_, key_li)| key_li.clone()).collect();
  let mut failure: Option<KvError> = None;

  client
    .fanout_ctx()
    .run(
      group_li,
      |(_, key_li)| key_byte_cnt(key_li),
      |_, (meta, key_li)| run_region(meta, key_li),
      |idx, result| match result {
        Ok(()) => {
          done_set.extend(take_sent_li(&mut sent_li_li, idx));
          FanoutStep::Continue
        }
        Err(err) => {
          failure.get_or_insert(err);
          if should_drain_err(&failure, regrouped) {
            FanoutStep::StopAdmit
          } else {
            FanoutStep::Abort
          }
        }
      },
    )
    .await
    .map_err(|err| map_fanout_err(err, label))?;

  Ok(failure)
}

/// Runs a full regroup loop over `physical_li` for key-list cleanup RPCs.
pub(super) async fn run_key_regroup<Spawn, Fut>(
  client: &TiKvClient,
  physical_li: Vec<Vec<u8>>,
  budget: TimeoutBudget,
  label: FanoutLabel,
  mut run_region: Spawn,
) -> KvResult<()>
where
  Spawn: FnMut(Rc<RegionMeta>, Vec<Vec<u8>>) -> Fut,
  Fut: Future<Output = KvResult<()>> + 'static,
{
  let mut done_set: HashSet<Vec<u8>> = HashSet::with_capacity(physical_li.len());
  let mut regrouped = 0_u32;
  loop {
    let remaining: Vec<Vec<u8>> = if done_set.is_empty() {
      physical_li.clone()
    } else {
      physical_li
        .iter()
        .filter(|key| !done_set.contains(*key))
        .cloned()
        .collect()
    };
    if remaining.is_empty() {
      return Ok(());
    }
    let group_li = client.group_by_region_li_with(remaining, budget).await?;
    let failure = run_key_unit_fanout(
      client,
      group_li,
      &mut done_set,
      regrouped,
      label,
      &mut run_region,
    )
    .await?;
    match failure {
      None => return Ok(()),
      Some(err) => step_regroup(err, &mut regrouped)?,
    }
  }
}

/// Filters `item_li` and `physical_li` excluding already-completed keys.
pub(super) fn remaining_mutation_li<T: Clone>(
  item_li: &[T],
  physical_li: &[Vec<u8>],
  done_set: &HashSet<Vec<u8>>,
) -> (Vec<T>, Vec<Vec<u8>>) {
  let mut rem_item = Vec::with_capacity(item_li.len().saturating_sub(done_set.len()));
  let mut rem_phys = Vec::with_capacity(physical_li.len().saturating_sub(done_set.len()));
  for (item, phys) in item_li.iter().zip(physical_li) {
    if !done_set.contains(phys) {
      rem_item.push(item.clone());
      rem_phys.push(phys.clone());
    }
  }
  (rem_item, rem_phys)
}

/// Takes the `sent_li` slot selected by one scheduler completion index.
///
/// `idx` always originates from `FanoutCtx::run`, which enumerates the same
/// `group_li` list used to build `sent_li_li`, so `idx < sent_li_li.len()` is a
/// scheduler invariant. Indexing directly enforces that invariant: a mismatch
/// panics instead of silently turning an out-of-range slot into an empty list.
#[inline]
pub(super) fn take_sent_li(sent_li_li: &mut [Vec<Vec<u8>>], idx: usize) -> Vec<Vec<u8>> {
  take(&mut sent_li_li[idx])
}

#[cfg(test)]
mod test {
  use super::take_sent_li;

  /// Taking an in-range scheduler index yields the original key list once.
  #[test]
  fn r9k4b_take_sent_li_takes_in_range_slot() {
    let mut sent_li_li = vec![vec![b"a".to_vec()], vec![b"b".to_vec(), b"c".to_vec()]];
    let taken = take_sent_li(&mut sent_li_li, 1);
    assert_eq!(taken, vec![b"b".to_vec(), b"c".to_vec()]);
    assert!(sent_li_li[1].is_empty());
    assert_eq!(sent_li_li[0], vec![b"a".to_vec()]);
  }

  /// An out-of-range index is a scheduler invariant violation and panics.
  #[test]
  #[should_panic(expected = "index out of bounds")]
  fn r9k4b_take_sent_li_out_of_range_panics() {
    let mut sent_li_li = vec![vec![b"a".to_vec()]];
    let _ = take_sent_li(&mut sent_li_li, 1);
  }
}

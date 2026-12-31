//! K-way merge over framed runs backed by `loser_tree::LoserTree`.

use core::cmp::Ordering;

use loser_tree::LoserTree;

use crate::{DupPolicy, SortEntry, SortError};

type EntryCmp = fn(&SortEntry, &SortEntry) -> Ordering;
type EntryTree = LoserTree<SortEntry, EntryCmp>;

/// One step of an incremental k-way merge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeStep {
  /// The merge needs the next entry from the listed stream before continuing.
  NeedInput(usize),
  /// A fully ordered entry ready for output.
  Entry(SortEntry),
  /// Every stream is exhausted and all held entries were emitted.
  Done,
}

fn cmp_key(lhs: &SortEntry, rhs: &SortEntry) -> Ordering {
  lhs.0.cmp(&rhs.0)
}

fn cmp_pair(lhs: &SortEntry, rhs: &SortEntry) -> Ordering {
  lhs.0.cmp(&rhs.0).then_with(|| lhs.1.cmp(&rhs.1))
}

/// Incremental k-way merge honoring a duplicate policy.
#[derive(Debug)]
pub struct KWayMerge {
  tree: EntryTree,
  policy: DupPolicy,
  pending: Option<SortEntry>,
  ready: Option<SortEntry>,
  done: bool,
}

impl KWayMerge {
  /// Builds a merge over one optional head entry per stream.
  pub fn from_heads(heads: Vec<Option<SortEntry>>, policy: DupPolicy) -> Self {
    let cmp: EntryCmp = match policy {
      DupPolicy::DedupeIdentical => cmp_pair,
      DupPolicy::KeepAll | DupPolicy::RejectConflict => cmp_key,
    };
    Self {
      tree: LoserTree::new(heads, cmp),
      policy,
      pending: None,
      ready: None,
      done: false,
    }
  }

  /// Advances the merge state machine by one step.
  pub fn poll_next(&mut self) -> Result<MergeStep, SortError> {
    if self.done {
      return Ok(MergeStep::Done);
    }
    if let Some(entry) = self.ready.take() {
      return Ok(MergeStep::Entry(entry));
    }
    match self.tree.peek_winner() {
      Some((idx, _)) => Ok(MergeStep::NeedInput(idx)),
      None => match self.pending.take() {
        Some(entry) => {
          self.done = true;
          Ok(MergeStep::Entry(entry))
        }
        None => {
          self.done = true;
          Ok(MergeStep::Done)
        }
      },
    }
  }

  /// Supplies the next entry of `stream_idx` after [`MergeStep::NeedInput`].
  ///
  /// Passing `None` marks the stream exhausted. The current winner is consumed
  /// and processed through the configured duplicate policy.
  pub fn supply(&mut self, stream_idx: usize, next: Option<SortEntry>) -> Result<(), SortError> {
    if self.done {
      return Err(SortError::CorruptRecord);
    }
    match self.tree.peek_winner() {
      Some((idx, _)) if idx == stream_idx => {}
      _ => return Err(SortError::CorruptRecord),
    }
    let Some((_, candidate)) = self.tree.replace_winner(next) else {
      return Ok(());
    };
    match self.policy {
      DupPolicy::KeepAll => {
        self.ready = Some(candidate);
      }
      DupPolicy::DedupeIdentical => match self.pending.take() {
        Some(prev) if prev == candidate => {
          self.pending = Some(prev);
        }
        Some(prev) => {
          self.pending = Some(candidate);
          self.ready = Some(prev);
        }
        None => {
          self.pending = Some(candidate);
        }
      },
      DupPolicy::RejectConflict => match self.pending.take() {
        Some(prev) if prev.0 == candidate.0 => {
          if prev.1 != candidate.1 {
            return Err(SortError::Conflict);
          }
          self.pending = Some(prev);
        }
        Some(prev) => {
          self.pending = Some(candidate);
          self.ready = Some(prev);
        }
        None => {
          self.pending = Some(candidate);
        }
      },
    }
    Ok(())
  }

  /// Synchronously drives the merge by pulling each requested stream entry.
  pub fn next_with<E, F>(&mut self, mut pull: F) -> Result<Option<SortEntry>, SortError<E>>
  where
    F: FnMut(usize) -> Result<Option<SortEntry>, SortError<E>>,
  {
    loop {
      let step = self.poll_next().map_err(widen_error::<E>)?;
      match step {
        MergeStep::Entry(entry) => return Ok(Some(entry)),
        MergeStep::Done => return Ok(None),
        MergeStep::NeedInput(idx) => {
          let next = pull(idx)?;
          self.supply(idx, next).map_err(widen_error::<E>)?;
        }
      }
    }
  }
}

fn widen_error<E>(err: SortError) -> SortError<E> {
  match err {
    SortError::CorruptRecord => SortError::CorruptRecord,
    SortError::Conflict => SortError::Conflict,
    SortError::InvalidCfg(detail) => SortError::InvalidCfg(detail),
    SortError::Backend(never) => match never {},
  }
}

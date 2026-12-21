//! Interval summary recorder register (QuePaxa Algorithm 3).

use crate::proposal::{Proposal, Step};

/// Per-slot recorder state `(step, first, agg, prev_agg)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Register {
  /// Current step `S`.
  pub step: Step,
  /// First proposal recorded in step `S` (`Fc`).
  pub first: Option<Proposal>,
  /// Highest proposal recorded in step `S` (`Ac`).
  pub agg: Option<Proposal>,
  /// Highest proposal recorded in step `S - 1` (`Ap`).
  pub prev_agg: Option<Proposal>,
}

/// Summary tuple `(S, Fc, Ap)` returned by a recorder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
  /// Recorder step after processing the request.
  pub step: Step,
  /// First proposal recorded at `step`.
  pub first: Option<Proposal>,
  /// Highest proposal recorded at `step - 1`, when adjacent.
  pub prev_agg: Option<Proposal>,
}

impl Register {
  /// Applies `record(s, v)` and returns whether durable state changed.
  pub fn record(&mut self, s: Step, v: Proposal) -> bool {
    if s == self.step {
      if self.agg.as_ref().is_some_and(|a| *a >= v) {
        return false;
      }
      self.agg = Some(v);
      true
    } else if s > self.step {
      self.prev_agg = if self.step.checked_add(1) == Some(s) {
        self.agg.take()
      } else {
        None
      };
      self.step = s;
      self.first = Some(v.clone());
      self.agg = Some(v);
      true
    } else {
      false
    }
  }

  /// Extracts the summary `(S, Fc, Ap)` to reply back to a proposer.
  pub fn summary(&self) -> Summary {
    Summary {
      step: self.step,
      first: self.first.clone(),
      prev_agg: self.prev_agg.clone(),
    }
  }
}

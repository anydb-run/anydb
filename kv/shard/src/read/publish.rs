//! Durable publication fences for one shard read-protection epoch.

use std::cell::Cell;

use anydb_spi_type::{Epoch, ShardId};

use super::ReadWindow;

/// Durable read guard write phase for one epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GuardWritePhase {
  /// Initial publication while inheriting a newly fenced epoch.
  Inherit,
  /// Upper ceiling expansion for a fixed read reservation.
  PublishCeiling,
  /// Rejection floor advancement backed by a full roster proof.
  PublishFloor,
}

impl GuardWritePhase {
  fn as_str(self) -> &'static str {
    match self {
      Self::Inherit => "inherit",
      Self::PublishCeiling => "publish_ceiling",
      Self::PublishFloor => "publish_floor",
    }
  }
}

/// First lost or cancelled read guard receipt recorded for one epoch.
#[derive(Debug, Clone)]
pub(super) struct GuardReceiptLoss {
  pub(super) shard: ShardId,
  pub(super) epoch: Epoch,
  pub(super) phase: GuardWritePhase,
  pub(super) reason: Box<str>,
}

impl GuardReceiptLoss {
  pub(super) fn new(
    shard: ShardId,
    epoch: Epoch,
    phase: GuardWritePhase,
    reason: Box<str>,
  ) -> Self {
    Self {
      shard,
      epoch,
      phase,
      reason,
    }
  }

  pub(super) fn detail(&self) -> String {
    format!(
      "shard={}, epoch={}, phase={}, reason={}",
      self.shard,
      self.epoch,
      self.phase.as_str(),
      self.reason
    )
  }
}

/// Publication state of the durable read guard version for one epoch.
#[derive(Debug, Clone)]
pub(super) enum GuardPublishState {
  /// Confirmed durable object version.
  Ready(u64),
  /// Write awaiting its durable receipt.
  InFlight { phase: GuardWritePhase },
  /// First lost or cancelled receipt; never overwritten.
  Lost(GuardReceiptLoss),
}

impl GuardPublishState {
  pub(super) fn block_reason(&self, shard: ShardId, epoch: Epoch, label: &str) -> Option<String> {
    match self {
      Self::Ready(_) => None,
      Self::InFlight { phase } => Some(format!(
        "{label} write in flight (shard={shard}, epoch={epoch}, phase={})",
        phase.as_str()
      )),
      Self::Lost(loss) => Some(format!("unconfirmed {label} ({})", loss.detail())),
    }
  }
}

/// Marks a guard write in flight and records the first lost receipt on drop.
pub(super) struct PublishGuard<'a> {
  window: &'a ReadWindow,
  phase: GuardWritePhase,
  armed: Cell<bool>,
}

impl<'a> PublishGuard<'a> {
  pub(super) fn new(window: &'a ReadWindow, phase: GuardWritePhase) -> Self {
    Self {
      window,
      phase,
      armed: Cell::new(true),
    }
  }

  pub(super) fn confirm(self, version: u64) {
    self.armed.set(false);
    self.window.confirm_publish(version);
  }

  pub(super) fn fail(self, reason: Box<str>) {
    self.armed.set(false);
    self.window.record_loss(self.phase, reason);
  }
}

impl Drop for PublishGuard<'_> {
  fn drop(&mut self) {
    if self.armed.get() {
      self.window.record_loss(
        self.phase,
        Box::from("cancelled while awaiting read guard receipt"),
      );
    }
  }
}

/// Durable read roster write phase for one epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RosterWritePhase {
  /// Installing or advancing the active coverage roster.
  Install,
}

impl RosterWritePhase {
  fn as_str(self) -> &'static str {
    match self {
      Self::Install => "install_roster",
    }
  }
}

/// First lost or cancelled read roster receipt recorded for one epoch.
#[derive(Debug, Clone)]
pub(super) struct RosterReceiptLoss {
  shard: ShardId,
  epoch: Epoch,
  phase: RosterWritePhase,
  reason: Box<str>,
}

impl RosterReceiptLoss {
  pub(super) fn new(
    shard: ShardId,
    epoch: Epoch,
    phase: RosterWritePhase,
    reason: Box<str>,
  ) -> Self {
    Self {
      shard,
      epoch,
      phase,
      reason,
    }
  }

  pub(super) fn detail(&self) -> String {
    format!(
      "shard={}, epoch={}, phase={}, reason={}",
      self.shard,
      self.epoch,
      self.phase.as_str(),
      self.reason
    )
  }
}

/// Publication state of the durable read roster version for one epoch.
#[derive(Debug, Clone)]
pub(super) enum RosterPublishState {
  /// Confirmed durable object version.
  Ready(u64),
  /// Write awaiting its durable receipt.
  InFlight { phase: RosterWritePhase },
  /// First lost or cancelled receipt; never overwritten.
  Lost(RosterReceiptLoss),
}

impl RosterPublishState {
  pub(super) fn block_reason(&self, shard: ShardId, epoch: Epoch, label: &str) -> Option<String> {
    match self {
      Self::Ready(_) => None,
      Self::InFlight { phase } => Some(format!(
        "{label} write in flight (shard={shard}, epoch={epoch}, phase={})",
        phase.as_str()
      )),
      Self::Lost(loss) => Some(format!("unconfirmed {label} ({})", loss.detail())),
    }
  }
}

/// Marks a roster write in flight and records the first lost receipt on drop.
pub(super) struct PublishRoster<'a> {
  window: &'a ReadWindow,
  phase: RosterWritePhase,
  armed: Cell<bool>,
}

impl<'a> PublishRoster<'a> {
  pub(super) fn new(window: &'a ReadWindow, phase: RosterWritePhase) -> Self {
    Self {
      window,
      phase,
      armed: Cell::new(true),
    }
  }

  pub(super) fn confirm(self, version: u64) {
    self.armed.set(false);
    self.window.confirm_roster_publish(version);
  }

  pub(super) fn fail(self, reason: Box<str>) {
    self.armed.set(false);
    self.window.record_roster_loss(self.phase, reason);
  }
}

impl Drop for PublishRoster<'_> {
  fn drop(&mut self) {
    if self.armed.get() {
      self.window.record_roster_loss(
        self.phase,
        Box::from("cancelled while awaiting read roster receipt"),
      );
    }
  }
}

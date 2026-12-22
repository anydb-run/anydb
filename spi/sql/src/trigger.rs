//! Trigger descriptors, phase bitmaps, row contexts, and per-core `!Send` [`TriggerHost`] SPI.

use core::future::Future;

use anydb_spi_type::{OwnedDatum, TableId};

use crate::error::SqlResult;

/// Number of `(timing, level, event)` dispatch phases.
pub const TRIGGER_PHASE_CNT: usize = 24;

/// Default maximum trigger nesting depth before returning [`crate::SqlErr::TriggerDepth`].
pub const DEFAULT_MAX_TRIGGER_DEPTH: u32 = 32;

/// When a trigger runs relative to its triggering event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum TriggerTiming {
  /// Before the operation modifies storage.
  Before = 0,
  /// After the operation modifies storage.
  After = 1,
  /// In place of the operation on a view.
  InsteadOf = 2,
}

impl TriggerTiming {
  /// Every timing in firing order.
  pub const ALL: [Self; 3] = [Self::Before, Self::After, Self::InsteadOf];

  /// `CREATE TRIGGER` keyword spelling.
  #[inline]
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Before => "BEFORE",
      Self::After => "AFTER",
      Self::InsteadOf => "INSTEAD OF",
    }
  }
}

/// Execution granularity of a trigger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum TriggerLevel {
  /// Fires once per statement.
  Statement = 0,
  /// Fires once per affected row.
  Row = 1,
}

impl TriggerLevel {
  /// `FOR EACH` keyword spelling.
  #[inline]
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Statement => "STATEMENT",
      Self::Row => "ROW",
    }
  }
}

/// Single DML event that a trigger can observe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum TriggerEvent {
  /// `INSERT`.
  Insert = 0,
  /// `UPDATE`.
  Update = 1,
  /// `DELETE`.
  Delete = 2,
  /// `TRUNCATE`.
  Truncate = 3,
}

impl TriggerEvent {
  /// Every event in trigger-bit order.
  pub const ALL: [Self; 4] = [Self::Insert, Self::Update, Self::Delete, Self::Truncate];

  /// `CREATE TRIGGER` keyword spelling.
  #[inline]
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Insert => "INSERT",
      Self::Update => "UPDATE",
      Self::Delete => "DELETE",
      Self::Truncate => "TRUNCATE",
    }
  }
}

/// Compressed 24-phase `(timing, level, event)` bitmap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct TriggerMask(u32);

impl TriggerMask {
  /// Empty mask with no trigger phases enabled.
  pub const EMPTY: Self = Self(0);

  /// Bit corresponding to one dispatch phase.
  #[inline]
  pub const fn of(timing: TriggerTiming, level: TriggerLevel, event: TriggerEvent) -> Self {
    Self(1u32 << phase_index(timing, level, event))
  }

  /// Whether the phase is set.
  #[inline]
  pub const fn has(self, timing: TriggerTiming, level: TriggerLevel, event: TriggerEvent) -> bool {
    self.0 & Self::of(timing, level, event).0 != 0
  }

  /// Whether two masks share at least one phase.
  #[inline]
  pub const fn intersects(self, other: Self) -> bool {
    self.0 & other.0 != 0
  }

  /// Union of two phase masks.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether no phase bit is set.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Raw bitmap value for compact catalog caching.
  #[inline]
  pub const fn raw(self) -> u32 {
    self.0
  }
}

/// Dense index of one `(timing, level, event)` phase within `0..24`.
const fn phase_index(timing: TriggerTiming, level: TriggerLevel, event: TriggerEvent) -> usize {
  (timing as usize * 2 + level as usize) * 4 + event as usize
}

/// Session replication role controlling which triggers fire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TriggerReplRole {
  /// Normal session writes.
  #[default]
  Origin,
  /// Writes applied by logical replication.
  Replica,
  /// Local writes sharing `Origin` firing rules.
  Local,
}

impl TriggerReplRole {
  /// Parses a role name ASCII case-insensitively.
  pub fn parse(text: &str) -> Option<Self> {
    if text.eq_ignore_ascii_case("origin") {
      Some(Self::Origin)
    } else if text.eq_ignore_ascii_case("replica") {
      Some(Self::Replica)
    } else if text.eq_ignore_ascii_case("local") {
      Some(Self::Local)
    } else {
      None
    }
  }

  /// Canonical lowercase role name.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Origin => "origin",
      Self::Replica => "replica",
      Self::Local => "local",
    }
  }
}

/// Outcome returned by a row trigger invocation.
#[derive(Debug, Clone, PartialEq)]
pub enum TriggerAction {
  /// Proceed with the current row image unchanged.
  Continue,
  /// Replace the `NEW` row image for `BEFORE` / `INSTEAD OF` triggers.
  Rewrite(Vec<OwnedDatum>),
  /// Suppress the operation for this row (`BEFORE` / `INSTEAD OF` only).
  Skip,
}

/// Context passed to [`TriggerHost::invoke_row`].
#[derive(Debug, Clone, PartialEq)]
pub struct TriggerRowCtx {
  /// Target table identifier.
  pub table_id: TableId,
  /// Registered trigger name.
  pub trigger_name: Box<str>,
  /// Firing timing.
  pub timing: TriggerTiming,
  /// Firing granularity.
  pub level: TriggerLevel,
  /// Triggering DML event.
  pub event: TriggerEvent,
  /// Session replication role.
  pub role: TriggerReplRole,
  /// Current trigger recursion depth (`0` for top-level DML).
  pub depth: u32,
  /// Previous row image (`None` for `INSERT`).
  pub old_row: Option<Vec<OwnedDatum>>,
  /// Candidate new row image (`None` for `DELETE`).
  pub new_row: Option<Vec<OwnedDatum>>,
  /// Static trigger declaration arguments.
  pub arg_li: Vec<Box<str>>,
}

impl TriggerRowCtx {
  /// Constructs a top-level row trigger context with empty row images and arguments.
  pub fn new(
    table_id: TableId,
    trigger_name: impl Into<Box<str>>,
    timing: TriggerTiming,
    event: TriggerEvent,
    role: TriggerReplRole,
  ) -> Self {
    Self {
      table_id,
      trigger_name: trigger_name.into(),
      timing,
      level: TriggerLevel::Row,
      event,
      role,
      depth: 0,
      old_row: None,
      new_row: None,
      arg_li: Vec::new(),
    }
  }

  /// Sets the trigger recursion depth.
  #[inline]
  pub fn with_depth(mut self, depth: u32) -> Self {
    self.depth = depth;
    self
  }

  /// Sets the previous row image (`OLD`).
  #[inline]
  pub fn with_old(mut self, old_row: Vec<OwnedDatum>) -> Self {
    self.old_row = Some(old_row);
    self
  }

  /// Sets the candidate new row image (`NEW`).
  #[inline]
  pub fn with_new(mut self, new_row: Vec<OwnedDatum>) -> Self {
    self.new_row = Some(new_row);
    self
  }
}

/// Per-core `!Send` executor host invoked by trigger dispatchers.
pub trait TriggerHost {
  /// Maximum trigger nesting depth enforced by this host.
  #[inline]
  fn max_depth(&self) -> u32 {
    DEFAULT_MAX_TRIGGER_DEPTH
  }

  /// Evaluates a `WHEN (...)` predicate against the current row images.
  fn eval_when(
    &mut self,
    expr: &str,
    old_row: Option<&[OwnedDatum]>,
    new_row: Option<&[OwnedDatum]>,
  ) -> impl Future<Output = SqlResult<bool>>;

  /// Invokes a row-level trigger and returns how the executor should proceed.
  fn invoke_row(&mut self, ctx: &TriggerRowCtx) -> impl Future<Output = SqlResult<TriggerAction>>;

  /// Invokes a statement-level trigger.
  fn invoke_stmt(
    &mut self,
    table_id: TableId,
    trigger_name: &str,
    timing: TriggerTiming,
    event: TriggerEvent,
    role: TriggerReplRole,
  ) -> impl Future<Output = SqlResult<()>>;

  /// Cooperative cancellation and deadline checkpoint between trigger calls.
  fn checkpoint(&mut self) -> impl Future<Output = SqlResult<()>>;
}

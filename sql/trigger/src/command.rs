//! Command identifiers and the visibility rule behind Halloween protection.
//!
//! PostgreSQL gives every top-level statement in a transaction a fresh command
//! id. A scan sees rows written by earlier commands of the same transaction but
//! never rows written by the command that owns the scan, which is what keeps
//! `INSERT INTO t SELECT ... FROM t` from re-reading its own output. Trigger
//! functions run under the outer command id, so writes performed inside a
//! trigger stay invisible to the statement that fired it.

use crate::error::EngineError;

/// Identifier of one command inside a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CommandId(u32);

impl CommandId {
  /// First command of a transaction.
  pub const FIRST: Self = Self(1);

  /// Wraps a raw command counter.
  pub const fn new(raw: u32) -> Self {
    Self(raw)
  }

  /// Raw counter.
  pub const fn get(self) -> u32 {
    self.0
  }

  /// Next command id, or `None` at the counter ceiling.
  pub const fn checked_next(self) -> Option<Self> {
    match self.0.checked_add(1) {
      Some(raw) => Some(Self(raw)),
      None => None,
    }
  }
}

/// Whether a row version written or deleted at `writer` participates in a scan
/// running at `reader`.
///
/// The comparison is strict: a command never sees its own inserts, updates or
/// deletes. An insert or update version is returned only when `writer <
/// reader`. A delete tombstone is applied under the same condition, so a
/// tombstone written by the running command is ignored and the row stays
/// visible to that command. Use this to filter a transaction overlay before a
/// scan.
pub const fn visible_to(writer: CommandId, reader: CommandId) -> bool {
  writer.0 < reader.0
}

/// The command id a scan or trigger function runs under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandScope {
  id: CommandId,
}

impl CommandScope {
  /// Wraps the id of the running command.
  pub const fn new(id: CommandId) -> Self {
    Self { id }
  }

  /// Command id of this scope.
  pub const fn id(self) -> CommandId {
    self.id
  }

  /// Whether a row written by `writer` belongs to this scan's snapshot.
  pub const fn sees(self, writer: CommandId) -> bool {
    visible_to(writer, self.id)
  }
}

/// Allocates command ids for one transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandTracker {
  current: CommandId,
}

impl CommandTracker {
  /// Starts at the first command.
  pub const fn new() -> Self {
    Self {
      current: CommandId::FIRST,
    }
  }

  /// Id of the command that is currently running.
  pub const fn current(&self) -> CommandId {
    self.current
  }

  /// Snapshot owned by the running command.
  pub const fn scope(&self) -> CommandScope {
    CommandScope::new(self.current)
  }

  /// Advances to the next top-level statement.
  pub fn advance(&mut self) -> Result<CommandId, EngineError> {
    self.current = self
      .current
      .checked_next()
      .ok_or(EngineError::CommandIdExhausted)?;
    Ok(self.current)
  }
}

impl Default for CommandTracker {
  fn default() -> Self {
    Self::new()
  }
}

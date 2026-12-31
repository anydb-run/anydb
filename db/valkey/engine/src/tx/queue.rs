//! Bounded per-session transaction command queue and `EXECABORT` state.

use core::mem::{self, size_of};

use anydb_valkey_proto::CmdArg;

use crate::{Failure, Result, cmd::CmdDesc};

/// Error returned when a queued transaction exceeds its configured command count.
pub const QUEUE_COUNT_ERR: Failure =
  Failure::Command("ERR transaction queue command limit exceeded");
/// Error returned when a queued transaction exceeds its configured byte budget.
pub const QUEUE_BYTES_ERR: Failure =
  Failure::Command("ERR transaction queue memory limit exceeded");

/// Fixed per-entry accounting overhead covering `Vec` headers and descriptor metadata.
const ENTRY_OVERHEAD: usize = size_of::<QueuedItem>() + 32;

/// One validated command waiting inside a session's `MULTI` queue.
#[derive(Clone, Debug)]
pub enum QueuedItem {
  /// Standard validated engine command backed by its static descriptor.
  Cmd {
    /// Static command descriptor validated at queue time.
    desc: &'static CmdDesc,
    /// Owned argument payloads excluding the command name.
    args: Vec<Vec<u8>>,
  },
  /// `UNWATCH` queued inside `MULTI`; runs as a no-op returning `OK` during `EXEC`.
  Unwatch,
}

/// Computes the bounded byte charge for one command entry.
fn measure_cmd_bytes(desc: &CmdDesc, args: &[CmdArg<'_>]) -> Result<usize> {
  let slot_bytes = args
    .len()
    .checked_mul(size_of::<Vec<u8>>())
    .ok_or(QUEUE_BYTES_ERR)?;
  let mut total = ENTRY_OVERHEAD
    .checked_add(desc.name.len())
    .and_then(|n| n.checked_add(slot_bytes))
    .ok_or(QUEUE_BYTES_ERR)?;
  for arg in args {
    total = total
      .checked_add(arg.as_bytes().len())
      .ok_or(QUEUE_BYTES_ERR)?;
  }
  Ok(total)
}

/// Bounded queue holding validated commands between `MULTI` and `EXEC`/`DISCARD`.
#[derive(Clone, Debug, Default)]
pub struct TxQueue {
  items: Vec<QueuedItem>,
  bytes: usize,
  dirty_exec: bool,
}

impl TxQueue {
  /// Creates an empty transaction queue.
  #[inline]
  #[must_use]
  pub const fn new() -> Self {
    Self {
      items: Vec::new(),
      bytes: 0,
      dirty_exec: false,
    }
  }

  /// Number of queued commands.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.items.len()
  }

  /// Whether zero commands are queued.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.items.is_empty()
  }

  /// Total accounted memory bytes currently held by queued commands.
  #[inline]
  #[must_use]
  pub const fn bytes(&self) -> usize {
    self.bytes
  }

  /// Whether a queue-time error poisoned this transaction (`EXECABORT`).
  #[inline]
  #[must_use]
  pub const fn is_dirty(&self) -> bool {
    self.dirty_exec
  }

  /// Marks this transaction as poisoned so `EXEC` aborts with `EXECABORT`.
  #[inline]
  pub fn mark_dirty(&mut self) {
    self.dirty_exec = true;
  }

  /// Appends a validated command if count and memory caps permit.
  ///
  /// Rejecting a command due to limits also marks the transaction dirty so a
  /// subsequent `EXEC` aborts instead of committing a truncated prefix.
  pub fn push_cmd(
    &mut self,
    desc: &'static CmdDesc,
    args: &[CmdArg<'_>],
    max_cmds: usize,
    max_bytes: usize,
  ) -> Result<()> {
    if self.items.len() >= max_cmds {
      self.dirty_exec = true;
      return Err(QUEUE_COUNT_ERR);
    }
    let entry_bytes = match measure_cmd_bytes(desc, args) {
      Ok(val) => val,
      Err(err) => {
        self.dirty_exec = true;
        return Err(err);
      }
    };
    let Some(next_bytes) = self.bytes.checked_add(entry_bytes) else {
      self.dirty_exec = true;
      return Err(QUEUE_BYTES_ERR);
    };
    if next_bytes > max_bytes {
      self.dirty_exec = true;
      return Err(QUEUE_BYTES_ERR);
    }
    let owned_args = args.iter().map(|a| a.as_bytes().to_vec()).collect();
    self.items.push(QueuedItem::Cmd {
      desc,
      args: owned_args,
    });
    self.bytes = next_bytes;
    Ok(())
  }

  /// Appends a queued `UNWATCH` command if count and memory caps permit.
  pub fn push_unwatch(&mut self, max_cmds: usize, max_bytes: usize) -> Result<()> {
    if self.items.len() >= max_cmds {
      self.dirty_exec = true;
      return Err(QUEUE_COUNT_ERR);
    }
    let Some(next_bytes) = self.bytes.checked_add(ENTRY_OVERHEAD) else {
      self.dirty_exec = true;
      return Err(QUEUE_BYTES_ERR);
    };
    if next_bytes > max_bytes {
      self.dirty_exec = true;
      return Err(QUEUE_BYTES_ERR);
    }
    self.items.push(QueuedItem::Unwatch);
    self.bytes = next_bytes;
    Ok(())
  }

  /// Iterates over queued commands in FIFO order.
  #[inline]
  pub fn iter(&self) -> impl ExactSizeIterator<Item = &QueuedItem> {
    self.items.iter()
  }

  /// Releases all queued commands, heap capacity, and clears the `EXECABORT` dirty flag.
  #[inline]
  pub fn clear(&mut self) {
    let _ = mem::take(self);
  }
}

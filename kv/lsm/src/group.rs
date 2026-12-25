//! Single-core `!Send` group-commit waiter slots and WAL operation validation.

use core::{cell::RefCell, mem, task::Waker};
use std::rc::Rc;

use anydb_kv_format::{FormatErr, WAL_OP_DELETE, WAL_OP_PUT, WalOp, WalRecord};

use crate::error::{LsmErr, LsmResult};

/// Validates WAL operations against replay limits before mutating state or allocating seq.
///
/// Returns an estimated encoded byte weight (minimum `1`).
pub(crate) fn validate_wal_ops(op_li: &[WalOp]) -> LsmResult<usize> {
  if op_li.len() > WalRecord::COLUMN_LIMIT {
    return Err(LsmErr::Format(FormatErr::WalTooLarge));
  }
  let mut key_left = WalRecord::COLUMN_LIMIT;
  let mut val_left = WalRecord::COLUMN_LIMIT;
  let mut total_payload = 0_usize;
  for op in op_li {
    match op.kind {
      WAL_OP_PUT => {}
      WAL_OP_DELETE if op.val.is_empty() => {}
      _ => return Err(LsmErr::Format(FormatErr::InvalidWalOp)),
    }
    key_left = key_left
      .checked_sub(op.key.len())
      .ok_or(LsmErr::Format(FormatErr::WalTooLarge))?;
    val_left = val_left
      .checked_sub(op.val.len())
      .ok_or(LsmErr::Format(FormatErr::WalTooLarge))?;
    total_payload = total_payload
      .saturating_add(op.key.len())
      .saturating_add(op.val.len())
      .saturating_add(16);
  }
  Ok(total_payload.max(1))
}

/// Lifecycle state of one queued or in-flight synchronous WAL commit waiter.
pub(crate) enum SyncSlotState {
  Queued { waker: Option<Waker> },
  InFlight { waker: Option<Waker> },
  Done(LsmResult<u64>),
  Cancelled,
}

/// One queued `SyncWal` request awaiting durable group commit.
pub(crate) struct SyncWaiter {
  pub(crate) id: u64,
  pub(crate) op_li: Vec<WalOp>,
  pub(crate) approx_bytes: usize,
  pub(crate) slot: Rc<RefCell<SyncSlotState>>,
}

/// Transitions a waiter slot to `Done(res)` and wakes its stored waker outside borrows.
pub(crate) fn take_done_waker(
  slot: &Rc<RefCell<SyncSlotState>>,
  res: LsmResult<u64>,
) -> Option<Waker> {
  let mut st = slot.borrow_mut();
  let prev = mem::replace(&mut *st, SyncSlotState::Done(res));
  match prev {
    SyncSlotState::Queued { waker } | SyncSlotState::InFlight { waker } => waker,
    SyncSlotState::Done(_) | SyncSlotState::Cancelled => None,
  }
}

/// Extracts a waiter's stored waker without changing its state (used for leadership handoff).
pub(crate) fn peek_slot_waker(slot: &Rc<RefCell<SyncSlotState>>) -> Option<Waker> {
  match &*slot.borrow() {
    SyncSlotState::Queued { waker } | SyncSlotState::InFlight { waker } => waker.clone(),
    SyncSlotState::Done(_) | SyncSlotState::Cancelled => None,
  }
}

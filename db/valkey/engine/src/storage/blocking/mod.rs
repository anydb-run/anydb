//! Shared bounded waiting hub and blocking execution for list and sorted-set commands.
//!
//! Covers the nine Valkey 9.2.2 blocking and unblock commands:
//! `BLMOVE`, `BLMPOP`, `BLPOP`, `BRPOP`, `BRPOPLPUSH`, `BZMPOP`, `BZPOPMAX`,
//! `BZPOPMIN`, and `CLIENT UNBLOCK`.
//!
//! Concurrency invariants:
//! - No `Batch` or `KvTxn` is ever held across an `.await` wait point.
//! - Waiters register before rechecking storage so no wakeup in the registration
//!   gap can be lost.
//! - Writers notify only after their transaction commits.
//! - Disconnect cancellation, timeout, completion, and scoped `CLIENT UNBLOCK`
//!   all share the same unregister path, leaving zero residual queue entries.

mod exec;
mod hub;
mod parse;

pub(crate) use exec::{
  BlockCall, exec_blocking_in_batch, find_sort_store_dest, notify_commit, run_blocking, waiter_hub,
};
pub use exec::{CLIENT_UNBLOCK_ERR, WAIT_QUEUE_FULL_ERR, run_client_unblock};
pub use hub::{
  BlockScope, BlockTarget, HubError, UnblockMode, WaitTicket, WaiterHub, WaiterLimits,
};
pub use parse::{
  BlockTimeout, MoveDir, ParsedBlocking, ParsedUnblock, parse_block_timeout, parse_blocking,
  parse_client_unblock,
};

/// Command variants handled by the shared blocking subsystem.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BlockingCmd {
  Blmove,
  Blmpop,
  Blpop,
  Brpop,
  Brpoplpush,
  Bzmpop,
  Bzpopmax,
  Bzpopmin,
  ClientUnblock,
}

impl BlockingCmd {
  /// Returns the target collection queue type for blocking pop/move commands.
  ///
  /// Returns `None` for `ClientUnblock`, which resolves waiters by client id.
  #[must_use]
  pub const fn target(self) -> Option<BlockTarget> {
    match self {
      Self::Blmove | Self::Blmpop | Self::Blpop | Self::Brpop | Self::Brpoplpush => {
        Some(BlockTarget::List)
      }
      Self::Bzmpop | Self::Bzpopmax | Self::Bzpopmin => Some(BlockTarget::Zset),
      Self::ClientUnblock => None,
    }
  }
}

//! Single-core, resource-scoped Valkey client-side caching and invalidation.
//!
//! Covers the four Valkey 9.2.2 tracking commands:
//! `CLIENT CACHING`, `CLIENT GETREDIR`, `CLIENT TRACKING`, and
//! `CLIENT TRACKINGINFO`.
//!
//! Design invariants:
//! - Isolated per `(org_id, resource_id)` for client identity and `REDIRECT`
//!   target validation, and per `(org_id, org_gen, space, db_id)` for tracked
//!   keys and invalidation dispatch.
//! - Zero persistent storage writes and zero extra registration when tracking
//!   is disabled (`TrackingHub::has_active_trackers` is a single `Cell` read).
//! - Single-core `Rc<RefCell<...>>` state backed by `ihash` maps and bounded
//!   per-client push queues; `RefCell` borrows never span a `Notify` wakeup.
//! - Tracked-key overflow, push-queue overflow, flush, cross-node invalidation,
//!   and redirect-target disconnect all fall back cleanly to whole-set
//!   invalidation (`["invalidate", null]`).
//! - Disable, disconnect, and `TrackingHandle` drop share one cleanup path and
//!   leave zero residual tracking entries.

mod dispatch;
mod exec;
mod frame;
mod hub;
mod parse;
mod queue;
mod state;

use core::result::Result as CoreResult;

use anydb_valkey_proto::command_spec_sub;
pub use exec::run_cmd;
pub use frame::{TrackingFrame, TrackingInfo, tracking_info_reply};
pub use hub::{
  CommitInvalidator, InvalidateOutcome, KeyScope, RecordOutcome, ResourceScope, TrackingError,
  TrackingHandle, TrackingHub, TrackingLimits, TrackingStats,
};
pub use parse::{CachingMode, ParsedTracking, parse_caching, parse_tracking, prefixes_overlap};

use crate::cmd::ResolveErr;

/// Command variants handled by the client-side tracking subsystem.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TrackingCmd {
  Caching,
  GetRedir,
  Tracking,
  TrackingInfo,
}

impl TrackingCmd {
  /// Resolves and validates one tracking subcommand against the protocol table.
  ///
  /// `arg_cnt` is the number of arguments after `CLIENT` (including the
  /// subcommand token).
  pub fn resolve(name: &[u8], sub: Option<&[u8]>, arg_cnt: usize) -> CoreResult<Self, ResolveErr> {
    if !name.eq_ignore_ascii_case(b"CLIENT") {
      return Err(ResolveErr::Unsupported);
    }
    let sub_name = sub.ok_or(ResolveErr::Syntax)?;
    let cmd = if sub_name.eq_ignore_ascii_case(b"CACHING") {
      Self::Caching
    } else if sub_name.eq_ignore_ascii_case(b"GETREDIR") {
      Self::GetRedir
    } else if sub_name.eq_ignore_ascii_case(b"TRACKING") {
      Self::Tracking
    } else if sub_name.eq_ignore_ascii_case(b"TRACKINGINFO") {
      Self::TrackingInfo
    } else {
      return Err(ResolveErr::Syntax);
    };
    let spec = command_spec_sub(b"CLIENT", sub_name).ok_or(ResolveErr::Unsupported)?;
    if !spec.accepts_arg_cnt(arg_cnt + 1) {
      return Err(ResolveErr::Syntax);
    }
    Ok(cmd)
  }
}

/// Returns whether `(name, sub)` selects one of the four tracking commands.
#[must_use]
pub fn is_client_tracking_cmd(name: &[u8], sub: Option<&[u8]>) -> bool {
  if !name.eq_ignore_ascii_case(b"CLIENT") {
    return false;
  }
  let Some(sub_name) = sub else {
    return false;
  };
  sub_name.eq_ignore_ascii_case(b"CACHING")
    || sub_name.eq_ignore_ascii_case(b"GETREDIR")
    || sub_name.eq_ignore_ascii_case(b"TRACKING")
    || sub_name.eq_ignore_ascii_case(b"TRACKINGINFO")
}

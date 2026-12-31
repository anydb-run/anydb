//! Single-core, resource-scoped Valkey Pub/Sub hub and command execution.
//!
//! Covers the nine Valkey 9.2.2 Pub/Sub commands:
//! `PSUBSCRIBE`, `PUBLISH`, `PUBSUB CHANNELS`, `PUBSUB HELP`, `PUBSUB NUMPAT`,
//! `PUBSUB NUMSUB`, `PUNSUBSCRIBE`, `SUBSCRIBE`, and `UNSUBSCRIBE`.
//!
//! Design invariants:
//! - Isolated per `(org_id, resource_id)` and shared across `SELECT` databases
//!   within the same resource.
//! - Channel and pattern authorization enforce `Access` prefixes both at
//!   subscription time and at delivery time.
//! - Single-core `Rc<RefCell<...>>` state backed by `ihash` maps and bounded
//!   per-subscriber queues; `RefCell` borrows never span a `Notify` wakeup.
//! - Slow subscribers exceeding message or byte limits are evicted immediately
//!   without blocking the publisher or healthy subscribers.
//! - Unsubscribe, eviction, and `SubHandle` drop share the same cleanup path
//!   and leave zero residual state.

mod auth;
mod exec;
mod frame;
mod hub;
mod queue;
mod state;

use core::result::Result as CoreResult;

use anydb_valkey_proto::{RespVersion, command_spec, command_spec_sub};
pub use auth::{
  channel_visible, check_channel_publish, check_channel_read, check_pattern_read,
  pattern_literal_prefix, pattern_visible,
};
pub use exec::{PubSubReply, run_cmd};
pub use frame::{PubSubFrame, encode_subscribed_ping, pubsub_help_reply};
pub use hub::{
  PubSubError, PubSubHub, PubSubLimits, PubSubScope, PubSubStats, PublishOutcome, SubHandle,
};

use crate::cmd::ResolveErr;

/// Command variants handled by the Pub/Sub subsystem.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PubSubCmd {
  Psubscribe,
  Publish,
  PubsubChannels,
  PubsubHelp,
  PubsubNumpat,
  PubsubNumsub,
  Punsubscribe,
  Subscribe,
  Unsubscribe,
}

impl PubSubCmd {
  /// Resolves and validates one Pub/Sub command against the protocol spec table.
  ///
  /// `arg_cnt` is the number of arguments after the command name (including the
  /// subcommand token for `PUBSUB`).
  pub fn resolve(name: &[u8], sub: Option<&[u8]>, arg_cnt: usize) -> CoreResult<Self, ResolveErr> {
    if name.eq_ignore_ascii_case(b"PUBSUB") {
      let sub_name = sub.ok_or(ResolveErr::Syntax)?;
      let cmd = if sub_name.eq_ignore_ascii_case(b"CHANNELS") {
        Self::PubsubChannels
      } else if sub_name.eq_ignore_ascii_case(b"HELP") {
        Self::PubsubHelp
      } else if sub_name.eq_ignore_ascii_case(b"NUMPAT") {
        Self::PubsubNumpat
      } else if sub_name.eq_ignore_ascii_case(b"NUMSUB") {
        Self::PubsubNumsub
      } else {
        return Err(ResolveErr::Syntax);
      };
      let spec = command_spec_sub(b"PUBSUB", sub_name).ok_or(ResolveErr::Unsupported)?;
      if !spec.accepts_arg_cnt(arg_cnt + 1) {
        return Err(ResolveErr::Syntax);
      }
      // `PUBSUB|CHANNELS` uses arity `-2` in Valkey's table, but accepts at most
      // one optional pattern token after the subcommand.
      if matches!(cmd, Self::PubsubChannels) && arg_cnt > 2 {
        return Err(ResolveErr::Syntax);
      }
      return Ok(cmd);
    }

    let (cmd, key) = if name.eq_ignore_ascii_case(b"SUBSCRIBE") {
      (Self::Subscribe, b"SUBSCRIBE".as_slice())
    } else if name.eq_ignore_ascii_case(b"UNSUBSCRIBE") {
      (Self::Unsubscribe, b"UNSUBSCRIBE".as_slice())
    } else if name.eq_ignore_ascii_case(b"PSUBSCRIBE") {
      (Self::Psubscribe, b"PSUBSCRIBE".as_slice())
    } else if name.eq_ignore_ascii_case(b"PUNSUBSCRIBE") {
      (Self::Punsubscribe, b"PUNSUBSCRIBE".as_slice())
    } else if name.eq_ignore_ascii_case(b"PUBLISH") {
      (Self::Publish, b"PUBLISH".as_slice())
    } else {
      return Err(ResolveErr::Unsupported);
    };
    let spec = command_spec(key).ok_or(ResolveErr::Unsupported)?;
    if !spec.accepts_arg_cnt(arg_cnt + 1) {
      return Err(ResolveErr::Syntax);
    }
    Ok(cmd)
  }
}

/// Returns whether `cmd_name` is permitted while a client holds subscriptions.
///
/// Under RESP3 push frames are out-of-band, so every command stays allowed.
/// Under RESP2 only the Valkey 9.2.2 subscribed-mode set is permitted.
#[must_use]
pub fn is_allowed_in_subscribed_mode(version: RespVersion, cmd_name: &[u8]) -> bool {
  if version == RespVersion::Resp3 {
    return true;
  }
  cmd_name.eq_ignore_ascii_case(b"SUBSCRIBE")
    || cmd_name.eq_ignore_ascii_case(b"UNSUBSCRIBE")
    || cmd_name.eq_ignore_ascii_case(b"PSUBSCRIBE")
    || cmd_name.eq_ignore_ascii_case(b"PUNSUBSCRIBE")
    || cmd_name.eq_ignore_ascii_case(b"SSUBSCRIBE")
    || cmd_name.eq_ignore_ascii_case(b"SUNSUBSCRIBE")
    || cmd_name.eq_ignore_ascii_case(b"PING")
    || cmd_name.eq_ignore_ascii_case(b"RESET")
    || cmd_name.eq_ignore_ascii_case(b"QUIT")
}

/// Formats the Valkey 9.2.2 error body for commands rejected in RESP2 subscribed mode.
#[must_use]
pub fn subscribed_mode_err(cmd_name: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(cmd_name.len() + 96);
  out.extend_from_slice(b"ERR Can't execute '");
  for &byte in cmd_name {
    let safe = if byte == b'\r' || byte == b'\n' {
      b' '
    } else {
      byte.to_ascii_lowercase()
    };
    out.push(safe);
  }
  out.extend_from_slice(
    b"': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
  );
  out
}

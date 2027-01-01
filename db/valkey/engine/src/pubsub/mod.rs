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

use anydb_valkey_proto::{CommandSpec, RespVersion, command_spec_const};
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
  const fn spec(self) -> Option<&'static CommandSpec> {
    const PSUBSCRIBE: Option<&CommandSpec> = command_spec_const(b"PSUBSCRIBE");
    const PUBLISH: Option<&CommandSpec> = command_spec_const(b"PUBLISH");
    const PUBSUB_CHANNELS: Option<&CommandSpec> = command_spec_const(b"PUBSUB|CHANNELS");
    const PUBSUB_HELP: Option<&CommandSpec> = command_spec_const(b"PUBSUB|HELP");
    const PUBSUB_NUMPAT: Option<&CommandSpec> = command_spec_const(b"PUBSUB|NUMPAT");
    const PUBSUB_NUMSUB: Option<&CommandSpec> = command_spec_const(b"PUBSUB|NUMSUB");
    const PUNSUBSCRIBE: Option<&CommandSpec> = command_spec_const(b"PUNSUBSCRIBE");
    const SUBSCRIBE: Option<&CommandSpec> = command_spec_const(b"SUBSCRIBE");
    const UNSUBSCRIBE: Option<&CommandSpec> = command_spec_const(b"UNSUBSCRIBE");
    match self {
      Self::Psubscribe => PSUBSCRIBE,
      Self::Publish => PUBLISH,
      Self::PubsubChannels => PUBSUB_CHANNELS,
      Self::PubsubHelp => PUBSUB_HELP,
      Self::PubsubNumpat => PUBSUB_NUMPAT,
      Self::PubsubNumsub => PUBSUB_NUMSUB,
      Self::Punsubscribe => PUNSUBSCRIBE,
      Self::Subscribe => SUBSCRIBE,
      Self::Unsubscribe => UNSUBSCRIBE,
    }
  }

  /// Resolves and validates one Pub/Sub command against the pre-bound protocol spec.
  ///
  /// `arg_cnt` is the number of arguments after the command name (including the
  /// subcommand token for `PUBSUB`).
  pub fn resolve(name: &[u8], sub: Option<&[u8]>, arg_cnt: usize) -> CoreResult<Self, ResolveErr> {
    let cmd = match name.len() {
      6 if name.eq_ignore_ascii_case(b"PUBSUB") => {
        let sub_name = sub.ok_or(ResolveErr::Syntax)?;
        let cmd = match sub_name.len() {
          4 if sub_name.eq_ignore_ascii_case(b"HELP") => Self::PubsubHelp,
          6 => match sub_name[3].to_ascii_uppercase() {
            b'P' if sub_name.eq_ignore_ascii_case(b"NUMPAT") => Self::PubsubNumpat,
            b'S' if sub_name.eq_ignore_ascii_case(b"NUMSUB") => Self::PubsubNumsub,
            _ => return Err(ResolveErr::Syntax),
          },
          8 if sub_name.eq_ignore_ascii_case(b"CHANNELS") => Self::PubsubChannels,
          _ => return Err(ResolveErr::Syntax),
        };
        let spec = cmd.spec().ok_or(ResolveErr::Unsupported)?;
        if !spec.accepts_arg_cnt(arg_cnt.saturating_add(1)) {
          return Err(ResolveErr::Syntax);
        }
        // `PUBSUB|CHANNELS` uses arity `-2` in Valkey's table, but accepts at most
        // one optional pattern token after the subcommand.
        if matches!(cmd, Self::PubsubChannels) && arg_cnt > 2 {
          return Err(ResolveErr::Syntax);
        }
        return Ok(cmd);
      }
      7 if name.eq_ignore_ascii_case(b"PUBLISH") => Self::Publish,
      9 if name.eq_ignore_ascii_case(b"SUBSCRIBE") => Self::Subscribe,
      10 if name.eq_ignore_ascii_case(b"PSUBSCRIBE") => Self::Psubscribe,
      11 if name.eq_ignore_ascii_case(b"UNSUBSCRIBE") => Self::Unsubscribe,
      12 if name.eq_ignore_ascii_case(b"PUNSUBSCRIBE") => Self::Punsubscribe,
      _ => return Err(ResolveErr::Unsupported),
    };
    let spec = cmd.spec().ok_or(ResolveErr::Unsupported)?;
    if !spec.accepts_arg_cnt(arg_cnt.saturating_add(1)) {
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
  match cmd_name.len() {
    4 => match cmd_name[0].to_ascii_uppercase() {
      b'P' => cmd_name.eq_ignore_ascii_case(b"PING"),
      b'Q' => cmd_name.eq_ignore_ascii_case(b"QUIT"),
      _ => false,
    },
    5 => cmd_name.eq_ignore_ascii_case(b"RESET"),
    9 => cmd_name.eq_ignore_ascii_case(b"SUBSCRIBE"),
    10 => match cmd_name[0].to_ascii_uppercase() {
      b'P' => cmd_name.eq_ignore_ascii_case(b"PSUBSCRIBE"),
      b'S' => cmd_name.eq_ignore_ascii_case(b"SSUBSCRIBE"),
      _ => false,
    },
    11 => cmd_name.eq_ignore_ascii_case(b"UNSUBSCRIBE"),
    12 => match cmd_name[0].to_ascii_uppercase() {
      b'P' => cmd_name.eq_ignore_ascii_case(b"PUNSUBSCRIBE"),
      b'S' => cmd_name.eq_ignore_ascii_case(b"SUNSUBSCRIBE"),
      _ => false,
    },
    _ => false,
  }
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

//! Connection-layer reply control (`CLIENT REPLY`), `QUIT`, `RESET`, and `ECHO`.
//!
//! All per-connection reply suppression state lives in [`ReplyGate`] on the
//! connection task rather than being duplicated on `Session`.

use core::result::Result as CoreResult;

use anydb_valkey_proto::{
  self as proto, CmdArgLi, put_bulk, put_error, put_noauth, put_ok, put_simple,
};
use hio_buf::LocalBufMut;

const ERR_SYNTAX: &[u8] = b"ERR syntax error";

/// Mode governing whether replies for commands on one connection are emitted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ReplyMode {
  /// Default mode: every command emits its reply.
  #[default]
  On,
  /// All subsequent replies are suppressed until `CLIENT REPLY ON` or `RESET`.
  Off,
  /// Only the current command's reply is suppressed, then mode reverts to `On`.
  Skip,
  /// Set by `CLIENT REPLY SKIP`: suppresses this command and skips the next.
  SkipNext,
}

/// Connection-level reply suppression state shared across all command paths.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReplyGate {
  mode: ReplyMode,
}

impl ReplyGate {
  /// Creates a gate in the default [`ReplyMode::On`] state.
  #[inline]
  #[must_use]
  pub(crate) const fn new() -> Self {
    Self {
      mode: ReplyMode::On,
    }
  }

  /// Whether the reply for the current command must be suppressed.
  #[inline]
  #[must_use]
  pub(crate) const fn is_suppressed(&self) -> bool {
    !matches!(self.mode, ReplyMode::On)
  }

  /// Per-reply size limit for `ReplySink`.
  ///
  /// Suppressed replies are discarded rather than transmitted, so they must not
  /// abort an otherwise valid write transaction for exceeding `max_output`.
  #[inline]
  #[must_use]
  pub(crate) const fn sink_limit(&self, max_output: usize) -> usize {
    if self.is_suppressed() {
      usize::MAX
    } else {
      max_output
    }
  }

  /// Switches to [`ReplyMode::On`], clearing any pending `OFF` or `SKIP`.
  #[inline]
  pub(crate) const fn set_on(&mut self) {
    self.mode = ReplyMode::On;
  }

  /// Switches to [`ReplyMode::Off`], clearing any pending `SKIP`.
  #[inline]
  pub(crate) const fn set_off(&mut self) {
    self.mode = ReplyMode::Off;
  }

  /// Requests skipping the reply for the next command.
  ///
  /// Matches Valkey: `CLIENT REPLY SKIP` is a no-op while `OFF` is active so it
  /// does not accidentally re-enable replies after the following command.
  #[inline]
  pub(crate) const fn set_skip(&mut self) {
    if !matches!(self.mode, ReplyMode::Off) {
      self.mode = ReplyMode::SkipNext;
    }
  }

  /// Restores the default [`ReplyMode::On`] state.
  #[inline]
  pub(crate) const fn reset(&mut self) {
    self.mode = ReplyMode::On;
  }

  /// Advances one-shot reply suppression after a command finishes.
  #[inline]
  pub(crate) const fn finish_cmd(&mut self) {
    self.mode = match self.mode {
      ReplyMode::On => ReplyMode::On,
      ReplyMode::Off => ReplyMode::Off,
      ReplyMode::Skip => ReplyMode::On,
      ReplyMode::SkipNext => ReplyMode::Skip,
    };
  }

  /// Truncates suppressed output or returns the emitted byte count, then advances.
  pub(crate) fn finish_output(&mut self, out: &mut LocalBufMut, before: usize) -> usize {
    let emitted = if self.is_suppressed() {
      out.truncate(before);
      0
    } else {
      out.len().saturating_sub(before)
    };
    self.finish_cmd();
    emitted
  }
}

/// Requested mode parsed from `CLIENT REPLY <ON | OFF | SKIP>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClientReplyOp {
  On,
  Off,
  Skip,
}

/// Connection-layer command recognized before session dispatch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnCmd<'a> {
  /// `QUIT [any ...]` closes the connection after flushing pending replies.
  Quit,
  /// `RESET` clears connection state and restores [`ReplyMode::On`].
  Reset,
  /// `CLIENT REPLY <ON | OFF | SKIP>` updates [`ReplyGate`].
  ClientReply(ClientReplyOp),
  /// `ECHO <message>` echoes the borrowed message as a bulk string.
  Echo(&'a [u8]),
}

/// Error returned when a recognized connection command has invalid arguments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnErr {
  /// Missing/extra arguments, unknown `CLIENT` subcommand, or invalid mode.
  Syntax,
}

/// Follow-up action requested after executing a connection command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnAction {
  /// Continue processing subsequent frames on the same connection.
  Continue,
  /// Drop authentication/session state (including reader lease pin and RESP version).
  Reset,
  /// Stop executing remaining pipelined frames, flush buffered replies, and close.
  Close,
}

/// Parses `QUIT`, `RESET`, `CLIENT REPLY`, or `ECHO` without allocating.
///
/// Returns `Ok(None)` for any other command name.
pub(crate) fn parse_conn_cmd<'a>(
  cmd: &'a CmdArgLi<'_>,
) -> CoreResult<Option<ConnCmd<'a>>, ConnErr> {
  let Some(name) = cmd.name() else {
    return Ok(None);
  };
  let args = cmd.rest();
  if name.eq_ignore_ascii_case(b"QUIT") {
    // Valkey defines QUIT with arity -1 and ignores any extra arguments.
    return Ok(Some(ConnCmd::Quit));
  }
  if name.eq_ignore_ascii_case(b"RESET") {
    return if args.is_empty() {
      Ok(Some(ConnCmd::Reset))
    } else {
      Err(ConnErr::Syntax)
    };
  }
  if name.eq_ignore_ascii_case(b"CLIENT") {
    let Some(sub) = args.first() else {
      return Ok(None);
    };
    if !sub.as_bytes().eq_ignore_ascii_case(b"REPLY") {
      return Ok(None);
    }
    let Some(mode) = args.get(1) else {
      return Err(ConnErr::Syntax);
    };
    if args.len() != 2 {
      return Err(ConnErr::Syntax);
    }
    let raw = mode.as_bytes();
    let op = if raw.eq_ignore_ascii_case(b"ON") {
      ClientReplyOp::On
    } else if raw.eq_ignore_ascii_case(b"OFF") {
      ClientReplyOp::Off
    } else if raw.eq_ignore_ascii_case(b"SKIP") {
      ClientReplyOp::Skip
    } else {
      return Err(ConnErr::Syntax);
    };
    return Ok(Some(ConnCmd::ClientReply(op)));
  }
  if name.eq_ignore_ascii_case(b"ECHO") {
    return match args {
      [msg] => Ok(Some(ConnCmd::Echo(msg.as_bytes()))),
      _ => Err(ConnErr::Syntax),
    };
  }
  Ok(None)
}

/// Executes `QUIT`, `RESET`, `CLIENT REPLY`, or `ECHO` against `gate` and `out`.
///
/// Unauthenticated callers may execute `QUIT` and `RESET` (`CMD_NO_AUTH`),
/// whereas `CLIENT REPLY` and `ECHO` require authentication and return `-NOAUTH`
/// before validating arguments. Valid `RESET` always restores [`ReplyMode::On`]
/// before writing `+RESET\r\n`.
pub(crate) fn exec_conn_cmd(
  cmd: &CmdArgLi<'_>,
  authenticated: bool,
  gate: &mut ReplyGate,
  out: &mut LocalBufMut,
) -> proto::Result<Option<ConnAction>> {
  let Some(name) = cmd.name() else {
    return Ok(None);
  };
  let requires_auth = name.eq_ignore_ascii_case(b"CLIENT") || name.eq_ignore_ascii_case(b"ECHO");
  if requires_auth && !authenticated {
    if !gate.is_suppressed() {
      put_noauth(out)?;
    }
    gate.finish_cmd();
    return Ok(Some(ConnAction::Continue));
  }
  let parsed = match parse_conn_cmd(cmd) {
    Ok(Some(parsed)) => parsed,
    Ok(None) => return Ok(None),
    Err(ConnErr::Syntax) => {
      if !gate.is_suppressed() {
        put_error(out, ERR_SYNTAX)?;
      }
      gate.finish_cmd();
      return Ok(Some(ConnAction::Continue));
    }
  };
  match parsed {
    ConnCmd::Quit => {
      if !gate.is_suppressed() {
        put_ok(out)?;
      }
      gate.finish_cmd();
      Ok(Some(ConnAction::Close))
    }
    ConnCmd::Reset => {
      gate.reset();
      put_simple(out, b"RESET")?;
      Ok(Some(ConnAction::Reset))
    }
    ConnCmd::ClientReply(ClientReplyOp::On) => {
      gate.set_on();
      put_ok(out)?;
      gate.finish_cmd();
      Ok(Some(ConnAction::Continue))
    }
    ConnCmd::ClientReply(ClientReplyOp::Off) => {
      gate.set_off();
      gate.finish_cmd();
      Ok(Some(ConnAction::Continue))
    }
    ConnCmd::ClientReply(ClientReplyOp::Skip) => {
      gate.set_skip();
      gate.finish_cmd();
      Ok(Some(ConnAction::Continue))
    }
    ConnCmd::Echo(msg) => {
      if !gate.is_suppressed() {
        put_bulk(out, Some(msg))?;
      }
      gate.finish_cmd();
      Ok(Some(ConnAction::Continue))
    }
  }
}

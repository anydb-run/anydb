//! Shared POSIX signal number mapping.
//!
//! The Linux and Darwin backends deliver signals through different kernel
//! facilities, but the portable kind vocabulary maps to the same POSIX numbers
//! on both. The table and the two conversions live here so neither backend
//! repeats them.

use hio_trait::{SignalKind, SignalSet};
use libc::{
  SIGALRM, SIGCHLD, SIGCONT, SIGHUP, SIGINT, SIGPIPE, SIGQUIT, SIGTERM, SIGUSR1, SIGUSR2, SIGWINCH,
  c_int,
};

/// Signals every POSIX backend can deliver.
///
/// The Windows-only `Close` and the session-end `Logoff` have no POSIX
/// counterpart; `SIGHUP` stays available and drives reload-style handling.
pub const POSIX_SUPPORTED: SignalSet = SignalSet::ALL
  .without(SignalKind::Close)
  .without(SignalKind::Logoff);

/// Native signal number of `kind`, or `None` for a kind POSIX cannot deliver.
pub const fn kind_to_sig(kind: SignalKind) -> Option<c_int> {
  Some(match kind {
    SignalKind::Interrupt => SIGINT,
    SignalKind::Terminate => SIGTERM,
    SignalKind::Hangup => SIGHUP,
    SignalKind::Quit => SIGQUIT,
    SignalKind::Close => return None,
    SignalKind::Logoff => return None,
    SignalKind::WindowResize => SIGWINCH,
    SignalKind::User1 => SIGUSR1,
    SignalKind::User2 => SIGUSR2,
    SignalKind::Child => SIGCHLD,
    SignalKind::Pipe => SIGPIPE,
    SignalKind::Alarm => SIGALRM,
    SignalKind::Continue => SIGCONT,
  })
}

/// Signal kind of a native signal number delivered by the kernel.
pub const fn sig_to_kind(sig_num: c_int) -> Option<SignalKind> {
  Some(match sig_num {
    SIGINT => SignalKind::Interrupt,
    SIGTERM => SignalKind::Terminate,
    SIGHUP => SignalKind::Hangup,
    SIGQUIT => SignalKind::Quit,
    SIGWINCH => SignalKind::WindowResize,
    SIGUSR1 => SignalKind::User1,
    SIGUSR2 => SignalKind::User2,
    SIGCHLD => SignalKind::Child,
    SIGPIPE => SignalKind::Pipe,
    SIGALRM => SignalKind::Alarm,
    SIGCONT => SignalKind::Continue,
    _ => return None,
  })
}

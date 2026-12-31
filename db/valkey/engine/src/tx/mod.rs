//! Session-scoped transaction queue (`MULTI`/`EXEC`/`DISCARD`) and optimistic
//! key watching (`WATCH`/`UNWATCH`) over single MVCC `Batch` transactions.
//!
//! Covers all five Valkey 9.2.2 transaction commands:
//! - `MULTI`
//! - `DISCARD`
//! - `EXEC [(IFEQ (<key> <value>) | IFNE (<key> <value>) | NX <key> | XX <key>)...]`
//! - `WATCH <key>...`
//! - `UNWATCH`
//!
//! Invariants:
//! - Queue count and memory bytes are strictly bounded; hitting a cap marks the
//!   transaction dirty so `EXEC` returns `EXECABORT` instead of partial commits.
//! - `WATCH` records exact MVCC `KeyVersion` and TTL expiry from one snapshot.
//! - `EXEC` verifies `WATCH` and `EXEC` conditions inside the same `Batch` as
//!   all queued commands, holding shared no-wait locks on watched/condition keys.
//! - Per-command runtime errors appear as error items in the `EXEC` reply array;
//!   storage, oversize, and protocol failures roll back the entire `Batch`.
//! - `DISCARD`, `EXEC` (every outcome), `UNWATCH`, and disconnect release state
//!   through the single reset path.

mod exec;
mod parse;
mod queue;
mod watch;

use core::mem;

use anydb_base::now_ms;
use anydb_spi_kv::KvStore;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{CmdArg, CmdArgLi, RespVersion};
use exec::session_head;
pub use exec::{ExecCtx, run_exec};
use hio_sync::AbortToken;
use parse::{DEFAULT_MAX_EXEC_CONDS, validate_no_args, validate_watch_args};
pub use parse::{ExecCond, parse_exec_conds};
pub use queue::{QUEUE_BYTES_ERR, QUEUE_COUNT_ERR, QueuedItem, TxQueue};
pub use watch::{
  DEFAULT_MAX_WATCH_BYTES, DEFAULT_MAX_WATCH_KEYS, TxScope, WATCH_BYTES_LIMIT_ERR,
  WATCH_KEY_LIMIT_ERR, WatchParams, WatchSet,
};

use crate::{
  Failure, ReplySink, Result, Session,
  cmd::{CmdId, Entry, resolve as resolve_cmd},
  storage::OK,
  tracking::TrackingHandle,
};

/// Default maximum number of commands queued inside one `MULTI` block.
pub const DEFAULT_MAX_QUEUE_CMDS: usize = 4096;
/// Default maximum accounted bytes queued inside one `MULTI` block (16 MiB).
pub const DEFAULT_MAX_QUEUE_BYTES: usize = 16 * 1024 * 1024;

/// Valkey error when `MULTI` is issued while already inside a transaction.
pub const MULTI_NESTED_ERR: Failure = Failure::Command("ERR MULTI calls can not be nested");
/// Valkey error when `WATCH` is issued inside a `MULTI` block.
pub const WATCH_IN_MULTI_ERR: Failure = Failure::Command("ERR WATCH inside MULTI is not allowed");
/// Valkey error when `EXEC` is issued outside a `MULTI` block.
pub const EXEC_WITHOUT_MULTI_ERR: Failure = Failure::Command("ERR EXEC without MULTI");
/// Valkey error when `DISCARD` is issued outside a `MULTI` block.
pub const DISCARD_WITHOUT_MULTI_ERR: Failure = Failure::Command("ERR DISCARD without MULTI");
/// Valkey error returned by `EXEC` when a queue-time error poisoned the transaction.
pub const EXECABORT_ERR: Failure =
  Failure::Command("EXECABORT Transaction discarded because of previous errors.");

const QUEUED: &[u8] = b"QUEUED";

/// Transaction commands intercepted at session dispatch level.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TxCmd {
  Multi,
  Exec,
  Discard,
  Watch,
  Unwatch,
}

impl TxCmd {
  /// Matches a command name case-insensitively against the five transaction verbs.
  #[must_use]
  pub fn from_name(name: &[u8]) -> Option<Self> {
    if name.eq_ignore_ascii_case(b"MULTI") {
      Some(Self::Multi)
    } else if name.eq_ignore_ascii_case(b"EXEC") {
      Some(Self::Exec)
    } else if name.eq_ignore_ascii_case(b"DISCARD") {
      Some(Self::Discard)
    } else if name.eq_ignore_ascii_case(b"WATCH") {
      Some(Self::Watch)
    } else if name.eq_ignore_ascii_case(b"UNWATCH") {
      Some(Self::Unwatch)
    } else {
      None
    }
  }
}

/// Bounded capacity limits enforced by [`TxState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxLimits {
  /// Maximum commands queued in one `MULTI` block.
  pub max_queue_cmds: usize,
  /// Maximum accounted memory bytes queued in one `MULTI` block.
  pub max_queue_bytes: usize,
  /// Maximum distinct keys watched simultaneously by one session.
  pub max_watch_keys: usize,
  /// Maximum accounted memory bytes held by watched keys for one session.
  pub max_watch_bytes: usize,
  /// Maximum condition clauses accepted by one `EXEC`.
  pub max_exec_conds: usize,
}

impl Default for TxLimits {
  fn default() -> Self {
    Self {
      max_queue_cmds: DEFAULT_MAX_QUEUE_CMDS,
      max_queue_bytes: DEFAULT_MAX_QUEUE_BYTES,
      max_watch_keys: DEFAULT_MAX_WATCH_KEYS,
      max_watch_bytes: DEFAULT_MAX_WATCH_BYTES,
      max_exec_conds: DEFAULT_MAX_EXEC_CONDS,
    }
  }
}

/// Per-session transaction state holding the active `MULTI` flag, queue, and watches.
#[derive(Clone, Debug, Default)]
pub struct TxState {
  in_multi: bool,
  pub(crate) queue: TxQueue,
  pub(crate) watches: WatchSet,
}

impl TxState {
  /// Creates a clean idle transaction state with no queued commands or watches.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      in_multi: false,
      queue: TxQueue::new(),
      watches: WatchSet::new(),
    }
  }

  /// Whether this session is currently inside an open `MULTI` block.
  #[inline]
  #[must_use]
  pub const fn in_multi(&self) -> bool {
    self.in_multi
  }

  /// Number of commands currently queued.
  #[inline]
  #[must_use]
  pub fn queued_len(&self) -> usize {
    self.queue.len()
  }

  /// Accounted memory bytes held by queued commands.
  #[inline]
  #[must_use]
  pub const fn queued_bytes(&self) -> usize {
    self.queue.bytes()
  }

  /// Whether a queue-time error has poisoned the active transaction.
  #[inline]
  #[must_use]
  pub const fn is_dirty(&self) -> bool {
    self.queue.is_dirty()
  }

  /// Number of distinct keys currently watched.
  #[inline]
  #[must_use]
  pub fn watched_len(&self) -> usize {
    self.watches.len()
  }

  /// Accounted memory bytes held by watched keys.
  #[inline]
  #[must_use]
  pub const fn watched_bytes(&self) -> usize {
    self.watches.bytes()
  }

  /// Clears the `MULTI` flag, queued commands, dirty bit, and all watches,
  /// releasing retained heap capacity.
  #[inline]
  pub fn reset(&mut self) {
    let _ = mem::take(self);
  }

  /// Releases all transaction and watch state when a client disconnects.
  #[inline]
  pub fn on_disconnect(&mut self) {
    self.reset();
  }
}

/// Returns whether `id` may be executed inside one atomic `EXEC` `Batch`.
///
/// Function and `SCRIPT` management commands mutate state outside the key
/// `Batch` (including session-local `scripts` state) and are rejected at queue
/// time to preserve single-transaction atomicity.
#[must_use]
pub const fn is_queueable_cmd(id: CmdId) -> bool {
  !matches!(
    id,
    CmdId::FunctionDelete
      | CmdId::FunctionDump
      | CmdId::FunctionFlush
      | CmdId::FunctionHelp
      | CmdId::FunctionKill
      | CmdId::FunctionList
      | CmdId::FunctionLoad
      | CmdId::FunctionRestore
      | CmdId::FunctionStats
      | CmdId::ScriptExists
      | CmdId::ScriptFlush
      | CmdId::ScriptHelp
      | CmdId::ScriptKill
      | CmdId::ScriptLoad
      | CmdId::ScriptShow
  )
}

/// Context passed into [`dispatch`] for one session command invocation.
pub struct DispatchCtx<'a, 'b, 'c> {
  pub cmd: &'a CmdArgLi<'b>,
  pub sink: &'a mut ReplySink<'c>,
  pub tracking: Option<&'a TrackingHandle>,
  pub abort: &'a AbortToken,
  pub cpu: &'a mut u64,
  pub limits: &'a TxLimits,
}

/// Handles `MULTI`, `DISCARD`, `WATCH`, `UNWATCH`, `EXEC`, or command queueing.
///
/// Returns `Ok(true)` if the command was handled and its reply written to `sink`,
/// or `Ok(false)` when the caller should proceed with normal single-command dispatch.
pub async fn dispatch<K: KvStore>(
  session: &mut Session,
  tx: &mut TxState,
  store: &K,
  ctx: &mut DispatchCtx<'_, '_, '_>,
) -> Result<bool> {
  let name = ctx.cmd.name().unwrap_or_default();
  let args = ctx.cmd.rest();
  if let Some(tx_cmd) = TxCmd::from_name(name) {
    let reply = match tx_cmd {
      TxCmd::Multi => {
        run_multi(tx, args, ctx.sink, session.version)?;
        return Ok(true);
      }
      TxCmd::Discard => run_discard(tx, args)?,
      TxCmd::Unwatch => run_unwatch(tx, args, ctx.limits)?,
      TxCmd::Watch => run_watch(session, tx, store, args, ctx.limits).await?,
      TxCmd::Exec => {
        let mut exec_ctx = ExecCtx {
          sink: ctx.sink,
          tracking: ctx.tracking,
          abort: ctx.abort,
          cpu: ctx.cpu,
          limits: ctx.limits,
        };
        run_exec(session, tx, store, args, &mut exec_ctx).await?;
        return Ok(true);
      }
    };
    ctx
      .sink
      .put_frame(&reply.as_frame(session.version), session.version)?;
    return Ok(true);
  }
  if !tx.in_multi() {
    return Ok(false);
  }
  let reply = queue_regular(tx, name, args, ctx.limits)?;
  ctx
    .sink
    .put_frame(&reply.as_frame(session.version), session.version)?;
  Ok(true)
}

fn run_multi(
  tx: &mut TxState,
  args: &[CmdArg<'_>],
  sink: &mut ReplySink<'_>,
  version: RespVersion,
) -> Result<()> {
  if let Err(err) = validate_no_args(args) {
    if tx.in_multi() {
      tx.queue.mark_dirty();
    }
    return Err(err);
  }
  if tx.in_multi() {
    return Err(MULTI_NESTED_ERR);
  }
  let reply = Reply::status(OK);
  sink.put_frame(&reply.as_frame(version), version)?;
  tx.queue.clear();
  tx.in_multi = true;
  Ok(())
}

fn run_discard(tx: &mut TxState, args: &[CmdArg<'_>]) -> Result<Reply> {
  if let Err(err) = validate_no_args(args) {
    if tx.in_multi() {
      tx.queue.mark_dirty();
    }
    return Err(err);
  }
  if !tx.in_multi() {
    return Err(DISCARD_WITHOUT_MULTI_ERR);
  }
  tx.reset();
  Ok(Reply::status(OK))
}

fn run_unwatch(tx: &mut TxState, args: &[CmdArg<'_>], limits: &TxLimits) -> Result<Reply> {
  if let Err(err) = validate_no_args(args) {
    if tx.in_multi() {
      tx.queue.mark_dirty();
    }
    return Err(err);
  }
  if tx.in_multi() {
    tx.queue
      .push_unwatch(limits.max_queue_cmds, limits.max_queue_bytes)?;
    return Ok(Reply::status(QUEUED));
  }
  tx.watches.clear();
  Ok(Reply::status(OK))
}

async fn run_watch<K: KvStore>(
  session: &Session,
  tx: &mut TxState,
  store: &K,
  args: &[CmdArg<'_>],
  limits: &TxLimits,
) -> Result<Reply> {
  if tx.in_multi() {
    tx.queue.mark_dirty();
    return match validate_watch_args(args) {
      Ok(()) => Err(WATCH_IN_MULTI_ERR),
      Err(err) => Err(err),
    };
  }
  validate_watch_args(args)?;
  let head = session_head(session);
  let now = now_ms();
  let params = WatchParams {
    access: &session.access,
    head,
    args,
    now,
    max_keys: limits.max_watch_keys,
    max_bytes: limits.max_watch_bytes,
  };
  tx.watches.watch_with_params(store, &params).await?;
  Ok(Reply::status(OK))
}

fn queue_regular(
  tx: &mut TxState,
  name: &[u8],
  args: &[CmdArg<'_>],
  limits: &TxLimits,
) -> Result<Reply> {
  let sub = args.first().map(CmdArg::as_bytes);
  let resolved = match resolve_cmd(Entry::Session, name, sub, args.len()) {
    Ok(cmd) => cmd,
    Err(err) => {
      tx.queue.mark_dirty();
      return Err(err.into());
    }
  };
  if !is_queueable_cmd(resolved.desc.id) {
    tx.queue.mark_dirty();
    return Err(Failure::Command("ERR unsupported command"));
  }
  tx.queue.push_cmd(
    resolved.desc,
    args,
    limits.max_queue_cmds,
    limits.max_queue_bytes,
  )?;
  Ok(Reply::status(QUEUED))
}

//! Non-blocking transaction reuse, wait loop, and post-commit wakeup dispatch.

use core::slice;
use std::time::Instant;

use anydb_base::now_ms;
use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::KvStore;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use hio::{Either, select, time::sleep};
use hio_sync::AbortToken;

use super::{
  BlockScope, BlockTarget, BlockTimeout, BlockingCmd, HubError, ParsedBlocking, UnblockMode,
  WaitTicket, WaiterHub, WaiterLimits, parse::TIMEOUT_RANGE, parse_blocking, parse_client_unblock,
};
use crate::{
  Access, Failure, Result, Session,
  cmd::CmdId,
  session_exec::{RefreshOutcome, WaitRefresh, session_head},
  storage::{
    Batch,
    inline_state::{ListState, ZsetState},
    key,
    list_move::ListMoveCmd,
    zset_ops::ZsetOpCmd,
  },
};

/// Error text returned when a waiter is released by `CLIENT UNBLOCK <id> ERROR`.
pub const CLIENT_UNBLOCK_ERR: &str = "UNBLOCKED client unblocked via CLIENT UNBLOCK";
/// Error text returned when the bounded waiter hub rejects a new registration.
pub const WAIT_QUEUE_FULL_ERR: &str = "ERR too many blocked clients";
const CLIENT_ABORTED_ERR: &str = "ERR client disconnected";

struct TryCtx<'acc, 'args, 'buf> {
  access: &'acc Access,
  parsed: &'args ParsedBlocking<'args, 'buf>,
  args: &'args [CmdArg<'buf>],
}

fn timeout_reply(parsed: &ParsedBlocking<'_, '_>) -> Reply {
  if parsed.is_single_move() {
    Reply::Null
  } else {
    Reply::NullArray
  }
}

fn unblock_outcome(parsed: &ParsedBlocking<'_, '_>, mode: UnblockMode) -> Result<Reply> {
  match mode {
    UnblockMode::Timeout => Ok(timeout_reply(parsed)),
    UnblockMode::Error => Err(Failure::Command(CLIENT_UNBLOCK_ERR)),
  }
}

fn map_hub_err(err: HubError) -> Failure {
  match err {
    HubError::LimitExceeded => Failure::Command(WAIT_QUEUE_FULL_ERR),
    HubError::DuplicateClient | HubError::EmptyKeys | HubError::IdExhausted => Failure::Storage,
  }
}

async fn try_list_pop<K: KvStore>(
  batch: &mut Batch<'_, K>,
  keys: &[CmdArg<'_>],
  left: bool,
) -> Result<Option<Reply>> {
  for arg in keys {
    let raw = arg.as_bytes();
    let k = key(batch.head, raw);
    match batch.load_list_state(&k).await? {
      None => continue,
      Some(ListState::Inline { expiry, mut items }) => {
        let item = if left {
          if items.is_empty() {
            return Err(Failure::Storage);
          }
          items.remove(0)
        } else {
          items.pop().ok_or(Failure::Storage)?
        };
        batch.save_list_items(k, expiry, items)?;
        return Ok(Some(Reply::Array(vec![
          Reply::Bulk(raw.to_vec()),
          Reply::Bulk(item),
        ])));
      }
      Some(ListState::Outline(mut head)) => {
        let mut popped = batch.pop_chunks(&k, &mut head, left, 1).await?;
        let item = popped.pop().ok_or(Failure::Storage)?;
        if head.len == 0 {
          batch.delete_main_key(k, head.expiry)?;
        } else {
          batch.put_list_head(k, &head)?;
        }
        return Ok(Some(Reply::Array(vec![
          Reply::Bulk(raw.to_vec()),
          Reply::Bulk(item),
        ])));
      }
    }
  }
  Ok(None)
}

async fn try_zset_pop<K: KvStore>(
  batch: &mut Batch<'_, K>,
  access: &Access,
  keys: &[CmdArg<'_>],
  reverse: bool,
) -> Result<Option<Reply>> {
  for arg in keys {
    let raw = arg.as_bytes();
    let k = key(batch.head, raw);
    let empty = match batch.load_zset_state(&k).await? {
      None => true,
      Some(ZsetState::Inline { items, .. }) => items.is_empty(),
      Some(ZsetState::Outline(head)) => head.len == 0,
    };
    if empty {
      continue;
    }
    let op = if reverse {
      ZsetOpCmd::ZpopMax
    } else {
      ZsetOpCmd::ZpopMin
    };
    let reply = batch.zset_ops(access, op, slice::from_ref(arg)).await?;
    let Reply::Array(mut pair) = reply else {
      return Err(Failure::Storage);
    };
    if pair.len() != 2 {
      return Err(Failure::Storage);
    }
    pair.insert(0, Reply::Bulk(raw.to_vec()));
    return Ok(Some(Reply::Array(pair)));
  }
  Ok(None)
}

async fn try_once<K: KvStore>(
  batch: &mut Batch<'_, K>,
  ctx: &TryCtx<'_, '_, '_>,
) -> Result<Option<(Reply, Option<Vec<u8>>)>> {
  match ctx.parsed {
    ParsedBlocking::ListMove { src, dst, dir, .. } => {
      let from = if dir.from_left {
        b"LEFT".as_slice()
      } else {
        b"RIGHT".as_slice()
      };
      let to = if dir.to_left {
        b"LEFT".as_slice()
      } else {
        b"RIGHT".as_slice()
      };
      let forwarded = [
        CmdArg::Borrowed(src.as_bytes()),
        CmdArg::Borrowed(dst.as_bytes()),
        CmdArg::Borrowed(from),
        CmdArg::Borrowed(to),
      ];
      let reply = batch
        .list_move_cmd(ctx.access, ListMoveCmd::Lmove, &forwarded)
        .await?;
      if matches!(reply, Reply::NullBulk | Reply::Null) {
        return Ok(None);
      }
      // Always notify dst even when src == dst so remaining items wake other waiters.
      Ok(Some((reply, Some(dst.as_bytes().to_vec()))))
    }
    ParsedBlocking::ListMpop { .. } => {
      let reply = batch
        .list_move_cmd(ctx.access, ListMoveCmd::Lmpop, &ctx.args[1..])
        .await?;
      if matches!(reply, Reply::NullArray) {
        return Ok(None);
      }
      Ok(Some((reply, None)))
    }
    ParsedBlocking::ListPop { keys, left, .. } => Ok(
      try_list_pop(batch, keys, *left)
        .await?
        .map(|reply| (reply, None)),
    ),
    ParsedBlocking::ZsetMpop { .. } => {
      let reply = batch
        .zset_ops(ctx.access, ZsetOpCmd::Zmpop, &ctx.args[1..])
        .await?;
      if matches!(reply, Reply::NullArray) {
        return Ok(None);
      }
      Ok(Some((reply, None)))
    }
    ParsedBlocking::ZsetPop { keys, reverse, .. } => Ok(
      try_zset_pop(batch, ctx.access, keys, *reverse)
        .await?
        .map(|reply| (reply, None)),
    ),
  }
}

async fn attempt_txn<K: KvStore>(
  store: &K,
  head: ValkeyDbHead,
  ctx: &TryCtx<'_, '_, '_>,
) -> Result<Option<(Reply, Option<Vec<u8>>)>> {
  let mut batch = Batch::begin(store, head, now_ms()).await?;
  let outcome = try_once(&mut batch, ctx).await;
  match outcome {
    Ok(Some(hit)) => {
      batch.finish(true).await?;
      Ok(Some(hit))
    }
    Ok(None) => {
      batch.finish(false).await?;
      Ok(None)
    }
    Err(err) => {
      batch.finish(false).await?;
      Err(err)
    }
  }
}

enum WaitStep {
  Notified,
  TimedOut,
  Refresh,
}

/// Awaits either a hub notification, session abort, refresh deadline, or command deadline.
async fn wait_signal(
  ticket: &WaitTicket,
  abort: &AbortToken,
  deadline: Option<Instant>,
  refresh: Option<Instant>,
) -> Result<WaitStep> {
  if abort.check().is_err() {
    return Err(Failure::Command(CLIENT_ABORTED_ERR));
  }
  let now = Instant::now();
  if deadline.is_some_and(|end| end <= now) {
    return Ok(WaitStep::TimedOut);
  }
  if refresh.is_some_and(|at| at <= now) {
    return Ok(WaitStep::Refresh);
  }
  let (step_end, is_refresh) = match (deadline, refresh) {
    (Some(d), Some(r)) if r < d => (Some(r), true),
    (Some(d), _) => (Some(d), false),
    (None, Some(r)) => (Some(r), true),
    (None, None) => (None, false),
  };
  let Some(end) = step_end else {
    return match select(ticket.notified(), abort.aborted()).await {
      Either::Left(()) => Ok(WaitStep::Notified),
      Either::Right(()) => Err(Failure::Command(CLIENT_ABORTED_ERR)),
    };
  };
  let remaining = end.saturating_duration_since(now);
  let woken_or_abort = select(ticket.notified(), abort.aborted());
  match select(woken_or_abort, sleep(remaining)).await {
    Either::Left(Either::Left(())) => Ok(WaitStep::Notified),
    Either::Left(Either::Right(())) => Err(Failure::Command(CLIENT_ABORTED_ERR)),
    Either::Right(()) => Ok(if is_refresh {
      WaitStep::Refresh
    } else {
      WaitStep::TimedOut
    }),
  }
}

/// Shared execution context for one blocking command invocation.
pub(crate) struct BlockCall<'a> {
  pub(crate) hub: &'a WaiterHub,
  pub(crate) cmd: BlockingCmd,
  pub(crate) client_id: u64,
  pub(crate) abort: &'a AbortToken,
}

/// Executes any of the eight blocking list or sorted-set commands inside an
/// existing transaction in non-blocking `MULTI`/`EXEC` mode.
pub(crate) async fn exec_blocking_in_batch<K: KvStore>(
  batch: &mut Batch<'_, K>,
  access: &Access,
  cmd: BlockingCmd,
  args: &[CmdArg<'_>],
) -> Result<Reply> {
  let parsed = parse_blocking(cmd, args)?;
  for raw_key in parsed.auth_keys() {
    access.check(raw_key, true)?;
  }
  let ctx = TryCtx {
    access,
    parsed: &parsed,
    args,
  };
  match try_once(batch, &ctx).await? {
    Some((reply, _)) => Ok(reply),
    None => Ok(timeout_reply(&parsed)),
  }
}

/// Executes any of the eight blocking list or sorted-set commands without
/// holding a transaction while waiting.
///
/// Register-before-recheck ensures writes committed in the registration gap are
/// never missed, and `ticket` drops through the single unregister path on every
/// exit path (hit, timeout, unblock, error, abort, or disconnect).
pub(crate) async fn run_blocking<K: KvStore>(
  store: &K,
  call: &BlockCall<'_>,
  session: &mut Session,
  args: &[CmdArg<'_>],
  refresher: &mut impl WaitRefresh,
) -> Result<Reply> {
  let parsed = parse_blocking(call.cmd, args)?;
  for raw_key in parsed.auth_keys() {
    session.access.check(raw_key, true)?;
  }
  let mut head = session_head(session);
  let target = parsed.target();
  // Fast path: resolve immediately with zero waiter registration when data is ready.
  {
    let ctx = TryCtx {
      access: &session.access,
      parsed: &parsed,
      args,
    };
    if let Some((reply, pushed_dst)) = attempt_txn(store, head, &ctx).await? {
      if let Some(dst) = pushed_dst {
        call
          .hub
          .notify_key(&BlockScope::from_head(head), target, &dst, 1);
      }
      return Ok(reply);
    }
  }
  let deadline = match parsed.timeout() {
    BlockTimeout::Infinite => None,
    BlockTimeout::After(dur) => Some(Instant::now().checked_add(dur).ok_or(TIMEOUT_RANGE)?),
  };
  let wait_keys = parsed.wait_keys();
  let mut scope = BlockScope::from_head(head);
  let mut ticket = call
    .hub
    .register(&scope, call.client_id, target, &wait_keys)
    .map_err(map_hub_err)?;
  let mut needs_refresh = false;
  loop {
    if call.abort.check().is_err() {
      return Err(Failure::Command(CLIENT_ABORTED_ERR));
    }
    if needs_refresh
      || refresher
        .next_deadline()
        .is_some_and(|at| Instant::now() >= at)
    {
      needs_refresh = false;
      drop(ticket);
      match refresher.refresh(session).await {
        RefreshOutcome::Active => {
          head = session_head(session);
          scope = BlockScope::from_head(head);
          for raw_key in parsed.auth_keys() {
            session.access.check(raw_key, true)?;
          }
          ticket = call
            .hub
            .register(&scope, call.client_id, target, &wait_keys)
            .map_err(map_hub_err)?;
        }
        RefreshOutcome::Revoked => return Err(Failure::Command("NOAUTH Authentication required.")),
        RefreshOutcome::Close => return Err(Failure::Command(CLIENT_ABORTED_ERR)),
      }
    }
    if let Some(mode) = ticket.prepare_recheck() {
      ticket.mark_completed();
      return unblock_outcome(&parsed, mode);
    }
    let attempt = {
      let ctx = TryCtx {
        access: &session.access,
        parsed: &parsed,
        args,
      };
      attempt_txn(store, head, &ctx).await?
    };
    if let Some((reply, pushed_dst)) = attempt {
      ticket.mark_completed();
      drop(ticket);
      if let Some(dst) = pushed_dst {
        call.hub.notify_key(&scope, target, &dst, 1);
      }
      return Ok(reply);
    }
    ticket.finish_recheck_empty();
    if let Some(mode) = ticket.unblock_mode() {
      ticket.mark_completed();
      return unblock_outcome(&parsed, mode);
    }
    if ticket.is_signaled() {
      continue;
    }
    match wait_signal(&ticket, call.abort, deadline, refresher.next_deadline()).await? {
      WaitStep::Notified => continue,
      WaitStep::TimedOut => {
        if let Some(mode) = ticket.unblock_mode() {
          ticket.mark_completed();
          return unblock_outcome(&parsed, mode);
        }
        return Ok(timeout_reply(&parsed));
      }
      WaitStep::Refresh => {
        needs_refresh = true;
      }
    }
  }
}

/// Executes `CLIENT UNBLOCK <client-id> [(TIMEOUT | ERROR)]` within `head`'s scope.
pub fn run_client_unblock(
  hub: &WaiterHub,
  head: ValkeyDbHead,
  args: &[CmdArg<'_>],
) -> Result<Reply> {
  let parsed = parse_client_unblock(args)?;
  let Some(client_id) = parsed.client_id else {
    return Ok(Reply::Integer(0));
  };
  let scope = BlockScope::from_head(head);
  let unblocked = hub.unblock_client(&scope, client_id, parsed.mode);
  Ok(Reply::Integer(i64::from(unblocked)))
}

fn notify_any_target(hub: &WaiterHub, scope: &BlockScope, key: &[u8]) {
  hub.notify_key(scope, BlockTarget::List, key, usize::MAX);
  hub.notify_key(scope, BlockTarget::Zset, key, usize::MAX);
}

/// Notifies waiting clients after a mutating command commits.
///
/// Must be called strictly after `batch.finish(true).await?` succeeds.
fn notify_for_write(
  hub: &WaiterHub,
  head: ValkeyDbHead,
  id: CmdId,
  args: &[CmdArg<'_>],
  reply: &Reply,
) {
  let scope = BlockScope::from_head(head);
  match id {
    CmdId::Lpush | CmdId::Rpush => {
      if let Some(first) = args.first()
        && let Some(pushed) = args.len().checked_sub(1)
        && pushed > 0
      {
        hub.notify_key(&scope, BlockTarget::List, first.as_bytes(), pushed);
      }
    }
    CmdId::LpushX | CmdId::RpushX => {
      if let Some(first) = args.first()
        && matches!(reply, Reply::Integer(n) if *n > 0)
        && let Some(pushed) = args.len().checked_sub(1)
        && pushed > 0
      {
        hub.notify_key(&scope, BlockTarget::List, first.as_bytes(), pushed);
      }
    }
    CmdId::Linsert => {
      if let Some(first) = args.first()
        && matches!(reply, Reply::Integer(n) if *n > 0)
      {
        hub.notify_key(&scope, BlockTarget::List, first.as_bytes(), 1);
      }
    }
    CmdId::Lmove | CmdId::Rpoplpush => {
      if let Some(dst) = args.get(1)
        && !matches!(reply, Reply::NullBulk | Reply::Null)
      {
        hub.notify_key(&scope, BlockTarget::List, dst.as_bytes(), 1);
      }
    }
    CmdId::Zadd => {
      if let Some(first) = args.first() {
        let count = match reply {
          Reply::Integer(n) if *n > 0 => usize::try_from(*n).unwrap_or(1),
          Reply::Double(_) => 1,
          _ => 0,
        };
        if count > 0 {
          hub.notify_key(&scope, BlockTarget::Zset, first.as_bytes(), count);
        }
      }
    }
    CmdId::ZincrBy => {
      if let Some(first) = args.first() {
        hub.notify_key(&scope, BlockTarget::Zset, first.as_bytes(), 1);
      }
    }
    CmdId::ZrangeStore | CmdId::ZunionStore | CmdId::ZinterStore | CmdId::ZdiffStore => {
      if let Some(dst) = args.first()
        && let Reply::Integer(n) = reply
        && *n > 0
      {
        let count = usize::try_from(*n).unwrap_or(usize::MAX);
        hub.notify_key(&scope, BlockTarget::Zset, dst.as_bytes(), count);
      }
    }
    CmdId::Rename => {
      if let (Some(src), Some(dst)) = (args.first(), args.get(1))
        && src.as_bytes() != dst.as_bytes()
        && matches!(reply, Reply::Simple(status) if status == b"OK")
      {
        notify_any_target(hub, &scope, dst.as_bytes());
      }
    }
    CmdId::RenameNx | CmdId::Copy => {
      if let Some(dst) = args.get(1)
        && matches!(reply, Reply::Integer(1))
      {
        notify_any_target(hub, &scope, dst.as_bytes());
      }
    }
    CmdId::Restore => {
      if let Some(dst) = args.first()
        && matches!(reply, Reply::Simple(status) if status == b"OK")
      {
        notify_any_target(hub, &scope, dst.as_bytes());
      }
    }
    CmdId::Sort => {
      if let Reply::Integer(n) = reply
        && *n > 0
        && let Some(dst) = find_sort_store_dest(args)
      {
        let count = usize::try_from(*n).unwrap_or(usize::MAX);
        hub.notify_key(&scope, BlockTarget::List, dst, count);
      }
    }
    CmdId::Eval | CmdId::EvalSha | CmdId::Fcall => {
      hub.notify_scope(&scope);
    }
    _ => {}
  }
}

pub(crate) fn find_sort_store_dest<'a>(args: &'a [CmdArg<'_>]) -> Option<&'a [u8]> {
  let mut dest = None;
  let mut iter = args.get(1..)?.iter();
  while let Some(arg) = iter.next() {
    let tok = arg.as_bytes();
    if tok.eq_ignore_ascii_case(b"BY") || tok.eq_ignore_ascii_case(b"GET") {
      iter.next();
    } else if tok.eq_ignore_ascii_case(b"LIMIT") {
      iter.next();
      iter.next();
    } else if tok.eq_ignore_ascii_case(b"STORE") {
      dest = iter.next().map(CmdArg::as_bytes);
    }
  }
  dest
}

thread_local! {
  static WAITER_HUB: WaiterHub = WaiterHub::new(WaiterLimits::default());
}

/// Returns the worker-local blocking waiter hub shared across sessions on this core.
pub(crate) fn waiter_hub() -> WaiterHub {
  WAITER_HUB.with(Clone::clone)
}

/// Notifies waiting clients on the current worker hub after a write commits.
pub(crate) fn notify_commit(head: ValkeyDbHead, id: CmdId, args: &[CmdArg<'_>], reply: &Reply) {
  WAITER_HUB.with(|hub| notify_for_write(hub, head, id, args, reply));
}

//! Single-transaction atomic execution of queued `MULTI` commands with
//! `WATCH` and conditional `EXEC` (`IFEQ`/`IFNE`/`NX`/`XX`) verification.

use core::mem;

use anydb_base::now_ms;
use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::{KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_valkey_lua::{self as lua, ScriptReply as Reply, clean_line};
use anydb_valkey_proto::CmdArg;
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

use super::{
  EXEC_WITHOUT_MULTI_ERR, EXECABORT_ERR, TxLimits, TxState,
  parse::{ExecCond, parse_exec_conds},
  queue::QueuedItem,
};
use crate::{
  Failure, ReplySink, Result, ScanCursors, Session,
  cmd::{self, CmdId},
  meter, script, session_exec,
  storage::{
    self, Batch, OK,
    blocking::{self, BlockingCmd},
    key,
    key_scan::KeyScanCmd,
    live_string, split,
    stream_read::StreamReadCmd,
  },
  tracking::TrackingHandle,
};

/// Runtime context passed into `EXEC` execution.
pub struct ExecCtx<'a, 'b> {
  pub sink: &'a mut ReplySink<'b>,
  pub cursors: &'a mut ScanCursors,
  pub tracking: Option<&'a TrackingHandle>,
  pub abort: &'a AbortToken,
  pub cpu: &'a mut u64,
  pub limits: &'a TxLimits,
}

/// Builds the `ValkeyDbHead` for `session`.
pub(super) fn session_head(session: &Session) -> ValkeyDbHead {
  session_exec::session_head(session)
}

/// Executes `EXEC` against one atomic MVCC `Batch`.
///
/// Ownership of `tx` is moved out via `mem::take` immediately after checking
/// `in_multi` so queue and watch state are guaranteed cleared on every outcome,
/// including errors, conflicts, and future cancellation/drop.
pub async fn run_exec<K: KvStore>(
  session: &mut Session,
  tx: &mut TxState,
  store: &K,
  args: &[CmdArg<'_>],
  ctx: &mut ExecCtx<'_, '_>,
) -> Result<()> {
  if !tx.in_multi() {
    return Err(EXEC_WITHOUT_MULTI_ERR);
  }
  let taken = mem::take(tx);
  if taken.queue.is_dirty() {
    return Err(EXECABORT_ERR);
  }
  let conds = parse_exec_conds(args, ctx.limits.max_exec_conds)?;
  for cond in &conds {
    session.access.check(cond.key(), false)?;
  }
  let head = session_head(session);
  let now = now_ms();
  let mut batch = Batch::begin(store, head, now).await?;
  let outcome = execute_in_batch(session, &taken, &conds, &mut batch, ctx).await;
  match outcome {
    Ok(reply) => {
      let before = ctx.sink.out.len();
      if let Err(err) = ctx
        .sink
        .put_frame(&reply.as_frame(session.version), session.version)
      {
        ctx.sink.out.truncate(before);
        batch.finish(false).await?;
        return Err(err);
      }
      if batch.fences.is_empty() {
        if let Err(err) = batch.txn.rollback().await {
          ctx.sink.out.truncate(before);
          return Err(err.into());
        }
        if let Some(handle) = ctx.tracking
          && matches!(reply, Reply::Array(_))
        {
          session_exec::record_tx_reads(handle, head, &taken, &conds);
        }
        return Ok(());
      }
      match batch.txn.commit(&batch.fences, None).await {
        Ok(_) => {
          if let Reply::Array(ref replies) = reply {
            session_exec::post_commit_tx(head, &taken, &conds, replies, ctx.tracking);
          }
          Ok(())
        }
        Err(KvErr::KeyLocked | KvErr::Conflict | KvErr::VersionMismatch) => {
          ctx.sink.out.truncate(before);
          let null = Reply::NullArray;
          ctx
            .sink
            .put_frame(&null.as_frame(session.version), session.version)
        }
        Err(_) => {
          ctx.sink.out.truncate(before);
          Err(Failure::Storage)
        }
      }
    }
    Err(err) => {
      batch.finish(false).await?;
      Err(err)
    }
  }
}

fn queue_has_write(taken: &TxState) -> bool {
  taken.queue.iter().any(|item| match item {
    QueuedItem::Cmd { desc, .. } => desc.flags.is_write(),
    QueuedItem::Unwatch => false,
  })
}

async fn execute_in_batch<K: KvStore>(
  session: &mut Session,
  taken: &TxState,
  conds: &[ExecCond],
  batch: &mut Batch<'_, K>,
  ctx: &mut ExecCtx<'_, '_>,
) -> Result<Reply> {
  let has_write = queue_has_write(taken);
  if has_write && !acquire_guard_locks(batch, taken, conds).await? {
    return Ok(Reply::NullArray);
  }
  let watch_ts = if has_write {
    None
  } else {
    Some(batch.txn.start_ts())
  };
  if !taken
    .watches
    .verify_unchanged_at(batch.store, batch.head, watch_ts, batch.now)
    .await?
  {
    return Ok(Reply::NullArray);
  }
  if !verify_exec_conds(batch, conds, has_write).await? {
    return Ok(Reply::NullArray);
  }
  let mut replies = Vec::with_capacity(taken.queue.len());
  for item in taken.queue.iter() {
    let reply = match run_item(session, batch, item, ctx.cursors, ctx.abort, ctx.cpu).await {
      Ok(val) => val,
      Err(Failure::Command(msg)) => Reply::Error(msg.as_bytes().to_vec()),
      Err(Failure::Script(lua::Error::NoScript)) => {
        Reply::Error(b"NOSCRIPT No matching script. Please use EVAL.".to_vec())
      }
      Err(Failure::Script(err)) => {
        let line = clean_line(Failure::Script(err).to_string().as_bytes());
        Reply::Error(line)
      }
      Err(fatal) => return Err(fatal),
    };
    replies.push(reply);
  }
  Ok(Reply::Array(replies))
}

async fn acquire_guard_locks<K: KvStore>(
  batch: &mut Batch<'_, K>,
  taken: &TxState,
  conds: &[ExecCond],
) -> Result<bool> {
  if taken.watches.is_empty() && conds.is_empty() {
    return Ok(true);
  }
  let mut lock_keys: Vec<Vec<u8>> = Vec::with_capacity(taken.watches.len() + conds.len());
  taken.watches.collect_phys_keys(&mut lock_keys);
  for cond in conds {
    lock_keys.push(key(batch.head, cond.key()));
  }
  lock_keys.sort_unstable();
  lock_keys.dedup();
  let refs: Vec<&[u8]> = lock_keys.iter().map(Vec::as_slice).collect();
  // Exclusive no-wait locks prevent concurrent write-EXECs from taking shared
  // locks on the same watched key and deadlocking at commit time. Read-only
  // EXECs skip locking and run on a consistent MVCC snapshot instead.
  match batch
    .txn
    .lock_keys(&refs, LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
  {
    Ok(()) => Ok(true),
    Err(KvErr::KeyLocked | KvErr::Conflict) => Ok(false),
    Err(_) => Err(Failure::Storage),
  }
}

async fn verify_exec_conds<K: KvStore>(
  batch: &Batch<'_, K>,
  conds: &[ExecCond],
  exclusive: bool,
) -> Result<bool> {
  if conds.is_empty() {
    return Ok(true);
  }
  let mut phys_keys: Vec<Vec<u8>> = conds.iter().map(|c| key(batch.head, c.key())).collect();
  phys_keys.sort_unstable();
  phys_keys.dedup();
  let values: Vec<Option<Vec<u8>>> = if exclusive {
    // Compare latest against the txn snapshot so Exclusive lock timestamp
    // bumping in MVCC backends cannot mask a write between begin and lock.
    let exec_ts = batch.txn.start_ts();
    let mut loaded = Vec::with_capacity(phys_keys.len());
    for pk in &phys_keys {
      let latest = batch.store.get_versioned(pk, None, None).await?;
      let snap = batch.store.get_versioned(pk, Some(exec_ts), None).await?;
      if latest.as_ref().map(|v| v.version) != snap.as_ref().map(|v| v.version) {
        return Ok(false);
      }
      loaded.push(latest.map(|v| v.val));
    }
    loaded
  } else {
    let refs: Vec<&[u8]> = phys_keys.iter().map(Vec::as_slice).collect();
    batch.txn.batch_get(&refs, None).await?
  };
  type RawByKey<'a> = HashMap<&'a [u8], Option<&'a [u8]>>;
  let mut by_key: RawByKey<'_> = HashMap::with_capacity(phys_keys.len());
  for (pk, val) in phys_keys.iter().zip(values.iter()) {
    by_key.insert(pk.as_slice(), val.as_deref());
  }
  for cond in conds {
    let pk = key(batch.head, cond.key());
    let raw = by_key.get(pk.as_slice()).copied().flatten();
    if !eval_one_cond(cond, raw, batch.now)? {
      return Ok(false);
    }
  }
  Ok(true)
}

fn eval_one_cond(cond: &ExecCond, raw: Option<&[u8]>, now: u64) -> Result<bool> {
  match cond {
    ExecCond::IfEq { value, .. } => Ok(live_string(raw, now)? == Some(value.as_slice())),
    ExecCond::IfNe { value, .. } => Ok(live_string(raw, now)? != Some(value.as_slice())),
    ExecCond::Nx { .. } => Ok(!is_live(raw, now)?),
    ExecCond::Xx { .. } => is_live(raw, now),
  }
}

fn is_live(raw: Option<&[u8]>, now: u64) -> Result<bool> {
  let Some(bytes) = raw else {
    return Ok(false);
  };
  let (expiry, ..) = split(bytes)?;
  Ok(expiry == 0 || expiry > now)
}

async fn run_item<K: KvStore>(
  session: &mut Session,
  batch: &mut Batch<'_, K>,
  item: &QueuedItem,
  cursors: &mut ScanCursors,
  abort: &AbortToken,
  cpu: &mut u64,
) -> Result<Reply> {
  let QueuedItem::Cmd { desc, args } = item else {
    return Ok(Reply::status(OK));
  };
  let borrowed: Vec<CmdArg<'_>> = args
    .iter()
    .map(|a| CmdArg::Borrowed(a.as_slice()))
    .collect();
  match desc.id {
    CmdId::Ping => Ok(borrowed.first().map_or_else(
      || Reply::status(b"PONG"),
      |a| Reply::Bulk(a.as_bytes().to_vec()),
    )),
    CmdId::Select => {
      let db = borrowed
        .first()
        .ok_or(storage::SYNTAX)
        .and_then(|a| storage::number::<u64>(a.as_bytes()))?;
      if db == session.db {
        Ok(Reply::status(OK))
      } else {
        Err(Failure::Command("NOPERM database not granted"))
      }
    }
    CmdId::Info | CmdId::Role | CmdId::Time => {
      cmd::server::run(session, batch.store, desc.id, &borrowed, batch.now).await
    }
    CmdId::Command
    | CmdId::CommandCount
    | CmdId::CommandDocs
    | CmdId::CommandGetKeys
    | CmdId::CommandGetKeysAndFlags
    | CmdId::CommandHelp
    | CmdId::CommandInfo
    | CmdId::CommandList => {
      let sub_args = if desc.id == CmdId::Command {
        borrowed.as_slice()
      } else {
        borrowed.get(1..).unwrap_or(&[])
      };
      cmd::info::run(desc.id, sub_args)
    }
    CmdId::Eval
    | CmdId::EvalRo
    | CmdId::EvalSha
    | CmdId::EvalShaRo
    | CmdId::Fcall
    | CmdId::FcallRo => {
      if !session.access.script {
        return Err(Failure::Command("NOPERM script access denied"));
      }
      meter::cpu_time(script::run(session, batch, desc.id, &borrowed, abort), cpu).await
    }
    CmdId::DbSize | CmdId::Keys | CmdId::RandomKey | CmdId::Scan => {
      let scan_cmd = match desc.id {
        CmdId::DbSize => KeyScanCmd::DbSize,
        CmdId::Keys => KeyScanCmd::Keys,
        CmdId::RandomKey => KeyScanCmd::RandomKey,
        _ => KeyScanCmd::Scan,
      };
      batch
        .key_scan_cmd(&session.access, scan_cmd, &borrowed, abort, cursors)
        .await
    }
    CmdId::Xread | CmdId::XreadGroup => {
      let sr_cmd = if desc.id == CmdId::Xread {
        StreamReadCmd::Xread
      } else {
        StreamReadCmd::XreadGroup
      };
      batch
        .stream_read_script(sr_cmd, &session.access, &borrowed, session.version)
        .await
    }
    CmdId::Blmove
    | CmdId::Blmpop
    | CmdId::Blpop
    | CmdId::Brpop
    | CmdId::Brpoplpush
    | CmdId::Bzmpop
    | CmdId::Bzpopmax
    | CmdId::Bzpopmin => {
      let bcmd = match desc.id {
        CmdId::Blmove => BlockingCmd::Blmove,
        CmdId::Blmpop => BlockingCmd::Blmpop,
        CmdId::Blpop => BlockingCmd::Blpop,
        CmdId::Brpop => BlockingCmd::Brpop,
        CmdId::Brpoplpush => BlockingCmd::Brpoplpush,
        CmdId::Bzmpop => BlockingCmd::Bzmpop,
        CmdId::Bzpopmax => BlockingCmd::Bzpopmax,
        _ => BlockingCmd::Bzpopmin,
      };
      blocking::exec_blocking_in_batch(batch, &session.access, bcmd, &borrowed).await
    }
    CmdId::FlushDb
    | CmdId::ScriptExists
    | CmdId::ScriptFlush
    | CmdId::ScriptHelp
    | CmdId::ScriptKill
    | CmdId::ScriptLoad
    | CmdId::ScriptShow => Err(Failure::Command("ERR unsupported command")),
    _ => batch.run_cmd(&session.access, desc, &borrowed, abort).await,
  }
}

//! Valkey 9.2 multi-key stream reads and consumer group delivery (`XREAD`, `XREADGROUP`).
//!
//! Design highlights:
//! - Non-blocking `XREAD` performs zero KV writes and returns immediately.
//! - `XREADGROUP` updates group progress, consumer metadata, and PEL indices atomically
//!   inside a single `Batch` transaction, using an in-memory overlay so duplicate stream
//!   keys in one command never read stale snapshot state or double-register a PEL entry.
//! - Blocking reads register a [`StreamWakeup`] ticket *before* opening their snapshot,
//!   drop the transaction completely while sleeping, and re-verify access authorization
//!   and stream state on every wakeup.
//! - All paginated KV scans advance cursors with `last || 0x00` (never `after_key`).

mod codec;
mod group;
mod parse;
mod wakeup;

use core::time::Duration;
use std::time::Instant;

use anydb_base::now_ms;
use anydb_ddl::ValkeyDbHead;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, KvTxn, ScanStatus};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{CmdArg, RespVersion};
use anydb_valkey_repl::StreamId;
use codec::{
  STREAM_SUBKEY_TAG, StreamMeta, TAG_STREAM, ZERO_ID, decode_entry_reply, decode_subkey_id,
  entry_subkey, next_id,
};
use group::ReadSession;
use hio_sync::AbortToken;
use ihash::{HashSet, HashSetExt};
use parse::{StreamIdSpec, StreamReadArgs, parse_stream_read};
pub(crate) use parse::{StreamReadCmd, StreamTarget};
use wakeup::WakeResult;
pub(crate) use wakeup::{StreamWaitOutcome, StreamWakeup};

use super::{
  Batch, Failure, Result, WRONGTYPE,
  blocking::{CLIENT_UNBLOCK_ERR, UnblockMode, WAIT_QUEUE_FULL_ERR},
  instance_subkey_prefix, key, prefix_end, split,
};
use crate::{
  Access, Session,
  session_exec::{RefreshOutcome, WaitRefresh, session_head},
};

const SCAN_PAGE_SIZE: usize = 256;
const NOGROUP: Failure =
  Failure::Command("NOGROUP No such key or consumer group in XREADGROUP with GROUP option");
const TIMEOUT_RANGE: Failure = Failure::Command("ERR timeout is out of range");

/// Resolved starting selector captured at command entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ResolvedStart {
  After(StreamId),
  Max,
  Undelivered,
}

/// Accesses the worker-local stream commit wakeup hub for the current core.
pub(crate) fn stream_wakeup() -> StreamWakeup {
  StreamWakeup::new()
}

/// Shared execution context for blocking `XREAD` / `XREADGROUP`.
pub(crate) struct StreamReadExec<'a, K: KvStore> {
  pub(crate) store: &'a K,
  pub(crate) wakeup: &'a StreamWakeup,
  pub(crate) cmd: StreamReadCmd,
  pub(crate) client_id: u64,
  pub(crate) in_script: bool,
}

type StreamReplies = Vec<(Vec<u8>, Vec<Reply>)>;

/// Formats multi-stream results as a RESP2 array of `[key, entries]` pairs or a RESP3 map.
pub(super) fn format_read_reply(streams: StreamReplies, version: RespVersion) -> Reply {
  if streams.is_empty() {
    return Reply::NullArray;
  }
  match version {
    RespVersion::Resp2 => Reply::Array(
      streams
        .into_iter()
        .map(|(k, entries)| Reply::Array(vec![Reply::Bulk(k), Reply::Array(entries)]))
        .collect(),
    ),
    RespVersion::Resp3 => Reply::Map(
      streams
        .into_iter()
        .map(|(k, entries)| (Reply::Bulk(k), Reply::Array(entries)))
        .collect(),
    ),
  }
}

fn unique_stream_keys<'a>(targets: &[StreamTarget<'a>]) -> Vec<&'a [u8]> {
  let mut seen = HashSet::with_capacity(targets.len());
  let mut out = Vec::with_capacity(targets.len());
  for target in targets {
    if seen.insert(target.key) {
      out.push(target.key);
    }
  }
  out
}

fn check_stream_access(
  access: &Access,
  targets: &[StreamTarget<'_>],
  is_group: bool,
) -> Result<()> {
  for target in targets {
    access.check(target.key, is_group)?;
  }
  Ok(())
}

async fn refresh_stream_session(
  session: &mut Session,
  head: &mut ValkeyDbHead,
  refresher: &mut impl WaitRefresh,
) -> Result<bool> {
  match refresher.refresh(session).await {
    RefreshOutcome::Active => {
      *head = session_head(session);
      Ok(true)
    }
    RefreshOutcome::Revoked => Err(Failure::Command("NOAUTH Authentication required.")),
    RefreshOutcome::Close => Ok(false),
  }
}

/// Executes `XREAD` or `XREADGROUP` with commit-wakeup blocking support.
///
/// No transaction is ever held across a sleep. On wakeup or credential refresh,
/// session access is re-checked so revoked tokens or permission changes fail
/// promptly before re-opening a snapshot.
pub(crate) async fn exec_stream_read_blocking<K: KvStore>(
  ctx: &StreamReadExec<'_, K>,
  session: &mut Session,
  args: &[CmdArg<'_>],
  abort: &AbortToken,
  refresher: &mut impl WaitRefresh,
) -> Result<StreamWaitOutcome> {
  let parsed = parse_stream_read(ctx.cmd, args)?;
  check_stream_access(&session.access, &parsed.streams, parsed.is_group)?;
  let mut head = session_head(session);
  let deadline = match parsed.block_ms {
    Some(0) | None => None,
    Some(ms) => Some(
      Instant::now()
        .checked_add(Duration::from_millis(ms))
        .ok_or(TIMEOUT_RANGE)?,
    ),
  };
  let unique_keys = unique_stream_keys(&parsed.streams);
  let resolved = resolve_initial_starts(ctx, head, &parsed).await?;
  let can_block = !ctx.in_script && parsed.block_ms.is_some() && parsed.has_block_target();

  loop {
    if can_block
      && refresher
        .next_deadline()
        .is_some_and(|at| Instant::now() >= at)
      && !refresh_stream_session(session, &mut head, refresher).await?
    {
      return Ok(StreamWaitOutcome::Aborted);
    }
    let ticket = if can_block {
      Some(
        ctx
          .wakeup
          .register(head, ctx.client_id, &unique_keys)
          .map_err(|_| Failure::Command(WAIT_QUEUE_FULL_ERR))?,
      )
    } else {
      None
    };
    if abort.is_aborted() {
      return Ok(StreamWaitOutcome::Aborted);
    }
    check_stream_access(&session.access, &parsed.streams, parsed.is_group)?;
    let mut batch = Batch::begin(ctx.store, head, now_ms()).await?;
    let outcome = batch
      .stream_read_with_parsed(&parsed, &resolved, session.version)
      .await;
    match outcome {
      Ok(Some(reply)) => {
        if let Some(ticket) = &ticket {
          ticket.mark_completed();
        }
        let should_commit = parsed.is_group && !batch.fences.is_empty();
        batch.finish(should_commit).await?;
        return Ok(StreamWaitOutcome::Reply(reply));
      }
      Ok(None) => {
        batch.finish(false).await?;
        if !can_block {
          return Ok(StreamWaitOutcome::Reply(Reply::NullArray));
        }
        let Some(ticket) = ticket else {
          return Ok(StreamWaitOutcome::Reply(Reply::NullArray));
        };
        match ticket
          .wait_step(deadline, refresher.next_deadline(), abort)
          .await
        {
          WakeResult::Notified => {
            if let Some(mode) = ticket.unblock_mode() {
              return match mode {
                UnblockMode::Timeout => Ok(StreamWaitOutcome::Reply(Reply::NullArray)),
                UnblockMode::Error => Err(Failure::Command(CLIENT_UNBLOCK_ERR)),
              };
            }
            continue;
          }
          WakeResult::Refresh => {
            drop(ticket);
            if !refresh_stream_session(session, &mut head, refresher).await? {
              return Ok(StreamWaitOutcome::Aborted);
            }
          }
          WakeResult::TimedOut => return Ok(StreamWaitOutcome::Reply(Reply::NullArray)),
          WakeResult::Aborted => return Ok(StreamWaitOutcome::Aborted),
        }
      }
      Err(err) => {
        batch.finish(false).await?;
        return Err(err);
      }
    }
  }
}

async fn resolve_initial_starts<K: KvStore>(
  ctx: &StreamReadExec<'_, K>,
  head: ValkeyDbHead,
  parsed: &StreamReadArgs<'_>,
) -> Result<Vec<ResolvedStart>> {
  let needs_snapshot = parsed
    .streams
    .iter()
    .any(|t| matches!(t.id, StreamIdSpec::Latest));
  if !needs_snapshot {
    return Ok(
      parsed
        .streams
        .iter()
        .map(|t| match t.id {
          StreamIdSpec::Exact(id) => ResolvedStart::After(id),
          StreamIdSpec::Max => ResolvedStart::Max,
          StreamIdSpec::Undelivered => ResolvedStart::Undelivered,
          StreamIdSpec::Latest => ResolvedStart::After(ZERO_ID),
        })
        .collect(),
    );
  }
  let batch = Batch::begin(ctx.store, head, now_ms()).await?;
  let mut out = Vec::with_capacity(parsed.streams.len());
  let res = async {
    for target in &parsed.streams {
      let start = match target.id {
        StreamIdSpec::Exact(id) => ResolvedStart::After(id),
        StreamIdSpec::Max => ResolvedStart::Max,
        StreamIdSpec::Undelivered => ResolvedStart::Undelivered,
        StreamIdSpec::Latest => {
          let k = key(head, target.key);
          let last = batch
            .load_stream_head_sr(&k)
            .await?
            .map_or(ZERO_ID, |h| h.last_id);
          ResolvedStart::After(last)
        }
      };
      out.push(start);
    }
    Ok(out)
  }
  .await;
  batch.finish(false).await?;
  res
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Non-blocking `XREAD` / `XREADGROUP` path used from Lua `redis.call`.
  pub(crate) async fn stream_read_script(
    &mut self,
    cmd: StreamReadCmd,
    access: &Access,
    args: &[CmdArg<'_>],
    version: RespVersion,
  ) -> Result<Reply> {
    let parsed = parse_stream_read(cmd, args)?;
    for target in &parsed.streams {
      access.check(target.key, parsed.is_group)?;
    }
    let mut resolved = Vec::with_capacity(parsed.streams.len());
    for target in &parsed.streams {
      let start = match target.id {
        StreamIdSpec::Exact(id) => ResolvedStart::After(id),
        StreamIdSpec::Max => ResolvedStart::Max,
        StreamIdSpec::Undelivered => ResolvedStart::Undelivered,
        StreamIdSpec::Latest => {
          let k = key(self.head, target.key);
          let last = self
            .load_stream_head_sr(&k)
            .await?
            .map_or(ZERO_ID, |h| h.last_id);
          ResolvedStart::After(last)
        }
      };
      resolved.push(start);
    }
    Ok(
      self
        .stream_read_with_parsed(&parsed, &resolved, version)
        .await?
        .unwrap_or(Reply::NullArray),
    )
  }

  /// Executes a pre-parsed `XREAD` or `XREADGROUP` against this transaction.
  ///
  /// Returns `Ok(None)` when no stream yielded entries so blocking callers can sleep.
  pub(super) async fn stream_read_with_parsed(
    &mut self,
    parsed: &StreamReadArgs<'_>,
    resolved: &[ResolvedStart],
    version: RespVersion,
  ) -> Result<Option<Reply>> {
    if parsed.streams.len() != resolved.len() {
      return Err(Failure::Storage);
    }
    if !parsed.is_group {
      let mut out = Vec::new();
      for (target, &start) in parsed.streams.iter().zip(resolved) {
        let entries = self
          .read_plain_stream(target.key, start, parsed.count)
          .await?;
        if !entries.is_empty() {
          out.push((target.key.to_vec(), entries));
        }
      }
      if out.is_empty() {
        return Ok(None);
      }
      return Ok(Some(format_read_reply(out, version)));
    }
    let group = parsed.group.ok_or(Failure::Storage)?;
    let consumer = parsed.consumer.ok_or(Failure::Storage)?;
    let mut rs = ReadSession::new(self.now);
    let mut out = Vec::new();
    for (target, &start) in parsed.streams.iter().zip(resolved) {
      let entries = self
        .read_group_stream(
          &mut rs,
          (target.key, group, consumer),
          (start, parsed.count, parsed.noack),
        )
        .await?;
      // Explicit-ID history reads in XREADGROUP always include `[key, []]` when empty.
      if !entries.is_empty() || matches!(start, ResolvedStart::After(_)) {
        out.push((target.key.to_vec(), entries));
      }
    }
    self.flush_read_session(rs)?;
    if out.is_empty() {
      return Ok(None);
    }
    Ok(Some(format_read_reply(out, version)))
  }

  pub(super) async fn load_stream_head_sr(&self, k: &[u8]) -> Result<Option<StreamMeta>> {
    let Some(raw) = self.txn.get(k, None).await? else {
      return Ok(None);
    };
    let (expiry, tag, body) = split(&raw)?;
    if expiry != 0 && expiry <= self.now {
      return Ok(None);
    }
    if tag != TAG_STREAM {
      return Err(WRONGTYPE);
    }
    StreamMeta::decode(expiry, body).map(Some)
  }

  async fn read_plain_stream(
    &self,
    raw_key: &[u8],
    start: ResolvedStart,
    count: Option<usize>,
  ) -> Result<Vec<Reply>> {
    let k = key(self.head, raw_key);
    let Some(head) = self.load_stream_head_sr(&k).await? else {
      return Ok(Vec::new());
    };
    if head.len == 0 {
      return Ok(Vec::new());
    }
    let base = instance_subkey_prefix(&k, STREAM_SUBKEY_TAG, head.instance);
    match start {
      ResolvedStart::Max => self.read_last_entry(&base).await,
      ResolvedStart::After(after) => {
        let pairs = self.scan_after(&base, after, count, true).await?;
        pairs
          .into_iter()
          .map(|(id, body)| decode_entry_reply(id, &body))
          .collect()
      }
      ResolvedStart::Undelivered => Err(Failure::Storage),
    }
  }

  async fn read_last_entry(&self, base: &[u8]) -> Result<Vec<Reply>> {
    let end = prefix_end(base);
    let range = KeyRange::reverse(base.to_vec(), end, 1);
    let mut batch = KvBatch::new();
    self.txn.scan_into(&range, &mut batch, None).await?;
    let Some((raw_key, val)) = batch.iter().next() else {
      return Ok(Vec::new());
    };
    let id = decode_subkey_id(base, raw_key)?;
    Ok(vec![decode_entry_reply(id, val)?])
  }

  pub(super) async fn scan_after(
    &self,
    base: &[u8],
    after: StreamId,
    count: Option<usize>,
    keep_value: bool,
  ) -> Result<Vec<(StreamId, Vec<u8>)>> {
    let Some(first) = next_id(after) else {
      return Ok(Vec::new());
    };
    let mut cursor = entry_subkey(base, first);
    let end = prefix_end(base);
    let mut out = Vec::new();
    let mut batch = KvBatch::new();
    loop {
      if !end.is_empty() && cursor >= end {
        break;
      }
      let take = match count {
        Some(limit) => limit.saturating_sub(out.len()).min(SCAN_PAGE_SIZE),
        None => SCAN_PAGE_SIZE,
      };
      if take == 0 {
        break;
      }
      let status = self
        .txn
        .scan_into(
          &KeyRange::forward(cursor.clone(), end.clone(), take),
          &mut batch,
          None,
        )
        .await?;
      if batch.is_empty() {
        break;
      }
      let mut last_key = None;
      for (raw_key, val) in batch.iter() {
        let id = decode_subkey_id(base, raw_key)?;
        out.push((id, if keep_value { val.to_vec() } else { Vec::new() }));
        last_key = Some(raw_key);
      }
      if count.is_some_and(|limit| out.len() >= limit) {
        break;
      }
      match status {
        ScanStatus::Exhausted => break,
        ScanStatus::More(_) => {
          let last = last_key.ok_or(Failure::Storage)?;
          // Advance strictly using `last || 0x00` so no sibling key is skipped.
          let mut next = last.to_vec();
          next.push(0);
          if !end.is_empty() && next >= end {
            break;
          }
          cursor = next;
        }
      }
    }
    Ok(out)
  }
}

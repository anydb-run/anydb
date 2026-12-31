//! Session command execution, pipeline helpers, and post-commit hooks.

use anydb_base::{RawUsageDelta, now_ms};
use anydb_ddl::{
  VALKEY_DB_HEAD_LEN, VALKEY_META_PREFIX_LEN, VALKEY_META_TAG, VALKEY_SPACE_IDENTITY,
  VALKEY_SPACE_ROTATION, ValkeyDbHead,
};
use anydb_spi_kv::KvStore;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{
  self as proto, CmdArg, CmdArgLi, Error, Request, RequestDecoder, RespFrame, RespVersion,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;
use ihash::fnv1a64;

use crate::{
  Failure, METERING_ENABLED, Meter, OUTPUT_WATERMARK, PipelineOutcome, ReplySink, Result,
  ScanCursors, Session,
  cmd::{
    self, CmdDesc, CmdId, Entry, EntryFlags, KeyExtract, is_control_cmd, resolve as resolve_cmd,
  },
  meter, script,
  storage::{self, Batch, blocking, key, live_string},
  tracking::{CommitInvalidator, KeyScope, TrackingHandle},
  tx,
};

pub(crate) fn decode<'a>(decoder: &mut RequestDecoder<'a>) -> proto::Result<Option<CmdArgLi<'a>>> {
  match decoder.next_request() {
    Ok(Some(Request::Frame(frame))) => CmdArgLi::from_frame(&frame).map(Some),
    Ok(Some(Request::Inline(args))) => Ok(Some(CmdArgLi::from_arg_li(args))),
    Ok(None) | Err(Error::Incomplete) => Ok(None),
    Err(e) => Err(e),
  }
}

const GET_KEY_HEADER_LEN: usize = VALKEY_META_PREFIX_LEN + 8;
const GET_KEY_STACK_CAP: usize = 256;
const MAX_GET_KEY_SCRATCH: usize = 4096;

/// Resolves the cached batch timestamp or reads `now_ms()` once for the batch.
#[inline]
fn resolve_now(batch_now: &mut Option<u64>) -> u64 {
  *batch_now.get_or_insert_with(now_ms)
}

#[inline]
fn write_meta_key(dst: &mut [u8], head: ValkeyDbHead, raw: &[u8]) -> Option<()> {
  let (prefix, rest) = dst.split_at_mut_checked(VALKEY_DB_HEAD_LEN)?;
  prefix.copy_from_slice(&head.encode());
  let (tag, rest) = rest.split_first_mut()?;
  *tag = VALKEY_META_TAG;
  let (hash_slot, key_slot) = rest.split_at_mut_checked(8)?;
  hash_slot.copy_from_slice(&fnv1a64(raw).to_be_bytes());
  key_slot.get_mut(..raw.len())?.copy_from_slice(raw);
  Some(())
}

async fn load_get_value<K: KvStore>(
  store: &K,
  head: ValkeyDbHead,
  raw: &[u8],
  scratch: &mut Vec<u8>,
) -> Result<Option<Vec<u8>>> {
  let total_len = GET_KEY_HEADER_LEN
    .checked_add(raw.len())
    .ok_or(Failure::Storage)?;
  if total_len <= GET_KEY_STACK_CAP {
    let mut stack = [0_u8; GET_KEY_STACK_CAP];
    let slot = stack.get_mut(..total_len).ok_or(Failure::Storage)?;
    write_meta_key(slot, head, raw).ok_or(Failure::Storage)?;
    return Ok(store.get(slot, None, None).await?);
  }
  scratch.clear();
  scratch.reserve(total_len);
  scratch.extend_from_slice(&head.encode());
  scratch.push(VALKEY_META_TAG);
  scratch.extend_from_slice(&fnv1a64(raw).to_be_bytes());
  scratch.extend_from_slice(raw);
  let value = store.get(scratch.as_slice(), None, None).await?;
  if scratch.capacity() > MAX_GET_KEY_SCRATCH {
    *scratch = Vec::new();
  }
  Ok(value)
}

/// Builds the borrowed `GET` reply frame for one stored value.
fn get_frame(value: Option<&[u8]>, now: u64) -> Result<RespFrame<'_>> {
  Ok(RespFrame::Bulk(live_string(value, now)?))
}

/// Per-command execution I/O and connection-scoped state passed outside `Session`.
pub(crate) struct ExecIo<'a, 'b> {
  pub(crate) sink: &'a mut ReplySink<'b>,
  pub(crate) cursors: &'a mut ScanCursors,
  pub(crate) tx: &'a mut tx::TxState,
  pub(crate) tx_limits: &'a tx::TxLimits,
  pub(crate) tracking: Option<&'a TrackingHandle>,
  pub(crate) client_id: u64,
  pub(crate) abort: &'a AbortToken,
  pub(crate) usage: &'a mut RawUsageDelta,
  pub(crate) batch_now: &'a mut Option<u64>,
  pub(crate) key_scratch: &'a mut Vec<u8>,
}

/// Caller-owned buffers and cursor registry for [`Session::pipeline_with_cursors`].
pub struct PipelineCursors<'a> {
  pub out: &'a mut LocalBufMut,
  pub cursors: &'a mut ScanCursors,
  pub abort: &'a AbortToken,
}

/// Caller-owned connection state for stateful transaction and cursor pipelines.
pub struct PipelineState<'a> {
  pub cursors: &'a mut ScanCursors,
  pub tx: &'a mut tx::TxState,
  pub limits: &'a tx::TxLimits,
  pub abort: &'a AbortToken,
}

fn for_each_extracted_key<'a>(
  keys: KeyExtract,
  args: &'a [CmdArg<'_>],
  mut f: impl FnMut(&'a [u8]),
) {
  match keys {
    KeyExtract::First => {
      if let Some(first) = args.first() {
        f(first.as_bytes());
      }
    }
    KeyExtract::All { step } => {
      for arg in args.iter().step_by(step.max(1) as usize) {
        f(arg.as_bytes());
      }
    }
    KeyExtract::NumKeys {
      count_idx,
      first_key,
    } => {
      if let Some(cnt_arg) = args.get(count_idx as usize)
        && let Ok(cnt) = storage::number::<usize>(cnt_arg.as_bytes())
      {
        let start = first_key as usize;
        let end = start.saturating_add(cnt).min(args.len());
        for arg in &args[start..end] {
          f(arg.as_bytes());
        }
      }
    }
    KeyExtract::None => {}
  }
}

/// Records logical keys read by `desc` when tracking is active, or clears the
/// one-shot `CLIENT CACHING` flag for non-read commands.
pub(crate) fn record_read_tracking(
  tracking: &TrackingHandle,
  head: ValkeyDbHead,
  desc: &CmdDesc,
  args: &[CmdArg<'_>],
) {
  if !desc.flags.contains(EntryFlags::READ) || desc.flags.is_write() {
    tracking.consume_caching_flag();
    return;
  }
  if !tracking.begin_read_cmd() {
    return;
  }
  match desc.keys {
    KeyExtract::None => {}
    KeyExtract::First => {
      if let Some(first) = args.first() {
        tracking.record_read_keys(&KeyScope::from_head(head), &[first.as_bytes()]);
      }
    }
    KeyExtract::All { .. } | KeyExtract::NumKeys { .. } => {
      let mut keys = Vec::new();
      for_each_extracted_key(desc.keys, args, |k| keys.push(k));
      if !keys.is_empty() {
        tracking.record_read_keys(&KeyScope::from_head(head), &keys);
      }
    }
  }
}

/// Records mutated logical keys of one committed command into `inv`.
pub(crate) fn record_write_tracking(
  inv: &mut CommitInvalidator,
  desc: &CmdDesc,
  args: &[CmdArg<'_>],
) {
  if !inv.is_active() || !desc.flags.is_write() {
    return;
  }
  match desc.id {
    CmdId::FlushDb | CmdId::Eval | CmdId::EvalSha | CmdId::Fcall => {
      inv.record_flush_scope();
    }
    CmdId::Copy | CmdId::Rename | CmdId::RenameNx => {
      if let Some(src) = args.first()
        && desc.id != CmdId::Copy
      {
        inv.record_key(src.as_bytes());
      }
      if let Some(dst) = args.get(1) {
        inv.record_key(dst.as_bytes());
      }
    }
    CmdId::Lmove | CmdId::Rpoplpush | CmdId::Blmove | CmdId::Brpoplpush => {
      if let Some(src) = args.first() {
        inv.record_key(src.as_bytes());
      }
      if let Some(dst) = args.get(1) {
        inv.record_key(dst.as_bytes());
      }
    }
    CmdId::MsetNx => {
      for arg in args.iter().step_by(2) {
        inv.record_key(arg.as_bytes());
      }
    }
    CmdId::Sort => {
      if let Some(dst) = blocking::find_sort_store_dest(args) {
        inv.record_key(dst);
      }
    }
    CmdId::SinterStore
    | CmdId::SunionStore
    | CmdId::SdiffStore
    | CmdId::ZinterStore
    | CmdId::ZunionStore
    | CmdId::ZdiffStore
    | CmdId::ZrangeStore
    | CmdId::GeoSearchStore => {
      if let Some(dst) = args.first() {
        inv.record_key(dst.as_bytes());
      }
    }
    _ => match desc.keys {
      KeyExtract::None => inv.record_flush_scope(),
      KeyExtract::First => {
        if let Some(first) = args.first() {
          inv.record_key(first.as_bytes());
        }
      }
      KeyExtract::All { .. } | KeyExtract::NumKeys { .. } => {
        for_each_extracted_key(desc.keys, args, |k| inv.record_key(k));
      }
    },
  }
}

/// Records read keys and consumes one-shot `CLIENT CACHING` flags for all
/// queued commands of a committed or verified read-only `EXEC`.
pub(crate) fn record_tx_reads(handle: &TrackingHandle, head: ValkeyDbHead, taken: &tx::TxState) {
  for item in taken.queue.iter() {
    let tx::QueuedItem::Cmd { desc, args } = item else {
      handle.consume_caching_flag();
      continue;
    };
    let borrowed: Vec<CmdArg<'_>> = args
      .iter()
      .map(|a| CmdArg::Borrowed(a.as_slice()))
      .collect();
    record_read_tracking(handle, head, desc, &borrowed);
  }
}

/// Fires post-commit blocking wakeups, stream wakeups, and cache invalidations
/// strictly after `EXEC` commits successfully.
pub(crate) fn post_commit_tx(
  head: ValkeyDbHead,
  taken: &tx::TxState,
  replies: &[Reply],
  tracking: Option<&TrackingHandle>,
) {
  if let Some(handle) = tracking {
    record_tx_reads(handle, head, taken);
  }
  let mut invalidator = tracking.map(TrackingHandle::begin_commit);
  for (item, reply) in taken.queue.iter().zip(replies.iter()) {
    let tx::QueuedItem::Cmd { desc, args } = item else {
      continue;
    };
    if matches!(reply, Reply::Error(_)) {
      continue;
    }
    let borrowed: Vec<CmdArg<'_>> = args
      .iter()
      .map(|a| CmdArg::Borrowed(a.as_slice()))
      .collect();
    if desc.id == CmdId::Xadd
      && let Some(first) = borrowed.first()
    {
      storage::stream_read::stream_wakeup().notify_key(&key(head, first.as_bytes()));
    }
    blocking::notify_commit(head, desc.id, &borrowed, reply);
    if let Some(ref mut inv) = invalidator {
      record_write_tracking(inv, desc, &borrowed);
    }
  }
  if let Some(inv) = invalidator {
    inv.commit();
  }
}

impl Session {
  /// Executes one decoded command with connection-scoped state.
  pub(crate) async fn execute_into_with<K: KvStore>(
    &mut self,
    store: &K,
    cmd: &CmdArgLi<'_>,
    io: &mut ExecIo<'_, '_>,
  ) -> proto::Result<bool> {
    let before = io.sink.out.len();
    let failure = match self.execute(store, cmd, io).await {
      Ok(()) => None,
      Err(err) => {
        io.sink.out.truncate(before);
        Some(err)
      }
    };
    let Some(err) = failure else {
      return Ok(true);
    };
    let placed = match err {
      Failure::Oversize => false,
      Failure::Command(msg) => io.sink.put_error_frame(msg.as_bytes())?,
      Failure::Script(anydb_valkey_lua::Error::NoScript) => io
        .sink
        .put_error_frame(b"NOSCRIPT No matching script. Please use EVAL.")?,
      other => {
        let line = anydb_valkey_lua::clean_line(other.to_string().as_bytes());
        io.sink.put_error_frame(&line)?
      }
    };
    Ok(placed)
  }

  /// Consumes complete frames using caller-owned cursor and transaction state,
  /// rejecting any reply past `sink.max_output`.
  pub async fn pipeline_with_state<K: KvStore, const MANUAL: bool>(
    &mut self,
    store: &K,
    meter: &Meter<MANUAL>,
    raw: &[u8],
    sink: &mut ReplySink<'_>,
    state: &mut PipelineState<'_>,
  ) -> proto::Result<PipelineOutcome> {
    let mut decoder = RequestDecoder::new(raw);
    let mut consumed = 0;
    let start = sink.out.len();
    let now = if METERING_ENABLED { now_ms() } else { 0 };
    let mut batch_now = METERING_ENABLED.then_some(now);
    let mut key_scratch = Vec::new();
    let mut delta = RawUsageDelta::default();
    let result = async {
      while let Some(cmd) = decode(&mut decoder)? {
        if !cmd.is_empty() && is_control_cmd(cmd.name().unwrap_or_default()) {
          break;
        }
        consumed = decoder.position();
        if !cmd.is_empty() {
          let mut io = ExecIo {
            sink,
            cursors: state.cursors,
            tx: state.tx,
            tx_limits: state.limits,
            tracking: None,
            client_id: 0,
            abort: state.abort,
            usage: &mut delta,
            batch_now: &mut batch_now,
            key_scratch: &mut key_scratch,
          };
          if !self.execute_into_with(store, &cmd, &mut io).await? {
            return Ok(PipelineOutcome::Oversize);
          }
        }
        if sink.out.len() >= OUTPUT_WATERMARK || state.abort.check().is_err() {
          break;
        }
      }
      Ok(PipelineOutcome::Consumed(consumed))
    }
    .await;
    if consumed != 0 && METERING_ENABLED {
      delta.read_byte = consumed as u64;
      delta.write_byte = sink.out.len().saturating_sub(start) as u64;
      meter.record(self.org, self.resource, self.user, now, delta);
    }
    result
  }

  /// Consumes complete frames using caller-owned cursor state across calls.
  pub async fn pipeline_with_cursors<K: KvStore, const MANUAL: bool>(
    &mut self,
    store: &K,
    meter: &Meter<MANUAL>,
    raw: &[u8],
    args: &mut PipelineCursors<'_>,
  ) -> proto::Result<usize> {
    let mut sink = ReplySink {
      out: args.out,
      max_output: usize::MAX,
    };
    let mut tx_state = tx::TxState::new();
    let limits = tx::TxLimits::default();
    let mut state = PipelineState {
      cursors: args.cursors,
      tx: &mut tx_state,
      limits: &limits,
      abort: args.abort,
    };
    match self
      .pipeline_with_state(store, meter, raw, &mut sink, &mut state)
      .await?
    {
      PipelineOutcome::Consumed(used) => Ok(used),
      PipelineOutcome::Oversize => Ok(0),
    }
  }

  /// Consumes complete frames and rejects any reply past the sink limit.
  pub async fn pipeline_limited<K: KvStore, const MANUAL: bool>(
    &mut self,
    store: &K,
    meter: &Meter<MANUAL>,
    raw: &[u8],
    sink: &mut ReplySink<'_>,
    abort: &AbortToken,
  ) -> proto::Result<PipelineOutcome> {
    let mut cursors = ScanCursors::new();
    let mut tx_state = tx::TxState::new();
    let limits = tx::TxLimits::default();
    let mut state = PipelineState {
      cursors: &mut cursors,
      tx: &mut tx_state,
      limits: &limits,
      abort,
    };
    self
      .pipeline_with_state(store, meter, raw, sink, &mut state)
      .await
  }

  /// Consumes only complete frames. The caller retains a partial trailing frame.
  pub async fn pipeline<K: KvStore, const MANUAL: bool>(
    &mut self,
    store: &K,
    meter: &Meter<MANUAL>,
    raw: &[u8],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> proto::Result<usize> {
    let mut sink = ReplySink {
      out,
      max_output: usize::MAX,
    };
    match self
      .pipeline_limited(store, meter, raw, &mut sink, abort)
      .await?
    {
      PipelineOutcome::Consumed(used) => Ok(used),
      PipelineOutcome::Oversize => Ok(0),
    }
  }

  async fn execute<K: KvStore>(
    &mut self,
    store: &K,
    cmd: &CmdArgLi<'_>,
    io: &mut ExecIo<'_, '_>,
  ) -> Result<()> {
    let mut dispatch_ctx = tx::DispatchCtx {
      cmd,
      sink: io.sink,
      tracking: io.tracking,
      abort: io.abort,
      cpu: &mut io.usage.lua_cpu_ns,
      limits: io.tx_limits,
    };
    let handled = tx::dispatch(self, io.tx, store, &mut dispatch_ctx).await;
    if !matches!(handled, Ok(false)) {
      *io.batch_now = None;
    }
    if handled? {
      return Ok(());
    }
    let sink = &mut *io.sink;
    let cursors = &mut *io.cursors;
    let cpu = &mut io.usage.lua_cpu_ns;
    let abort = io.abort;
    let tracking = io.tracking;
    let batch_now = &mut *io.batch_now;
    let key_scratch = &mut *io.key_scratch;
    let args = cmd.rest();
    let sub = args.first().map(CmdArg::as_bytes);
    let resolved = resolve_cmd(
      Entry::Session,
      cmd.name().unwrap_or_default(),
      sub,
      args.len(),
    )?;
    let id = resolved.desc.id;
    let head = ValkeyDbHead::new(
      self.org,
      self.generation,
      if self.access.replica {
        VALKEY_SPACE_ROTATION
      } else {
        VALKEY_SPACE_IDENTITY
      },
      self.db,
    );
    if let Some(handle) = tracking {
      record_read_tracking(handle, head, resolved.desc, args);
    }
    let reply = match id {
      CmdId::Info | CmdId::Role | CmdId::Time => {
        let now = if id == CmdId::Info {
          resolve_now(batch_now)
        } else {
          0
        };
        let res = cmd::server::run(self, store, id, args, now).await;
        *batch_now = None;
        res?
      }
      CmdId::Command
      | CmdId::CommandCount
      | CmdId::CommandDocs
      | CmdId::CommandGetKeys
      | CmdId::CommandGetKeysAndFlags
      | CmdId::CommandHelp
      | CmdId::CommandInfo
      | CmdId::CommandList => {
        let sub_args = if id == CmdId::Command {
          args
        } else {
          &args[1..]
        };
        cmd::info::run(id, sub_args)?
      }
      CmdId::Ping => {
        let frame = match args.first() {
          Some(arg) => RespFrame::Bulk(Some(arg.as_bytes())),
          None => RespFrame::Simple(b"PONG"),
        };
        sink.put_frame(&frame, self.version)?;
        return Ok(());
      }
      CmdId::FlushDb => {
        let res = storage::flush::exec_flush_db_session(store, self, args, None, abort).await;
        *batch_now = None;
        let reply = res?;
        if let Some(handle) = tracking {
          let mut inv = handle.begin_commit();
          inv.record_flush_scope();
          inv.commit();
          handle.update_scope(KeyScope::from_head(ValkeyDbHead::new(
            self.org,
            self.generation,
            head.space,
            self.db,
          )));
        }
        reply
      }
      CmdId::Xread | CmdId::XreadGroup => {
        let sr_cmd = if id == CmdId::Xread {
          storage::stream_read::StreamReadCmd::Xread
        } else {
          storage::stream_read::StreamReadCmd::XreadGroup
        };
        let wakeup = storage::stream_read::stream_wakeup();
        let sr_ctx = storage::stream_read::StreamReadExec {
          store,
          head,
          wakeup: &wakeup,
          cmd: sr_cmd,
          version: self.version,
          in_script: false,
        };
        let access_fn = |targets: &[storage::stream_read::StreamTarget<'_>], is_group: bool| {
          for target in targets {
            self.access.check(target.key, is_group)?;
          }
          Ok(())
        };
        let res =
          storage::stream_read::exec_stream_read_blocking(&sr_ctx, access_fn, args, abort).await;
        *batch_now = None;
        match res? {
          storage::stream_read::StreamWaitOutcome::Reply(reply) => {
            if id == CmdId::XreadGroup
              && !matches!(reply, Reply::Null | Reply::NullBulk | Reply::NullArray)
              && let Some(handle) = tracking
            {
              let mut inv = handle.begin_commit();
              inv.record_flush_scope();
              inv.commit();
            }
            sink.put_frame(&reply.as_frame(self.version), self.version)?;
          }
          storage::stream_read::StreamWaitOutcome::Aborted => {
            return Err(Failure::Command("ERR connection aborted"));
          }
        }
        return Ok(());
      }
      CmdId::DbSize | CmdId::Keys | CmdId::RandomKey | CmdId::Scan => {
        let scan_cmd = match id {
          CmdId::DbSize => storage::key_scan::KeyScanCmd::DbSize,
          CmdId::Keys => storage::key_scan::KeyScanCmd::Keys,
          CmdId::RandomKey => storage::key_scan::KeyScanCmd::RandomKey,
          _ => storage::key_scan::KeyScanCmd::Scan,
        };
        let now = resolve_now(batch_now);
        let batch = Batch::begin(store, head, now).await?;
        let res = batch
          .key_scan_cmd(&self.access, scan_cmd, args, abort, cursors)
          .await;
        *batch_now = None;
        batch.finish(false).await?;
        res?
      }
      CmdId::Select => {
        if storage::number::<u64>(args[0].as_bytes())? == self.db {
          Reply::status(b"OK")
        } else {
          return Err(Failure::Command("NOPERM database not granted"));
        }
      }
      CmdId::Get => {
        let raw = args[0].as_bytes();
        self.access.check(raw, false)?;
        let value = load_get_value(store, head, raw, key_scratch).await?;
        let now = value.as_ref().map_or(0, |_| resolve_now(batch_now));
        let frame = get_frame(value.as_deref(), now)?;
        sink.put_frame(&frame, self.version)?;
        return Ok(());
      }
      CmdId::ScriptExists
      | CmdId::ScriptFlush
      | CmdId::ScriptHelp
      | CmdId::ScriptKill
      | CmdId::ScriptLoad
      | CmdId::ScriptShow => {
        if !self.access.script {
          return Err(Failure::Command("NOPERM script access denied"));
        }
        let res = script::manage(self, id, &args[1..], abort, cpu).await;
        *batch_now = None;
        res?
      }
      CmdId::FunctionDelete
      | CmdId::FunctionDump
      | CmdId::FunctionFlush
      | CmdId::FunctionHelp
      | CmdId::FunctionKill
      | CmdId::FunctionList
      | CmdId::FunctionLoad
      | CmdId::FunctionRestore
      | CmdId::FunctionStats => {
        if !self.access.script {
          return Err(Failure::Command("NOPERM script access denied"));
        }
        let res = script::manage_function(self, store, id, &args[1..], abort, cpu).await;
        *batch_now = None;
        res?
      }
      CmdId::Blmove
      | CmdId::Blmpop
      | CmdId::Blpop
      | CmdId::Brpop
      | CmdId::Brpoplpush
      | CmdId::Bzmpop
      | CmdId::Bzpopmax
      | CmdId::Bzpopmin => {
        let bcmd = match id {
          CmdId::Blmove => blocking::BlockingCmd::Blmove,
          CmdId::Blmpop => blocking::BlockingCmd::Blmpop,
          CmdId::Blpop => blocking::BlockingCmd::Blpop,
          CmdId::Brpop => blocking::BlockingCmd::Brpop,
          CmdId::Brpoplpush => blocking::BlockingCmd::Brpoplpush,
          CmdId::Bzmpop => blocking::BlockingCmd::Bzmpop,
          CmdId::Bzpopmax => blocking::BlockingCmd::Bzpopmax,
          _ => blocking::BlockingCmd::Bzpopmin,
        };
        let hub = blocking::waiter_hub();
        let client_id = if io.client_id != 0 {
          io.client_id
        } else {
          hub.next_client_id()
        };
        let call = blocking::BlockCall {
          hub: &hub,
          access: &self.access,
          head,
          client_id,
          abort,
        };
        let res = blocking::run_blocking(store, &call, bcmd, args).await;
        *batch_now = None;
        let reply = res?;
        if !matches!(reply, Reply::Null | Reply::NullBulk | Reply::NullArray)
          && let Some(handle) = tracking
        {
          let mut inv = handle.begin_commit();
          record_write_tracking(&mut inv, resolved.desc, args);
          inv.commit();
        }
        reply
      }
      CmdId::Eval
      | CmdId::EvalRo
      | CmdId::EvalSha
      | CmdId::EvalShaRo
      | CmdId::Fcall
      | CmdId::FcallRo => {
        if !self.access.script {
          return Err(Failure::Command("NOPERM script access denied"));
        }
        let now = resolve_now(batch_now);
        let mut batch = Batch::begin(store, head, now).await?;
        let result = meter::cpu_time(script::run(self, &mut batch, id, args, abort), cpu).await;
        *batch_now = None;
        let reply = finish_batch(batch, result, sink, self.version).await?;
        if let Some(handle) = tracking {
          let mut inv = handle.begin_commit();
          record_write_tracking(&mut inv, resolved.desc, args);
          inv.commit();
        }
        blocking::notify_commit(head, id, args, &reply);
        reply
      }
      _ => {
        let now = resolve_now(batch_now);
        let mut batch = Batch::begin(store, head, now).await?;
        let result = batch
          .run_cmd(&self.access, resolved.desc, args, abort)
          .await;
        let reply = finish_batch(batch, result, sink, self.version).await?;
        if id == CmdId::Xadd
          && let Some(first) = args.first()
        {
          storage::stream_read::stream_wakeup().notify_key(&key(head, first.as_bytes()));
        }
        if let Some(handle) = tracking {
          let mut inv = handle.begin_commit();
          record_write_tracking(&mut inv, resolved.desc, args);
          inv.commit();
        }
        blocking::notify_commit(head, id, args, &reply);
        reply
      }
    };
    sink.put_frame(&reply.as_frame(self.version), self.version)?;
    Ok(())
  }
}

async fn finish_batch<K: KvStore>(
  batch: Batch<'_, K>,
  result: Result<Reply>,
  sink: &ReplySink<'_>,
  version: RespVersion,
) -> Result<Reply> {
  if let Ok(reply) = &result
    && let Err(err) = sink.check_frame(&reply.as_frame(version), version)
  {
    batch.finish(false).await?;
    return Err(err);
  }
  batch.finish(result.is_ok()).await?;
  result
}

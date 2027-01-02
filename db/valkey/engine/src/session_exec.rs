//! Session command execution, pipeline helpers, and post-commit hooks.

#[path = "session_exec_fast.rs"]
mod fast;
#[path = "session_exec_track.rs"]
mod track;

use core::{future::Future, result::Result as CoreResult};
use std::time::Instant;

use anydb_base::{RawUsageDelta, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, ValkeyDbHead};
use anydb_spi_kv::KvStore;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{
  self as proto, CmdArg, CmdArgLi, CmdLimit, Error, RequestCursor, RequestDecoder, RespFrame,
  RespVersion, put_ok,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;
pub(crate) use track::{
  post_commit_tx, record_read_tracking, record_tx_reads, record_write_tracking,
};

use crate::{
  Failure, METERING_ENABLED, Meter, OUTPUT_WATERMARK, PipelineOutcome, ReplySink, Result,
  ScanCursors, Session,
  cmd::{
    CmdId, ConnClass, ResolveErr, ResolvedCmd, WireRoute, info, resolve_wire,
    server::{self, record_command},
  },
  meter, script,
  storage::{
    self, Batch, blocking, flush,
    key_scan::KeyScanCmd,
    notify_post_commit,
    stream_read::{self, StreamReadCmd, StreamReadExec, StreamWaitOutcome},
  },
  tracking::{KeyScope, TrackingHandle},
  tx,
};

pub(crate) fn decode<'a>(
  decoder: &mut RequestDecoder<'a>,
  cursor: &mut RequestCursor,
  out: &mut CmdArgLi<'a>,
) -> proto::Result<bool> {
  decode_limited(decoder, cursor, out, CmdLimit::DEFAULT)
}

pub(crate) fn decode_limited<'a>(
  decoder: &mut RequestDecoder<'a>,
  cursor: &mut RequestCursor,
  out: &mut CmdArgLi<'a>,
  limit: CmdLimit,
) -> proto::Result<bool> {
  match decoder.next_cmd_into_limited(cursor, out, limit) {
    Ok(done) => Ok(done),
    Err(Error::Incomplete) => Ok(false),
    Err(e) => Err(e),
  }
}

/// Resolves the cached batch timestamp or reads `now_ms()` once for the batch.
#[inline]
pub(super) fn resolve_now(batch_now: &mut Option<u64>) -> u64 {
  *batch_now.get_or_insert_with(now_ms)
}

/// Builds the physical `ValkeyDbHead` for `session`.
pub(crate) fn session_head(session: &Session) -> ValkeyDbHead {
  ValkeyDbHead::new(
    session.org,
    session.generation,
    if session.access.replica {
      VALKEY_SPACE_ROTATION
    } else {
      VALKEY_SPACE_IDENTITY
    },
    session.db,
  )
}

/// Outcome of refreshing live session credentials during a blocking wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RefreshOutcome {
  /// Session remains authenticated (possibly with updated access or generation).
  Active,
  /// Credentials were revoked; terminate the wait with `-NOAUTH`.
  Revoked,
  /// Connection must close immediately (e.g. replica reader lease lost).
  Close,
}

/// Hook invoked by blocking commands when a wait spans a credential refresh period.
pub(crate) trait WaitRefresh {
  fn next_deadline(&self) -> Option<Instant>;
  fn refresh(&mut self, session: &mut Session) -> impl Future<Output = RefreshOutcome>;
}

/// No-op refresher used by non-wire batch execution paths.
pub(crate) struct NoRefresh;

impl WaitRefresh for NoRefresh {
  fn next_deadline(&self) -> Option<Instant> {
    None
  }

  async fn refresh(&mut self, _session: &mut Session) -> RefreshOutcome {
    RefreshOutcome::Active
  }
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

impl Session {
  /// Executes one decoded command with connection-scoped state and pre-resolved routing.
  #[inline(never)]
  pub(crate) async fn execute_into_with<K: KvStore>(
    &mut self,
    store: &K,
    cmd: &CmdArgLi<'_>,
    pre_resolved: CoreResult<ResolvedCmd, ResolveErr>,
    io: &mut ExecIo<'_, '_>,
    refresher: &mut impl WaitRefresh,
  ) -> proto::Result<bool> {
    record_command();
    let before = io.sink.out.len();
    let failure = match self.execute(store, cmd, pre_resolved, io, refresher).await {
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
    let mut cursor = RequestCursor::new();
    let mut cmd = CmdArgLi::new();
    let mut consumed = 0;
    let start = sink.out.len();
    let now = if METERING_ENABLED { now_ms() } else { 0 };
    let mut batch_now = METERING_ENABLED.then_some(now);
    let mut key_scratch = Vec::new();
    let mut delta = RawUsageDelta::default();
    let result = async {
      while decode(&mut decoder, &mut cursor, &mut cmd)? {
        let pre_resolved = if cmd.is_empty() {
          None
        } else {
          let args = cmd.rest();
          let sub = args.first().map(CmdArg::as_bytes);
          match resolve_wire(cmd.name().unwrap_or_default(), sub, args.len()) {
            WireRoute::Conn(ConnClass::Auth | ConnClass::Hello) => break,
            WireRoute::Conn(_) => Some(Err(ResolveErr::Unsupported)),
            WireRoute::Session(res) => Some(res),
          }
        };
        consumed = decoder.position();
        if let Some(pre_resolved) = pre_resolved {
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
          if !self
            .execute_into_with(store, &cmd, pre_resolved, &mut io, &mut NoRefresh)
            .await?
          {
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
    pre_resolved: CoreResult<ResolvedCmd, ResolveErr>,
    io: &mut ExecIo<'_, '_>,
    refresher: &mut impl WaitRefresh,
  ) -> Result<()> {
    let is_tx_cmd = matches!(
      &pre_resolved,
      Ok(resolved) if tx::TxCmd::from_cmd_id(resolved.desc.id).is_some()
    );
    if io.tx.in_multi() || is_tx_cmd {
      let mut dispatch_ctx = tx::DispatchCtx {
        cmd,
        pre_resolved,
        sink: io.sink,
        cursors: io.cursors,
        tracking: io.tracking,
        abort: io.abort,
        cpu: &mut io.usage.lua_cpu_ns,
        limits: io.tx_limits,
      };
      let handled = hio::cold_pin(|| tx::dispatch(self, io.tx, store, &mut dispatch_ctx)).await;
      if !matches!(handled, Ok(false)) {
        *io.batch_now = None;
      }
      if handled? {
        return Ok(());
      }
    }
    let args = cmd.rest();
    let resolved = pre_resolved?;
    let id = resolved.desc.id;
    let head = session_head(self);
    if matches!(
      fast::try_execute(self, store, id, args, head, io).await?,
      fast::FastOutcome::Done
    ) {
      if let Some(handle) = io.tracking {
        record_read_tracking(handle, head, resolved.desc, args);
      }
      return Ok(());
    }
    let sink = &mut *io.sink;
    let cursors = &mut *io.cursors;
    let cpu = &mut io.usage.lua_cpu_ns;
    let abort = io.abort;
    let tracking = io.tracking;
    let batch_now = &mut *io.batch_now;
    let reply = match id {
      CmdId::Info | CmdId::Role | CmdId::Time => {
        let now = if id == CmdId::Info {
          resolve_now(batch_now)
        } else {
          0
        };
        let res = hio::cold_pin(|| server::run(self, store, id, args, now)).await;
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
        info::run(id, sub_args)?
      }
      CmdId::Ping => {
        let frame = match args.first() {
          Some(arg) => RespFrame::Bulk(Some(arg.as_bytes())),
          None => RespFrame::Simple(b"PONG"),
        };
        sink.put_frame(&frame, self.version)?;
        if let Some(handle) = tracking {
          record_read_tracking(handle, head, resolved.desc, args);
        }
        return Ok(());
      }
      CmdId::FlushDb => {
        let res =
          hio::cold_pin(|| flush::exec_flush_db_session(store, self, args, None, abort)).await;
        *batch_now = None;
        let reply = res?;
        if let Some(handle) = tracking {
          let mut inv = handle.begin_commit();
          inv.record_flush_scope();
          inv.commit();
          handle.update_scope(KeyScope::from_head(head));
        }
        reply
      }
      CmdId::Xread | CmdId::XreadGroup => {
        let sr_cmd = if id == CmdId::Xread {
          StreamReadCmd::Xread
        } else {
          StreamReadCmd::XreadGroup
        };
        let wakeup = stream_read::stream_wakeup();
        let sr_ctx = StreamReadExec {
          store,
          wakeup: &wakeup,
          cmd: sr_cmd,
          client_id: io.client_id,
          in_script: false,
        };
        let res = hio::cold_pin(|| {
          stream_read::exec_stream_read_blocking(&sr_ctx, self, args, abort, refresher)
        })
        .await;
        *batch_now = None;
        match res? {
          StreamWaitOutcome::Reply(reply) => {
            if id == CmdId::XreadGroup
              && !matches!(reply, Reply::Null | Reply::NullBulk | Reply::NullArray)
              && let Some(handle) = tracking
            {
              let mut inv = handle.begin_commit();
              inv.record_flush_scope();
              inv.commit();
            }
            sink.put_frame(&reply.as_frame(self.version), self.version)?;
            if let Some(handle) = tracking {
              record_read_tracking(handle, head, resolved.desc, args);
            }
          }
          StreamWaitOutcome::Aborted => {
            return Err(Failure::Command("ERR connection aborted"));
          }
        }
        return Ok(());
      }
      CmdId::DbSize | CmdId::Keys | CmdId::RandomKey | CmdId::Scan => {
        let scan_cmd = match id {
          CmdId::DbSize => KeyScanCmd::DbSize,
          CmdId::Keys => KeyScanCmd::Keys,
          CmdId::RandomKey => KeyScanCmd::RandomKey,
          _ => KeyScanCmd::Scan,
        };
        let now = resolve_now(batch_now);
        let batch = Batch::begin(store, head, now).await?;
        let res =
          hio::cold_pin(|| batch.key_scan_cmd(&self.access, scan_cmd, args, abort, cursors)).await;
        *batch_now = None;
        batch.finish(false).await?;
        res?
      }
      CmdId::Select => {
        if storage::number::<u64>(args[0].as_bytes())? != self.db {
          return Err(Failure::Command("NOPERM database not granted"));
        }
        if !sink.fits(5) {
          return Err(Failure::Oversize);
        }
        put_ok(sink.out)?;
        if let Some(handle) = tracking {
          record_read_tracking(handle, head, resolved.desc, args);
        }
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
        if resolved.desc.flags.is_write() {
          script::require_script_write(&self.access)?;
        }
        let res = hio::cold_pin(|| script::manage(self, id, &args[1..], abort, cpu)).await;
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
        if resolved.desc.flags.is_write() {
          script::require_script_write(&self.access)?;
        }
        let res =
          hio::cold_pin(|| script::manage_function(self, store, id, &args[1..], abort, cpu)).await;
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
          cmd: bcmd,
          client_id,
          abort,
        };
        let res =
          hio::cold_pin(|| blocking::run_blocking(store, &call, self, args, refresher)).await;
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
      _ => {
        let is_script = matches!(
          id,
          CmdId::Eval
            | CmdId::EvalRo
            | CmdId::EvalSha
            | CmdId::EvalShaRo
            | CmdId::Fcall
            | CmdId::FcallRo
        );
        if is_script && !self.access.script {
          return Err(Failure::Command("NOPERM script access denied"));
        }
        let now = resolve_now(batch_now);
        let mut batch = Batch::begin(store, head, now).await?;
        let result = if is_script {
          let out =
            hio::cold_pin(|| meter::cpu_time(script::run(self, &mut batch, id, args, abort), cpu))
              .await;
          *batch_now = None;
          out
        } else {
          hio::cold_pin(|| batch.run_cmd(&self.access, resolved.desc, args, abort)).await
        };
        let reply = finish_batch(batch, result, sink, self.version).await?;
        if let Some(handle) = tracking {
          record_read_tracking(handle, head, resolved.desc, args);
          let mut inv = handle.begin_commit();
          record_write_tracking(&mut inv, resolved.desc, args);
          inv.commit();
        }
        notify_post_commit(head, id, args, &reply);
        return Ok(());
      }
    };
    sink.put_frame(&reply.as_frame(self.version), self.version)?;
    if let Some(handle) = tracking {
      record_read_tracking(handle, head, resolved.desc, args);
    }
    Ok(())
  }
}

async fn finish_batch<K: KvStore>(
  batch: Batch<'_, K>,
  result: Result<Reply>,
  sink: &mut ReplySink<'_>,
  version: RespVersion,
) -> Result<Reply> {
  let before = sink.out.len();
  if let Ok(reply) = &result
    && let Err(err) = sink.put_frame(&reply.as_frame(version), version)
  {
    sink.out.truncate(before);
    batch.finish(false).await?;
    return Err(err);
  }
  if let Err(err) = batch.finish(result.is_ok()).await {
    sink.out.truncate(before);
    return Err(err);
  }
  result
}

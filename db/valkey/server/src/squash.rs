//! Bounded pipeline squasher and single-round-trip read batching.
//!
//! One socket read can deliver many complete RESP frames. The active loop
//! executes those frames back to back into the same reply buffer and flushes
//! the whole batch with one write, which is the Dragonfly-style squashing this
//! module bounds. The frame count is capped at compile time, so a peer that
//! pipelines without reading its replies cannot make the loop buffer an
//! unbounded amount of work before flushing.
//!
//! The batch start is also the clock reading shared by every statement budget
//! of the batch; the loop samples the monotonic clock once per batch instead of
//! once per command. On top of the byte-level squash, [`CoreReadBatcher`]
//! absorbs a leading run of `GET key` frames and [`PipelineBatchExecutor`]
//! projects the whole run through one [`anydb_valkey_store::ValkeyStore::mget`],
//! so a pipelined read stream costs one storage round trip instead of one per
//! frame. Absorption stops at the first frame that is not a plain two-argument
//! `GET`, and the executor re-checks that shape before it projects a frame, so
//! a mixed pipeline never answers a write command with read semantics: the
//! frame falls back to the per-command dispatcher with identical semantics,
//! including `WRONGTYPE` for a non-string key.

use std::time::Instant;

use anydb_base::{GuardedError, guarded};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{CmdArg, CmdArgLi};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;

use crate::{
  acl::{Deny, DenyReason},
  cmd_table::{CmdId, RouteKind, resolve},
  command_acl::put_deny_reply,
  command_store::{store_conflict, store_err},
  error::Result,
  reply::ReplySink,
  server::ValkeyServer,
  session::ValkeySession,
  wire::ValkeyWire,
};

/// Largest number of pipelined frames one batch executes before flushing.
///
/// The cap is a compile-time bound rather than a runtime configuration: the
/// reply buffer and the per-frame bookkeeping are sized from it, and a larger
/// value only delays the write of an already-encoded reply.
pub(crate) const SQUASH_FRAME_MAX: usize = 64;

/// One bounded pipeline batch of the active connection loop.
#[derive(Debug)]
pub(crate) struct MultiCommandSquasher {
  /// Monotonic reading taken once at the batch boundary.
  started: Instant,
  /// Frames already admitted to this batch.
  frame_cnt: usize,
}

impl MultiCommandSquasher {
  /// Opens one batch that started at `started`.
  #[inline]
  pub(crate) const fn new(started: Instant) -> Self {
    Self {
      started,
      frame_cnt: 0,
    }
  }

  /// Monotonic start shared by every statement budget of the batch.
  #[inline]
  pub(crate) const fn started(&self) -> Instant {
    self.started
  }

  /// Admits one frame to this batch.
  #[inline]
  pub(crate) fn begin_frame(&mut self) {
    self.frame_cnt = self.frame_cnt.saturating_add(1);
  }

  /// Whether one more buffered frame fits before the batch must flush.
  #[inline]
  pub(crate) fn has_room(&self) -> bool {
    self.frame_cnt < SQUASH_FRAME_MAX
  }
}

/// Absorbed pure-`GET` pipeline run.
///
/// The batcher claims the leading run with one O(1) route probe per frame and
/// pulls the frames straight off the wire buffer, so absorption costs no
/// storage access. Frames the executor rejects stay queued here and the caller
/// replays them through the normal dispatcher.
#[derive(Debug, Default)]
pub(crate) struct CoreReadBatcher {
  /// Absorbed frames in wire order.
  pub(crate) frame_li: Vec<Vec<Vec<u8>>>,
}

impl CoreReadBatcher {
  /// Builds an empty batch.
  #[inline]
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Whether the leading frame claims a single-round-trip `GET` run.
  ///
  /// The claim mirrors every session gate the dispatcher would apply, so a
  /// frame absorbed here always answers like a standalone `GET`.
  pub(crate) fn claims(session: &ValkeySession, arg_li: &[Vec<u8>]) -> bool {
    if session.in_multi || session.subscribed || session.identity.is_none() {
      return false;
    }
    // The reserved system tenant owns no data keyspace; the dispatcher path
    // rejects it with `ZeroTenant`, so the fast path never claims it.
    if session.tenant_id().get() == 0 {
      return false;
    }
    is_get_frame(arg_li)
  }

  /// Absorbs the leading frame plus every following buffered `GET` frame.
  ///
  /// The caller has already counted the leading frame against the squash
  /// budget, so only frames pulled off the wire here consume it and the reply
  /// window stays bounded by [`SQUASH_FRAME_MAX`] regardless of the run.
  ///
  /// # Errors
  ///
  /// Returns a malformed-frame failure from the wire decoder.
  pub(crate) fn absorb(
    &mut self,
    wire: &mut ValkeyWire,
    first: Vec<Vec<u8>>,
    squash: &mut MultiCommandSquasher,
  ) -> Result<()> {
    let mut frame = first;
    loop {
      let is_get = is_get_frame(&frame);
      self.frame_li.push(frame);
      if !is_get || !squash.has_room() {
        break;
      }
      let mut next = Vec::new();
      match wire.take_buffered_command_into(&mut next) {
        Ok(true) => {
          squash.begin_frame();
          frame = next;
        }
        Ok(false) => break,
        Err(err) => return Err(err),
      }
    }
    Ok(())
  }

  /// Frames the executor did not reply to, in wire order.
  pub(crate) fn take_rest(&mut self, replied: usize) -> Vec<Vec<Vec<u8>>> {
    let rest = self.frame_li.split_off(replied.min(self.frame_li.len()));
    self.frame_li.clear();
    rest
  }
}

/// Whether one frame is a plain two-argument `GET key`.
fn is_get_frame(arg_li: &[Vec<u8>]) -> bool {
  arg_li.len() == 2
    && resolve(&arg_li[0]).is_some_and(|route| matches!(route.kind, RouteKind::Data(CmdId::Get)))
}

/// One denied frame and the object text its ACL LOG entry names.
struct DenyAt {
  /// Frame index that ended the run.
  at: usize,
  /// Policy verdict of that frame.
  deny: Deny,
  /// Object recorded in `ACL LOG`.
  object: Vec<u8>,
}

/// Batch reply outcome of one read run.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BatchOutcome {
  /// Leading frames answered in wire order; the rest replay per frame.
  pub(crate) replied: usize,
}

/// Stored-read pipeline executor over one absorbed `GET` run.
pub(crate) struct PipelineBatchExecutor;

impl PipelineBatchExecutor {
  /// Projects one absorbed run through one store snapshot.
  ///
  /// Every answered frame keeps the standalone-`GET` contract: the unified ACL
  /// gate, the key access stamps, the monitor stream and the `WRONGTYPE`
  /// semantics via a point-read fallback for `None` slots. A storage failure or
  /// a conflict of the whole run rolls every staged reply back, so the caller
  /// replays the frames through the normal dispatcher, which owns the retry
  /// and abort semantics.
  ///
  /// # Errors
  ///
  /// Returns a fatal reply-encoding failure.
  pub(crate) async fn exec<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static>(
    server: &ValkeyServer<B, W, P>,
    session: &mut ValkeySession,
    batch: &mut CoreReadBatcher,
    out: &mut LocalBufMut,
    batch_started: Instant,
    abort: &AbortToken,
  ) -> Result<BatchOutcome> {
    let run_mark = out.len();
    let tenant_id = session.tenant_id();
    let db_id = session.db_id;
    let backend = &server.backend;
    let rollback_all = |out: &mut LocalBufMut| out.truncate(run_mark);
    // One binding per run replaces the per-command map resolution.
    if backend.ensure_db(tenant_id, db_id, false).await.is_err() {
      rollback_all(out);
      return Ok(BatchOutcome { replied: 0 });
    }
    let Ok(store) = backend.open(tenant_id, db_id) else {
      rollback_all(out);
      return Ok(BatchOutcome { replied: 0 });
    };
    let budget = session.statement_budget(batch_started);
    // The screening pass mirrors `check_invocation` and never crosses the run's
    // two boundaries: the first frame the fast path cannot answer as a plain
    // `GET` is the batch tail and stays unreplied here, and the first ACL
    // denial ends the run with its reply written after the allowed prefix.
    let mut key_li: Vec<Vec<u8>> = Vec::with_capacity(batch.frame_li.len());
    let mut deny_at: Option<DenyAt> = None;
    let mut stop_at: Option<usize> = None;
    for (idx, frame) in batch.frame_li.iter().enumerate() {
      if !is_get_frame(frame) {
        // A non-`GET` terminator keeps its own semantics only through the
        // dispatcher replay, so no screening verdict is recorded for it.
        stop_at = Some(idx);
        break;
      }
      let name = frame[0].as_slice();
      let view: Vec<CmdArg<'_>> = frame
        .iter()
        .map(|raw| CmdArg::Borrowed(raw.as_slice()))
        .collect();
      let Some(deny) = session.policy.check(name, None, &view, db_id.get()) else {
        key_li.push(frame[1].clone());
        continue;
      };
      // Mirror `deny_object`: a command or zero-argument database denial names
      // the full command, any other denial names the failing argument.
      let object = if deny.reason == DenyReason::Command
        || (deny.reason == DenyReason::Db && deny.arg_idx == 0)
      {
        name.to_vec()
      } else {
        frame
          .get(deny.arg_idx)
          .map_or_else(|| name.to_vec(), |raw| raw.clone())
      };
      deny_at = Some(DenyAt {
        at: idx,
        deny,
        object,
      });
      break;
    }
    let allowed = deny_at
      .as_ref()
      .map(|hit| hit.at)
      .or(stop_at)
      .unwrap_or(batch.frame_li.len());
    if allowed == 0 {
      // A denial of the leading frame answers at once and counts the frame as
      // replied, so the dispatcher never denies it a second time. A boundary
      // on the leading frame is unreachable through `claims`; a caller that
      // ever produced one gets the zero-width run back and its per-frame
      // replay answers every frame exactly once in wire order.
      let Some(hit) = deny_at else {
        return Ok(BatchOutcome { replied: 0 });
      };
      server.acl_log_record_with(session, hit.deny.reason, "toplevel", &hit.object);
      put_deny_reply(out, &batch.frame_li[hit.at][0], hit.deny.reason)?;
      return Ok(BatchOutcome { replied: 1 });
    }
    key_li.truncate(allowed);
    // The access stamps and the monitor stream cover exactly the allowed
    // prefix, matching the order the dispatcher applies them in.
    for frame in &batch.frame_li[..allowed] {
      let name = frame[0].as_slice();
      let view: Vec<CmdArg<'_>> = frame
        .iter()
        .map(|raw| CmdArg::Borrowed(raw.as_slice()))
        .collect();
      let list = CmdArgLi::from_arg_li(view);
      server.monitor_feed(session, list.arg_li());
      server.touch_command_keys(session, name, &list);
    }
    let mut sink = ReplySink::wire(out, session.version);
    let run_mark = sink.mark();
    let result = guarded(store.mget(&key_li), budget, abort).await;
    let val_li = match result {
      Ok(val_li) => val_li,
      Err(_) => {
        // A rolled-back run replays through the dispatcher, which owns the
        // conflict retry, the statement timeout wording and the abort path.
        sink.rollback(run_mark);
        drop(sink);
        rollback_all(out);
        return Ok(BatchOutcome { replied: 0 });
      }
    };
    let mut replied = 0_usize;
    for (idx, val) in val_li.into_iter().enumerate() {
      let frame_mark = sink.mark();
      match val {
        Some(raw) => sink.bulk(Some(&raw))?,
        None => {
          // `mget` reads a missing and a wrong-typed key as `None`; the
          // standalone `GET` contract distinguishes them, so a `None` slot
          // falls back to the exact point read.
          match guarded(store.get(&key_li[idx]), budget, abort).await {
            Ok(Some(raw)) => sink.bulk(Some(&raw))?,
            Ok(None) => sink.bulk(None)?,
            Err(GuardedError::Inner(err)) => {
              if store_conflict(&err) {
                // The dispatcher replay owns the conflict retry.
                sink.rollback(run_mark);
                drop(sink);
                rollback_all(out);
                return Ok(BatchOutcome { replied: 0 });
              }
              store_err(&mut sink, err)?;
            }
            Err(_) => {
              sink.rollback(frame_mark);
              sink.error_body(b"ERR statement timeout")?;
            }
          }
        }
      }
      replied = idx + 1;
    }
    sink.end()?;
    if let Some(hit) = deny_at {
      // The denial reply lands after the allowed prefix, exactly where the
      // dispatcher would have written it, and the ACL LOG records it once.
      // Counting the denied frame as replied keeps it out of the replay, so
      // the dispatcher never denies it a second time.
      drop(sink);
      server.acl_log_record_with(session, hit.deny.reason, "toplevel", &hit.object);
      put_deny_reply(out, &batch.frame_li[hit.at][0], hit.deny.reason)?;
      replied = allowed + 1;
    }
    Ok(BatchOutcome { replied })
  }
}

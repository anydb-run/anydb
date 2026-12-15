//! Execution of data and Lua commands with epoch-fence and conflict retries.

use std::rc::Rc;

use anydb_base::{Error as BaseError, GuardedError, TimeoutBudget, cpu, guarded, guarded_wait};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{put_err_msg, put_reply_frame};
use anydb_valkey_store::{Error as StoreError, WriteCommitLog, track_write_commit};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;

use crate::{
  command::{DB_EPOCH_RETRY, Parsed, SessionControl},
  command_list::is_blocking_cmd,
  command_store::{
    CMD_CONFLICT_RETRY, DataCmdReq, conflict_backoff, conflict_retryable, exec_data_cmd,
    is_read_only_cmd,
  },
  error::{Error, Result},
  reply::ReplySink,
  server::ValkeyServer,
  session::ValkeySession,
  store_ctx::StoreCtx,
};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves every command outside the core connection and introspection set.
  pub(crate) async fn cmd_other(
    &self,
    session: &mut ValkeySession,
    parsed: Parsed<'_>,
    raw_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let Parsed { name, .. } = parsed;
    // The unified ACL check of `dispatch_command` already evaluated the database,
    // command, key and channel dimensions of this invocation.
    let backend = &self.backend;
    // Borrow the decoded request arguments instead of copying them.
    let arg_li = raw_li.get(1..).unwrap_or(&[]);
    // One write predicate covers every family, including `JSON.*` and `FT.*`
    // commands whose category table does not mark them as writes. A write
    // records the identity map row of a non-zero database so `FLUSHALL` can
    // discover it without scanning the user keyspace; a read leaves an empty
    // database at zero cost.
    let is_write = !is_read_only_cmd(name, arg_li);
    // The reserved system tenant owns no data keyspace; a pre-login command is
    // rejected by the store with `ZeroTenant` exactly like before.
    if session.tenant_id().get() != 0 {
      backend
        .ensure_db(session.tenant_id(), session.db_id, is_write)
        .await?;
    }
    if let Some(reply) = Box::pin(self.exec_lua_cmd(session, name, arg_li, abort)).await {
      put_reply_frame(out, &reply.as_frame(), session.version)?;
      return Ok(SessionControl::Continue);
    }
    let budget = session.statement_budget(session.batch_now());
    // A blocking command owns its explicit timeout, so the statement budget
    // must not cancel it early; only the kill token can interrupt the wait.
    let run_budget = if is_blocking_cmd(name, arg_li) {
      TimeoutBudget::empty()
    } else {
      budget
    };
    let ctx = StoreCtx::new(
      &backend.core,
      session.tenant_id(),
      session.db_id,
      &session.policy,
      &self.watch,
    );
    let mut epoch_attempt = 0_u32;
    let mut conflict_attempt = 0_u32;
    let write_log = is_write.then(WriteCommitLog::new);
    let handled = loop {
      if let Err(err) = cpu::checkpoint() {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(SessionControl::Continue);
      }
      if let Some(log) = &write_log {
        log.clear();
      }
      let mut sink = ReplySink::wire(out, session.version);
      let mark = sink.mark();
      let req = DataCmdReq {
        name,
        arg_li,
        budget: run_budget,
        abort,
      };
      let result = if let Some(log) = &write_log {
        guarded(
          track_write_commit(
            Rc::clone(log),
            exec_data_cmd(&ctx, backend.gc_pd(), req, &mut sink),
          ),
          run_budget,
          abort,
        )
        .await
      } else {
        guarded(
          exec_data_cmd(&ctx, backend.gc_pd(), req, &mut sink),
          run_budget,
          abort,
        )
        .await
      };
      match result {
        Ok(handled) => {
          if !is_write && let Err(err) = cpu::checkpoint() {
            sink.rollback(mark);
            drop(sink);
            put_err_msg(out, err.to_string().as_bytes())?;
            break true;
          }
          drop(sink);
          break handled;
        }
        Err(GuardedError::Inner(
          Error::Base(BaseError::CpuLimit) | Error::Store(StoreError::Base(BaseError::CpuLimit)),
        )) => {
          sink.rollback(mark);
          drop(sink);
          put_err_msg(out, BaseError::CpuLimit.to_string().as_bytes())?;
          break true;
        }
        Err(GuardedError::Inner(Error::Store(StoreError::DbEpochMismatch)))
          if epoch_attempt < DB_EPOCH_RETRY =>
        {
          // A rotation won the race after this command resolved its map row.
          // The rejected write is all-or-nothing, so the reply is rolled back
          // and the whole command re-runs against the refreshed binding.
          sink.rollback(mark);
          drop(sink);
          ctx.take_logical();
          // Refresh the source binding and any explicit destination database
          // so a cross-database command never retries against a stale target.
          ctx.refresh_epoch(is_write).await?;
          epoch_attempt = epoch_attempt.saturating_add(1);
        }
        Err(GuardedError::Inner(Error::Base(BaseError::Timeout(_)))) => {
          sink.rollback(mark);
          sink.error_body(b"ERR statement timeout")?;
          drop(sink);
          break true;
        }
        Err(GuardedError::Inner(err))
          if conflict_retryable(&err) && conflict_attempt < CMD_CONFLICT_RETRY =>
        {
          // Nothing was committed, so the reply already staged is discarded
          // and the whole command runs again with a fresh store snapshot.
          sink.rollback(mark);
          ctx.take_logical();
          conflict_attempt = conflict_attempt.saturating_add(1);
          // The backoff must not outlive the statement budget or a cancel
          // signal, otherwise a stalled retry loop ignores both.
          match guarded_wait(conflict_backoff(conflict_attempt), run_budget, abort).await {
            Ok(()) => drop(sink),
            Err(GuardedError::Aborted) => return Err(Error::Base(BaseError::Canceled)),
            Err(GuardedError::Expired(_)) => {
              sink.error_body(b"ERR statement timeout")?;
              drop(sink);
              break true;
            }
            Err(GuardedError::Inner(never)) => match never {},
          }
        }
        Err(GuardedError::Inner(err)) => return Err(err),
        Err(GuardedError::Aborted) => return Err(Error::Base(BaseError::Canceled)),
        Err(GuardedError::Expired(_)) => {
          sink.rollback(mark);
          sink.error_body(b"ERR statement timeout")?;
          drop(sink);
          break true;
        }
      }
    };
    session.add_logical_byte(ctx.take_logical());
    if let Some(log) = &write_log {
      session.record_write_li(&log.take());
    }
    if !handled {
      put_err_msg(out, b"unknown command")?;
    }
    Ok(SessionControl::Continue)
  }
}

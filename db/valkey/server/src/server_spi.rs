//! Driver hook, protocol state machine, idle inline fast path, and cancel wiring.

use core::{cell::RefCell, mem::take, result::Result as CoreResult, time::Duration};
use std::{collections::VecDeque, rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, TenantId, Tso};
use anydb_engine_spi::{
  ConnLease, EngineAuthSpi, HandshakeOutcome, InlineOutcome, ProtocolServerSpi, RawConn,
  ResumedConn, RunOutcome,
};
use anydb_kv::{GcPd, KvClient, TiKvClient};
use anydb_net::{CoreCfg, CoreHook};
use anydb_usage::UsageSender;
use anydb_valkey_proto::{CmdArgLi, Request, RequestDecoder, put_pong};
use hio::{
  Either, select,
  sync::{AbortSource, AbortToken},
  time::timeout,
  r#trait::RemoteWake,
};
use hio_buf::LocalBufMut;
use ihash::HashMap;

use crate::{
  auth::ValkeyAuthPlane,
  command::SessionControl,
  idle::{ValkeyConn, ValkeyIdle},
  server::{CANCEL_SECRET_BYTE, CancelMap, ValkeyServer},
  session_registry::await_either_abort,
  squash::{CoreReadBatcher, MultiCommandSquasher, PipelineBatchExecutor},
  wire::{MAX_INLINE_LINE, ValkeyWire, stream_from_idle},
};

/// Driver hook that releases the connection slot of a parked socket.
pub struct ValkeyHook<B: KvClient + 'static = TiKvClient> {
  /// Shared per-core login resolver.
  pub(crate) auth: Rc<ValkeyAuthPlane<B>>,
  /// Reserved connection slot of every live driver identifier.
  pub(crate) guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
  /// Cancel secret of every live driver identifier.
  pub(crate) cancel: Rc<RefCell<CancelMap>>,
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static>
  CoreHook<ValkeyServer<B, W, P>> for ValkeyHook<B>
{
  fn conn_started(&self, id: u64, conn: &mut ValkeyConn) {
    conn.id = id;
    conn.session.driver_id = id;
    self.cancel.borrow_mut().insert(id, conn.session.token);
    if let Some(lease) = conn.lease.take() {
      self.guard.borrow_mut().insert(id, lease);
    }
  }

  async fn conn_closed(&self, id: u64) {
    self.cancel.borrow_mut().remove(&id);
    let lease = self.guard.borrow_mut().remove(&id);
    if let Some(lease) = lease {
      let _ = self.auth.release_conn_lease(lease).await;
    }
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Re-synchronizes and revalidates the ACL of one parked session.
  ///
  /// Returns the watermark to install on the rebuilt session, or `None` when
  /// the parked policy is still current.
  async fn revalidate_idle_acl(
    &self,
    idle: &ValkeyIdle,
  ) -> CoreResult<Option<(TenantId, Tso)>, BaseError> {
    let Some(identity) = idle.identity.as_deref() else {
      return Ok(None);
    };
    let tenant_id = identity.tenant_id;
    // A credential-only ACL write leaves the compiled policy intact but still
    // revokes the parked session's login, so a newer per-user commit rejects
    // the resume instead of silently reusing the old credentials.
    if self
      .acl_user_change_tso(tenant_id, identity.role_name.as_str())
      .is_some_and(|tso| !idle.acl_watermark_covers(tenant_id, tso))
    {
      return Err(BaseError::Auth);
    }
    let synced_gen = self
      .acl_sync
      .borrow()
      .synced_gen
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    // A feed reconnect may have skipped rows. Until this core reloads the
    // tenant, no parked session may resume. Once another session or a fresh
    // login performs that reload, the per-tenant baseline TSO keeps every
    // session parked below the resync snapshot rejected, including a second
    // session of the same tenant and a credential-only change.
    let resync_tso = self
      .acl_sync
      .borrow()
      .resync_tso
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    if synced_gen < self.acl_sync.borrow().resync_gen
      || (resync_tso != 0 && !idle.acl_watermark_covers(tenant_id, resync_tso))
    {
      return Err(BaseError::Auth);
    }
    let stale = self.acl_sync.borrow().dirty.contains(&tenant_id)
      || self
        .acl_change_tso(tenant_id)
        .is_some_and(|tso| !idle.acl_watermark_covers(tenant_id, tso));
    if !stale {
      return Ok(None);
    }
    let tenant_name = identity.tenant_name.as_str();
    let role_name = identity.role_name.as_str();
    let snapshot_tso = self
      .sync_acl_if_dirty(tenant_id, tenant_name, true)
      .await
      .map_err(BaseError::from)?;
    let record = self
      .auth()
      .get_user(tenant_name, role_name)
      .map_err(BaseError::from)?;
    let Some(record) = record else {
      return Err(BaseError::Auth);
    };
    if !record.enabled {
      return Err(BaseError::Auth);
    }
    let policy = self.auth().effective_policy(tenant_name, &record);
    if policy != *idle.policy {
      return Err(BaseError::Auth);
    }
    // The rebuilt session must cover both the newest commit observed by this
    // core and the snapshot the refresh actually scanned, so the later of the
    // two always wins.
    let tso = self
      .acl_change_tso(tenant_id)
      .unwrap_or(0)
      .max(snapshot_tso.map_or(0, Tso::get));
    Ok(Some((tenant_id, Tso::new(tso))))
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ProtocolServerSpi
  for ValkeyServer<B, W, P>
{
  type Conn = ValkeyConn;
  type Idle = ValkeyIdle;

  async fn handshake(
    &self,
    raw: RawConn,
    abort: AbortToken,
  ) -> CoreResult<HandshakeOutcome<Self::Conn>, BaseError> {
    self
      .login(raw, abort)
      .await
      .map(HandshakeOutcome::Conn)
      .map_err(BaseError::from)
  }

  async fn run_active(
    &self,
    conn: Self::Conn,
    abort: AbortToken,
    idle_park_delay: Duration,
  ) -> RunOutcome<Self::Idle> {
    let mut conn = conn;
    let kill_src = AbortSource::new();
    let kill_tok = kill_src.token();
    self.active.register(&conn.session, kill_src);
    let mut handled = false;
    loop {
      if abort.is_aborted() || kill_tok.is_aborted() {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      // The flush is unconditional because the connection that drained the
      // mesh inbox may have unsubscribed between the wake and this boundary;
      // its drain still has to deliver to every local subscriber.
      if !self.flush_push(&mut conn).await {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      let clean = conn.is_clean_idle();
      if handled && clean && idle_park_delay.is_zero() {
        return self.park_conn(conn, abort);
      }
      let ready = if handled && clean {
        // A targeted `CLIENT KILL` must interrupt a parked read immediately,
        // instead of waiting for the idle delay to expire or for one more
        // command to arrive before `kill_tok` is checked again.
        match select(
          await_either_abort(&abort, &kill_tok),
          timeout(idle_park_delay, conn.wire.wait_readable()),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(Ok(result)) => result,
          Either::Right(Err(_)) if conn.wire.is_clean_idle() => {
            return self.park_conn(conn, abort);
          }
          // A partial frame is already buffered, so the read below must run to
          // completion instead of being raced against a push or a timeout.
          Either::Right(Err(_)) => Ok(()),
        }
      } else if conn.session.subscribed || conn.session.monitor.is_some() {
        // A subscribed or monitoring connection is never a clean idle one, so
        // a push has to interrupt the read instead of waiting for the next
        // command, otherwise the frame would sit in the outbox forever.
        let wake = self.await_outbound(&conn.session);
        match select(
          await_either_abort(&abort, &kill_tok),
          select(conn.wire.wait_readable(), wake),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(Either::Left(result)) => result,
          Either::Right(Either::Right(())) => continue,
        }
      } else {
        match select(
          await_either_abort(&abort, &kill_tok),
          conn.wire.wait_readable(),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(result) => result,
        }
      };
      let Ok(()) = ready else {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      };
      // The readiness wait consumed nothing, so this read runs outside any
      // `select` and can never be dropped with a partially received frame.
      let read = conn.wire.read_command_into(&mut conn.arg_buf).await;
      let Ok(true) = read else {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      };
      handled = true;
      conn.out.clear();
      let mut control;
      let mut request_byte = 0_u64;
      // One absorbed `GET` run shares one storage round trip and one reply
      // window; frames the fast path drops replay through the normal path.
      let mut pending: VecDeque<Vec<Vec<u8>>> = VecDeque::new();
      // One bounded batch shares a single monotonic reading. Every statement
      // budget of the batch reuses it, and the batch flushes one reply buffer
      // with one zero-copy write.
      let mut squash = MultiCommandSquasher::new(Instant::now());
      conn.session.begin_batch(squash.started());
      loop {
        squash.begin_frame();
        // The slow-log threshold is the one semantic use that still needs the
        // duration of an individual command.
        let started = Instant::now();
        // A replay queue must never share a run with frames still sitting in
        // the wire buffer: those frames were pipelined after the queued ones,
        // so absorbing them here would answer them ahead of the queue. With a
        // non-empty queue every frame replays through the dispatcher, which
        // keeps the reply stream in wire order.
        if pending.is_empty()
          // A fused read has no per-command interruption boundary.
          && self.usage.is_none()
          && self.group_ms(&conn.session).is_none()
          && CoreReadBatcher::claims(&conn.session, &conn.arg_buf)
          && squash.has_room()
        {
          let mut batcher = CoreReadBatcher::new();
          let first = take(&mut conn.arg_buf);
          if batcher.absorb(&mut conn.wire, first, &mut squash).is_err() {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          // `CLIENT KILL` and listener shutdown both interrupt an in-flight
          // batch, so a long storage round trip stops at once instead of
          // running to completion before the next loop check.
          let run = select(
            await_either_abort(&abort, &kill_tok),
            PipelineBatchExecutor::exec(
              self,
              &mut conn.session,
              &mut batcher,
              &mut conn.out,
              squash.started(),
              &kill_tok,
            ),
          )
          .await;
          let outcome = match run {
            Either::Left(()) => {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
            Either::Right(Ok(outcome)) => outcome,
            Either::Right(Err(_)) => {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
          };
          let run_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
          let per_frame_us = if outcome.replied == 0 {
            0
          } else {
            run_us / u64::try_from(outcome.replied).unwrap_or(1)
          };
          for frame in &batcher.frame_li[..outcome.replied] {
            request_byte = frame.iter().fold(request_byte, |acc, arg| {
              acc.saturating_add(u64::try_from(arg.len()).unwrap_or(u64::MAX))
            });
            self.record_command(&conn.session, frame, per_frame_us);
          }
          for frame in batcher.take_rest(outcome.replied) {
            pending.push_back(frame);
          }
          self.active.sync(&conn.session);
          control = SessionControl::Continue;
          // `absorb` took the leading frame out of `arg_buf`, so every frame
          // the run left unanswered sits in `pending` and the loop below
          // replays them one by one in wire order.
        } else {
          control = match self
            .execute_until(
              &mut conn.session,
              &conn.arg_buf,
              &mut conn.out,
              &kill_tok,
              await_either_abort(&abort, &kill_tok),
            )
            .await
          {
            Ok(control) => control,
            Err(_) => {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
          };
          request_byte = conn.arg_buf.iter().fold(request_byte, |acc, arg| {
            acc.saturating_add(u64::try_from(arg.len()).unwrap_or(u64::MAX))
          });
          let elapsed_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
          self.record_command(&conn.session, &conn.arg_buf, elapsed_us);
          self.active.sync(&conn.session);
        }
        if let Some(lease) = conn.session.lease.take() {
          if conn.id != 0 {
            self.guard.borrow_mut().insert(conn.id, lease);
          } else {
            conn.lease = Some(lease);
          }
        }
        if control != SessionControl::Continue || abort.is_aborted() || kill_tok.is_aborted() {
          break;
        }
        // A peer that pipelines faster than it reads must not keep one batch
        // alive forever; the remaining buffered frames are served by the next
        // batch after this reply buffer has been flushed. Replay frames still
        // owe their answers inside this very batch, so the budget break fires
        // only once the queue has drained; a replayed frame re-enters the loop
        // with the budget exhausted and answers through the dispatcher.
        if !squash.has_room() && pending.is_empty() {
          break;
        }
        if let Some(frame) = pending.pop_front() {
          conn.arg_buf = frame;
          continue;
        }
        match conn.wire.take_buffered_command_into(&mut conn.arg_buf) {
          Ok(true) => {}
          Ok(false) => break,
          Err(_) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
        }
      }
      let write = conn.wire.write_reply(&mut conn.out).await;
      let reply_byte = conn.wire.take_tx_byte();
      conn
        .session
        .add_usage(request_byte.saturating_add(reply_byte), 0, 0, 0);
      if write.is_err() || control == SessionControl::Close {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      if control == SessionControl::Replica {
        // A replica transport ends with the socket; returning the outcome here
        // keeps the driver's close path identical for every terminal state.
        let _result = self.serve_replica(&mut conn, &abort, &kill_tok).await;
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      }
      conn.session.buffered_byte = conn.wire.buffered_byte();
      conn.session.partial_frame = conn.session.buffered_byte > 0;
    }
  }

  async fn resume(
    &self,
    idle: ResumedConn<Self::Idle>,
    abort: AbortToken,
  ) -> CoreResult<Self::Conn, BaseError> {
    if abort.is_aborted() {
      return Err(BaseError::Canceled);
    }
    let ResumedConn {
      io,
      tls,
      session,
      rx_prefix,
      ..
    } = idle;
    let peer = session.peer;
    // A parked session may predate a local or CDC ACL commit. Re-sync the
    // tenant documents and revalidate the authenticated user before the socket
    // returns to the active loop; a deleted or disabled user and a changed
    // policy close the connection instead of resuming with stale privileges.
    let refreshed_wm = self.revalidate_idle_acl(&session).await?;
    let mut session = session.rebuild_session()?;
    if let Some((tenant_id, tso)) = refreshed_wm {
      session.acl_sync.watermark = Some((tenant_id, tso));
    }
    session.usage_sink = self.usage.as_ref().map(UsageSender::sink);
    Ok(ValkeyConn {
      wire: ValkeyWire::with_prefix(stream_from_idle(io, tls), peer, &rx_prefix),
      session,
      arg_buf: Vec::new(),
      out: LocalBufMut::new(),
      lease: None,
      id: 0,
    })
  }

  fn try_inline_idle(
    &self,
    slot: &mut Self::Idle,
    rx_buf: &[u8],
    tx_buf: &mut Vec<u8>,
  ) -> InlineOutcome {
    let Some(identity) = slot.identity.as_deref() else {
      return InlineOutcome::Unpark;
    };
    if self.usage.is_some()
      || self
        .cpu_policy
        .limit(identity.tenant_id, identity.role_id)
        .is_some()
    {
      return InlineOutcome::Unpark;
    }
    // A dirty tenant or an ACL commit newer than the parked scan forces the
    // full resume path, where the policy is re-synced and revalidated before
    // the socket can serve even an inline `PING`.
    let tenant_id = identity.tenant_id;
    let synced_gen = self
      .acl_sync
      .borrow()
      .synced_gen
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    let resync_tso = self
      .acl_sync
      .borrow()
      .resync_tso
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    if synced_gen < self.acl_sync.borrow().resync_gen
      || (resync_tso != 0 && !slot.acl_watermark_covers(tenant_id, resync_tso))
      || self.acl_sync.borrow().dirty.contains(&tenant_id)
      || self
        .acl_change_tso(tenant_id)
        .is_some_and(|tso| !slot.acl_watermark_covers(tenant_id, tso))
      // Even a zero-argument `PING` must not answer from a slot whose user
      // commit is newer than its scan watermark; the resume path rejects the
      // stale credentials instead of keeping the socket parked.
      || self
        .acl_user_change_tso(tenant_id, identity.role_name.as_str())
        .is_some_and(|tso| !slot.acl_watermark_covers(tenant_id, tso))
    {
      return InlineOutcome::Unpark;
    }
    let mut decoder = RequestDecoder::new(rx_buf);
    let request = match decoder.next_request() {
      Ok(Some(request)) => request,
      Ok(None) | Err(_) => return InlineOutcome::Unpark,
    };
    let consumed = decoder.position();
    if consumed > MAX_INLINE_LINE && matches!(&request, Request::Inline(_)) {
      return InlineOutcome::Close;
    }
    let arg_li = match request {
      Request::Frame(frame) => match CmdArgLi::from_frame(&frame) {
        Ok(list) => list
          .arg_li()
          .iter()
          .map(|arg| arg.as_bytes().to_vec())
          .collect::<Vec<_>>(),
        Err(_) => return InlineOutcome::Unpark,
      },
      Request::Inline(arg_li) => arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect(),
    };
    let Some(name) = arg_li.first() else {
      return InlineOutcome::Unpark;
    };
    if !name.eq_ignore_ascii_case(b"PING")
      || arg_li.len() != 1
      || !slot.policy.allows_command(b"PING")
    {
      // A message argument or a denied PING must reach the normal handler so
      // the echo and the ACL verdict stay identical to the active path.
      return InlineOutcome::Unpark;
    }
    let mut out = LocalBufMut::new();
    if put_pong(&mut out).is_err() {
      return InlineOutcome::Close;
    }
    tx_buf.extend_from_slice(out.as_slice());
    InlineOutcome::Handled { consumed }
  }

  fn handle_cancel(&self, id: u64, secret: &[u8]) -> bool {
    let Some(expected) = self.cancel.borrow().get(&id).copied() else {
      return false;
    };
    secret_match(secret, &expected)
  }
}

/// Constant-time match of one cancel secret.
fn secret_match(raw: &[u8], expected: &[u8; CANCEL_SECRET_BYTE]) -> bool {
  raw.len() == expected.len()
    && raw
      .iter()
      .zip(expected)
      .fold(0_u8, |acc, (a, b)| acc | (a ^ b))
      == 0
}

/// Network tunables a Valkey core listener starts with.
#[must_use]
pub fn core_cfg() -> CoreCfg {
  CoreCfg::default()
}

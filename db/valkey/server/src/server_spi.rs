//! Driver hook, protocol state machine, idle inline fast path, and cancel wiring.

use core::{cell::RefCell, result::Result as CoreResult, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, TenantId, Tso};
use anydb_engine_spi::{
  ConnLease, EngineAuthSpi, HandshakeOutcome, InlineOutcome, ProtocolServerSpi, RawConn,
  ResumedConn, RunOutcome,
};
use anydb_kv::{KvClient, TiKvClient};
use anydb_net::{CoreCfg, CoreHook};
use anydb_usage::UsageSender;
use anydb_valkey_proto::{CmdArgList, Request, RequestDecoder, put_pong};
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
  squash::MultiCommandSquasher,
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

impl<B: KvClient + 'static, W: RemoteWake> CoreHook<ValkeyServer<B, W>> for ValkeyHook<B> {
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

  fn shutdown_started(&self) {}

  async fn shutdown_idle(&self, _conn: ResumedConn<ValkeyIdle>) {}

  async fn idle_timeout(&self, _conn: ResumedConn<ValkeyIdle>) {}

  fn shutdown_abort(&self) {}
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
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
      .acl_synced_gen
      .borrow()
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    // A feed reconnect may have skipped rows. Until this core reloads the
    // tenant, no parked session may resume. Once another session or a fresh
    // login performs that reload, the per-tenant baseline TSO keeps every
    // session parked below the resync snapshot rejected, including a second
    // session of the same tenant and a credential-only change.
    let resync_tso = self
      .acl_resync_tso
      .borrow()
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    if synced_gen < self.acl_resync_gen.get()
      || (resync_tso != 0 && !idle.acl_watermark_covers(tenant_id, resync_tso))
    {
      return Err(BaseError::Auth);
    }
    let stale = self.acl_dirty.borrow().contains(&tenant_id)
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

impl<B: KvClient + 'static, W: RemoteWake> ProtocolServerSpi for ValkeyServer<B, W> {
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
      let read = if handled && clean {
        // A targeted `CLIENT KILL` must interrupt a parked read immediately,
        // instead of waiting for the idle delay to expire or for one more
        // command to arrive before `kill_tok` is checked again.
        match select(
          await_either_abort(&abort, &kill_tok),
          timeout(idle_park_delay, conn.wire.read_command()),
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
          Either::Right(Err(_)) => match select(
            await_either_abort(&abort, &kill_tok),
            conn.wire.read_command(),
          )
          .await
          {
            Either::Left(()) => {
              self.close_conn(conn).await;
              return RunOutcome::Closed;
            }
            Either::Right(result) => result,
          },
        }
      } else if conn.session.subscribed || conn.session.monitor.is_some() {
        // A subscribed or monitoring connection is never a clean idle one, so
        // a push has to interrupt the read instead of waiting for the next
        // command, otherwise the frame would sit in the outbox forever.
        let wake = self.await_outbound(&conn.session);
        match select(
          await_either_abort(&abort, &kill_tok),
          select(conn.wire.read_command(), wake),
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
          conn.wire.read_command(),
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
      let Ok(Some(arg_li)) = read else {
        self.close_conn(conn).await;
        return RunOutcome::Closed;
      };
      handled = true;
      conn.out.clear();
      let mut arg_li = arg_li;
      let mut control;
      let mut request_byte = 0_u64;
      let mut cpu_total = 0_u64;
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
        // `CLIENT KILL` and listener shutdown both interrupt an in-flight
        // command, so a long storage round trip or Lua script stops at once
        // instead of running to completion before the next loop check.
        control = match select(
          await_either_abort(&abort, &kill_tok),
          self.execute(&mut conn.session, &arg_li, &mut conn.out, &kill_tok),
        )
        .await
        {
          Either::Left(()) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
          Either::Right(Ok(control)) => control,
          Either::Right(Err(_)) => {
            self.close_conn(conn).await;
            return RunOutcome::Closed;
          }
        };
        request_byte = arg_li.iter().fold(request_byte, |acc, arg| {
          acc.saturating_add(u64::try_from(arg.len()).unwrap_or(u64::MAX))
        });
        let cpu_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        cpu_total = cpu_total.saturating_add(cpu_us);
        self.record_command(&conn.session, &arg_li, cpu_us);
        self.active.sync(&conn.session);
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
        // batch after this reply buffer has been flushed.
        if !squash.has_room() {
          break;
        }
        match conn.wire.take_buffered_command() {
          Ok(Some(next)) => arg_li = next,
          Ok(None) => break,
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
        .add_usage(request_byte.saturating_add(reply_byte), 0, 0, cpu_total);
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
      session: Box::new(session),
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
    // A dirty tenant or an ACL commit newer than the parked scan forces the
    // full resume path, where the policy is re-synced and revalidated before
    // the socket can serve even an inline `PING`.
    let tenant_id = identity.tenant_id;
    let synced_gen = self
      .acl_synced_gen
      .borrow()
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    let resync_tso = self
      .acl_resync_tso
      .borrow()
      .get(&tenant_id)
      .copied()
      .unwrap_or(0);
    if synced_gen < self.acl_resync_gen.get()
      || (resync_tso != 0 && !slot.acl_watermark_covers(tenant_id, resync_tso))
      || self.acl_dirty.borrow().contains(&tenant_id)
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
      Request::Frame(frame) => match CmdArgList::from_frame(&frame) {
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

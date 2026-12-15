//! Replication commands: `REPLICAOF`, `SLAVEOF`, `ROLE`, `INFO` and the
//! outbound `REPLCONF`/`PSYNC`/`SYNC` handshake.
//!
//! Each tenant owns one inbound upstream link, so a command issued by one
//! tenant never observes or replaces the replication state of another.
//! `REPLICAOF` dials the primary before it acknowledges, then hands the socket
//! to [`replicaof_run`]; `REPLICAOF NO ONE` aborts that task and keeps the last
//! durable checkpoint so a later link can resume partially. The outbound half
//! serves real `PSYNC2` replicas from a bounded per-scope backlog fed by the
//! CDC tap.

mod plane;

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{DatabaseId, Error as BaseError, TenantId, Tso};
use anydb_kv::KvClient;
use anydb_valkey_proto::{
  CmdArgLi, DEFAULT_PORT, put_array_len, put_bulk, put_err_msg, put_integer, put_ok,
};
use anydb_valkey_queue::{QueueCfg, ValkeyQueue};
use anydb_valkey_repl::{
  DEFAULT_RDB_CHUNK_BYTES, Error as ReplError, RdbVersion, RdbWriter, ReplIdentity, ReplReply,
  ReplScope, ReplSession, ReplicaCfg, ReplicaState, SNAPSHOT_PAGE_CNT, SnapshotBarrier,
  StoreSnapshotCursor, ValkeyStoreApply, is_repl_id, replica_connect, replicaof_run,
};
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyStore, View};
use hio::{
  Either, select, spawn_local,
  sync::{AbortSource, AbortToken, Notify},
  time::{sleep, timeout},
  r#trait::RemoteWake,
};
use hio_buf::LocalBufMut;
use itoa::Buffer as ItoaBuffer;
pub(crate) use plane::{
  REPL_PROTOCOL_ERR, REPLICA_DIAL_ERR, REPLICA_DIAL_WAIT, RESOLVE_WAIT, ReplPlane, Upstream,
  UpstreamApply, ZERO_REPL_ID,
};

use crate::{
  command::SessionControl,
  error::{Error, Result},
  idle::ValkeyConn,
  login_reply::clamp_i64,
  pubsub_hub::{MeshEvent, ReplProg},
  repl_parse::{bytes_len, repl_error, replica_ack_offset, replica_host, replica_port},
  server::ValkeyServer,
  session::{ReplAttach, ReplLink, ValkeySession},
  wire::ValkeyWire,
};

/// Store scope and watermark of one streamed snapshot.
struct SnapshotScope {
  tenant_id: TenantId,
  db_id: DatabaseId,
  snapshot_ts: u64,
}

/// Destination of one snapshot body pass.
///
/// The non-EOF transfer walks the pinned snapshot twice through this one
/// driver: a counting pass discards every encoded chunk after measuring it and
/// a streaming pass writes the same chunks to the wire, so the whole database
/// never resides in one buffer.
enum SnapshotSink<'a> {
  /// Measures the encoded bytes and drops every chunk.
  Count,
  /// Writes every chunk straight to the replica wire.
  Send(&'a mut ValkeyWire),
}

impl SnapshotSink<'_> {
  /// Drains one writer buffer into this sink and returns its byte length.
  async fn take_chunk(&mut self, writer: &mut RdbWriter) -> Result<u64> {
    match self {
      Self::Count => {
        let len = writer.len() as u64;
        drop(writer.take_chunk());
        Ok(len)
      }
      Self::Send(wire) => {
        let chunk = writer.take_chunk();
        let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        wire.write_raw(chunk).await?;
        Ok(len)
      }
    }
  }
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Broadcasts this core's per-scope replica summary to every linked core.
  ///
  /// The summary feeds the `WAIT` projection gate and the cross-core replica
  /// count of every sibling, so a `WAIT` issued anywhere counts every replica
  /// of the node instead of only the ones of the issuing core. Every
  /// attachment travels with its own acknowledged offset, so a sibling whose
  /// `WAIT` offset sits below one replica but above another never counts the
  /// laggard.
  pub(crate) fn broadcast_repl_scope(&self, tenant_id: TenantId, db_id: DatabaseId) {
    let scope = ReplScope::new(tenant_id, db_id);
    let plane = self.outbound.borrow();
    let ack_offset_li: Vec<u64> = plane
      .replica_li(scope)
      .iter()
      .map(|replica| replica.ack_offset)
      .collect();
    let ack_ts_li = plane.replica_ack_ts_li(scope);
    let resolved_ts = plane.resolved_ts(scope).unwrap_or(0);
    drop(plane);
    let _ = self.broadcast_repl_progress(
      (tenant_id.get(), db_id.get()),
      ack_offset_li,
      ack_ts_li,
      resolved_ts,
    );
  }

  /// Serves `REPLICAOF <host> <port>`, `REPLICAOF NO ONE` and `SLAVEOF`.
  pub(crate) async fn cmd_replicaof(
    &self,
    session: &ValkeySession,
    list: &CmdArgLi<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let tenant_id = session.tenant_id();
    let arg_li = list.rest();
    if arg_li.len() == 2
      && arg_li[0].as_bytes().eq_ignore_ascii_case(b"NO")
      && arg_li[1].as_bytes().eq_ignore_ascii_case(b"ONE")
    {
      self.repl.borrow_mut().clear(tenant_id);
      put_ok(out)?;
      return Ok(SessionControl::Continue);
    }
    let [host_arg, port_arg] = arg_li else {
      put_err_msg(out, b"syntax error")?;
      return Ok(SessionControl::Continue);
    };
    let Some(host) = replica_host(host_arg) else {
      put_err_msg(out, b"invalid master host")?;
      return Ok(SessionControl::Continue);
    };
    let Some(port) = replica_port(port_arg) else {
      put_err_msg(out, b"invalid master port")?;
      return Ok(SessionControl::Continue);
    };
    // A new upstream replaces the previous link of this tenant, so its task
    // must stop before the fresh one can own the shared checkpoint.
    self.repl.borrow_mut().clear(tenant_id);
    let checkpoint = self.repl.borrow().checkpoint(tenant_id);
    let mut cfg = ReplicaCfg::new(host.as_str(), port, DEFAULT_PORT);
    if let Some(pos) = checkpoint {
      cfg = cfg.with_checkpoint(pos);
    }
    let source = Rc::new(AbortSource::new());
    let token = source.token();
    let Ok(Ok(stream)) = timeout(REPLICA_DIAL_WAIT, replica_connect(&cfg, &token)).await else {
      put_err_msg(out, REPLICA_DIAL_ERR)?;
      return Ok(SessionControl::Continue);
    };
    let (store, queue) = self
      .replica_engine_pair(session.tenant_id(), session.db_id)
      .await?;
    let start = checkpoint.unwrap_or_default();
    let apply = match ValkeyStoreApply::new(store, queue, start) {
      Ok(apply) => apply,
      Err(_) => {
        put_err_msg(out, b"replica link could not be started")?;
        return Ok(SessionControl::Continue);
      }
    };
    let state = Rc::new(Cell::new(ReplicaState::Ping));
    let offset = Rc::new(Cell::new(start.offset));
    let repl_id = Rc::new(Cell::new(start.repl_id));
    let task_state = Rc::clone(&state);
    let worker = UpstreamApply {
      inner: apply,
      state: Rc::clone(&state),
      offset: Rc::clone(&offset),
      repl_id: Rc::clone(&repl_id),
    };
    let task_token = token.clone();
    spawn_local(async move {
      if replicaof_run(cfg, stream, worker, &task_token)
        .await
        .is_err()
        && !task_token.is_aborted()
      {
        task_state.set(ReplicaState::Disconnected);
      }
    });
    self.repl.borrow_mut().set(
      tenant_id,
      Upstream {
        host,
        port,
        state,
        offset,
        repl_id,
        abort: source,
      },
    );
    put_ok(out)?;
    Ok(SessionControl::Continue)
  }

  /// Builds the private store and queue engines of one inbound applier.
  async fn replica_engine_pair(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Result<(ValkeyStore<B>, ValkeyQueue<B>)> {
    let entry = self.backend.ensure_db(tenant_id, db_id, false).await?;
    let base = self.backend.open(tenant_id, db_id)?;
    let client = self.backend.client().clone();
    let keyspace = base.keyspace().clone();
    let store = ValkeyStore::new(client.clone(), keyspace.clone(), tenant_id, db_id)?
      .with_db_map(entry)
      .with_inline_max_byte(base.inline_max_byte());
    let cfg = QueueCfg {
      inline_max_bytes: base.inline_max_byte().clamp(1, STRING_CHUNK_BYTES),
      ..QueueCfg::default()
    };
    let queue = ValkeyQueue::new(client, keyspace, tenant_id, db_id, cfg)?.with_db_map(entry);
    Ok((store, queue))
  }

  /// Serves `REPLCONF`, `PSYNC` and legacy `SYNC` for one outbound stream.
  pub(crate) async fn cmd_repl_outbound(
    &self,
    session: &mut ValkeySession,
    name: &[u8],
    list: &CmdArgLi<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let tenant_id = session.tenant_id();
    let db_id = session.db_id;
    let entry = self.backend.ensure_db(tenant_id, db_id, false).await?;
    let scope = ReplScope::new(tenant_id, db_id);
    let phys_db = entry.phys;
    {
      let mut plane = self.outbound.borrow_mut();
      if let Err(err) = plane.ensure(scope, phys_db, session.version) {
        return self.repl_fail(out, &err);
      }
    }
    let mut arg_li: Vec<&[u8]> = Vec::with_capacity(list.len());
    arg_li.push(name);
    for arg in list.rest() {
      arg_li.push(arg.as_bytes());
    }
    let mut link = session.repl_link.unwrap_or(ReplLink {
      session: ReplSession::new(scope),
      attach: None,
    });
    if link.session.scope != scope {
      link = ReplLink {
        session: ReplSession::new(scope),
        attach: None,
      };
    }
    let reply = match self
      .outbound
      .borrow_mut()
      .handle(&mut link.session, &arg_li)
    {
      Ok(reply) => reply,
      Err(err) => {
        session.repl_link = Some(link);
        return self.repl_fail(out, &err);
      }
    };
    let control = match reply {
      ReplReply::None => {
        if link.attach.is_some()
          && arg_li.len() == 3
          && arg_li[0].eq_ignore_ascii_case(b"REPLCONF")
          && arg_li[1].eq_ignore_ascii_case(b"ACK")
          && self
            .outbound
            .borrow_mut()
            .ack_client(session.client_id, link.session.ack_offset)
        {
          self.broadcast_repl_scope(scope.tenant_id, scope.db_id);
        }
        SessionControl::Continue
      }
      ReplReply::Bytes(bytes) => {
        out.put_slice(&bytes);
        SessionControl::Continue
      }
      ReplReply::Wait(plan) => {
        let target_ts = session.last_write_ts(tenant_id, db_id);
        let acked = self
          .await_replica_ack(scope, plan.want, plan.timeout_ms, target_ts, abort)
          .await;
        put_integer(out, i64::try_from(acked).unwrap_or(i64::MAX))?;
        SessionControl::Continue
      }
      ReplReply::WaitAof(plan) => {
        let local_ok =
          i64::from(plan.local == 0 || self.outbound.borrow().aof_fsync(scope).unwrap_or(false));
        let target_ts = session.last_write_ts(tenant_id, db_id);
        let acked = self
          .await_replica_ack(scope, plan.want, plan.timeout_ms, target_ts, abort)
          .await;
        put_array_len(out, Some(2))?;
        put_integer(out, local_ok)?;
        put_integer(out, i64::try_from(acked).unwrap_or(i64::MAX))?;
        SessionControl::Continue
      }
      ReplReply::Resync(plan) => {
        let attach = if plan.partial {
          out.put_slice(&plan.reply);
          out.put_slice(&plan.stream);
          ReplAttach {
            offset: plan.offset,
            full: false,
            snapshot_ts: 0,
            announce: false,
          }
        } else {
          // The status line is written after the snapshot offset is aligned, so
          // the replica resumes at the exact byte its stream continues from.
          let view = self.backend.open(tenant_id, db_id)?.snapshot_view().await?;
          let snapshot_ts = match view {
            View::Snapshot { ts, .. } => ts,
            View::Txn(_) => {
              session.repl_link = Some(link);
              return Err(Error::Protocol(
                "outbound snapshot is not a standalone view",
              ));
            }
          };
          ReplAttach {
            offset: 0,
            full: true,
            snapshot_ts,
            announce: !plan.reply.is_empty(),
          }
        };
        link.attach = Some(attach);
        let ip = session
          .peer
          .map_or_else(String::new, |peer| peer.ip().to_string());
        let port = link.session.listening_port.unwrap_or(0);
        self
          .outbound
          .borrow_mut()
          .attach(scope, session.client_id, &ip, port);
        self.broadcast_repl_scope(tenant_id, db_id);
        SessionControl::Replica
      }
    };
    session.repl_link = Some(link);
    Ok(control)
  }

  /// Writes the error of one rejected replication command.
  fn repl_fail(&self, out: &mut LocalBufMut, err: &ReplError) -> Result<SessionControl> {
    let message = match err {
      ReplError::Scope => b"replication scope mismatch".as_slice(),
      ReplError::Protocol(_) => REPL_PROTOCOL_ERR,
      _ => b"replication failure".as_slice(),
    };
    put_err_msg(out, message)?;
    Ok(SessionControl::Continue)
  }

  /// Builds the synchronous CDC tap that feeds every exported stream.
  pub fn outbound_tap(
    &self,
  ) -> impl Fn(&[anydb_cdc::CdcChange], u64) -> anydb_base::Result<usize> + 'static {
    let plane = Rc::clone(&self.outbound);
    let mesh_peer = Rc::clone(&self.mesh_peer);
    let core_id = self.core_id();
    move |change_li, resolved_ts| {
      let (applied, changed_scope_li) = plane
        .borrow_mut()
        .append_batch_prog(resolved_ts, change_li)
        .map_err(|_| BaseError::InvalidParameter("valkey outbound replication projection"))?;
      if !changed_scope_li.is_empty() {
        let prog_li: Vec<ReplProg> = {
          let plane = plane.borrow();
          changed_scope_li
            .into_iter()
            .map(|scope| ReplProg {
              scope: (scope.tenant_id.get(), scope.db_id.get()),
              from_core: core_id,
              ack_offset_li: plane
                .replica_li(scope)
                .iter()
                .map(|replica| replica.ack_offset)
                .collect(),
              ack_ts_li: plane.replica_ack_ts_li(scope),
              resolved_ts: plane.resolved_ts(scope).unwrap_or(0),
            })
            .collect()
        };
        let peer = mesh_peer.borrow();
        for prog in prog_li {
          let _ = peer.publish(&MeshEvent::Repl(prog));
        }
      }
      Ok(applied)
    }
  }

  /// Serves one attached outbound replica until it disconnects.
  /// Serves one attached outbound replica and re-broadcasts the node summary
  /// when its transport leaves, so a detached replica stops counting in every
  /// sibling's `WAIT` summary.
  pub(crate) async fn serve_replica(
    &self,
    conn: &mut ValkeyConn,
    abort: &AbortToken,
    kill: &AbortToken,
  ) -> Result<()> {
    let result = self.serve_replica_inner(conn, abort, kill).await;
    // The driver closes the connection after this returns; `close_conn` owns
    // the detach and the single broadcast, so a sibling `WAIT` never observes
    // the replica between removal and the count refresh.
    result
  }

  /// Serves one attached replica transport until it disconnects.
  async fn serve_replica_inner(
    &self,
    conn: &mut ValkeyConn,
    abort: &AbortToken,
    kill: &AbortToken,
  ) -> Result<()> {
    let Some(link) = conn.session.repl_link else {
      return Ok(());
    };
    let Some(attach) = link.attach else {
      return Ok(());
    };
    let scope = link.session.scope;
    let client_id = conn.session.client_id;
    let mut offset = attach.offset;
    if attach.full {
      self
        .await_outbound_resolved(scope, client_id, attach.snapshot_ts, abort, kill)
        .await?;
      let (start, repl_id) = {
        let plane = self.outbound.borrow();
        (
          plane
            .snapshot_offset(scope, attach.snapshot_ts)
            .ok_or(Error::Protocol("outbound stream disappeared"))?,
          plane
            .identity(scope)
            .map(|(_, repl_id)| repl_id)
            .ok_or(Error::Protocol("outbound stream disappeared"))?,
        )
      };
      if attach.announce {
        let mut line = Vec::with_capacity(64);
        line.extend_from_slice(b"+FULLRESYNC ");
        line.extend_from_slice(&repl_id);
        line.push(b' ');
        let mut text = ItoaBuffer::new();
        line.extend_from_slice(text.format(start).as_bytes());
        line.extend_from_slice(b"\r\n");
        conn.wire.write_raw(line).await?;
      }
      self
        .stream_replica_snapshot(conn, attach.snapshot_ts, link.session.eof_cap, abort, kill)
        .await?;
      offset = start;
    }
    loop {
      let chunk = self
        .outbound
        .borrow()
        .slice_from(scope, offset)
        .ok_or(Error::Protocol("outbound backlog fell behind the replica"))?;
      if !chunk.is_empty() {
        offset = offset.saturating_add(chunk.len() as u64);
        conn.wire.write_raw(chunk).await?;
        continue;
      }
      let wake = self
        .outbound
        .borrow()
        .wake(scope, client_id)
        .ok_or(Error::Protocol("outbound replica is not attached"))?;
      let notified = wake.notified();
      let read = conn.wire.read_command();
      match select(
        select(abort.aborted(), kill.aborted()),
        select(read, notified),
      )
      .await
      {
        Either::Left(_) => return Ok(()),
        Either::Right(Either::Right(())) => continue,
        Either::Right(Either::Left(Ok(Some(arg_li)))) => {
          if let Some(ack) = replica_ack_offset(&arg_li)? {
            self.outbound.borrow_mut().ack_client(client_id, ack);
            self.broadcast_repl_scope(scope.tenant_id, scope.db_id);
          }
        }
        Either::Right(Either::Left(Ok(None) | Err(_))) => return Ok(()),
      }
    }
  }

  /// Waits until the CDC tap delivered every commit at or below `snapshot_ts`.
  async fn await_outbound_resolved(
    &self,
    scope: ReplScope,
    client_id: u64,
    snapshot_ts: u64,
    abort: &AbortToken,
    kill: &AbortToken,
  ) -> Result<()> {
    loop {
      let (resolved, wake) = {
        let plane = self.outbound.borrow();
        (plane.resolved_ts(scope), plane.wake(scope, client_id))
      };
      let resolved = resolved.ok_or(Error::Protocol("outbound stream disappeared"))?;
      let wake: Rc<Notify> = wake.ok_or(Error::Protocol("outbound replica is not attached"))?;
      if resolved >= snapshot_ts {
        return Ok(());
      }
      let notified = wake.notified();
      let deadline = sleep(RESOLVE_WAIT);
      match select(
        select(abort.aborted(), kill.aborted()),
        select(notified, deadline),
      )
      .await
      {
        Either::Left(_) => return Err(Error::Base(BaseError::Canceled)),
        // The feed reported a newer watermark, so recheck the shared state.
        Either::Right(Either::Left(())) => {}
        // The database stayed quiet for the whole window, so every committed
        // row at or below the snapshot watermark is already in the snapshot.
        Either::Right(Either::Right(())) => return Ok(()),
      }
    }
  }

  /// Streams one RDB snapshot to an attached replica.
  async fn stream_replica_snapshot(
    &self,
    conn: &mut ValkeyConn,
    snapshot_ts: u64,
    eof_cap: bool,
    abort: &AbortToken,
    kill: &AbortToken,
  ) -> Result<()> {
    let mut barrier = SnapshotBarrier::new(
      self.backend.keyspace(),
      conn.session.client_id,
      conn.session.db_id.get(),
      Tso::new(snapshot_ts),
    )
    .map_err(repl_error)?;
    // The RDB cursor reads the versions below the snapshot watermark, so GC
    // must not advance past it while the transfer streams. The barrier is
    // released on every exit path, including a cancelled replica.
    barrier
      .pin_pd(self.backend.gc_pd())
      .await
      .map_err(repl_error)?;
    let body = self
      .stream_snapshot_body(conn, snapshot_ts, eof_cap, abort, kill)
      .await;
    let released = barrier
      .release_pd(self.backend.gc_pd())
      .await
      .map_err(repl_error);
    // A failed transfer keeps its own error; a completed one must not report a
    // leaked barrier as success.
    if body.is_ok() {
      released.map(|_| ())
    } else {
      body
    }
  }

  /// Streams the RDB body under an already pinned snapshot barrier.
  async fn stream_snapshot_body(
    &self,
    conn: &mut ValkeyConn,
    snapshot_ts: u64,
    eof_cap: bool,
    abort: &AbortToken,
    kill: &AbortToken,
  ) -> Result<()> {
    let tenant_id = conn.session.tenant_id();
    let db_id = conn.session.db_id;
    self.backend.ensure_db(tenant_id, db_id, false).await?;
    let scope = SnapshotScope {
      tenant_id,
      db_id,
      snapshot_ts,
    };
    if eof_cap {
      let marker = *ReplIdentity::generate().map_err(repl_error)?.repl_id();
      let mut head = b"$EOF:".to_vec();
      head.extend_from_slice(&marker);
      head.extend_from_slice(b"\r\n");
      conn.wire.write_raw(head).await?;
      let mut pass = SnapshotSink::Send(&mut conn.wire);
      self
        .run_snapshot_pass(&scope, &mut pass, abort, kill)
        .await?;
      conn.wire.write_raw(marker.to_vec()).await?;
      return Ok(());
    }
    // A replica without the EOF capability reads one length-prefixed bulk
    // string, so the exact body length must precede the body. The counting
    // pass walks the same pinned snapshot and encodes it once more instead of
    // buffering the whole database, so memory stays bounded by one chunk
    // regardless of the row count.
    let total = {
      let mut count = SnapshotSink::Count;
      self
        .run_snapshot_pass(&scope, &mut count, abort, kill)
        .await?
    };
    let total = usize::try_from(total).map_err(|_| Error::Protocol("snapshot length overflows"))?;
    let mut header = Vec::with_capacity(24);
    header.push(b'$');
    let mut text = ItoaBuffer::new();
    header.extend_from_slice(text.format(bytes_len(total)?).as_bytes());
    header.extend_from_slice(b"\r\n");
    conn.wire.write_raw(header).await?;
    let mut pass = SnapshotSink::Send(&mut conn.wire);
    self
      .run_snapshot_pass(&scope, &mut pass, abort, kill)
      .await?;
    Ok(())
  }

  /// Drives one whole snapshot pass at `snapshot_ts` into `sink` and returns
  /// the exact encoded body length.
  ///
  /// Both passes of a non-EOF transfer replay the identical writer operation
  /// sequence on the same pinned snapshot, so the counted length and the
  /// streamed length agree byte for byte.
  async fn run_snapshot_pass(
    &self,
    scope: &SnapshotScope,
    sink: &mut SnapshotSink<'_>,
    abort: &AbortToken,
    kill: &AbortToken,
  ) -> Result<u64> {
    let store = self.backend.open(scope.tenant_id, scope.db_id)?;
    let queue = self.backend.open_queue(scope.tenant_id, scope.db_id)?;
    let mut cursor =
      StoreSnapshotCursor::open_at(store, queue, SNAPSHOT_PAGE_CNT, scope.snapshot_ts)
        .map_err(repl_error)?;
    let version = RdbVersion::V81;
    let mut writer = RdbWriter::new(version);
    writer.aux(b"valkey-ver", version.valkey_ver());
    writer.aux(b"redis-bits", b"64");
    let mut total = 0_u64;
    let mut selected_db = None;
    loop {
      if abort.is_aborted() || kill.is_aborted() {
        return Err(Error::Base(BaseError::Canceled));
      }
      let Some(entry) = cursor.next_entry().await.map_err(repl_error)? else {
        break;
      };
      if selected_db != Some(entry.db_id) {
        writer.select_db(entry.db_id);
        selected_db = Some(entry.db_id);
      }
      writer.entry(&entry).map_err(repl_error)?;
      if writer.len() >= DEFAULT_RDB_CHUNK_BYTES {
        total = total.saturating_add(sink.take_chunk(&mut writer).await?);
      }
    }
    writer.finish();
    let tail = sink.take_chunk(&mut writer).await?;
    Ok(total.saturating_add(tail))
  }

  /// Serves `ROLE` in the `master` or `slave` layout.
  pub(crate) fn cmd_role(
    &self,
    session: &ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let plane = self.repl.borrow();
    if let Some(upstream) = plane.upstream(session.tenant_id()) {
      let state = match upstream.state() {
        ReplicaState::Stream => "connected",
        ReplicaState::Snapshot => "sync",
        _ => "connect",
      };
      put_array_len(out, Some(5))?;
      put_bulk(out, Some(b"slave"))?;
      put_bulk(out, Some(upstream.host().as_bytes()))?;
      put_integer(out, i64::from(upstream.port()))?;
      put_bulk(out, Some(state.as_bytes()))?;
      put_integer(out, clamp_i64(upstream.offset()))?;
      return Ok(SessionControl::Continue);
    }
    let scope = ReplScope::new(session.tenant_id(), session.db_id);
    let plane = self.outbound.borrow();
    let replica_li = plane.replica_li(scope);
    let offset = plane
      .identity(scope)
      .map_or(0, |(offset, _)| clamp_i64(offset));
    put_array_len(out, Some(3))?;
    put_bulk(out, Some(b"master"))?;
    put_integer(out, offset)?;
    put_array_len(out, Some(replica_li.len()))?;
    for replica in &replica_li {
      put_array_len(out, Some(3))?;
      put_bulk(out, Some(replica.ip.as_bytes()))?;
      put_bulk(out, Some(replica.port.to_string().as_bytes()))?;
      put_integer(out, clamp_i64(replica.ack_offset))?;
    }
    Ok(SessionControl::Continue)
  }

  /// Renders the `Replication` section of `INFO`.
  pub(crate) fn replication_info(&self, session: &ValkeySession) -> String {
    let tenant_id = session.tenant_id();
    let plane = self.repl.borrow();
    if let Some(upstream) = plane.upstream(tenant_id) {
      let link = if upstream.is_linked() { "up" } else { "down" };
      let raw_repl_id = upstream.repl_id();
      let repl_id = if is_repl_id(&raw_repl_id) {
        String::from_utf8_lossy(&raw_repl_id).into_owned()
      } else {
        ZERO_REPL_ID.to_owned()
      };
      let progress = match upstream.state() {
        ReplicaState::Snapshot => 1,
        _ => 0,
      };
      return format!(
        "role:slave\r\nmaster_host:{}\r\nmaster_port:{}\r\nmaster_link_status:{}\r\n\
         master_sync_in_progress:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\n\
         slave_repl_offset:{}\r\nconnected_slaves:0\r\n",
        upstream.host(),
        upstream.port(),
        link,
        progress,
        repl_id,
        upstream.offset(),
        upstream.offset()
      );
    }
    let scope = ReplScope::new(tenant_id, session.db_id);
    let plane = self.outbound.borrow();
    let replica_li = plane.replica_li(scope);
    let (offset, repl_id) = plane
      .identity(scope)
      .map_or((0_u64, ZERO_REPL_ID.to_owned()), |(offset, repl_id)| {
        (offset, String::from_utf8_lossy(&repl_id).into_owned())
      });
    let mut text = format!("role:master\r\nconnected_slaves:{}\r\n", replica_li.len());
    for (index, replica) in replica_li.iter().enumerate() {
      text.push_str(&format!(
        "slave{index}:ip={},port={},state=online,offset={},lag=0\r\n",
        replica.ip, replica.port, replica.ack_offset
      ));
    }
    text.push_str(&format!(
      "master_replid:{repl_id}\r\nmaster_repl_offset:{offset}\r\n\
       slave_repl_offset:{offset}\r\nmaster_sync_in_progress:0\r\n"
    ));
    text
  }
}

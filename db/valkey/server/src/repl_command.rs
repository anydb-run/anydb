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

use core::{cell::Cell, str::from_utf8};
use std::{collections::BTreeMap, io::Error as IoError, rc::Rc, time::Duration};

use anydb_base::{DatabaseId, Error as BaseError, TenantId, TimeoutKind};
use anydb_kv::KvClient;
use anydb_valkey_proto::{
  CmdArg, CmdArgList, DEFAULT_PORT, put_array_len, put_bulk, put_err_msg, put_integer, put_ok,
};
use anydb_valkey_queue::{QueueCfg, ValkeyQueue};
use anydb_valkey_repl::{
  DEFAULT_RDB_CHUNK_BYTES, Error as ReplError, REPL_ID_LEN, RdbVersion, RdbWriter, ReplIdentity,
  ReplPos, ReplReply, ReplScope, ReplSession, ReplicaAction, ReplicaApply, ReplicaCfg,
  ReplicaState, Result as ReplResult, SNAPSHOT_PAGE_CNT, StoreSnapshotCursor, ValkeyStoreApply,
  is_repl_id, replica_connect, replicaof_run,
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

use crate::{
  command::SessionControl,
  error::{Error, Result},
  idle::ValkeyConn,
  login_reply::clamp_i64,
  server::ValkeyServer,
  session::{ReplAttach, ReplLink, ValkeySession},
};

/// Upper bound of one upstream host name.
const MAX_REPLICA_HOST_BYTES: usize = 255;

/// Identifier reported before the primary hands out a real one.
const ZERO_REPL_ID: &str = "0000000000000000000000000000000000000000";

/// Message returned when the upstream socket cannot be opened.
const REPLICA_DIAL_ERR: &[u8] = b"replica link could not be established";

/// Message returned for a malformed replication command.
const REPL_PROTOCOL_ERR: &[u8] = b"invalid replication command";
/// Upper bound of one synchronous upstream dial.
const REPLICA_DIAL_WAIT: Duration = Duration::from_secs(5);
/// Upper bound of one full-resync watermark wait.
///
/// A real cluster feed parks until a change arrives, so a quiet database would
/// never report a newer resolved timestamp. The wait is therefore bounded and
/// merely closes the usual CDC latency window; a full resync never blocks.
const RESOLVE_WAIT: Duration = Duration::from_secs(1);

/// One configured upstream link of a single tenant.
#[derive(Debug)]
pub(crate) struct Upstream {
  /// Upstream host name or numeric address.
  host: String,
  /// Upstream client port.
  port: u16,
  /// Live lifecycle state reported by `ROLE` and `INFO`.
  state: Rc<Cell<ReplicaState>>,
  /// Next byte expected from the primary.
  offset: Rc<Cell<u64>>,
  /// Current replication identifier.
  repl_id: Rc<Cell<[u8; REPL_ID_LEN]>>,
  /// Cancellation handle of the link task.
  abort: Rc<AbortSource>,
}

impl Upstream {
  /// Host the link dials.
  #[inline]
  pub(crate) fn host(&self) -> &str {
    &self.host
  }

  /// Port the link dials.
  #[inline]
  pub(crate) const fn port(&self) -> u16 {
    self.port
  }

  /// Live lifecycle state.
  #[inline]
  pub(crate) fn state(&self) -> ReplicaState {
    self.state.get()
  }

  /// Next byte expected from the primary.
  #[inline]
  pub(crate) fn offset(&self) -> u64 {
    self.offset.get()
  }

  /// Current replication identifier.
  #[inline]
  pub(crate) fn repl_id(&self) -> [u8; REPL_ID_LEN] {
    self.repl_id.get()
  }

  /// Whether the incremental stream is attached.
  #[inline]
  pub(crate) fn is_linked(&self) -> bool {
    matches!(self.state.get(), ReplicaState::Stream)
  }
}

/// Per-tenant replication plane of one server core.
#[derive(Debug, Default)]
pub(crate) struct ReplPlane {
  upstream_map: BTreeMap<TenantId, Upstream>,
  /// Durable checkpoint of the last link of each tenant.
  ///
  /// `REPLICAOF NO ONE` stops the running task but keeps this position, so a
  /// later link to the same primary can request a partial resynchronization.
  checkpoint_map: BTreeMap<TenantId, ReplPos>,
}

impl ReplPlane {
  /// Builds an empty plane.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      upstream_map: BTreeMap::new(),
      checkpoint_map: BTreeMap::new(),
    }
  }

  /// Installs one already-started upstream for a tenant.
  pub(crate) fn set(&mut self, tenant_id: TenantId, upstream: Upstream) {
    self.upstream_map.insert(tenant_id, upstream);
  }

  /// Stops the upstream of one tenant and keeps its durable checkpoint.
  pub(crate) fn clear(&mut self, tenant_id: TenantId) -> bool {
    let Some(upstream) = self.upstream_map.remove(&tenant_id) else {
      return false;
    };
    upstream.abort.abort();
    let repl_id = upstream.repl_id.get();
    // The all-zero sentinel of a link that never synced is not resumable.
    if is_repl_id(&repl_id) {
      self
        .checkpoint_map
        .insert(tenant_id, ReplPos::new(repl_id, upstream.offset.get()));
    }
    true
  }

  /// Durable checkpoint a new link of one tenant resumes from.
  #[inline]
  pub(crate) fn checkpoint(&self, tenant_id: TenantId) -> Option<ReplPos> {
    self.checkpoint_map.get(&tenant_id).copied()
  }

  /// Upstream configured by one tenant.
  #[inline]
  pub(crate) fn upstream(&self, tenant_id: TenantId) -> Option<&Upstream> {
    self.upstream_map.get(&tenant_id)
  }

  /// Whether one tenant is configured as a replica.
  #[inline]
  pub(crate) fn is_replica(&self, tenant_id: TenantId) -> bool {
    self.upstream_map.contains_key(&tenant_id)
  }
}

/// Replica applier that mirrors the live handshake state into shared cells.
struct UpstreamApply<B: KvClient + 'static> {
  inner: ValkeyStoreApply<B>,
  state: Rc<Cell<ReplicaState>>,
  offset: Rc<Cell<u64>>,
  repl_id: Rc<Cell<[u8; REPL_ID_LEN]>>,
}

impl<B: KvClient + 'static> ReplicaApply for UpstreamApply<B> {
  async fn apply(&mut self, action: ReplicaAction) -> ReplResult<()> {
    match &action {
      ReplicaAction::FullResync(pos) => {
        self.repl_id.set(pos.repl_id);
        self.offset.set(pos.offset);
        self.state.set(ReplicaState::Snapshot);
      }
      ReplicaAction::Continue(repl_id) => {
        if let Some(repl_id) = repl_id {
          self.repl_id.set(*repl_id);
        }
        self.state.set(ReplicaState::Stream);
      }
      ReplicaAction::Snapshot(_) => self.state.set(ReplicaState::Snapshot),
      ReplicaAction::Write(_) | ReplicaAction::Streaming => {
        self.state.set(ReplicaState::Stream);
      }
      ReplicaAction::Send(_) => {}
    }
    ReplicaApply::apply(&mut self.inner, action).await
  }

  fn advance(&mut self, offset: u64) {
    self.offset.set(self.offset.get().max(offset));
    ReplicaApply::advance(&mut self.inner, offset);
  }
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Serves `REPLICAOF <host> <port>`, `REPLICAOF NO ONE` and `SLAVEOF`.
  pub(crate) async fn cmd_replicaof(
    &self,
    session: &ValkeySession,
    list: &CmdArgList<'_>,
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
    list: &CmdArgList<'_>,
    out: &mut LocalBufMut,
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
      ReplReply::None => SessionControl::Continue,
      ReplReply::Bytes(bytes) => {
        out.put_slice(&bytes);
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
    move |change_li, resolved_ts| {
      plane
        .borrow_mut()
        .append_batch(resolved_ts, change_li)
        .map_err(|_| BaseError::InvalidParameter("valkey outbound replication projection"))
    }
  }

  /// Serves one attached outbound replica until it disconnects.
  pub(crate) async fn serve_replica(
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
    let tenant_id = conn.session.tenant_id();
    let db_id = conn.session.db_id;
    self.backend.ensure_db(tenant_id, db_id, false).await?;
    let store = self.backend.open(tenant_id, db_id)?;
    let queue = self.backend.open_queue(tenant_id, db_id)?;
    let mut cursor = StoreSnapshotCursor::open_at(store, queue, SNAPSHOT_PAGE_CNT, snapshot_ts)
      .map_err(repl_error)?;
    let version = RdbVersion::V81;
    let mut writer = RdbWriter::new(version);
    writer.aux(b"valkey-ver", version.valkey_ver());
    writer.aux(b"redis-bits", b"64");
    let marker = if eof_cap {
      Some(*ReplIdentity::generate().map_err(repl_error)?.repl_id())
    } else {
      None
    };
    let mut buffered = Vec::new();
    if let Some(marker) = &marker {
      let mut head = b"$EOF:".to_vec();
      head.extend_from_slice(marker);
      head.extend_from_slice(b"\r\n");
      conn.wire.write_raw(head).await?;
    }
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
        let chunk = writer.take_chunk();
        if marker.is_some() {
          conn.wire.write_raw(chunk).await?;
        } else {
          buffered.extend_from_slice(&chunk);
        }
      }
    }
    writer.finish();
    let tail = writer.take_chunk();
    if let Some(marker) = marker {
      conn.wire.write_raw(tail).await?;
      conn.wire.write_raw(marker.to_vec()).await?;
    } else {
      buffered.extend_from_slice(&tail);
      let mut header = Vec::with_capacity(24);
      header.push(b'$');
      let mut text = ItoaBuffer::new();
      header.extend_from_slice(text.format(bytes_len(buffered.len())?).as_bytes());
      header.extend_from_slice(b"\r\n");
      conn.wire.write_raw(header).await?;
      conn.wire.write_raw(buffered).await?;
    }
    Ok(())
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

/// Extracts the acknowledgement offset of one `REPLCONF ACK` command.
fn replica_ack_offset(arg_li: &[Vec<u8>]) -> Result<Option<u64>> {
  let Some(name) = arg_li.first() else {
    return Ok(None);
  };
  if !name.eq_ignore_ascii_case(b"REPLCONF") {
    return Ok(None);
  }
  let [_, option, offset] = arg_li else {
    return Ok(None);
  };
  if !option.eq_ignore_ascii_case(b"ACK") {
    return Ok(None);
  }
  let text =
    from_utf8(offset).map_err(|_| Error::Protocol("replica acknowledgement is not ASCII"))?;
  let value = text
    .parse::<u64>()
    .map_err(|_| Error::Protocol("replica acknowledgement is not a decimal offset"))?;
  Ok(Some(value))
}

/// Converts one buffered length into the RESP bulk length argument.
fn bytes_len(len: usize) -> Result<u64> {
  u64::try_from(len).map_err(|_| Error::Protocol("snapshot length overflows"))
}

/// Validates one upstream host argument.
fn replica_host(arg: &CmdArg<'_>) -> Option<String> {
  let raw = arg.as_bytes();
  if raw.is_empty() || raw.len() > MAX_REPLICA_HOST_BYTES {
    return None;
  }
  let host = from_utf8(raw).ok()?;
  if host
    .bytes()
    .any(|byte| byte.is_ascii_control() || byte == b' ')
  {
    return None;
  }
  Some(host.to_owned())
}

/// Parses one non-zero TCP port.
fn replica_port(arg: &CmdArg<'_>) -> Option<u16> {
  let text = from_utf8(arg.as_bytes()).ok()?;
  if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  match text.parse::<u16>() {
    Ok(port) if port != 0 => Some(port),
    _ => None,
  }
}

/// Maps one replication failure onto the server error type.
fn repl_error(err: ReplError) -> Error {
  match err {
    ReplError::Base(err) => Error::Base(err),
    ReplError::Resp(err) => Error::Resp(err),
    ReplError::Store(err) => Error::Store(err),
    ReplError::Queue(err) => Error::Io(IoError::other(err)),
    ReplError::Canceled => Error::Base(BaseError::Canceled),
    ReplError::Timeout => Error::Base(BaseError::Timeout(TimeoutKind::Statement)),
    _ => Error::Protocol("valkey replication failed"),
  }
}

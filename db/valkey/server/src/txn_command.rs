//! `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` and the queue gate.
//!
//! A command received inside `MULTI` is validated first: a malformed or denied
//! command marks the transaction dirty and `EXEC` then answers `-EXECABORT`.
//! `EXEC` compares every watched snapshot stamp before replaying the queue, so
//! a key changed by another session, another core or a CDC event aborts the
//! commit with the dialect's null array.

use core::mem::take;

use anydb_base::{DatabaseId, TenantId, cpu};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  CmdArg, CmdArgLi, CoreCmd, Error as ProtoError, RespVersion, SelectDb, put_array_len,
  put_err_code, put_err_msg, put_null, put_ok, put_queued, put_simple,
};
use anydb_valkey_store::DbMapEntry;
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;

use crate::{
  acl::{AclCatFlags, command_category_li},
  cmd_table::{CmdId, PubSubRoute, RouteFlag, RouteKind, TxnRoute, resolve},
  command::{Parsed, SessionControl, put_select_parse_error},
  command_acl::{put_parse_error, sanitize_reply_text},
  error::Result,
  server::ValkeyServer,
  session::ValkeySession,
};

/// Hard bound on commands one `MULTI` transaction may queue.
const MULTI_QUEUE_MAX_CMD: usize = 1_024;
/// Hard bound on argument bytes one `MULTI` transaction may queue.
const MULTI_QUEUE_MAX_BYTE: usize = 16 * 1024 * 1024;

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Rejects or queues one command received inside `MULTI`.
  pub(crate) fn cmd_queue(
    &self,
    session: &mut ValkeySession,
    parsed: Parsed<'_>,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Parsed {
      name, core, list, ..
    } = parsed;
    if let Err(err) = &core {
      session.txn.dirty = true;
      if name.eq_ignore_ascii_case(b"SELECT") {
        put_select_parse_error(out, err)?;
      } else {
        put_parse_error(out, name, err)?;
      }
      return Ok(SessionControl::Continue);
    }
    let sub = if resolve(name).is_some_and(|route| route.flag.contains(RouteFlag::CONTAINER)) {
      list.rest().first().map(CmdArg::as_bytes)
    } else {
      None
    };
    if command_category_li(name, sub).is_empty() {
      session.txn.dirty = true;
      put_err_msg(out, b"unknown command")?;
      return Ok(SessionControl::Continue);
    }
    if resolve(name).is_some_and(|route| route.flag.contains(RouteFlag::NO_MULTI)) {
      session.txn.dirty = true;
      put_no_multi_error(out, name)?;
      return Ok(SessionControl::Continue);
    }
    if !arity_ok(name, list.len()) {
      session.txn.dirty = true;
      put_parse_error(out, name, &ProtoError::Arity)?;
      return Ok(SessionControl::Continue);
    }
    // The unified invocation gate already evaluated the full command ACL
    // before this command reached the queue, using the same transaction
    // database, so only `EXEC` re-evaluates it again at replay time.
    // A queued `SELECT` names its own destination; the unified check above
    // already validated that argument. The reached database only has to be
    // recorded so `EXEC` replays the queue in wire order.
    let select_db = match &core {
      Ok(CoreCmd::Select(arg)) => Some(arg.db),
      _ => None,
    };
    if let Some(SelectDb::Index(db_raw)) = select_db
      && self.backend.db_in_range(db_raw)
    {
      session.transaction_db_id = Some(DatabaseId::new(db_raw));
    }
    let arg_byte = arg_li.iter().map(Vec::len).sum::<usize>();
    if session.txn.queue_li.len() >= MULTI_QUEUE_MAX_CMD
      || session.txn.queue_byte.saturating_add(arg_byte) > MULTI_QUEUE_MAX_BYTE
    {
      // An unbounded queue is a memory exhaustion vector: the client controls
      // both the count and the payload. Exceeding either bound aborts the
      // transaction and releases every queued buffer.
      session.txn.clear();
      session.txn.dirty = true;
      put_err_msg(out, b"MULTI queue exceeded the configured limit")?;
      return Ok(SessionControl::Continue);
    }
    session.txn.queue_byte = session.txn.queue_byte.saturating_add(arg_byte);
    session.txn.queue_li.push(arg_li.to_vec());
    put_queued(out)?;
    Ok(SessionControl::Continue)
  }

  /// Serves `EXEC` and replays the queued commands as one array.
  pub(crate) async fn cmd_exec(
    &self,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let dirty = session.txn.dirty;
    let queue_li = take(&mut session.txn.queue_li);
    session.in_multi = false;
    // `EXEC` keeps the database of the final replayed `SELECT`; clearing both
    // captured values makes the following `DISCARD` a no-op.
    session.transaction_start_db_id = None;
    session.transaction_db_id = None;
    if dirty {
      session.txn.clear();
      put_err_code(
        out,
        b"EXECABORT",
        b"Transaction discarded because of previous errors.",
      )?;
      return Ok(SessionControl::Continue);
    }
    if self.watch_changed(&session.txn.watch_li).await? {
      session.txn.clear();
      match session.version {
        RespVersion::Resp2 => put_array_len(out, None)?,
        RespVersion::Resp3 => put_null(out, RespVersion::Resp3)?,
      }
      return Ok(SessionControl::Continue);
    }
    session.txn.clear();
    put_array_len(out, Some(queue_li.len()))?;
    let mut close = false;
    for (index, owned) in queue_li.iter().enumerate() {
      if let Err(err) = cpu::checkpoint() {
        let message = err.to_string();
        for _ in index..queue_li.len() {
          put_err_msg(out, message.as_bytes())?;
        }
        break;
      }
      if self.dispatch_owned(session, owned, out, abort).await? == SessionControl::Close {
        close = true;
      }
    }
    Ok(if close {
      SessionControl::Close
    } else {
      SessionControl::Continue
    })
  }

  /// Serves `DISCARD`.
  pub(crate) fn cmd_discard(
    &self,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    if !session.in_multi {
      put_err_msg(out, b"DISCARD without MULTI")?;
      return Ok(SessionControl::Continue);
    }
    session.in_multi = false;
    session.txn.clear();
    // A queued `SELECT` never changed the session outside `EXEC`, so restoring
    // the captured database is a no-op that also guards any future queue-time
    // selection change.
    if let Some(db_id) = session.transaction_start_db_id.take() {
      session.select(db_id.get());
    }
    session.transaction_db_id = None;
    put_ok(out)?;
    Ok(SessionControl::Continue)
  }

  /// Serves `WATCH key [key ...]`.
  pub(crate) async fn cmd_watch(
    &self,
    session: &mut ValkeySession,
    list: &CmdArgLi<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let key_li = list.rest();
    if key_li.is_empty() {
      put_parse_error(out, b"WATCH", &ProtoError::Arity)?;
      return Ok(SessionControl::Continue);
    }
    // `dispatch_command` evaluated the full ACL of this `WATCH` invocation
    // before it reached this handler.
    let tenant_id = session
      .identity
      .as_ref()
      .map_or(TenantId::new(0), |identity| identity.tenant_id);
    let owned_li: Vec<Vec<u8>> = key_li.iter().map(|key| key.as_bytes().to_vec()).collect();
    // Prime the physical map before the snapshot so the observed versions come
    // from the same physical database a later `EXEC` will read. The reserved
    // system tenant owns no data keyspace and has no map row to resolve.
    let entry = if tenant_id.get() != 0 {
      self
        .backend
        .ensure_db(tenant_id, session.db_id, false)
        .await?
    } else {
      DbMapEntry::identity(session.db_id.get())
    };
    let version_li = self
      .load_key_version_li(tenant_id, session.db_id, &owned_li)
      .await?;
    for (key, version) in owned_li.iter().zip(version_li) {
      session
        .txn
        .watch(tenant_id, session.db_id, key, version, entry);
    }
    put_ok(out)?;
    Ok(SessionControl::Continue)
  }

  /// Serves `RESET` by clearing every open session surface.
  pub(crate) fn cmd_reset(
    &self,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    session.in_multi = false;
    session.txn.clear();
    session.transaction_start_db_id = None;
    session.transaction_db_id = None;
    session.pubsub.detach_all();
    session.subscribed = false;
    session.set_version(RespVersion::Resp2);
    session.select(0);
    session.client_name = None;
    put_simple(out, b"RESET")?;
    Ok(SessionControl::Continue)
  }
}

/// Writes the rejection of one command that cannot be queued.
fn put_no_multi_error(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  let name = sanitize_reply_text(name);
  let mut msg = Vec::with_capacity(name.len() + 32);
  msg.extend_from_slice(&name);
  msg.extend_from_slice(b" is not allowed in transactions");
  put_err_msg(out, &msg)?;
  Ok(())
}

/// Whether one known command carries a plausible argument count.
///
/// The route kind classifies every routed command; an unrouted name falls
/// back to its catalogue category.
fn arity_ok(name: &[u8], len: usize) -> bool {
  match resolve(name).map(|route| route.kind) {
    Some(RouteKind::Echo) => len == 2,
    Some(RouteKind::Txn(TxnRoute::Watch)) => len >= 2,
    Some(RouteKind::Txn(_)) | Some(RouteKind::Reset) => len == 1,
    Some(RouteKind::PubSub(
      PubSubRoute::Subscribe
      | PubSubRoute::PSubscribe
      | PubSubRoute::SSubscribe
      | PubSubRoute::Introspect,
    )) => len >= 2,
    Some(RouteKind::PubSub(PubSubRoute::Publish | PubSubRoute::SPublish)) => len == 3,
    Some(RouteKind::PubSub(
      PubSubRoute::Unsubscribe | PubSubRoute::PUnsubscribe | PubSubRoute::SUnsubscribe,
    )) => true,
    Some(RouteKind::Data(CmdId::Dbsize)) => len == 1,
    _ => {
      let category_li = command_category_li(name, None);
      if category_li.contains(AclCatFlags::READ)
        || category_li.contains(AclCatFlags::WRITE)
        || category_li.contains(AclCatFlags::KEYSPACE)
      {
        return len >= 2;
      }
      len >= 1
    }
  }
}

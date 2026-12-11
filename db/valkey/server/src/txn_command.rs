//! `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` and the queue gate.
//!
//! A command received inside `MULTI` is validated first: a malformed or denied
//! command marks the transaction dirty and `EXEC` then answers `-EXECABORT`.
//! `EXEC` compares every watched snapshot stamp before replaying the queue, so
//! a key changed by another session, another core or a CDC event aborts the
//! commit with the dialect's null array.

use core::mem::take;

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::KvClient;
use anydb_valkey_proto::{
  CmdArg, CmdArgList, CoreCmd, Error as ProtoError, RespVersion, SelectDb, put_array_len,
  put_err_code, put_err_msg, put_null, put_ok, put_queued, put_simple,
};
use anydb_valkey_store::DbMapEntry;
use hio::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;

use crate::{
  acl::{AclCatFlags, DenyReason, command_category_li},
  command::{Parsed, SessionControl, is_db_independent_cmd, put_select_parse_error},
  command_acl::{put_deny_reply, put_noperm_reply, put_parse_error, sanitize_reply_text},
  error::Result,
  key_meta::keys_allowed,
  pubsub_command::{channel_allowed, put_channel_noperm},
  server::ValkeyServer,
  session::ValkeySession,
};

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Rejects or queues one command received inside `MULTI`.
  pub(crate) fn cmd_queue(
    &self,
    session: &mut ValkeySession,
    parsed: Parsed<'_>,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Parsed { name, core, list } = parsed;
    if let Err(err) = &core {
      session.txn.dirty = true;
      if name.eq_ignore_ascii_case(b"SELECT") {
        put_select_parse_error(out, err)?;
      } else {
        put_parse_error(out, name, err)?;
      }
      return Ok(SessionControl::Continue);
    }
    let sub = match &core {
      Ok(CoreCmd::Acl(arg)) | Ok(CoreCmd::Client(arg)) => Some(arg.sub),
      Ok(CoreCmd::Command(arg)) => arg.sub,
      _ => None,
    };
    if command_category_li(name, sub).is_empty() {
      session.txn.dirty = true;
      put_err_msg(out, b"unknown command")?;
      return Ok(SessionControl::Continue);
    }
    if is_no_multi(name) {
      session.txn.dirty = true;
      put_no_multi_error(out, name)?;
      return Ok(SessionControl::Continue);
    }
    if !arity_ok(name, list.len()) {
      session.txn.dirty = true;
      put_parse_error(out, name, &ProtoError::Arity)?;
      return Ok(SessionControl::Continue);
    }
    let target_db = session.transaction_db_id.unwrap_or(session.db_id);
    if let Some(deny) = session
      .policy
      .check(name, sub, list.arg_li(), target_db.get())
    {
      session.txn.dirty = true;
      let object = list
        .arg_li()
        .get(deny.arg_idx)
        .map_or(name, CmdArg::as_bytes);
      self.acl_log_record(session, deny.reason, object);
      put_deny_reply(out, name, deny.reason)?;
      return Ok(SessionControl::Continue);
    }
    if !keys_allowed(&session.policy, name, list.arg_li()) {
      session.txn.dirty = true;
      self.acl_log_record(session, DenyReason::Key, name);
      put_deny_reply(out, name, DenyReason::Key)?;
      return Ok(SessionControl::Continue);
    }
    if !pubsub_channel_allowed(session, name, list) {
      session.txn.dirty = true;
      put_channel_noperm(out)?;
      return Ok(SessionControl::Continue);
    }
    // A queued `SELECT` names its own destination, so the database the
    // transaction has already reached must not decide its ACL. The new index
    // is checked explicitly: a denied database rejects the queue entry and
    // marks the transaction dirty, while an out-of-range value is left for the
    // replay to reject so the queue stays ordered exactly like the wire.
    let select_db = match &core {
      Ok(CoreCmd::Select(arg)) => Some(arg.db),
      _ => None,
    };
    if let Some(SelectDb::Index(db_raw)) = select_db {
      if !session.policy.allows_db(db_raw) {
        session.txn.dirty = true;
        put_noperm_reply(out, name)?;
        return Ok(SessionControl::Continue);
      }
      if self.backend.db_in_range(db_raw) {
        session.transaction_db_id = Some(DatabaseId::new(db_raw));
      }
    } else if select_db.is_none() {
      // A queued command is checked against the database the transaction has
      // reached, not the one the session still points at before `EXEC`.
      let target_db = session.transaction_db_id.unwrap_or(session.db_id);
      if !is_db_independent_cmd(name)
        && (!session.policy.allows_db(target_db.get())
          || (name.eq_ignore_ascii_case(b"FLUSHALL") && !session.policy.allows_all_dbs()))
      {
        session.txn.dirty = true;
        put_noperm_reply(out, name)?;
        return Ok(SessionControl::Continue);
      }
    }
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
    for owned in &queue_li {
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
    list: &CmdArgList<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let key_li = list.rest();
    if key_li.is_empty() {
      put_parse_error(out, b"WATCH", &ProtoError::Arity)?;
      return Ok(SessionControl::Continue);
    }
    if !keys_allowed(&session.policy, b"WATCH", list.arg_li()) {
      put_noperm_reply(out, b"WATCH")?;
      return Ok(SessionControl::Continue);
    }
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

/// Whether the channel arguments of one queued command are allowed.
fn pubsub_channel_allowed(session: &ValkeySession, name: &[u8], list: &CmdArgList<'_>) -> bool {
  if name.eq_ignore_ascii_case(b"PUBLISH") || name.eq_ignore_ascii_case(b"SPUBLISH") {
    return list
      .rest()
      .first()
      .is_none_or(|channel| session.policy.allows_channel(channel.as_bytes()));
  }
  if name.eq_ignore_ascii_case(b"SUBSCRIBE")
    || name.eq_ignore_ascii_case(b"PSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"SSUBSCRIBE")
  {
    let is_pattern = name.eq_ignore_ascii_case(b"PSUBSCRIBE");
    return !list.rest().is_empty() && channel_allowed(&session.policy, list.rest(), is_pattern);
  }
  true
}

/// Whether one command must not be queued inside a transaction.
fn is_no_multi(name: &[u8]) -> bool {
  name.eq_ignore_ascii_case(b"SUBSCRIBE")
    || name.eq_ignore_ascii_case(b"UNSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"PSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"PUNSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"SSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"SUNSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"HELLO")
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
fn arity_ok(name: &[u8], len: usize) -> bool {
  let category_li = command_category_li(name, None);
  if name.eq_ignore_ascii_case(b"ECHO") {
    return len == 2;
  }
  if name.eq_ignore_ascii_case(b"WATCH")
    || name.eq_ignore_ascii_case(b"SUBSCRIBE")
    || name.eq_ignore_ascii_case(b"PSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"SSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"PUBSUB")
  {
    return len >= 2;
  }
  if name.eq_ignore_ascii_case(b"PUBLISH") || name.eq_ignore_ascii_case(b"SPUBLISH") {
    return len == 3;
  }
  if name.eq_ignore_ascii_case(b"UNSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"PUNSUBSCRIBE")
    || name.eq_ignore_ascii_case(b"SUNSUBSCRIBE")
  {
    return true;
  }
  if name.eq_ignore_ascii_case(b"MULTI")
    || name.eq_ignore_ascii_case(b"EXEC")
    || name.eq_ignore_ascii_case(b"DISCARD")
    || name.eq_ignore_ascii_case(b"UNWATCH")
    || name.eq_ignore_ascii_case(b"RESET")
    || name.eq_ignore_ascii_case(b"DBSIZE")
  {
    return len == 1;
  }
  if category_li.contains(AclCatFlags::READ)
    || category_li.contains(AclCatFlags::WRITE)
    || category_li.contains(AclCatFlags::KEYSPACE)
  {
    return len >= 2;
  }
  len >= 1
}

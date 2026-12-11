//! `PUBLISH`, `SUBSCRIBE`, `PSUBSCRIBE`, `SSUBSCRIBE` and `PUBSUB` handlers.
//!
//! Every handler runs after the authentication and command-ACL gate, so a
//! denied command already produced `-NOAUTH` or `-NOPERM`. Channel names are
//! checked against the key-pattern rules of the session before a subscription
//! or publication is admitted. Acknowledgements and messages both use
//! [`anydb_valkey_proto::put_push_len`], which emits a RESP3 push frame and a
//! RESP2 array from the same call.

use anydb_kv::KvClient;
use anydb_valkey_proto::{
  CmdArg, CmdArgList, Error as ProtoError, RespVersion, put_array_len, put_bulk, put_err_msg,
  put_integer, put_noperm, put_null, put_push_len,
};
use hio::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  acl::{AclPolicy, DenyReason},
  command::SessionControl,
  command_acl::{put_parse_error, sanitize_reply_text},
  error::Result,
  login_reply::clamp_i64,
  meta_codec::encode_pubsub_value,
  pubsub::SubKind,
  server::ValkeyServer,
  session::ValkeySession,
};

/// Whether `name` is served by the pub/sub handler.
pub(crate) fn is_pubsub_command(name: &[u8]) -> bool {
  [
    "PUBLISH",
    "SPUBLISH",
    "SUBSCRIBE",
    "UNSUBSCRIBE",
    "PSUBSCRIBE",
    "PUNSUBSCRIBE",
    "SSUBSCRIBE",
    "SUNSUBSCRIBE",
    "PUBSUB",
  ]
  .iter()
  .any(|known| name.eq_ignore_ascii_case(known.as_bytes()))
}

/// Whether a RESP2 session may run `name` while subscribed.
pub(crate) fn is_allowed_in_subscribed_mode(name: &[u8]) -> bool {
  [
    "SUBSCRIBE",
    "UNSUBSCRIBE",
    "PSUBSCRIBE",
    "PUNSUBSCRIBE",
    "SSUBSCRIBE",
    "SUNSUBSCRIBE",
    "PING",
    "QUIT",
    "RESET",
  ]
  .iter()
  .any(|known| name.eq_ignore_ascii_case(known.as_bytes()))
}

/// Whether every channel argument is reachable under the ACL channel patterns.
///
/// A pattern subscription is matched literally against the stored channel
/// patterns, while a plain channel performs glob matching.
pub(crate) fn channel_allowed(policy: &AclPolicy, arg_li: &[CmdArg<'_>], is_pattern: bool) -> bool {
  arg_li
    .iter()
    .all(|arg| policy.allows_channel_pattern(arg.as_bytes(), is_pattern))
}

/// Writes the RESP2 subscribed-mode command rejection.
pub(crate) fn put_subscribed_error(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  let name = sanitize_reply_text(name);
  let mut msg = Vec::with_capacity(name.len() + 96);
  msg.extend_from_slice(b"Can't execute '");
  msg.extend_from_slice(&name);
  msg.extend_from_slice(
    b"': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
  );
  put_err_msg(out, &msg)?;
  Ok(())
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Serves one pub/sub command.
  pub(crate) async fn cmd_pubsub(
    &self,
    session: &mut ValkeySession,
    name: &[u8],
    list: &CmdArgList<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let rest = list.rest();
    if name.eq_ignore_ascii_case(b"PUBLISH") {
      return self.cmd_publish(session, name, rest, out, false).await;
    }
    if name.eq_ignore_ascii_case(b"SPUBLISH") {
      return self.cmd_publish(session, name, rest, out, true).await;
    }
    if name.eq_ignore_ascii_case(b"PUBSUB") {
      return self.cmd_pubsub_introspect(session, rest, out);
    }
    let (kind, ack) = if name.eq_ignore_ascii_case(b"SUBSCRIBE") {
      (SubKind::Chan, b"subscribe".as_slice())
    } else if name.eq_ignore_ascii_case(b"PSUBSCRIBE") {
      (SubKind::Pattern, b"psubscribe".as_slice())
    } else if name.eq_ignore_ascii_case(b"SSUBSCRIBE") {
      (SubKind::Shard, b"ssubscribe".as_slice())
    } else if name.eq_ignore_ascii_case(b"UNSUBSCRIBE") {
      (SubKind::Chan, b"unsubscribe".as_slice())
    } else if name.eq_ignore_ascii_case(b"PUNSUBSCRIBE") {
      (SubKind::Pattern, b"punsubscribe".as_slice())
    } else {
      (SubKind::Shard, b"sunsubscribe".as_slice())
    };
    if name.eq_ignore_ascii_case(b"UNSUBSCRIBE")
      || name.eq_ignore_ascii_case(b"PUNSUBSCRIBE")
      || name.eq_ignore_ascii_case(b"SUNSUBSCRIBE")
    {
      return self.cmd_unsubscribe(session, kind, ack, rest, out);
    }
    if rest.is_empty() {
      put_arity(out, name)?;
      return Ok(SessionControl::Continue);
    }
    self.cmd_subscribe(session, kind, ack, rest, out)
  }

  /// Registers every requested subscription and acknowledges each one.
  fn cmd_subscribe(
    &self,
    session: &mut ValkeySession,
    kind: SubKind,
    ack: &[u8],
    rest: &[CmdArg<'_>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let is_pattern = matches!(kind, SubKind::Pattern);
    if !channel_allowed(&session.policy, rest, is_pattern) {
      self.acl_log_record(session, DenyReason::Channel, b"SUBSCRIBE");
      put_channel_noperm(out)?;
      return Ok(SessionControl::Continue);
    }
    for arg in rest {
      session.pubsub.subscribe(kind, arg.as_bytes());
      let version = session.version;
      put_sub_ack(
        out,
        version,
        ack,
        Some(arg.as_bytes()),
        session.pubsub.ack_cnt(kind),
      )?;
    }
    session.subscribed = session.pubsub.has_any();
    Ok(SessionControl::Continue)
  }

  /// Drops every requested subscription and acknowledges each one.
  fn cmd_unsubscribe(
    &self,
    session: &mut ValkeySession,
    kind: SubKind,
    ack: &[u8],
    rest: &[CmdArg<'_>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    if rest.is_empty() {
      let count = session.pubsub.ack_cnt(kind);
      let removed_li = session.pubsub.unsubscribe_all(kind);
      if removed_li.is_empty() {
        let version = session.version;
        put_sub_ack(out, version, ack, None, count)?;
      } else {
        let mut remaining = count;
        for name in &removed_li {
          // Every acknowledgement reports the count left after its own
          // removal, so the zero-argument form counts down to zero.
          remaining = remaining.saturating_sub(1);
          let version = session.version;
          put_sub_ack(out, version, ack, Some(name), remaining)?;
        }
      }
    } else {
      for arg in rest {
        session.pubsub.unsubscribe(kind, arg.as_bytes());
        let version = session.version;
        put_sub_ack(
          out,
          version,
          ack,
          Some(arg.as_bytes()),
          session.pubsub.ack_cnt(kind),
        )?;
      }
    }
    session.subscribed = session.pubsub.has_any();
    Ok(SessionControl::Continue)
  }

  /// Publishes one channel or shard message and reports the receiver count.
  async fn cmd_publish(
    &self,
    session: &ValkeySession,
    name: &[u8],
    rest: &[CmdArg<'_>],
    out: &mut LocalBufMut,
    is_shard: bool,
  ) -> Result<SessionControl> {
    let [channel, payload] = rest else {
      put_arity(out, name)?;
      return Ok(SessionControl::Continue);
    };
    if !session.policy.allows_channel(channel.as_bytes()) {
      self.acl_log_record(session, DenyReason::Channel, channel.as_bytes());
      put_channel_noperm(out)?;
      return Ok(SessionControl::Continue);
    }
    let tenant_id = session.tenant_id();
    // The shared registry row carries the publisher node and core so every
    // peer can deliver it through its CDC consumer, while this node fans out
    // locally and lets its whole node skip the row on the feed.
    let value = encode_pubsub_value(
      self.node_id(),
      u64::from(self.core_id()),
      payload.as_bytes(),
    );
    self
      .backend
      .publish_row(tenant_id, is_shard, channel.as_bytes(), &value)
      .await?;
    let cnt = self.pubsub_publish(tenant_id, is_shard, channel.as_bytes(), payload.as_bytes())?;
    put_integer(out, clamp_i64(u64::try_from(cnt).unwrap_or(u64::MAX)))?;
    Ok(SessionControl::Continue)
  }

  /// Serves the `PUBSUB` introspection subcommands.
  fn cmd_pubsub_introspect(
    &self,
    session: &ValkeySession,
    rest: &[CmdArg<'_>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Some(sub) = rest.first() else {
      put_arity(out, b"pubsub")?;
      return Ok(SessionControl::Continue);
    };
    let sub = sub.as_bytes();
    let arg_li = rest.get(1..).unwrap_or(&[]);
    let tenant_id = session.tenant_id();
    if sub.eq_ignore_ascii_case(b"CHANNELS") {
      let pattern = arg_li.first().map(CmdArg::as_bytes);
      let channel_li = self.pubsub.borrow().channel_li(tenant_id, pattern);
      put_array_len(out, Some(channel_li.len()))?;
      for channel in &channel_li {
        put_bulk(out, Some(channel))?;
      }
    } else if sub.eq_ignore_ascii_case(b"NUMSUB") {
      put_array_len(out, Some(arg_li.len().saturating_mul(2)))?;
      for channel in arg_li {
        let cnt = self
          .pubsub
          .borrow()
          .channel_sub_cnt(tenant_id, channel.as_bytes());
        put_bulk(out, Some(channel.as_bytes()))?;
        put_integer(out, clamp_i64(u64::try_from(cnt).unwrap_or(u64::MAX)))?;
      }
    } else if sub.eq_ignore_ascii_case(b"NUMPAT") {
      let cnt = self.pubsub.borrow().pattern_cnt(tenant_id);
      put_integer(out, clamp_i64(u64::try_from(cnt).unwrap_or(u64::MAX)))?;
    } else if sub.eq_ignore_ascii_case(b"SHARDCHANNELS") {
      let pattern = arg_li.first().map(CmdArg::as_bytes);
      let channel_li = self.pubsub.borrow().shard_channel_li(tenant_id, pattern);
      put_array_len(out, Some(channel_li.len()))?;
      for channel in &channel_li {
        put_bulk(out, Some(channel))?;
      }
    } else if sub.eq_ignore_ascii_case(b"SHARDNUMSUB") {
      put_array_len(out, Some(arg_li.len().saturating_mul(2)))?;
      for channel in arg_li {
        let cnt = self
          .pubsub
          .borrow()
          .shard_sub_cnt(tenant_id, channel.as_bytes());
        put_bulk(out, Some(channel.as_bytes()))?;
        put_integer(out, clamp_i64(u64::try_from(cnt).unwrap_or(u64::MAX)))?;
      }
    } else if !session.policy.allows_command_sub(b"PUBSUB", Some(sub)) {
      put_channel_noperm(out)?;
    } else {
      let sub = sanitize_reply_text(sub);
      let mut msg = Vec::with_capacity(sub.len() + 64);
      msg.extend_from_slice(b"Unknown PUBSUB subcommand or wrong number of arguments for '");
      msg.extend_from_slice(&sub);
      msg.extend_from_slice(b"'");
      put_err_msg(out, &msg)?;
    }
    Ok(SessionControl::Continue)
  }
}

/// Writes one subscribe or unsubscribe acknowledgement.
fn put_sub_ack(
  out: &mut LocalBufMut,
  version: RespVersion,
  kind: &[u8],
  name: Option<&[u8]>,
  count: usize,
) -> Result<()> {
  put_push_len(out, version, 3)?;
  put_bulk(out, Some(kind))?;
  match name {
    Some(name) => put_bulk(out, Some(name))?,
    None => put_null(out, version)?,
  }
  put_integer(out, clamp_i64(u64::try_from(count).unwrap_or(u64::MAX)))?;
  Ok(())
}

/// Writes the wrong-arity error of one pub/sub command.
fn put_arity(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  put_parse_error(out, name, &ProtoError::Arity)?;
  Ok(())
}

/// Writes the channel ACL rejection.
pub(crate) fn put_channel_noperm(out: &mut LocalBufMut) -> Result<()> {
  put_noperm(
    out,
    b"this user has no permissions to access one of the channels used as arguments",
  )?;
  Ok(())
}

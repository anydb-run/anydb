//! Execution dispatcher for the nine Valkey 9.2.2 Pub/Sub commands.

use core::result::Result as CoreResult;

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  PubSubCmd,
  auth::{check_channel_publish, check_channel_read},
  frame::{PubSubFrame, pubsub_help_reply},
  hub::{PubSubError, PubSubHub, SubHandle},
};
use crate::Access;

/// Output produced by one Pub/Sub command execution.
#[derive(Clone, Debug, PartialEq)]
pub enum PubSubReply {
  /// Standard single command reply (`PUBLISH`, `PUBSUB *`).
  Single(Reply),
  /// One or more ordered push frames (`SUBSCRIBE`, `UNSUBSCRIBE`, `PSUBSCRIBE`, `PUNSUBSCRIBE`).
  PushLi(Vec<PubSubFrame>),
}

/// Executes one validated Pub/Sub command against `hub` and `sub`.
///
/// For `PUBSUB|*` subcommands, `args` excludes the subcommand token.
pub fn run_cmd(
  hub: &PubSubHub,
  sub: &SubHandle,
  access: &Access,
  cmd: PubSubCmd,
  args: &[CmdArg<'_>],
) -> CoreResult<PubSubReply, PubSubError> {
  match cmd {
    PubSubCmd::Subscribe => {
      if args.is_empty() {
        return Err(PubSubError::Syntax);
      }
      let channels: Vec<&[u8]> = args.iter().map(CmdArg::as_bytes).collect();
      Ok(PubSubReply::PushLi(sub.subscribe(access, &channels)?))
    }
    PubSubCmd::Unsubscribe => {
      let channels: Vec<&[u8]> = args.iter().map(CmdArg::as_bytes).collect();
      Ok(PubSubReply::PushLi(sub.unsubscribe(&channels)))
    }
    PubSubCmd::Psubscribe => {
      if args.is_empty() {
        return Err(PubSubError::Syntax);
      }
      let patterns: Vec<&[u8]> = args.iter().map(CmdArg::as_bytes).collect();
      Ok(PubSubReply::PushLi(sub.psubscribe(access, &patterns)?))
    }
    PubSubCmd::Punsubscribe => {
      let patterns: Vec<&[u8]> = args.iter().map(CmdArg::as_bytes).collect();
      Ok(PubSubReply::PushLi(sub.punsubscribe(&patterns)))
    }
    PubSubCmd::Publish => {
      let [channel, payload] = args else {
        return Err(PubSubError::Syntax);
      };
      check_channel_publish(access, channel.as_bytes())?;
      let outcome = hub.publish(&sub.scope(), channel.as_bytes(), payload.as_bytes());
      let receivers = i64::try_from(outcome.receivers).map_err(|_| PubSubError::IdExhausted)?;
      Ok(PubSubReply::Single(Reply::Integer(receivers)))
    }
    PubSubCmd::PubsubChannels => {
      if !access.read {
        return Err(PubSubError::Denied);
      }
      let pattern = match args {
        [] => None,
        [pat] => Some(pat.as_bytes()),
        _ => return Err(PubSubError::Syntax),
      };
      let channels = hub.active_channels(&sub.scope(), access, pattern);
      Ok(PubSubReply::Single(Reply::Array(
        channels.into_iter().map(Reply::Bulk).collect(),
      )))
    }
    PubSubCmd::PubsubNumsub => {
      if !access.read {
        return Err(PubSubError::Denied);
      }
      let channels: Vec<&[u8]> = args.iter().map(CmdArg::as_bytes).collect();
      for &ch in &channels {
        check_channel_read(access, ch)?;
      }
      let counts = hub.numsub(&sub.scope(), &channels);
      let mut items = Vec::with_capacity(counts.len() * 2);
      for (ch, cnt) in counts {
        let count = i64::try_from(cnt).map_err(|_| PubSubError::IdExhausted)?;
        items.push(Reply::Bulk(ch));
        items.push(Reply::Integer(count));
      }
      Ok(PubSubReply::Single(Reply::Array(items)))
    }
    PubSubCmd::PubsubNumpat => {
      if !args.is_empty() {
        return Err(PubSubError::Syntax);
      }
      if !access.read {
        return Err(PubSubError::Denied);
      }
      let count =
        i64::try_from(hub.numpat(&sub.scope(), access)).map_err(|_| PubSubError::IdExhausted)?;
      Ok(PubSubReply::Single(Reply::Integer(count)))
    }
    PubSubCmd::PubsubHelp => {
      if !args.is_empty() {
        return Err(PubSubError::Syntax);
      }
      Ok(PubSubReply::Single(pubsub_help_reply()))
    }
  }
}

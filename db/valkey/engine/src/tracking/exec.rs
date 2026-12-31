//! Execution dispatcher for the four Valkey 9.2.2 client-side tracking commands.

use core::result::Result as CoreResult;

use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  TrackingCmd,
  frame::tracking_info_reply,
  hub::{TrackingError, TrackingHandle},
  parse::{parse_caching, parse_tracking},
};

const OK_STATUS: &[u8] = b"OK";

/// Executes one validated tracking command against `handle`.
///
/// `args` excludes both `CLIENT` and the tracking subcommand token.
pub fn run_cmd(
  handle: &TrackingHandle,
  cmd: TrackingCmd,
  args: &[CmdArg<'_>],
) -> CoreResult<Reply, TrackingError> {
  match cmd {
    TrackingCmd::Tracking => {
      let parsed = parse_tracking(args)?;
      handle.apply_tracking(parsed)?;
      Ok(Reply::status(OK_STATUS))
    }
    TrackingCmd::Caching => {
      let mode = parse_caching(args)?;
      handle.set_caching(mode)?;
      Ok(Reply::status(OK_STATUS))
    }
    TrackingCmd::GetRedir => {
      if !args.is_empty() {
        return Err(TrackingError::Syntax);
      }
      Ok(Reply::Integer(handle.get_redir()))
    }
    TrackingCmd::TrackingInfo => {
      if !args.is_empty() {
        return Err(TrackingError::Syntax);
      }
      Ok(tracking_info_reply(&handle.tracking_info()))
    }
  }
}

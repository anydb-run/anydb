//! Transport endpoint helpers.

use std::borrow::Cow;

use super::*;
/// Extracts a coprocessor response from a multiplexed batch reply.
pub(super) fn pick_copr_resp(cmd: tikvpb::batch_resp::Cmd) -> KvResult<coprocessor::Response> {
  match cmd {
    tikvpb::batch_resp::Cmd::Coprocessor(resp) => Ok(resp),
    _ => Err(KvError::RegionError("unexpected batch command response")),
  }
}

/// Parses one endpoint, tolerating a client URL with a scheme.
///
/// Every store and PD address goes through the same parser so a malformed
/// host, a zero port or userinfo is rejected before any socket is opened.
pub(crate) fn parse_addr(addr: &str) -> KvResult<hio_req::SmolAuth> {
  let raw = if addr.contains("://") {
    Cow::Borrowed(addr)
  } else {
    Cow::Owned(format!("http://{addr}"))
  };
  let (auth, _) =
    hio_req::parse_url(&raw).map_err(|_| KvError::RegionError("address must be host:port"))?;
  Ok(auth)
}

/// Whether a transport failure means the pooled connection is gone.
#[inline]
pub(crate) fn is_conn_gone(error: &GrpcError) -> bool {
  matches!(error, GrpcError::Closed | GrpcError::Io(_))
}

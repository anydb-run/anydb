//! Helper routines for [`super::client::PdClient`].

use core::fmt::Write as _;
use std::{
  string::String,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutKind};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv_proto::pdpb;
use hio::time::timeout_at;

use super::tso::TsoAlloc;
use crate::{
  error::{
    KEYSPACE_ALREADY_EXISTS_CODE, KEYSPACE_BODY_TOO_LARGE_CODE, KEYSPACE_BODY_TRUNCATED_CODE,
    KEYSPACE_GC_MISMATCH_CODE, KEYSPACE_REJECTED_CODE, KEYSPACE_TXN_CONFLICT_CODE, KvError,
    KvResult,
  },
  http::{BodyState, HttpResponse},
  transport::parse_addr,
};

/// Deadline applied to one PD RPC or member connection attempt.
pub(super) const PD_RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// gRPC error text PD returns when a keyspace does not exist.
const TXT_KEYSPACE_MISSING: &str = "ErrKeyspaceNotFound";
/// REST error text PD returns when a keyspace does not exist.
const TXT_KEYSPACE_MISSING_HTTP: &str = "keyspace does not exist";

/// Reject out-of-range IDs before PD redirects them to the global GC state.
pub(super) fn keyspace_scope(keyspace_id: u32) -> KvResult<pdpb::KeyspaceScope> {
  let id = KeyspaceId::new(keyspace_id)
    .map_err(|_| KvError::InvalidKeyspace("gc keyspace id exceeds 24 bits"))?;
  Ok(pdpb::KeyspaceScope {
    keyspace_id: Some(id.get()),
  })
}

/// Converts one wire timestamp into a TSO allocation.
pub(super) fn ts_alloc(ts: &pdpb::Timestamp) -> KvResult<TsoAlloc> {
  let physical = u64::try_from(ts.physical)
    .map_err(|_| KvError::RegionError("pd tso returned negative physical timestamp"))?;
  let logical_end = u64::try_from(ts.logical)
    .map_err(|_| KvError::RegionError("pd tso returned negative logical timestamp"))?;
  Ok(TsoAlloc {
    physical,
    logical_end,
    suffix_bit: ts.suffix_bit,
  })
}

/// Classifies one non-2xx keyspace creation response. Only a stable PD code is
/// retained, and a cut or oversized body is distinguished from a rejection.
pub(super) fn keyspace_create_error(response: HttpResponse) -> KvError {
  let code = match response.body_state {
    BodyState::TooLarge => KEYSPACE_BODY_TOO_LARGE_CODE,
    BodyState::Truncated => KEYSPACE_BODY_TRUNCATED_CODE,
    BodyState::Complete => keyspace_create_code(&response.body),
  };
  KvError::KeyspaceCreateRejected {
    status: response.status,
    code: code.into(),
  }
}

/// Returns the stable code of one complete keyspace creation error body.
fn keyspace_create_code(body: &str) -> &'static str {
  if body.contains(KEYSPACE_GC_MISMATCH_CODE) {
    return KEYSPACE_GC_MISMATCH_CODE;
  }
  let body = body.trim();
  let code = body
    .strip_prefix('"')
    .and_then(|s| s.strip_suffix('"'))
    .unwrap_or(body);
  // Accept a PD status prefix or a single error field. Nested diagnostics
  // must never authorize replay of a POST.
  let field = body
    .strip_prefix('{')
    .and_then(|s| s.strip_suffix('}'))
    .and_then(|s| s.trim().strip_prefix(r#""error""#))
    .and_then(|s| s.trim_start().strip_prefix(':'))
    .map(str::trim);
  if code.starts_with("[PD:etcd:ErrEtcdTxnConflict]") || field == Some(r#""ErrEtcdTxnConflict""#) {
    return KEYSPACE_TXN_CONFLICT_CODE;
  }
  if code.starts_with("[PD:keyspace:ErrKeyspaceExists]")
    || matches!(
      field,
      Some(r#""ErrKeyspaceAlreadyExists""# | r#""ErrKeyspaceExists""#)
    )
  {
    return KEYSPACE_ALREADY_EXISTS_CODE;
  }
  KEYSPACE_REJECTED_CODE
}

/// Whether one PD response reports a keyspace that does not exist.
///
/// PD 9 answers a missing keyspace either with `EntryNotFound` or with a typed
/// error whose text names the gRPC/REST missing-keyspace condition. Only those
/// exact shapes map to `None`; every other rejection stays an error.
pub(super) fn is_missing_keyspace(header: Option<&pdpb::ResponseHeader>) -> bool {
  let Some(error) = header.and_then(|header| header.error.as_ref()) else {
    return false;
  };
  error.r#type == pdpb::ErrorType::EntryNotFound as i32
    || error.message.contains(TXT_KEYSPACE_MISSING)
    || error.message.contains(TXT_KEYSPACE_MISSING_HTTP)
}

/// Rejects a PD response that carries a non-`Ok` status.
///
/// PD returns business rejections in the response header, including plain
/// `Unknown` ones. A follower redirect is a gRPC status instead, so a header
/// error must keep its original type and message and must never trigger leader
/// rediscovery.
pub(super) fn check_header(header: Option<&pdpb::ResponseHeader>) -> KvResult<()> {
  let Some(error) = header.and_then(|header| header.error.as_ref()) else {
    return Ok(());
  };
  if error.r#type == pdpb::ErrorType::Ok as i32 {
    return Ok(());
  }
  Err(KvError::PdError {
    error_type: error.r#type,
    message: error.message.clone().into_boxed_str(),
  })
}

/// Whether a failure means the current channel is no longer the PD leader.
pub(super) fn is_leader_error(error: &KvError) -> bool {
  // Connection loss, `UNAVAILABLE` and a closed stream all mean the member
  // this channel talks to can no longer serve the request.
  matches!(error, KvError::Grpc(inner) if inner.is_retryable())
}

/// Request header shared by every PD call.
pub(super) fn request_header(cluster_id: u64, caller_id: &str) -> pdpb::RequestHeader {
  pdpb::RequestHeader {
    cluster_id,
    sender_id: 0,
    caller_id: caller_id.to_owned(),
    caller_component: String::new(),
  }
}

/// Deadline of one PD RPC issued without a caller budget.
pub(super) fn rpc_budget() -> TimeoutBudget {
  TimeoutBudget::new(Some(Instant::now() + PD_RPC_TIMEOUT), None, None)
}

/// Client URL of the leader carried by one `GET_MEMBERS` response.
pub(super) fn leader_address(resp: &pdpb::GetMembersResponse) -> Option<String> {
  resp
    .leader
    .as_ref()
    .and_then(|leader| leader.client_url_li.first())
    .cloned()
}

/// Strips the scheme of one plain HTTP client URL.
///
/// PD reports client URLs with a scheme. TLS is not supported by this client,
/// so an `https://` or any other explicit scheme is rejected instead of being
/// silently downgraded to a plaintext TCP connection. A configured bare
/// `host:port` stays valid because it names no scheme at all.
pub(super) fn leader_url(url: &str) -> KvResult<String> {
  let rest = match url.split_once("://") {
    Some(("http", rest)) => rest,
    Some((..)) => {
      return Err(KvError::RegionError(
        "pd endpoint scheme must be plain http",
      ));
    }
    None => url,
  };
  Ok(rest.trim_end_matches('/').to_owned())
}

/// Canonical `host:port` form of one endpoint.
pub(super) fn canonical_addr(addr: &str) -> KvResult<String> {
  leader_url(addr)
}

/// Connects to one `host:port`, tolerating a client URL with a scheme.
///
/// Only plain HTTP is accepted: an `https://` or any other explicit scheme is
/// rejected instead of being silently downgraded to unencrypted TCP.
pub(super) async fn connect_channel(addr: &str, cfg: H2Cfg) -> KvResult<GrpcChannel> {
  if addr
    .split_once("://")
    .is_some_and(|(scheme, _)| scheme != "http")
  {
    return Err(KvError::RegionError(
      "pd endpoint scheme must be plain http",
    ));
  }
  let auth = parse_addr(addr)?;
  let fut = GrpcChannel::connect(auth.host(), auth.port(), cfg);
  match timeout_at(Instant::now() + PD_RPC_TIMEOUT, fut).await {
    Ok(result) => result.map_err(Into::into),
    Err(_) => Err(KvError::Timeout(TimeoutKind::Statement)),
  }
}

/// Escapes one UTF-8 string as a JSON string literal.
///
/// PD API v2 only needs the name field of the keyspace creation request, so a
/// local escaper removes the last dependency on a JSON serializer.
pub(super) fn escape_json_str(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len() + 2);
  out.push('"');
  for chr in raw.chars() {
    match chr {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      chr if chr < ' ' => {
        let _ = write!(out, "\\u{:04x}", u32::from(chr));
      }
      chr => out.push(chr),
    }
  }
  out.push('"');
  out
}

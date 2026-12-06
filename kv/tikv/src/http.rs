//! Minimal HTTP/1.1 POST used by the PD API v2 keyspace call.

use std::time::Instant;

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_grpc::GrpcError;
use hio::{IoError, buf::LocalBuf, tcp::connect_host, time::timeout_at};
use hio_req::{H1Conn, ReqError, request_head};

use crate::error::{KvError, KvResult};

/// Posts a JSON body and returns the numeric response status.
pub async fn post_json(
  base_url: &str,
  path: &str,
  body: &str,
  budget: TimeoutBudget,
) -> KvResult<u16> {
  let (host, port) = parse_url(base_url)?;
  let fut = exchange(host, port, path, body);
  let status = match budget.effective_deadline() {
    Some(deadline) => timeout_at(deadline, fut)
      .await
      .map_err(|_| KvError::Timeout(budget_timeout_kind(budget, Instant::now())))??,
    None => fut.await?,
  };
  Ok(status)
}

/// Writes the request and reads the final response head.
async fn exchange(host: &str, port: u16, path: &str, body: &str) -> KvResult<u16> {
  let io = connect_host(host, port)
    .await
    .map_err(|error| KvError::Grpc(GrpcError::Io(error)))?;
  let mut conn = H1Conn::new(io);
  let content_len = body.len().to_string();
  let head = request_head(
    "POST",
    path,
    &[
      ("host", host),
      ("content-type", "application/json"),
      ("content-length", content_len.as_str()),
      ("connection", "close"),
    ],
  )
  .map_err(req_error)?;
  conn
    .write_request(head, LocalBuf::copy_from_slice(body.as_bytes()))
    .await
    .map_err(req_error)?;
  // The status is all PD needs; the body is dropped with the connection.
  let resp = conn.read_final_head(false).await.map_err(req_error)?;
  Ok(resp.status())
}

/// Maps one framing failure into the client error vocabulary.
fn req_error(error: ReqError) -> KvError {
  match error {
    ReqError::Timeout => KvError::Timeout(TimeoutKind::Statement),
    ReqError::Io(inner) => KvError::Grpc(GrpcError::Io(IoError::from(inner))),
    _ => KvError::RegionError("pd http request failed"),
  }
}

/// Timeout kind reported once an effective deadline has fired.
fn budget_timeout_kind(budget: TimeoutBudget, at: Instant) -> TimeoutKind {
  budget
    .expired_kind(at)
    .or_else(|| {
      budget
        .effective_deadline()
        .and_then(|deadline| budget.expired_kind(deadline))
    })
    .unwrap_or(TimeoutKind::Statement)
}

/// Parses plain `http://host:port` into its two parts.
///
/// TLS is intentionally rejected: the PD API v2 client speaks plain HTTP and
/// must never silently downgrade an `https` endpoint to TCP.
fn parse_url(url: &str) -> KvResult<(&str, u16)> {
  let rest = url
    .strip_prefix("http://")
    .ok_or(KvError::RegionError("pd url must start with http://"))?;
  let authority = rest.split('/').next().unwrap_or(rest);
  let (host, port) = authority
    .rsplit_once(':')
    .ok_or(KvError::RegionError("pd url must include a port"))?;
  let port = port
    .parse::<u16>()
    .map_err(|_| KvError::RegionError("pd url port is invalid"))?;
  Ok((host, port))
}

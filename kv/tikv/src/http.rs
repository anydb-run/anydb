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
  // TLS is intentionally rejected: the PD API v2 client speaks plain HTTP and
  // must never silently downgrade an `https` endpoint to TCP.
  if !base_url.starts_with("http://") {
    return Err(KvError::RegionError("pd url must start with http://"));
  }
  let (auth, _) = hio_req::parse_url(base_url)
    .map_err(|_| KvError::RegionError("pd url must be a plain http://host:port URL"))?;
  let fut = exchange(auth.host(), auth.port(), path, body);
  let status = match budget.effective_deadline() {
    Some(deadline) => timeout_at(deadline, fut).await.map_err(|_| {
      KvError::Timeout(budget.expired_kind_or_default(Instant::now(), TimeoutKind::Statement))
    })??,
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

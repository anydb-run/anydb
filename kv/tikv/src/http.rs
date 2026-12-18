//! Minimal HTTP/1.1 POST used by the PD API v2 keyspace call.

use std::{fmt::Write as _, time::Instant};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_grpc::GrpcError;
use hio::{
  IoError,
  buf::{AsyncReadRent, AsyncWriteRentVec, LocalBufMut, WriteRentExt},
  tcp::connect_host,
  time::timeout_at,
};
use hio_req::{H1Conn, ReqError};

use crate::error::{KvError, KvResult};

/// Largest PD error body retained for classification.
///
/// A success response body is never read: only a non-2xx status carries a
/// diagnostic reason, and the limit keeps a hostile or broken peer from
/// forcing the client to buffer arbitrary data.
pub(super) const MAX_ERROR_BODY: usize = 4 * 1024;

/// How much of a PD error body was available.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BodyState {
  /// The body was absent or read in full.
  Complete,
  /// The body passed the retention limit and was cut.
  Truncated,
  /// The declared body length passed the retention limit.
  TooLarge,
}

/// One PD HTTP response.
pub(super) struct HttpResponse {
  /// Numeric response status.
  pub status: u16,
  /// Bounded body retained for a non-success status.
  pub body: String,
  /// Whether the body was complete, truncated or declared too large.
  pub body_state: BodyState,
}

/// Posts a JSON body and returns the status with a bounded error body.
pub async fn post_json(
  base_url: &str,
  path: &str,
  body: &str,
  budget: TimeoutBudget,
) -> KvResult<HttpResponse> {
  // TLS is intentionally rejected: the PD API v2 client speaks plain HTTP and
  // must never silently downgrade an `https` endpoint to TCP.
  if !base_url.starts_with("http://") {
    return Err(KvError::RegionError("pd url must start with http://"));
  }
  let (auth, _) = hio_req::parse_url(base_url)
    .map_err(|_| KvError::RegionError("pd url must be a plain http://host:port URL"))?;
  let fut = exchange(auth.host(), auth.port(), path, body);
  let response = match budget.effective_deadline() {
    Some(deadline) => timeout_at(deadline, fut).await.map_err(|_| {
      KvError::Timeout(budget.expired_kind_or_default(Instant::now(), TimeoutKind::Statement))
    })??,
    None => fut.await?,
  };
  Ok(response)
}

/// Writes the request and reads the final response head and error body.
async fn exchange(host: &str, port: u16, path: &str, body: &str) -> KvResult<HttpResponse> {
  let io = connect_host(host, port)
    .await
    .map_err(|error| KvError::Grpc(GrpcError::Io(error)))?;
  let mut conn = H1Conn::new(io);
  let mut head = String::with_capacity(128 + host.len() + path.len());
  write!(
    head,
    "POST {path} HTTP/1.1\r\nhost: {host}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
    body.len()
  )
  .map_err(|_| KvError::RegionError("pd http request head encoding failed"))?;
  let mut req = LocalBufMut::with_cap(head.len() + body.len());
  req.put_slice(head.as_bytes());
  req.put_slice(body.as_bytes());
  conn
    .io()
    .write_all(req.freeze())
    .await
    .0
    .map_err(|err| KvError::Grpc(GrpcError::Io(err)))?;
  let resp = conn.read_final_head(false).await.map_err(req_error)?;
  let status = resp.status();
  if (200..300).contains(&status) {
    // The success body is not needed; dropping the connection discards it.
    return Ok(HttpResponse {
      status,
      body: String::new(),
      body_state: BodyState::Complete,
    });
  }
  let declared = resp
    .header("content-length")
    .and_then(|value| value.parse::<u64>().ok());
  if declared.is_some_and(|len| len > MAX_ERROR_BODY as u64) {
    return Ok(HttpResponse {
      status,
      body: String::new(),
      body_state: BodyState::TooLarge,
    });
  }
  read_error_body(conn, status).await
}

/// Reads a bounded error body, distinguishing truncation from a clean end.
async fn read_error_body<IO>(mut conn: H1Conn<IO>, status: u16) -> KvResult<HttpResponse>
where
  IO: AsyncReadRent + AsyncWriteRentVec,
{
  let mut body_byte_li = Vec::new();
  loop {
    let chunk = match conn.read_body_chunk().await {
      Ok(Some(chunk)) => chunk,
      Ok(None) => return Ok(error_response(status, body_byte_li, BodyState::Complete)),
      Err(ReqError::UnexpectedEof) => {
        return Ok(error_response(status, body_byte_li, BodyState::Truncated));
      }
      Err(error) => return Err(req_error(error)),
    };
    let remain = MAX_ERROR_BODY.saturating_sub(body_byte_li.len());
    if chunk.len() > remain {
      body_byte_li.extend_from_slice(&chunk[..remain]);
      conn.consume_body(remain);
      return Ok(error_response(status, body_byte_li, BodyState::Truncated));
    }
    let cnt = chunk.len();
    body_byte_li.extend_from_slice(chunk);
    conn.consume_body(cnt);
    if body_byte_li.len() == MAX_ERROR_BODY {
      // One more chunk distinguishes an exact-size body from a cut body.
      match conn.read_body_chunk().await {
        Ok(Some(_)) => return Ok(error_response(status, body_byte_li, BodyState::Truncated)),
        Ok(None) => return Ok(error_response(status, body_byte_li, BodyState::Complete)),
        Err(ReqError::UnexpectedEof) => {
          return Ok(error_response(status, body_byte_li, BodyState::Truncated));
        }
        Err(error) => return Err(req_error(error)),
      }
    }
  }
}

/// Builds one bounded response with a lossy UTF-8 body.
fn error_response(status: u16, body_byte_li: Vec<u8>, body_state: BodyState) -> HttpResponse {
  HttpResponse {
    status,
    body: String::from_utf8_lossy(&body_byte_li).into_owned(),
    body_state,
  }
}

/// Maps one framing failure into the client error vocabulary.
fn req_error(error: ReqError) -> KvError {
  match error {
    ReqError::Timeout => KvError::Timeout(TimeoutKind::Statement),
    ReqError::Io(inner) => KvError::Grpc(GrpcError::Io(IoError::from(inner))),
    _ => KvError::RegionError("pd http request failed"),
  }
}

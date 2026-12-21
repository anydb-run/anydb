//! Minimal plain HTTP/1.1 transport shared by the PD API v2 callers.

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

/// Largest discovery body retained from one HTTP response.
pub(super) const MAX_DISCOVERY_BODY: usize = 64 * 1024;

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
  /// Bounded body retained for a non-success status or a discovery response.
  pub body: String,
  /// Whether the body was complete, truncated or declared too large.
  pub body_state: BodyState,
}

/// How one request consumes its response body.
#[derive(Debug, Clone, Copy)]
enum ResponseRead {
  /// Only the status is needed; drop the connection without reading a body.
  StatusOnly,
  /// Ignore 2xx bodies, retain a bounded diagnostic body for failures.
  PostJson,
  /// Require a bounded full text body for 2xx; reject truncation and overflow.
  Discovery,
}

/// Posts a JSON body and returns the status with a bounded error body.
pub async fn post_json(
  base_url: &str,
  path: &str,
  body: &str,
  budget: TimeoutBudget,
) -> KvResult<HttpResponse> {
  request("POST", base_url, path, body, budget, ResponseRead::PostJson).await
}

/// Issues one plain HTTP GET and returns a bounded complete response text.
pub(super) async fn get_text(
  base_url: &str,
  path: &str,
  budget: TimeoutBudget,
) -> KvResult<String> {
  let response = request("GET", base_url, path, "", budget, ResponseRead::Discovery).await?;
  if !(200..300).contains(&response.status) {
    return Err(KvError::RegionError(
      "pd microservice discovery request failed",
    ));
  }
  Ok(response.body)
}

/// Sends one request whose response body is not needed.
pub(super) async fn request_status(
  method: &str,
  base_url: &str,
  path: &str,
  body: &str,
  budget: TimeoutBudget,
) -> KvResult<u16> {
  Ok(
    request(method, base_url, path, body, budget, ResponseRead::StatusOnly)
      .await?
      .status,
  )
}

/// Shared timeout and URL validation wrapper around one HTTP exchange.
async fn request(
  method: &str,
  base_url: &str,
  path: &str,
  body: &str,
  budget: TimeoutBudget,
  read: ResponseRead,
) -> KvResult<HttpResponse> {
  // TLS is intentionally rejected: the PD API v2 client speaks plain HTTP and
  // must never silently downgrade an `https` endpoint to TCP.
  if !base_url.starts_with("http://") {
    return Err(KvError::RegionError("pd url must start with http://"));
  }
  let (auth, _) = hio_req::parse_url(base_url)
    .map_err(|_| KvError::RegionError("pd url must be a plain http://host:port URL"))?;
  let fut = exchange(method, auth.host(), auth.port(), path, body, read);
  match budget.effective_deadline() {
    Some(deadline) => timeout_at(deadline, fut).await.map_err(|_| {
      KvError::Timeout(budget.expired_kind_or_default(Instant::now(), TimeoutKind::Statement))
    })?,
    None => fut.await,
  }
}

/// Writes one request and reads the response head plus the selected body mode.
async fn exchange(
  method: &str,
  host: &str,
  port: u16,
  path: &str,
  body: &str,
  read: ResponseRead,
) -> KvResult<HttpResponse> {
  let io = connect_host(host, port)
    .await
    .map_err(|error| KvError::Grpc(GrpcError::Io(error)))?;
  let mut conn = H1Conn::new(io);
  let mut head = String::with_capacity(160 + host.len() + path.len());
  if method == "GET" {
    write!(
      head,
      "GET {path} HTTP/1.1\r\nhost: {host}\r\naccept: application/json\r\nconnection: close\r\n\r\n"
    )
    .map_err(|_| KvError::RegionError("pd http request head encoding failed"))?;
  } else {
    write!(
      head,
      "{method} {path} HTTP/1.1\r\nhost: {host}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
      body.len()
    )
    .map_err(|_| KvError::RegionError("pd http request head encoding failed"))?;
  }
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
  let declared = resp
    .header("content-length")
    .and_then(|value| value.parse::<u64>().ok());
  match read {
    ResponseRead::StatusOnly => Ok(HttpResponse {
      status,
      body: String::new(),
      body_state: BodyState::Complete,
    }),
    ResponseRead::PostJson => {
      if (200..300).contains(&status) {
        // The success body is not needed; dropping the connection discards it.
        return Ok(HttpResponse {
          status,
          body: String::new(),
          body_state: BodyState::Complete,
        });
      }
      if declared.is_some_and(|len| len > MAX_ERROR_BODY as u64) {
        return Ok(HttpResponse {
          status,
          body: String::new(),
          body_state: BodyState::TooLarge,
        });
      }
      let (body_byte_li, body_state) = read_body(conn, MAX_ERROR_BODY, false).await?;
      Ok(error_response(status, body_byte_li, body_state))
    }
    ResponseRead::Discovery => {
      if !(200..300).contains(&status) {
        return Ok(HttpResponse {
          status,
          body: String::new(),
          body_state: BodyState::Complete,
        });
      }
      if declared.is_some_and(|len| len > MAX_DISCOVERY_BODY as u64) {
        return Err(KvError::RegionError(
          "pd microservice discovery body too large",
        ));
      }
      let (body_byte_li, body_state) = read_body(conn, MAX_DISCOVERY_BODY, true).await?;
      Ok(HttpResponse {
        status,
        body: String::from_utf8_lossy(&body_byte_li).into_owned(),
        body_state,
      })
    }
  }
}

/// Reads one response body up to `limit`; strict mode rejects overflow and EOF.
async fn read_body<IO>(
  mut conn: H1Conn<IO>,
  limit: usize,
  strict: bool,
) -> KvResult<(Vec<u8>, BodyState)>
where
  IO: AsyncReadRent + AsyncWriteRentVec,
{
  let mut body_byte_li = Vec::new();
  loop {
    let chunk = match conn.read_body_chunk().await {
      Ok(Some(chunk)) => chunk,
      Ok(None) => return Ok((body_byte_li, BodyState::Complete)),
      Err(ReqError::UnexpectedEof) => {
        if strict {
          return Err(KvError::RegionError(
            "pd microservice discovery response truncated",
          ));
        }
        return Ok((body_byte_li, BodyState::Truncated));
      }
      Err(error) => return Err(req_error(error)),
    };
    let cnt = chunk.len();
    let remain = limit.saturating_sub(body_byte_li.len());
    if cnt > remain {
      body_byte_li.extend_from_slice(&chunk[..remain]);
      conn.consume_body(cnt);
      if strict {
        return Err(KvError::RegionError(
          "pd microservice discovery body too large",
        ));
      }
      return Ok((body_byte_li, BodyState::Truncated));
    }
    body_byte_li.extend_from_slice(chunk);
    conn.consume_body(cnt);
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

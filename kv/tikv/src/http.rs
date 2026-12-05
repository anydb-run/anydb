//! Minimal HTTP/1.1 POST used by the PD API v2 keyspace call.

use std::str::from_utf8;

use anydb_base::TimeoutBudget;
use anydb_grpc::GrpcError;
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, LocalBuf, LocalBufMut},
  tcp::connect_host,
  time::timeout_at,
};
use hio_req::find_lf;

use crate::error::{KvError, KvResult};

/// Largest accepted HTTP response head.
const MAX_HEAD_BYTE_CNT: usize = 64 * 1024;

/// Posts a JSON body and returns the numeric response status.
pub async fn post_json(
  base_url: &str,
  path: &str,
  body: &str,
  budget: TimeoutBudget,
) -> KvResult<u16> {
  let (host, port) = parse_url(base_url)?;
  let request = format!(
    "POST {path} HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
    body.len()
  );
  let fut = exchange(host, port, request.into_bytes());
  let status = match budget.effective_deadline() {
    Some(deadline) => timeout_at(deadline, fut)
      .await
      .map_err(|_| KvError::RegionError("pd http request timed out"))??,
    None => fut.await?,
  };
  Ok(status)
}

/// Writes the request and reads the response status line.
async fn exchange(host: &str, port: u16, request: Vec<u8>) -> KvResult<u16> {
  let mut stream = connect_host(host, port)
    .await
    .map_err(|error| KvError::Grpc(GrpcError::Io(error)))?;
  let mut offset = 0;
  let mut chunk = LocalBuf::copy_from_slice(&request);
  while offset < request.len() {
    let (result, returned) = stream.write(chunk).await;
    let written = result.map_err(|error| KvError::Grpc(GrpcError::Io(error)))?;
    if written == 0 {
      return Err(KvError::Grpc(GrpcError::Closed));
    }
    offset += written;
    if offset >= request.len() {
      break;
    }
    // A short write is rare; only then is the remainder re-buffered.
    chunk = LocalBuf::copy_from_slice(&request[offset..]);
    drop(returned);
  }
  let mut acc = Vec::new();
  let mut scan_pos = 0_usize;
  let mut buf = LocalBufMut::with_shared_cap(8 * 1024);
  loop {
    let (result, returned) = stream.read(buf).await;
    buf = returned;
    let read = result.map_err(|error| KvError::Grpc(GrpcError::Io(error)))?;
    if read == 0 {
      break;
    }
    acc.extend_from_slice(buf.as_slice());
    buf.clear();
    if acc.len() > MAX_HEAD_BYTE_CNT {
      return Err(KvError::Grpc(GrpcError::Protocol(
        "pd http response head is too large",
      )));
    }
    // Advance the end-of-head scan over only the newly appended bytes.
    let mut cursor = scan_pos;
    let mut complete = false;
    while let Some(rel) = find_lf(&acc[cursor..]) {
      let idx = cursor + rel;
      if idx >= 3 && acc[idx - 3..=idx] == *b"\r\n\r\n" {
        complete = true;
        break;
      }
      cursor = idx + 1;
    }
    scan_pos = acc.len().saturating_sub(3);
    if complete {
      break;
    }
  }
  parse_status(&acc)
}

/// Extracts the status code from an HTTP response head.
fn parse_status(raw: &[u8]) -> KvResult<u16> {
  let head = raw
    .split(|byte| *byte == b'\n')
    .next()
    .ok_or(KvError::RegionError("empty pd http response"))?;
  let mut part_iter = head.split(|byte| *byte == b' ');
  let _version = part_iter.next();
  let code = part_iter
    .next()
    .ok_or(KvError::RegionError("pd http status missing"))?;
  from_utf8(code)
    .map_err(|_| KvError::RegionError("pd http status is not utf8"))?
    .trim()
    .parse::<u16>()
    .map_err(|_| KvError::RegionError("pd http status is invalid"))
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

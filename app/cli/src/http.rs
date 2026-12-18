//! HTTP client used for the PD API v2 keyspace and doctor calls.
//!
//! Transport, framing, redirects and pooling are delegated to `hio_req`; this
//! module installs the thread-local default client once per thread and maps
//! every exchange onto the CLI error vocabulary. The base URL stays a plain
//! `http://` authority because the PD API v2 endpoint is served without TLS.

use core::{cell::Cell, time::Duration};

use hio::buf::LocalBuf;
use hio_req::{Client, ReqError, install_default_client};

use crate::{
  cfg::DEFAULT_PD,
  error::{Error, Result},
};

/// Largest response body the client buffers.
const MAX_RESPONSE_BYTE: usize = 8 * 1024 * 1024;
/// Deadline for one complete PD HTTP exchange.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

thread_local! {
  /// Whether the thread-local default `hio_req` client is installed.
  static CLIENT_READY: Cell<bool> = const { Cell::new(false) };
}

/// One HTTP response with a fully buffered body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
  /// Numeric status code.
  pub status: u16,
  /// UTF-8 response body.
  pub body: String,
}

impl Response {
  /// Whether the status is in the 2xx range.
  #[inline]
  pub const fn is_success(&self) -> bool {
    self.status >= 200 && self.status < 300
  }

  /// Converts a non-success response into an error.
  pub fn ensure_success(self, url: &str) -> Result<Self> {
    if self.is_success() {
      Ok(self)
    } else {
      Err(Error::Http {
        url: String::from(url),
        status: self.status,
        body: self.body,
      })
    }
  }
}

/// Sends one request and returns the response.
pub async fn request(base: &str, method: &str, path: &str, body: Option<&str>) -> Result<Response> {
  ensure_client()?;
  let url = format!("{base}{path}");
  let builder = match method {
    "GET" => hio_req::get(url.clone()),
    "POST" => hio_req::post(url.clone()),
    "PUT" => hio_req::put(url.clone()),
    "HEAD" => hio_req::head(url.clone()),
    "DELETE" => hio_req::delete(url.clone()),
    other => {
      return Err(Error::HttpProtocol(format!(
        "unsupported PD API v2 method `{other}`"
      )));
    }
  };
  let builder = match body {
    Some(payload) => builder
      .header("content-type", "application/json")
      .body_local(LocalBuf::from_vec(payload.as_bytes().to_vec())),
    None => builder,
  };
  let response = builder
    .header("accept", "application/json")
    .timeout(REQUEST_TIMEOUT)
    .send()
    .await
    .map_err(map_req_err)?;
  let status = response.status().as_u16();
  let raw = response.into_buf();
  if raw.len() > MAX_RESPONSE_BYTE {
    return Err(Error::HttpProtocol(format!(
      "response exceeds the {MAX_RESPONSE_BYTE}-byte limit"
    )));
  }
  let text = String::from_utf8(raw.as_slice().to_vec()).map_err(|_| Error::Http {
    url: String::from(&url),
    status,
    body: String::from("<non-UTF-8 body>"),
  })?;
  Ok(Response { status, body: text })
}

/// Sends a GET request.
pub async fn get(base: &str, path: &str) -> Result<Response> {
  request(base, "GET", path, None).await
}

/// Sends a POST request with a JSON body.
pub async fn post(base: &str, path: &str, body: &str) -> Result<Response> {
  request(base, "POST", path, Some(body)).await
}

/// Installs the thread-local default `hio_req` client once.
///
/// The CLI drives one hio core per thread, so the pooled connections of the
/// default client live and die with that core.
fn ensure_client() -> Result<()> {
  if CLIENT_READY.get() {
    return Ok(());
  }
  let driver = hio::try_current_driver()
    .ok_or_else(|| Error::HttpProtocol(String::from("the PD client runs outside a hio runtime")))?;
  let client = Client::new(driver).map_err(map_req_err)?;
  install_default_client(client);
  CLIENT_READY.set(true);
  Ok(())
}

/// Maps a shared request failure onto the CLI error vocabulary.
fn map_req_err(err: ReqError) -> Error {
  if matches!(err, ReqError::Timeout) {
    Error::HttpTimeout
  } else {
    Error::HttpProtocol(err.to_string())
  }
}

/// Normalizes a PD address into an HTTP base URL.
pub fn normalize_base(value: &str) -> Result<String> {
  let text = value.trim();
  if text.is_empty() {
    return Ok(format!("http://{DEFAULT_PD}"));
  }
  if text.starts_with("https://") {
    return Err(Error::Invalid(String::from(
      "PD API v2 is served over plain HTTP",
    )));
  }
  let rest = text.strip_prefix("http://").unwrap_or(text);
  let authority = rest.split('/').next().unwrap_or(rest);
  if authority.is_empty() {
    return Err(Error::Invalid(String::from("empty PD address")));
  }
  if authority
    .bytes()
    .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
  {
    return Err(Error::Invalid(String::from(
      "PD address must not contain control or whitespace bytes",
    )));
  }
  Ok(format!("http://{authority}"))
}

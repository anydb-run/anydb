//! Webhook-style internal HTTP request, response, and execution quota types.

/// HTTP request method supported by worker invocations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerMethod {
  /// HTTP `GET`.
  Get,
  /// HTTP `HEAD`.
  Head,
  /// HTTP `POST`.
  Post,
  /// HTTP `PUT`.
  Put,
  /// HTTP `PATCH`.
  Patch,
  /// HTTP `DELETE`.
  Delete,
  /// HTTP `OPTIONS`.
  Options,
}

impl WorkerMethod {
  /// Returns the uppercase wire method token.
  #[inline]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::Get => "GET",
      Self::Head => "HEAD",
      Self::Post => "POST",
      Self::Put => "PUT",
      Self::Patch => "PATCH",
      Self::Delete => "DELETE",
      Self::Options => "OPTIONS",
    }
  }
}

/// Owned HTTP header name/value pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeaderItem {
  /// Header field name.
  pub name: Box<str>,
  /// Header field value.
  pub val: Box<str>,
}

impl HeaderItem {
  /// Constructs one header pair.
  pub fn new(name: impl Into<Box<str>>, val: impl Into<Box<str>>) -> Self {
    Self {
      name: name.into(),
      val: val.into(),
    }
  }
}

/// Internal webhook-style HTTP request handed to a worker or `FetchHost`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerReq {
  /// HTTP method.
  pub method: WorkerMethod,
  /// Target URL (absolute for outbound `fetch`, or path+query for internal triggers).
  pub url: Box<str>,
  /// Request headers.
  pub header_li: Vec<HeaderItem>,
  /// Optional request payload bytes.
  pub body: Vec<u8>,
}

/// Bounded HTTP response returned by a worker or `FetchHost`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRes {
  /// Numeric HTTP status code.
  pub status: u16,
  /// Response headers.
  pub header_li: Vec<HeaderItem>,
  /// Response payload bytes bounded by `WorkerQuota::max_res_byte`.
  pub body: Vec<u8>,
}

/// Resource limits enforced on a single worker invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerQuota {
  /// Maximum CPU execution time in milliseconds.
  pub max_cpu_ms: u32,
  /// Maximum heap memory in bytes.
  pub max_mem_byte: usize,
  /// Maximum number of outbound `fetch` calls per invocation.
  pub max_fetch_count: u32,
  /// Maximum accepted response body size in bytes.
  pub max_res_byte: usize,
  /// Maximum HTTP redirects followed per outbound `fetch`.
  pub max_redirect: u32,
  /// Default wall-clock timeout for outbound network operations in milliseconds.
  pub timeout_ms: u64,
}

impl Default for WorkerQuota {
  fn default() -> Self {
    Self {
      max_cpu_ms: 500,
      max_mem_byte: 64 * 1024 * 1024,
      max_fetch_count: 16,
      max_res_byte: 4 * 1024 * 1024,
      max_redirect: 5,
      timeout_ms: 10_000,
    }
  }
}

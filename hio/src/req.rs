//! Thread-local HTTP client bound to the active platform driver.

// `Method` and `StatusCode` are the same `hio_http_base::vocab` types the
// server facade re-exports, so one value matches both sides.
pub use hio_http_base::vocab::{Method, StatusCode};
#[cfg(feature = "http2")]
pub use hio_req::HpackField;
pub use hio_req::{
  AlpnPolicy, ConnPool, DefaultRequestBuilder, DefaultResponse, H1Conn, HOST_INLINE_MAX, Head,
  HeaderPair, HeaderRef, MethodSpec, PoolCfg, PoolReclaim, PooledConn, ReqDriver, ReqError, ReqTcp,
  Result, Scheme, SmolAuth, Version, before_hop, clear_default_client, custom_method, delete, get,
  head, hop_keep_body, hop_to_get, install_default_client, is_credential_field, is_redirect_status,
  mid, options, origin_url, parse_url, patch, post, put, redirect_target, request,
};
#[cfg(feature = "http2")]
pub use hio_req::{H2Conn, H2Head, H2Io, H2Stream};

use crate::rt::PlatDriver;

/// Platform-specialized request body.
pub type Body = hio_req::Body<PlatDriver>;

/// Platform-specialized request client.
pub type Client = hio_req::Client<PlatDriver>;

/// Platform-specialized request client builder.
pub type ClientBuilder = hio_req::ClientBuilder<PlatDriver>;

/// Platform-specialized request.
pub type Request<'a> = hio_req::Request<'a, PlatDriver>;

/// Platform-specialized request builder.
pub type RequestBuilder<'a> = hio_req::RequestBuilder<'a, PlatDriver>;

/// Platform-specialized response.
pub type Response = hio_req::Response<PlatDriver>;

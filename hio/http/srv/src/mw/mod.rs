//! Generic HTTP middleware for `hio_srv`, enabled by the `mw` feature.
//!
//! The module knows nothing about RPC framing, device cookies or captcha
//! tokens. It only reads the request head, the connected peer and the request
//! attributes.

mod auth;
mod cors;
mod limit;
mod real_ip;
mod trace;

pub use self::{
  auth::{BearerAuthLayer, BearerAuthLayerSvc, ct_eq, verify_bearer},
  cors::{Cors, CorsOrigin},
  limit::{BodyLimit, BodyLimitSvc},
  real_ip::{Ip, RealIp, real_ip_of, real_ip_of_attr, set_real_ip},
  trace::{DurFmt, TraceLog},
};

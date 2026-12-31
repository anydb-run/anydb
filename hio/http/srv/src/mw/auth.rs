//! Constant-time Bearer token authentication middleware.

use std::rc::Rc;

pub use crypto_base::ct_eq;
use hio_http_base::vocab::StatusCode;

use crate::{Ctx as SrvCtx, Layer, Response, Service};

/// Validates an HTTP `Authorization: Bearer <token>` field against `expected` in constant time.
///
/// An empty `expected` secret always fails closed.
#[inline]
#[must_use]
pub fn verify_bearer(auth_header: Option<&str>, expected: &str) -> bool {
  if expected.is_empty() {
    return false;
  }
  let Some(auth) = auth_header else {
    return false;
  };
  let Some((scheme, token)) = auth.split_once(' ') else {
    return false;
  };
  if !scheme.eq_ignore_ascii_case("Bearer") {
    return false;
  }
  ct_eq(token.as_bytes(), expected.as_bytes())
}

/// Zero-allocation constant-time Bearer authentication middleware.
///
/// Empty or absent tokens fail closed with `401 Unauthorized` and a static
/// `WWW-Authenticate: Bearer` header without touching or buffering the body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BearerAuthLayer {
  primary: Option<Rc<str>>,
  secondary: Option<Rc<str>>,
}

impl BearerAuthLayer {
  /// Builds an authentication layer requiring `Authorization: Bearer <token>`.
  ///
  /// Passing an empty string configures a fail-closed layer that rejects all requests.
  #[inline]
  #[must_use]
  pub fn new(token: impl Into<Rc<str>>) -> Self {
    let token: Rc<str> = token.into();
    let primary = (!token.is_empty()).then_some(token);
    Self {
      primary,
      secondary: None,
    }
  }

  /// Builds an authentication layer from an optional token, failing closed when `None` or empty.
  #[inline]
  #[must_use]
  pub fn optional(token: Option<&str>) -> Self {
    Self {
      primary: token.filter(|tok| !tok.is_empty()).map(Rc::from),
      secondary: None,
    }
  }

  /// Attaches a secondary accepted Bearer token (e.g. during zero-downtime secret rotation).
  #[inline]
  #[must_use]
  pub fn with_secondary(mut self, token: Option<&str>) -> Self {
    self.secondary = token.filter(|tok| !tok.is_empty()).map(Rc::from);
    self
  }

  /// Verifies `ctx`'s `Authorization` header against configured secrets without short-circuiting.
  #[inline]
  pub fn authorize<S>(&self, ctx: &SrvCtx<S>) -> bool {
    let auth = ctx.header("authorization");
    let primary_ok = self
      .primary
      .as_deref()
      .is_some_and(|tok| verify_bearer(auth, tok));
    let secondary_ok = self
      .secondary
      .as_deref()
      .is_some_and(|tok| verify_bearer(auth, tok));
    primary_ok | secondary_ok
  }
}

/// Service produced by [`BearerAuthLayer`].
pub struct BearerAuthLayerSvc<Inner> {
  inner: Inner,
  cfg: BearerAuthLayer,
}

impl<Inner> Layer<Inner> for BearerAuthLayer {
  type Service = BearerAuthLayerSvc<Inner>;

  #[inline]
  fn wrap(&self, inner: Inner) -> Self::Service {
    BearerAuthLayerSvc {
      inner,
      cfg: self.clone(),
    }
  }
}

impl<S, Inner: Service<S>> Service<S> for BearerAuthLayerSvc<Inner> {
  async fn call(&self, ctx: SrvCtx<S>) -> Response {
    if !self.cfg.authorize(&ctx) {
      return Response::new(StatusCode::UNAUTHORIZED).header("www-authenticate", "Bearer");
    }
    self.inner.call(ctx).await
  }
}

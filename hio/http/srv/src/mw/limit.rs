//! Request body size middleware.

use hio_http_base::vocab::StatusCode;

use crate::{Ctx as SrvCtx, Layer, Response, Service};

/// Rejects requests whose body exceeds a byte limit.
///
/// The limit covers both server modes: a buffered request is measured on the
/// collected bytes, and a streaming request ([`crate::SrvCfg::with_stream_body`])
/// on the length the head declares, so the limit still rejects a body the server
/// never buffered. A stream of unknown length is bounded by the handler's own
/// [`crate::Ctx::read_body`] ceiling and by [`crate::SrvCfg::with_max_body_len`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodyLimit {
  /// Maximum accepted body length.
  max: usize,
}

impl BodyLimit {
  /// Builds the middleware with one byte limit.
  #[inline]
  pub const fn new(max: usize) -> Self {
    Self { max }
  }

  /// Whether `ctx` carries a declared or buffered body above `max`.
  fn exceeded<S>(max: usize, ctx: &SrvCtx<S>) -> bool {
    let wire_len = ctx
      .header("content-length")
      .and_then(|raw| raw.trim().parse::<u64>().ok());
    wire_len.is_some_and(|len| len > max as u64)
      || ctx.body_len_hint().is_some_and(|len| len > max as u64)
      || ctx.body().len() > max
  }
}

/// Service produced by [`BodyLimit`].
pub struct BodyLimitSvc<Inner> {
  /// Wrapped service.
  inner: Inner,
  /// Byte limit.
  cfg: BodyLimit,
}

impl<Inner> Layer<Inner> for BodyLimit {
  type Service = BodyLimitSvc<Inner>;

  #[inline]
  fn wrap(&self, inner: Inner) -> Self::Service {
    BodyLimitSvc { inner, cfg: *self }
  }
}

impl<S, Inner: Service<S>> Service<S> for BodyLimitSvc<Inner> {
  async fn call(&self, ctx: SrvCtx<S>) -> Response {
    if BodyLimit::exceeded(self.cfg.max, &ctx) {
      return Response::new(StatusCode::PAYLOAD_TOO_LARGE);
    }
    ctx.cap_stream_body_limit(self.cfg.max);
    self.inner.call(ctx).await
  }
}

//! Zero-box middleware pipeline built on Rust 2024 [`AsyncFn`] bounds.
//!
//! A service is any callable `AsyncFn(Req) -> Result<Res>`, which includes an
//! async closure, a plain async function and a `&Client`. A middleware wraps a
//! service and receives a [`Next`] handle to it; [`pipe`] and [`Middleware`]
//! compose both without a `Box<dyn ...>` allocation, so the whole stack
//! monomorphizes and inlines at the call site.
//!
//! The [`Mid`] trait exists for the constructors in this module: a trait method
//! may stay generic over the inner service, while an async closure returned by a
//! helper cannot be generic over it. A `Mid` value therefore stays allocation
//! free and is applied to the concrete service with [`Middleware::with_mid`] or
//! `RequestBuilder::send_with`. Raw `AsyncFn` middlewares use
//! [`Middleware::with`] / [`pipe`] directly.

use std::{future::Future, time::Duration};

use hio_ctrl::{DeadlineNs, ExpBackoff};
use hio_dns::DnsError;
use hio_exec::{now_ns, sleep, timeout};

use crate::error::{ReqError, Result, is_transient_kind};

/// RFC 9113 `INTERNAL_ERROR` code, kept local so a plain HTTP/1 build needs no
/// HTTP/2 frame crate.
const CODE_INTERNAL: u32 = 0x2;
/// RFC 9113 `REFUSED_STREAM` code.
const CODE_REFUSED: u32 = 0x7;
/// RFC 9113 `CANCEL` code.
const CODE_CANCEL: u32 = 0x8;
/// RFC 9113 `ENHANCE_YOUR_CALM` code.
const CODE_CALM: u32 = 0xb;

/// Handle to the next service of a middleware chain.
///
/// The wrapped service is borrowed for the lifetime of one call, so composing a
/// middleware allocates nothing and copies no service state.
pub struct Next<F> {
  /// Inner service.
  svc: F,
}

impl<F> Next<F> {
  /// Wraps the inner service.
  #[inline]
  pub const fn new(svc: F) -> Self {
    Self { svc }
  }

  /// Borrows the inner service.
  #[inline]
  pub const fn inner(&self) -> &F {
    &self.svc
  }

  /// Calls the inner service.
  pub async fn run<Req, Res>(&self, req: Req) -> Result<Res>
  where
    F: AsyncFn(Req) -> Result<Res>,
  {
    (self.svc)(req).await
  }
}

/// Composes one middleware over a service.
///
/// Both arguments stay concrete, so the returned closure keeps the whole chain
/// monomorphic.
pub fn pipe<S, M, Req, Res>(svc: S, mid: M) -> impl AsyncFn(Req) -> Result<Res>
where
  S: AsyncFn(Req) -> Result<Res>,
  M: AsyncFn(Req, Next<&S>) -> Result<Res>,
{
  async move |req| mid(req, Next::new(&svc)).await
}

/// Service wrapped by a chain of middleware.
pub struct Middleware<S> {
  /// Innermost service.
  svc: S,
}

impl<S> Middleware<S> {
  /// Wraps a service that no middleware decorates yet.
  #[inline]
  pub const fn new(svc: S) -> Self {
    Self { svc }
  }

  /// Calls the wrapped service.
  pub async fn run<Req, Res>(&self, req: Req) -> Result<Res>
  where
    S: AsyncFn(Req) -> Result<Res>,
  {
    (self.svc)(req).await
  }

  /// Adds one raw `AsyncFn` middleware around the wrapped service.
  pub fn with<M, Req, Res>(self, mid: M) -> Middleware<impl AsyncFn(Req) -> Result<Res>>
  where
    S: AsyncFn(Req) -> Result<Res>,
    M: AsyncFn(Req, Next<&S>) -> Result<Res>,
  {
    let svc = self.svc;
    Middleware::new(pipe(svc, mid))
  }

  /// Adds one [`Mid`] constructor around the wrapped service.
  pub fn with_mid<M, Req, Res>(self, mid: M) -> Middleware<impl AsyncFn(Req) -> Result<Res>>
  where
    S: AsyncFn(Req) -> Result<Res>,
    M: Mid<Req, Res>,
  {
    let svc = self.svc;
    Middleware::new(async move |req| mid.run(req, Next::new(&svc)).await)
  }
}

/// Middleware that a generic constructor can implement.
///
/// Unlike an `AsyncFn` middleware, the service type is a method parameter, so a
/// returned helper value never has to name it. Every implementation is applied
/// to one concrete service and therefore monomorphizes just like [`pipe`].
pub trait Mid<Req, Res> {
  /// Runs the middleware around `next`.
  fn run<S>(&self, req: Req, next: Next<&S>) -> impl Future<Output = Result<Res>>
  where
    S: AsyncFn(Req) -> Result<Res>;
}

/// Request facts the retry middleware needs.
pub trait RetryReq {
  /// Whether repeating the request cannot change server state.
  fn is_idempotent(&self) -> bool;

  /// Builds an independent copy for a retry.
  ///
  /// Returns `None` when the body cannot be replayed, such as an open file.
  fn retry_clone(&self) -> Option<Self>
  where
    Self: Sized;
}

/// Request mutation used by the header middleware.
pub trait HeaderTarget {
  /// Whether the field named `name` is already present.
  fn has_header(&self, name: &str) -> bool;

  /// Appends one field.
  fn put_header(&mut self, name: &str, val: &str);
}

/// Retry policy of [`RetryMid`].
#[derive(Debug, Clone, Copy)]
pub struct RetryCfg {
  /// Maximum number of retries after the first attempt.
  max_retry: u32,
  /// Base delay between attempts; `None` retries immediately.
  delay: Option<Duration>,
  /// Whether the delay doubles on every attempt.
  backoff: bool,
  /// Total budget covering every attempt and retry delay.
  budget: Option<Duration>,
}

/// Largest exponent the exponential delay doubles to before saturating.
const MAX_BACKOFF_SHIFT: u32 = 6;

impl RetryCfg {
  /// Two retries, no delay, and the built-in transient predicate.
  #[inline]
  pub const fn new() -> Self {
    Self {
      max_retry: 2,
      delay: None,
      backoff: false,
      budget: None,
    }
  }

  /// Sets how many times a failed idempotent request is repeated.
  #[inline]
  pub const fn with_max_retry(mut self, cnt: u32) -> Self {
    self.max_retry = cnt;
    self
  }

  /// Sets the base delay between attempts.
  #[inline]
  pub const fn with_delay(mut self, delay: Duration) -> Self {
    self.delay = Some(delay);
    self
  }

  /// Selects whether the delay doubles on every attempt.
  #[inline]
  pub const fn with_backoff(mut self, backoff: bool) -> Self {
    self.backoff = backoff;
    self
  }

  /// Sets the total budget covering every attempt and retry delay.
  #[inline]
  pub const fn with_budget(mut self, budget: Duration) -> Self {
    self.budget = Some(budget);
    self
  }

  /// Built-in classifier for a connection or lookup that failed without a response.
  fn is_transient(err: &ReqError) -> bool {
    match err {
      ReqError::UnexpectedEof | ReqError::Timeout => true,
      ReqError::Dns(DnsError::Timeout | DnsError::ServerFail) => true,
      ReqError::Dns(DnsError::Io(err)) => is_transient_kind(err.kind().to_std()),
      // CANCEL, INTERNAL_ERROR, REFUSED_STREAM and ENHANCE_YOUR_CALM are
      // transient: the peer or the connection changed, not the request.
      ReqError::H2 { code, .. } => {
        matches!(
          *code,
          CODE_CANCEL | CODE_INTERNAL | CODE_REFUSED | CODE_CALM
        )
      }
      ReqError::Io(err) => is_transient_kind(err.kind()),
      _ => false,
    }
  }

  /// Builds the jittered exponential policy from the configured delay.
  fn backoff_policy(&self) -> Option<ExpBackoff> {
    let base = self.delay?;
    if base.is_zero() {
      return None;
    }
    let cap = if self.backoff {
      base.saturating_mul(1u32 << MAX_BACKOFF_SHIFT)
    } else {
      base
    };
    Some(ExpBackoff::from_duration(base, cap))
  }
}

impl Default for RetryCfg {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Middleware that repeats a replayable idempotent request.
#[derive(Debug, Clone, Copy)]
pub struct RetryMid {
  /// Retry policy.
  cfg: RetryCfg,
}

/// Builds the retry middleware.
#[inline]
pub const fn retry_mid(cfg: RetryCfg) -> RetryMid {
  RetryMid { cfg }
}

impl<Req, Res> Mid<Req, Res> for RetryMid
where
  Req: RetryReq,
{
  async fn run<S>(&self, mut req: Req, next: Next<&S>) -> Result<Res>
  where
    S: AsyncFn(Req) -> Result<Res>,
  {
    if self.cfg.max_retry == 0 || !req.is_idempotent() {
      return next.run(req).await;
    }
    let deadline = self
      .cfg
      .budget
      .map(|dur| now_ns().saturating_add(crate::ns_saturating(dur)));
    let check = DeadlineNs::new(deadline);
    let policy = self.cfg.backoff_policy();
    let mut attempt = 0u32;
    loop {
      let backup = req.retry_clone();
      let outcome = match deadline {
        None => next.run(req).await,
        Some(_) => {
          let now = now_ns();
          if check.is_expired(now) {
            return Err(ReqError::Timeout);
          }
          let left = check.remaining(now).unwrap_or_default();
          match timeout(left, next.run(req)).await {
            Ok(out) => out,
            Err(_) => return Err(ReqError::Timeout),
          }
        }
      };
      match outcome {
        Ok(out) => return Ok(out),
        Err(err) => {
          if attempt >= self.cfg.max_retry || !RetryCfg::is_transient(&err) {
            return Err(err);
          }
          let Some(next_req) = backup else {
            return Err(err);
          };
          attempt += 1;
          if let Some(policy) = policy {
            let mut delay = policy.delay(attempt - 1);
            if deadline.is_some() {
              let now = now_ns();
              if check.is_expired(now) {
                return Err(ReqError::Timeout);
              }
              let left = check.remaining(now).unwrap_or_default();
              if delay >= left {
                return Err(ReqError::Timeout);
              }
              delay = delay.min(left);
            }
            if !delay.is_zero() {
              sleep(delay).await;
            }
            if deadline.is_some() && check.is_expired(now_ns()) {
              return Err(ReqError::Timeout);
            }
          } else if deadline.is_some() && check.is_expired(now_ns()) {
            return Err(ReqError::Timeout);
          }
          req = next_req;
        }
      }
    }
  }
}

/// Middleware that bounds one attempt with a deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeoutMid {
  /// Maximum time of one attempt.
  dur: Duration,
}

/// Builds the timeout middleware.
#[inline]
pub const fn timeout_mid(dur: Duration) -> TimeoutMid {
  TimeoutMid { dur }
}

impl<Req, Res> Mid<Req, Res> for TimeoutMid {
  async fn run<S>(&self, req: Req, next: Next<&S>) -> Result<Res>
  where
    S: AsyncFn(Req) -> Result<Res>,
  {
    match timeout(self.dur, next.run(req)).await {
      Ok(out) => out,
      Err(_) => Err(ReqError::Timeout),
    }
  }
}

/// Middleware that injects one default field when the request lacks it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeaderMid {
  /// Field name.
  name: Box<str>,
  /// Field value.
  val: Box<str>,
}

/// Builds a middleware injecting `name: val` when absent.
///
/// A name outside the RFC 9110 token grammar is rejected by the encoder when
/// the request is sent, so the builder itself stays infallible.
pub fn header_mid(name: impl Into<Box<str>>, val: impl Into<Box<str>>) -> HeaderMid {
  HeaderMid {
    name: name.into(),
    val: val.into(),
  }
}

/// Builds a middleware injecting `authorization: Bearer <token>`.
#[inline]
pub fn bearer_auth_mid(token: impl AsRef<str>) -> HeaderMid {
  header_mid("authorization", format!("Bearer {}", token.as_ref()))
}

impl<Req, Res> Mid<Req, Res> for HeaderMid
where
  Req: HeaderTarget,
{
  async fn run<S>(&self, mut req: Req, next: Next<&S>) -> Result<Res>
  where
    S: AsyncFn(Req) -> Result<Res>,
  {
    if !req.has_header(&self.name) {
      req.put_header(&self.name, &self.val);
    }
    next.run(req).await
  }
}

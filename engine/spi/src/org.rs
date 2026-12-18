//! Cross-engine org teardown seam.
//!
//! The control plane owns the durable org deletion transaction, while each
//! storage engine owns the physical reclaim of its own keyspace. A protocol
//! engine registers one [`OrgDestroyHook`] per thread, so the PostgreSQL DDL
//! path can drive a two-phase drop without depending on the Valkey store crate.

use core::{fmt, future::Future, pin::Pin};
use std::{error::Error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget};

/// Failure raised by one engine org-destroy implementation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrgDestroyError(pub String);

impl OrgDestroyError {
  /// Builds one engine cleanup failure from a displayable source.
  #[must_use]
  pub fn new(err: impl fmt::Display) -> Self {
    Self(err.to_string())
  }
}

impl fmt::Display for OrgDestroyError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl Error for OrgDestroyError {}

/// Engine-side two-phase cleanup of one permanently dropped org.
///
/// `prepare` freezes the engine namespace and returns an opaque durable reclaim
/// token naming the retired generation. A token of zero means the engine was
/// offline during the drop; `finish` must reserve the current generation before
/// reclaiming it. After a failed control-plane delete the org may still have
/// written into the generation that `prepare` advanced to, so `finish`
/// reclaims every generation from the token through the current one. `finish`
/// must be idempotent and must not touch a later generation once its own
/// pending marker is gone, so a retried drop can never erase a recreated org.
pub trait OrgDestroySpi {
  /// Failure raised when planning or executing one cleanup.
  type Error: fmt::Display;

  /// Freezes the engine namespace of `org_id` and returns its reclaim token.
  fn prepare_org_destroy(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<u64, Self::Error>>;

  /// Reclaims the exact engine state named by `reclaim_token`.
  fn finish_org_destroy(
    &self,
    org_id: OrgId,
    reclaim_token: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(), Self::Error>>;
}

/// Callback pair implementing one engine's [`OrgDestroySpi`].
type PrepareFn = dyn for<'a> Fn(
  &'a OrgId,
  TimeoutBudget,
)
  -> Pin<Box<dyn Future<Output = Result<u64, OrgDestroyError>> + 'a>>;
/// Finish callback type of [`OrgDestroyHook`].
type FinishFn = dyn for<'a> Fn(
  &'a OrgId,
  u64,
  TimeoutBudget,
) -> Pin<Box<dyn Future<Output = Result<(), OrgDestroyError>> + 'a>>;

/// Type-erased org teardown hook registered by a runtime assembly layer.
#[derive(Clone)]
pub struct OrgDestroyHook {
  prepare: Rc<PrepareFn>,
  finish: Rc<FinishFn>,
}

impl OrgDestroyHook {
  /// Wraps one statically dispatched engine implementation into a hook.
  #[must_use]
  pub fn new<S>(spi: Rc<S>) -> Self
  where
    S: OrgDestroySpi + 'static,
  {
    let prepare_spi = Rc::clone(&spi);
    let prepare: Rc<PrepareFn> = Rc::new(move |org_id, budget| {
      let spi = Rc::clone(&prepare_spi);
      Box::pin(async move {
        spi
          .prepare_org_destroy(*org_id, budget)
          .await
          .map_err(OrgDestroyError::new)
      })
    });
    let finish_spi = spi;
    let finish: Rc<FinishFn> = Rc::new(move |org_id, token, budget| {
      let spi = Rc::clone(&finish_spi);
      Box::pin(async move {
        spi
          .finish_org_destroy(*org_id, token, budget)
          .await
          .map_err(OrgDestroyError::new)
      })
    });
    Self { prepare, finish }
  }

  /// Reserves the exact engine state to reclaim and returns its token.
  pub async fn prepare(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<u64, OrgDestroyError> {
    (self.prepare)(&org_id, budget).await
  }

  /// Reclaims the state named by `reclaim_token`.
  pub async fn finish(
    &self,
    org_id: OrgId,
    reclaim_token: u64,
    budget: TimeoutBudget,
  ) -> Result<(), OrgDestroyError> {
    (self.finish)(&org_id, reclaim_token, budget).await
  }
}

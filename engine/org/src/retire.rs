//! Thread-local registry of per-engine database retirement hooks.
//!
//! A database retirement first freezes login on the control plane, then hands
//! the generation to the owning engine. The engine confirms that existing
//! sessions are terminated and final usage is collected before reclaiming
//! business data in bounded batches. The durable task keeps the resume cursor,
//! so a failed or restarted runtime continues from the last committed batch.

use core::{fmt, future::Future, pin::Pin, result::Result};
use std::{cell::RefCell, error::Error as StdError, rc::Rc};

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget};

use crate::error::{Error, Result as OrgResult};

/// Failure raised by one engine database-retirement implementation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbRetireError(pub String);

impl DbRetireError {
  /// Builds one retirement failure from a displayable source.
  #[must_use]
  pub fn new(err: impl fmt::Display) -> Self {
    Self(err.to_string())
  }
}

impl fmt::Display for DbRetireError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl StdError for DbRetireError {}

/// Identity of one retiring database generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DbRetireTarget {
  /// Org owning the retiring resource.
  pub org_id: OrgId,
  /// Engine owning the physical database.
  pub engine: EngineKind,
  /// Stable database identifier.
  pub db_id: DatabaseId,
  /// Provision generation of the retired resource.
  pub generation: u64,
}

impl DbRetireTarget {
  /// Builds one retirement target.
  #[inline]
  pub const fn new(org_id: OrgId, engine: EngineKind, db_id: DatabaseId, generation: u64) -> Self {
    Self {
      org_id,
      engine,
      db_id,
      generation,
    }
  }
}

/// Result of one bounded cleanup batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbCleanupBatch {
  /// Cursor of the next batch; ignored when `done` is true.
  pub cursor: Vec<u8>,
  /// Whether no business data remains.
  pub done: bool,
}

/// Engine-side retirement of one database generation.
///
/// `prepare_db_retire` must reject new authorization and login for the exact
/// generation, terminate existing sessions and collect final usage. Once it
/// returns, `cleanup_db_batch` reclaims one bounded batch starting at `cursor`.
/// Both calls must be idempotent for the same generation and cursor.
pub trait DbRetireSpi {
  /// Failure raised when preparing or cleaning one generation.
  type Error: fmt::Display;

  /// Freezes login, terminates sessions and collects final usage.
  fn prepare_db_retire(
    &self,
    target: DbRetireTarget,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(), Self::Error>>;

  /// Reclaims one bounded batch of business data for the generation.
  fn cleanup_db_batch(
    &self,
    target: DbRetireTarget,
    cursor: &[u8],
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<DbCleanupBatch, Self::Error>>;
}

/// Callback type that freezes one database generation.
type PrepareDbFn =
  dyn Fn(DbRetireTarget, TimeoutBudget) -> Pin<Box<dyn Future<Output = Result<(), DbRetireError>>>>;

/// Callback type that reclaims one bounded cleanup batch.
type CleanupDbFn =
  dyn for<'a> Fn(
    DbRetireTarget,
    &'a [u8],
    TimeoutBudget,
  ) -> Pin<Box<dyn Future<Output = Result<DbCleanupBatch, DbRetireError>> + 'a>>;

/// Type-erased engine retirement hook registered by a runtime assembly.
#[derive(Clone)]
pub struct DbRetireHook {
  prepare: Rc<PrepareDbFn>,
  cleanup: Rc<CleanupDbFn>,
}

impl DbRetireHook {
  /// Wraps one statically dispatched engine implementation into a hook.
  #[must_use]
  pub fn new<S>(spi: Rc<S>) -> Self
  where
    S: DbRetireSpi + 'static,
  {
    let prepare_spi = Rc::clone(&spi);
    let prepare: Rc<PrepareDbFn> = Rc::new(move |target, budget| {
      let spi = Rc::clone(&prepare_spi);
      Box::pin(async move {
        spi
          .prepare_db_retire(target, budget)
          .await
          .map_err(DbRetireError::new)
      })
    });
    let cleanup_spi = spi;
    let cleanup: Rc<CleanupDbFn> = Rc::new(move |target, cursor, budget| {
      let spi = Rc::clone(&cleanup_spi);
      Box::pin(async move {
        spi
          .cleanup_db_batch(target, cursor, budget)
          .await
          .map_err(DbRetireError::new)
      })
    });
    Self { prepare, cleanup }
  }

  /// Freezes login, terminates sessions and collects final usage.
  pub async fn prepare(
    &self,
    target: DbRetireTarget,
    budget: TimeoutBudget,
  ) -> Result<(), DbRetireError> {
    (self.prepare)(target, budget).await
  }

  /// Reclaims one bounded cleanup batch.
  pub async fn cleanup(
    &self,
    target: DbRetireTarget,
    cursor: &[u8],
    budget: TimeoutBudget,
  ) -> Result<DbCleanupBatch, DbRetireError> {
    (self.cleanup)(target, cursor, budget).await
  }
}

thread_local! {
  /// Registered retirement hook per engine on the current worker core thread.
  static HOOK_LI: RefCell<Vec<(EngineKind, DbRetireHook)>> = const { RefCell::new(Vec::new()) };
}

/// Registers the database-retirement hook of one engine on the current thread.
pub fn register_db_retire_hook(engine: EngineKind, hook: DbRetireHook) {
  HOOK_LI.with(|slot| {
    let mut hook_li = slot.borrow_mut();
    if let Some((_, current)) = hook_li.iter_mut().find(|(kind, _)| *kind == engine) {
      *current = hook;
    } else {
      hook_li.push((engine, hook));
    }
  });
}

/// Registers the database-retirement handler of one engine on the current thread.
pub fn register_db_retire_handler<S>(engine: EngineKind, handler: Rc<S>)
where
  S: DbRetireSpi + 'static,
{
  register_db_retire_hook(engine, DbRetireHook::new(handler));
}

/// Removes the database-retirement hook of one engine on the current thread.
pub fn unregister_db_retire_hook(engine: EngineKind) {
  HOOK_LI.with(|slot| {
    slot.borrow_mut().retain(|(kind, _)| *kind != engine);
  });
}

fn hook_of(engine: EngineKind) -> Option<DbRetireHook> {
  HOOK_LI.with(|slot| {
    slot
      .borrow()
      .iter()
      .find(|(kind, _)| *kind == engine)
      .map(|(_, hook)| hook.clone())
  })
}

/// Runs one engine prepare step; `Ok(None)` means the engine is offline here.
pub(crate) async fn prepare_db_retire(
  target: DbRetireTarget,
  budget: TimeoutBudget,
) -> OrgResult<Option<()>> {
  let Some(hook) = hook_of(target.engine) else {
    return Ok(None);
  };
  hook
    .prepare(target, budget)
    .await
    .map(Some)
    .map_err(|err| Error::DbRetire(err.to_string()))
}

/// Runs one engine cleanup batch; `Ok(None)` means the engine is offline here.
pub(crate) async fn cleanup_db_batch(
  target: DbRetireTarget,
  cursor: &[u8],
  budget: TimeoutBudget,
) -> OrgResult<Option<DbCleanupBatch>> {
  let Some(hook) = hook_of(target.engine) else {
    return Ok(None);
  };
  hook
    .cleanup(target, cursor, budget)
    .await
    .map(Some)
    .map_err(|err| Error::DbRetire(err.to_string()))
}

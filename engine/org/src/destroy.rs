//! Thread-local registry of per-engine org-destroy hooks.
//!
//! A worker core runs one event loop thread, so each core registers the
//! cleanup hook of every engine it hosts without global synchronization or
//! `Send` bounds. The control-plane delete path consults this registry to plan
//! the exact generation of each engine before removing the org directory.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{EngineKind, OrgId, TimeoutBudget};
use anydb_engine_spi::OrgDestroyHook;
pub use anydb_engine_spi::{OrgDestroyError, OrgDestroySpi};

use crate::error::{Error, Result};

thread_local! {
  /// Registered hook per engine on the current worker core thread.
  static HOOK_LI: RefCell<Vec<(EngineKind, OrgDestroyHook)>> = const { RefCell::new(Vec::new()) };
}

/// Registers the org-destroy hook of one engine on the current thread.
///
/// A repeated registration replaces the previous hook of the same engine, so a
/// restarted runtime never keeps a stale closure from the previous scope.
pub fn register_org_destroy_hook(engine: EngineKind, hook: OrgDestroyHook) {
  HOOK_LI.with(|slot| {
    let mut hook_li = slot.borrow_mut();
    if let Some((_, current)) = hook_li.iter_mut().find(|(kind, _)| *kind == engine) {
      *current = hook;
    } else {
      hook_li.push((engine, hook));
    }
  });
}

/// Registers the org-destroy handler of one engine on the current thread.
pub fn register_org_destroy_handler<S>(engine: EngineKind, handler: Rc<S>)
where
  S: OrgDestroySpi + 'static,
{
  register_org_destroy_hook(engine, OrgDestroyHook::new(handler));
}

/// Removes the org-destroy hook of one engine on the current thread.
pub fn unregister_org_destroy_hook(engine: EngineKind) {
  HOOK_LI.with(|slot| {
    slot.borrow_mut().retain(|(kind, _)| *kind != engine);
  });
}

/// Whether an org-destroy hook of `engine` is registered on the current thread.
pub fn has_org_destroy_handler(engine: EngineKind) -> bool {
  HOOK_LI.with(|slot| slot.borrow().iter().any(|(kind, _)| *kind == engine))
}

/// Crate-internal alias used by the org deletion planner.
pub(crate) fn has_org_destroy_hook(engine: EngineKind) -> bool {
  has_org_destroy_handler(engine)
}

/// Returns the registered hook of `engine`, borrowing its `Rc` clone.
fn hook_of(engine: EngineKind) -> Option<OrgDestroyHook> {
  HOOK_LI.with(|slot| {
    slot
      .borrow()
      .iter()
      .find(|(kind, _)| *kind == engine)
      .map(|(_, hook)| hook.clone())
  })
}

/// Plans the cleanup of one engine before the org directory is removed.
///
/// Returns `None` when the engine is offline on this thread; the caller still
/// persists an unprepared destroy record so a later runtime can finish it.
pub(crate) async fn prepare_org_destroy(
  engine: EngineKind,
  org_id: OrgId,
  budget: TimeoutBudget,
) -> Result<Option<u64>> {
  let Some(hook) = hook_of(engine) else {
    return Ok(None);
  };
  hook
    .prepare(org_id, budget)
    .await
    .map(Some)
    .map_err(|err| Error::OrgDestroy(err.0))
}

/// Finishes the cleanup of one engine record.
///
/// Returns `false` when no hook of `engine` is registered on this thread, so
/// the caller keeps the durable record for a later runtime.
pub(crate) async fn finish_org_destroy(
  engine: EngineKind,
  org_id: OrgId,
  reclaim_token: u64,
  budget: TimeoutBudget,
) -> Result<bool> {
  let Some(hook) = hook_of(engine) else {
    return Ok(false);
  };
  hook
    .finish(org_id, reclaim_token, budget)
    .await
    .map(|()| true)
    .map_err(|err| Error::OrgDestroy(err.0))
}

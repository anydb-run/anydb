//! `(TenantId, DatabaseId, db_gen)` scope isolation for the C ABI thread state.
//!
//! PostgreSQL extensions observe process-global C symbols plus `_Thread_local`
//! trampoline state. [`AbiScope`] mirrors the active Rust scope into that C
//! thread-local slot, so a jump stack, error buffer or memory arena can never
//! serve a call from another database or generation on the same worker thread.

use core::{cell::Cell, ffi::c_int};

use anydb_spi_plugin::PluginScope;
use anydb_spi_type::{DatabaseId, TenantId};

use crate::{
  error_shim::reset_pending_error_for_scope,
  memctx::{AbiExclusiveGuard, isolate_scope_context, leave_scope_context},
};

unsafe extern "C" {
  fn anydb_abi_scope_set(org_id: u64, db_id: u64);
  fn anydb_abi_scope_clear();
  fn anydb_abi_scope_current(org_id: *mut u64, db_id: *mut u64) -> c_int;
}

thread_local! {
  static ACTIVE_ABI_SCOPE: Cell<Option<AbiScope>> = const { Cell::new(None) };
}

/// Active `(org, database, generation)` scope of one C ABI call chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AbiScope {
  /// Shared plugin scope key.
  pub plugin: PluginScope,
}

impl AbiScope {
  /// Builds a scope from its tenant and database identifiers.
  #[inline]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId) -> Self {
    Self {
      plugin: PluginScope::new(tenant_id, db_id),
    }
  }

  /// Builds a scope from its tenant, database identifier, and lifecycle generation.
  #[inline]
  pub const fn with_gen(tenant_id: TenantId, db_id: DatabaseId, db_gen: u64) -> Self {
    Self {
      plugin: PluginScope::with_gen(tenant_id, db_id, db_gen),
    }
  }

  /// Wraps a [`PluginScope`] into an [`AbiScope`].
  #[inline]
  pub const fn from_plugin(plugin: PluginScope) -> Self {
    Self { plugin }
  }

  /// Reads the scope currently installed in the thread-local slot.
  #[must_use]
  pub fn current() -> Option<Self> {
    if let Some(scope) = ACTIVE_ABI_SCOPE.with(Cell::get) {
      return Some(scope);
    }
    let mut tenant_id = 0_u64;
    let mut db_id = 0_u64;
    // SAFETY: Both pointers reference live stack locals for the duration of the call.
    let active = unsafe { anydb_abi_scope_current(&raw mut tenant_id, &raw mut db_id) };
    (active != 0)
      .then(|| TenantId::new(tenant_id).map(|tid| Self::new(tid, DatabaseId::new(db_id))))
      .flatten()
  }

  /// Installs this scope in the thread-local slot and C mirror until the guard drops.
  ///
  /// The guard owns the process-wide ABI lock. Drop it before suspending or
  /// waiting for another worker. A nested call saves and restores the previous scope, so unwinds
  /// and `siglongjmp`-driven C error paths both leave the slot consistent.
  pub fn enter(self) -> AbiScopeGuard {
    // Hold the C globals through both scope setup and restoration, including direct ABI calls.
    let exclusive = AbiExclusiveGuard::enter();
    let prev = Self::current();
    ACTIVE_ABI_SCOPE.with(|slot| slot.set(Some(self)));
    // SAFETY: The C entry point only writes two `_Thread_local` integers.
    unsafe {
      anydb_abi_scope_set(self.plugin.tenant_id.get(), self.plugin.db_id.get());
    }
    if prev.map(|scope| scope.plugin) != Some(self.plugin) {
      isolate_scope_context(self.plugin);
    }
    AbiScopeGuard {
      prev,
      current: self.plugin,
      _exclusive: exclusive,
    }
  }
}

/// Restores the previous thread-local scope when dropped.
#[must_use = "the guard restores the previous ABI scope only while alive"]
pub struct AbiScopeGuard {
  prev: Option<AbiScope>,
  current: PluginScope,
  _exclusive: AbiExclusiveGuard,
}

impl Drop for AbiScopeGuard {
  fn drop(&mut self) {
    if self.prev.map(|scope| scope.plugin) != Some(self.current) {
      reset_pending_error_for_scope(self.current);
      leave_scope_context(self.current);
    }
    ACTIVE_ABI_SCOPE.with(|slot| slot.set(self.prev));
    match self.prev {
      Some(scope) => {
        // SAFETY: The C entry point only writes two `_Thread_local` integers.
        unsafe {
          anydb_abi_scope_set(scope.plugin.tenant_id.get(), scope.plugin.db_id.get());
        }
      }
      None => {
        // SAFETY: The C entry point only clears two `_Thread_local` integers.
        unsafe { anydb_abi_scope_clear() };
      }
    }
  }
}

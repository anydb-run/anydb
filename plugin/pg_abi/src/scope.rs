//! `(TenantId, DatabaseId)` scope isolation for the C ABI thread state.
//!
//! PostgreSQL extensions observe process-global C symbols plus `_Thread_local`
//! trampoline state. [`AbiScope`] mirrors the active Rust scope into that C
//! thread-local slot, so a jump stack, error buffer or memory arena can never
//! serve a call from another database on the same worker thread.

use core::ffi::c_int;

use anydb_base::{DatabaseId, TenantId};
use anydb_plugin_spi::PluginScope;

unsafe extern "C" {
  fn anydb_abi_scope_set(tenant_id: u64, db_id: u64);
  fn anydb_abi_scope_clear();
  fn anydb_abi_scope_current(tenant_id: *mut u64, db_id: *mut u64) -> c_int;
}

/// Active `(tenant, database)` scope of one C ABI call chain.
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

  /// Reads the scope currently installed in the C thread-local slot.
  #[must_use]
  pub fn current() -> Option<Self> {
    let mut tenant_id = 0_u64;
    let mut db_id = 0_u64;
    // SAFETY: Both pointers reference live stack locals for the duration of the call.
    let active = unsafe { anydb_abi_scope_current(&raw mut tenant_id, &raw mut db_id) };
    (active != 0).then(|| Self::new(TenantId::new(tenant_id), DatabaseId::new(db_id)))
  }

  /// Installs this scope in the C thread-local slot until the guard drops.
  ///
  /// A nested call saves and restores the previous scope, so panic-free unwinds
  /// and `siglongjmp`-driven C error paths both leave the slot consistent.
  pub fn enter(self) -> AbiScopeGuard {
    let prev = Self::current();
    // SAFETY: The C entry point only writes two `_Thread_local` integers.
    unsafe { anydb_abi_scope_set(self.plugin.tenant_id.get(), self.plugin.db_id.get()) };
    AbiScopeGuard { prev }
  }
}

/// Restores the previous C thread-local scope when dropped.
#[must_use = "the guard restores the previous ABI scope only while alive"]
pub struct AbiScopeGuard {
  prev: Option<AbiScope>,
}

impl Drop for AbiScopeGuard {
  fn drop(&mut self) {
    match self.prev {
      Some(scope) => {
        // SAFETY: The C entry point only writes two `_Thread_local` integers.
        unsafe { anydb_abi_scope_set(scope.plugin.tenant_id.get(), scope.plugin.db_id.get()) };
      }
      None => {
        // SAFETY: The C entry point only clears two `_Thread_local` integers.
        unsafe { anydb_abi_scope_clear() };
      }
    }
  }
}

//! Resource-scoped function library operations over the shared script cache.
//!
//! Function callbacks hold runtime closures, so each core keeps them beside
//! its script prototypes. The cache key stays `(org, database)`, which keeps
//! same-named libraries of different tenants isolated while connections of one
//! resource share a registry.

use hio_sync::AbortToken;

use crate::{
  FcallArgs, LuaHost, LuaValue, LuaVm, Result,
  registry::{
    CompiledLibrary, FunctionRegistry, InvalidateKind, ScriptStore, drain_invalidations,
    publish_invalidation, publish_invalidation_now,
  },
  vm::call_once,
};

impl ScriptStore {
  fn drain_resource(&self) {
    if self.resource.is_some() {
      drain_invalidations();
    }
  }

  fn finish_functions_now(&self, version: u64) {
    if let Some(resource) = self.resource {
      publish_invalidation_now(resource, InvalidateKind::Functions(version));
    }
  }

  async fn finish_functions(&self, version: u64) {
    if let Some(resource) = self.resource {
      publish_invalidation(resource, InvalidateKind::Functions(version)).await;
    }
  }

  fn finish_function_reload_now(&self) {
    if let Some(resource) = self.resource {
      publish_invalidation_now(resource, InvalidateKind::FunctionReload);
    }
  }

  async fn finish_function_reload(&self) {
    if let Some(resource) = self.resource {
      publish_invalidation(resource, InvalidateKind::FunctionReload).await;
    }
  }

  /// Last committed function directory version loaded on this core.
  #[must_use]
  pub fn function_version(&self) -> Option<u64> {
    self.drain_resource();
    self.entry.borrow().functions.version()
  }

  /// Whether this core must reconcile its function mirror from storage.
  #[must_use]
  pub fn functions_need_sync(&self) -> bool {
    self.drain_resource();
    self.entry.borrow().functions.needs_sync()
  }

  /// Current reload sequence observed on this core.
  #[must_use]
  pub fn function_reload_seq(&self) -> u64 {
    self.drain_resource();
    self.entry.borrow().functions.reload_seq()
  }

  /// Clones the per-core function registry for reconciliation or validation.
  #[must_use]
  pub fn function_registry(&self) -> FunctionRegistry {
    self.drain_resource();
    self.entry.borrow().functions.clone()
  }

  /// Replaces the per-core function registry with a committed directory version.
  pub fn set_function_registry(
    &mut self,
    mut registry: FunctionRegistry,
    version: u64,
    synced_reload_seq: u64,
  ) {
    let current = self.entry.borrow().functions.version();
    if current.is_some_and(|current| current > version) {
      // A newer committed directory version is already installed on this
      // core, so an older snapshot must never replace it.
      self.drain_resource();
      return;
    }
    let (reload_seq, required) = {
      let entry = self.entry.borrow();
      (
        entry.functions.reload_seq(),
        entry.functions.required_version(),
      )
    };
    registry.merge_state(reload_seq, required, synced_reload_seq);
    registry.set_synced(version);
    self.entry.borrow_mut().functions = registry;
    // Apply notices queued while the caller was loading so a newer commit is
    // never hidden behind the version just installed.
    self.drain_resource();
  }

  /// Marks the per-core function mirror stale for an attempted directory version.
  pub fn mark_functions_stale(&mut self, version: u64) {
    self.entry.borrow_mut().functions.mark_stale(version);
    self.drain_resource();
  }

  /// Marks the per-core function mirror for one forced directory reload.
  pub fn mark_functions_dirty(&mut self) {
    self.entry.borrow_mut().functions.mark_dirty();
    self.drain_resource();
  }

  /// Publishes one committed function directory version and waits for peer cores.
  pub async fn publish_function_version(&self, version: u64) {
    self.finish_functions(version).await;
  }

  /// Publishes one forced reload without a committed version and waits for peers.
  pub async fn publish_function_reload(&self) {
    self.finish_function_reload().await;
  }

  /// Publishes one forced reload without waiting for peer cores.
  pub fn publish_function_reload_now(&self) {
    self.finish_function_reload_now();
  }

  /// Installs or replaces one compiled library in the bound resource.
  pub fn install_function(&mut self, lib: CompiledLibrary, replace: bool) -> Result<()> {
    self.drain_resource();
    let version = {
      let mut entry = self.entry.borrow_mut();
      entry.functions.install_compiled(lib, replace)?;
      let version = entry.functions.version().unwrap_or(0).saturating_add(1);
      entry.functions.set_synced(version);
      let reload_seq = entry.functions.reload_seq();
      entry.functions.mark_reload_synced(reload_seq);
      version
    };
    self.finish_functions_now(version);
    Ok(())
  }

  /// Installs or replaces one compiled library and waits for remote mirrors.
  pub async fn install_function_confirmed(
    &mut self,
    lib: CompiledLibrary,
    replace: bool,
  ) -> Result<()> {
    self.drain_resource();
    let version = {
      let mut entry = self.entry.borrow_mut();
      entry.functions.install_compiled(lib, replace)?;
      let version = entry.functions.version().unwrap_or(0).saturating_add(1);
      entry.functions.set_synced(version);
      let reload_seq = entry.functions.reload_seq();
      entry.functions.mark_reload_synced(reload_seq);
      version
    };
    self.finish_functions(version).await;
    Ok(())
  }

  /// Deletes one library from the bound resource.
  pub fn delete_function(&mut self, name: &[u8]) -> Result<()> {
    self.drain_resource();
    let version = {
      let mut entry = self.entry.borrow_mut();
      entry.functions.delete(name)?;
      let version = entry.functions.version().unwrap_or(0).saturating_add(1);
      entry.functions.set_synced(version);
      let reload_seq = entry.functions.reload_seq();
      entry.functions.mark_reload_synced(reload_seq);
      version
    };
    self.finish_functions_now(version);
    Ok(())
  }

  /// Deletes one library and waits until every owning core dropped its mirror.
  pub async fn delete_function_confirmed(&mut self, name: &[u8]) -> Result<()> {
    self.drain_resource();
    let version = {
      let mut entry = self.entry.borrow_mut();
      entry.functions.delete(name)?;
      let version = entry.functions.version().unwrap_or(0).saturating_add(1);
      entry.functions.set_synced(version);
      let reload_seq = entry.functions.reload_seq();
      entry.functions.mark_reload_synced(reload_seq);
      version
    };
    self.finish_functions(version).await;
    Ok(())
  }

  /// Drops every function library of the bound resource.
  pub fn flush_functions(&mut self) {
    self.drain_resource();
    let version = {
      let mut entry = self.entry.borrow_mut();
      entry.functions.flush();
      let version = entry.functions.version().unwrap_or(0).saturating_add(1);
      entry.functions.set_synced(version);
      let reload_seq = entry.functions.reload_seq();
      entry.functions.mark_reload_synced(reload_seq);
      version
    };
    self.finish_functions_now(version);
  }

  /// Drops every function library and waits for remote mirrors to clear.
  pub async fn flush_functions_confirmed(&mut self) {
    self.drain_resource();
    let version = {
      let mut entry = self.entry.borrow_mut();
      entry.functions.flush();
      let version = entry.functions.version().unwrap_or(0).saturating_add(1);
      entry.functions.set_synced(version);
      let reload_seq = entry.functions.reload_seq();
      entry.functions.mark_reload_synced(reload_seq);
      version
    };
    self.finish_functions(version).await;
  }

  /// Visits every library whose name satisfies `match_lib` without copying
  /// skipped libraries or omitted source code.
  pub fn visit_function_libraries<M, V>(&self, match_lib: M, with_code: bool, visit: V)
  where
    M: FnMut(&[u8]) -> bool,
    V: FnMut(&[u8], &mut dyn Iterator<Item = (&[u8], &[Vec<u8>])>, Option<&[u8]>),
  {
    self.drain_resource();
    self
      .entry
      .borrow()
      .functions
      .visit_libraries(match_lib, with_code, visit);
  }

  /// Runs one registered function in the caller's script context.
  pub async fn fcall<H: LuaHost>(
    &self,
    vm: &mut LuaVm<H>,
    name: &[u8],
    call: FcallArgs<'_>,
    abort: &AbortToken,
  ) -> Result<LuaValue> {
    self.drain_resource();
    let (callback, arg_li) = {
      let entry = self.entry.borrow();
      vm.prepare_fcall(&entry.functions, name, call)?
    };
    if self.has_active_token(abort) {
      return call_once(vm, callback, arg_li, abort).await;
    }
    let guard = self.begin_function_call(name, abort);
    call_once(vm, callback, arg_li, guard.token()).await
  }
}

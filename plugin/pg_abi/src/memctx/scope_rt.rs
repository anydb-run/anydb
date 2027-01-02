//! Scope-aware reclamation, cross-scope context isolation, and memory statistics.

use core::{cmp::min, ffi::c_void, mem::take, ptr::copy_nonoverlapping};
use std::alloc::dealloc;

use anydb_spi_plugin::PluginScope;
use anydb_spi_type::{DatabaseId, TenantId};

use super::{ChunkEntry, MEM_RUNTIME, MemErr, MemRuntime, active_scope};

/// Snapshot of live `MemoryContext` arena and chunk usage on this worker thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MemStat {
  /// Number of live `MemoryContext` arenas (including `TopMemoryContext`).
  pub ctx_cnt: usize,
  /// Number of live allocated chunks across all arenas.
  pub chunk_cnt: usize,
  /// Total backing bytes currently allocated across all live chunks.
  pub resident_byte_cnt: usize,
}

/// Returns current thread's live `MemoryContext` arena, chunk, and byte totals.
#[must_use]
pub fn mem_stat() -> MemStat {
  MEM_RUNTIME.with(|rt| {
    let rt = rt.borrow();
    MemStat {
      ctx_cnt: rt.ctx_map.len(),
      chunk_cnt: rt.owner_map.len(),
      resident_byte_cnt: rt.resident_byte_cnt,
    }
  })
}

/// Switches `CurrentMemoryContext` away from `exited_scope` when leaving a scope guard.
pub(crate) fn leave_scope_context(exited_scope: PluginScope) {
  MEM_RUNTIME.with(|rt| {
    rt.borrow_mut().leave_scope(exited_scope);
  });
}

/// Ensures `CurrentMemoryContext` never points into another scope's arena on scope entry.
pub(crate) fn isolate_scope_context(entering_scope: PluginScope) {
  MEM_RUNTIME.with(|rt| {
    rt.borrow_mut().isolate_scope(entering_scope);
  });
}

/// Releases every `MemoryContext` arena and chunk owned by `scope`.
pub fn clear_scope_mem(scope: PluginScope) {
  MEM_RUNTIME.with(|rt| {
    rt.borrow_mut().clear_matching(|owner| owner == Some(scope));
  });
}

/// Releases every `MemoryContext` arena and chunk owned by any generation of `(tenant_id, db_id)`.
pub fn clear_db_mem(tenant_id: TenantId, db_id: DatabaseId) {
  let target = PluginScope::new(tenant_id, db_id);
  MEM_RUNTIME.with(|rt| {
    rt.borrow_mut()
      .clear_matching(|owner| owner.is_some_and(|s| s.same_db(target)));
  });
}

impl MemRuntime {
  /// Switches `current_id` / C globals back to `top_id` if they point into `exited_scope`.
  pub(super) fn leave_scope(&mut self, exited_scope: PluginScope) {
    let rust_owns = self
      .ctx_map
      .get(&self.current_id)
      .is_some_and(|arena| arena.scope == Some(exited_scope));
    let c_owns = self
      .raw_c_active_id()
      .and_then(|id| self.ctx_map.get(&id))
      .is_some_and(|arena| arena.scope == Some(exited_scope));
    if rust_owns || c_owns {
      self.current_id = self.top_id;
      self.sync_c_globals();
    }
  }

  /// Switches `current_id` / C globals back to `top_id` if they point to another scope.
  pub(super) fn isolate_scope(&mut self, entering_scope: PluginScope) {
    let rust_foreign = self
      .ctx_map
      .get(&self.current_id)
      .is_some_and(|arena| arena.scope.is_some_and(|owner| owner != entering_scope));
    let c_foreign = self
      .raw_c_active_id()
      .and_then(|id| self.ctx_map.get(&id))
      .is_some_and(|arena| arena.scope.is_some_and(|owner| owner != entering_scope));
    if rust_foreign || c_foreign {
      self.current_id = self.top_id;
    }
    // Another worker may have published handles unknown to this thread between calls.
    self.sync_c_globals();
  }

  /// Reclaims every non-top context and top-context chunk minted under `call_seq`.
  pub(super) fn reclaim_call_seq(&mut self, call_seq: u64) {
    if call_seq == 0 {
      return;
    }
    let ctx_li: Vec<u64> = self
      .ctx_map
      .iter()
      .filter(|(id, arena)| **id != self.top_id && arena.call_seq == call_seq)
      .map(|(id, _)| *id)
      .collect();
    for ctx_id in ctx_li {
      self.delete_context_unchecked(ctx_id);
    }
    self.drain_top_chunks(|entry| entry.call_seq == call_seq);
    if !self.ctx_accessible(self.current_id, active_scope()) {
      self.current_id = self.top_id;
      self.sync_c_globals();
    }
  }

  /// Deletes every non-top arena and top-context chunk matching `pred`.
  pub(super) fn clear_matching(&mut self, pred: impl Fn(Option<PluginScope>) -> bool) {
    let ctx_li: Vec<u64> = self
      .ctx_map
      .iter()
      .filter(|(id, arena)| **id != self.top_id && pred(arena.scope))
      .map(|(id, _)| *id)
      .collect();
    for ctx_id in ctx_li {
      self.delete_context_unchecked(ctx_id);
    }
    self.drain_top_chunks(|entry| pred(entry.scope));
    if !self.ctx_map.contains_key(&self.current_id)
      || self
        .ctx_map
        .get(&self.current_id)
        .is_some_and(|arena| pred(arena.scope))
    {
      self.current_id = self.top_id;
    }
    self.sync_c_globals();
  }

  fn drain_top_chunks(&mut self, pred: impl Fn(&super::ChunkEntry) -> bool) {
    let mut freed_li = Vec::new();
    if let Some(top) = self.ctx_map.get_mut(&self.top_id) {
      let key_li: Vec<usize> = top
        .chunk_map
        .iter()
        .filter(|(_, entry)| pred(entry))
        .map(|(key, _)| *key)
        .collect();
      for key in key_li {
        if let Some(entry) = top.chunk_map.remove(&key) {
          self.owner_map.remove(&key);
          self.resident_byte_cnt = self.resident_byte_cnt.saturating_sub(entry.layout.size());
          freed_li.push(entry);
        }
      }
    }
    for entry in freed_li {
      // SAFETY: Deallocates each chunk tracked by `TopMemoryContext` with its exact layout.
      unsafe { dealloc(entry.base_ptr, entry.layout) };
    }
  }

  /// Reallocates `user_ptr` inside its owning arena when accessible to the active scope.
  pub(super) fn realloc_ptr(
    &mut self,
    user_ptr: *mut c_void,
    new_size: usize,
  ) -> Result<*mut c_void, MemErr> {
    if user_ptr.is_null() {
      let ctx_id = self.current_or_top_id();
      return self.alloc_in(ctx_id, new_size, false, false);
    }
    let Some((ctx_id, user_size)) = self.chunk_lookup(user_ptr) else {
      return Err(MemErr::ProgramLimit(
        "repalloc pointer is not owned by this ABI host",
      ));
    };
    let dst = self.alloc_in(ctx_id, new_size, false, false)?;
    let copy_len = min(user_size, new_size);
    if copy_len > 0 {
      // SAFETY: Source and freshly allocated destination do not overlap and fit `copy_len`.
      unsafe {
        copy_nonoverlapping(user_ptr.cast::<u8>(), dst.cast::<u8>(), copy_len);
      }
    }
    self.free_ptr(user_ptr);
    Ok(dst)
  }

  /// Resets `ctx_id` by deleting its children and freeing every chunk in its arena.
  pub(super) fn reset_context(&mut self, ctx_id: u64) {
    if ctx_id == self.top_id {
      let active = active_scope();
      let child_li: Vec<u64> = self
        .ctx_map
        .get(&ctx_id)
        .map(|a| {
          a.child_li
            .iter()
            .copied()
            .filter(|cid| {
              self.ctx_map.get(cid).is_some_and(|child| {
                child.scope.is_some() && (active.is_none() || child.scope == active)
              })
            })
            .collect()
        })
        .unwrap_or_default();
      for child in child_li {
        self.delete_context_unchecked(child);
      }
      // Never free host-owned (`scope: None`) TopMemoryContext chunks such as shared GUC strings.
      self.drain_top_chunks(|entry| {
        entry.scope.is_some() && (active.is_none() || entry.scope == active)
      });
      return;
    }
    let child_li = self
      .ctx_map
      .get_mut(&ctx_id)
      .map(|a| take(&mut a.child_li))
      .unwrap_or_default();
    for child in child_li {
      self.delete_context_unchecked(child);
    }
    let chunk_li: Vec<ChunkEntry> = self
      .ctx_map
      .get_mut(&ctx_id)
      .map(|arena| arena.chunk_map.drain().map(|(_, entry)| entry).collect())
      .unwrap_or_default();
    for entry in chunk_li {
      self.owner_map.remove(&(entry.base_ptr as usize));
      self.resident_byte_cnt = self.resident_byte_cnt.saturating_sub(entry.layout.size());
      // SAFETY: Deallocates each chunk tracked by this arena with its original layout.
      unsafe { dealloc(entry.base_ptr, entry.layout) };
    }
  }

  /// Unconditional delete bypassing active-scope checks (used by RAII guards and eviction).
  pub(super) fn delete_context_unchecked(&mut self, ctx_id: u64) {
    if ctx_id == self.top_id {
      self.reset_context(ctx_id);
      return;
    }
    self.reset_context(ctx_id);
    if let Some(removed) = self.ctx_map.remove(&ctx_id) {
      self
        .handle_map
        .remove(&((&raw const *removed.handle).cast::<c_void>() as usize));
      let was_active = self.current_id == ctx_id || self.raw_c_active_id() == Some(ctx_id);
      if self.current_id == ctx_id {
        self.current_id = if self.ctx_map.contains_key(&removed.parent_id) {
          removed.parent_id.max(self.top_id)
        } else {
          self.top_id
        };
      }
      if let Some(parent) = self.ctx_map.get_mut(&removed.parent_id) {
        parent.child_li.retain(|&id| id != ctx_id);
      }
      if was_active {
        self.sync_c_globals();
      }
    }
  }
}

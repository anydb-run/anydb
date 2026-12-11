//! Shared CDC control handle and its ordered change application.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, TenantId};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal, cancel_signal_prefix};
use anydb_cdc::{CdcChange, WatchEvent, WatchKind, WatchPayload};
use anydb_kv::KvClient;
use anydb_tenant::AclDocKind;
use anydb_valkey_lua::{FunctionRegistry, ScriptStore};
use anydb_valkey_store::ValkeyType;
use ihash::HashMap;

use crate::{
  auth::ValkeyAuthPlane,
  backend::{TenantLuaState, TiKvClient, ValkeyBackend},
  cdc_consumer::PhysScope,
  error::Result,
  meta_codec::{
    cdc_logical_key, client_core_id, decode_cancel_signal_tail, decode_epoch, decode_pubsub_value,
    pubsub_row_parts, script_epoch_key, user_key_scope,
  },
  pubsub_hub::PubSubHub,
  server::{AclUserChangeMap, advance_acl_user_change_tso},
  session_registry::ActiveSessionTable,
  txn::WatchStore,
};

/// Shared control handle of one worker core's CDC-driven state.
///
/// It owns no engine of its own: every field is a clone of the listener's
/// shared `Rc`, so applying a change reaches the exact sessions, subscribers
/// and waiters the listener serves.
#[derive(Clone)]
pub struct ValkeyCdcHandle<B: KvClient + 'static = TiKvClient> {
  pub(crate) pubsub: Rc<RefCell<PubSubHub>>,
  pub(crate) script_epoch: Rc<RefCell<HashMap<TenantId, u64>>>,
  pub(crate) watch: Rc<RefCell<WatchStore>>,
  pub(crate) active: Rc<ActiveSessionTable>,
  pub(crate) backend: Rc<ValkeyBackend<B>>,
  pub(crate) lua: Rc<RefCell<HashMap<TenantId, TenantLuaState>>>,
  pub(crate) acl_dirty: Rc<RefCell<ihash::HashSet<TenantId>>>,
  /// Latest ACL commit TSO of each tenant, shared with the listener.
  pub(crate) acl_change_tso: Rc<RefCell<HashMap<TenantId, u64>>>,
  /// Latest ACL commit TSO of each authenticated user.
  ///
  /// A credential-only `User` row or a `Role` row that changes the selectors
  /// of its members bumps the per-user entry even when the tenant-level
  /// watermark already moved, so a parked session can detect the revocation
  /// without recompiling its policy.
  pub(crate) acl_user_change_tso: Rc<RefCell<AclUserChangeMap>>,
  /// Generation bumped by every feed reconnect.
  pub(crate) acl_resync_gen: Rc<Cell<u64>>,
  /// Monotonic ACL snapshot TSO of the last post-reconnect reload per tenant.
  pub(crate) acl_resync_tso: Rc<RefCell<HashMap<TenantId, u64>>>,
  /// Authoritative ACL cache used to revalidate role members.
  pub(crate) auth: Rc<ValkeyAuthPlane<B>>,
  pub(crate) node_id: u64,
  pub(crate) core_id: u32,
}

impl<B: KvClient + 'static> ValkeyCdcHandle<B> {
  /// Compute node identifier owning this handle.
  #[inline]
  #[must_use]
  pub const fn node_id(&self) -> u64 {
    self.node_id
  }

  /// Monotonic ACL resync baseline TSO of one tenant, when one exists.
  ///
  /// A parked session scanned before this TSO must never resume from its
  /// cached policy, because the reconnect gap may have hidden an ACL commit.
  #[must_use]
  pub fn acl_resync_tso(&self, tenant_id: TenantId) -> Option<u64> {
    self.acl_resync_tso.borrow().get(&tenant_id).copied()
  }

  /// Physical scopes holding at least one blocked consumer on this core.
  #[inline]
  #[must_use]
  pub fn blocked_scope_li(&self) -> Vec<(TenantId, PhysScope)> {
    self
      .backend
      .blocked_scope_li()
      .into_iter()
      .map(|(tenant_id, phys_db)| (tenant_id, PhysScope::new(phys_db)))
      .collect()
  }

  /// Wakes every blocked consumer of one physical scope so each rechecks.
  ///
  /// A metadata feed opened after a waiter parked may start at a TSO newer
  /// than the commit the waiter missed, so one explicit wake after the feed
  /// opens closes that window.
  pub fn wake_scope(&self, tenant_id: TenantId, scope: PhysScope) -> usize {
    self
      .backend
      .get_cached_queue_phys(tenant_id, scope.phys_db())
      .map_or(0, |queue| queue.wake_all_blocked())
  }

  /// Marks every locally cached metadata plane stale after a feed reconnect.
  ///
  /// A reconnect may have skipped rows the feed could not deliver, so the next
  /// access reloads the function registry, script cache and ACL documents from
  /// the control plane instead of trusting the cached epoch. The ACL generation
  /// bumps for every loaded tenant, including pure key-value/ACL tenants that
  /// never executed a script.
  pub fn mark_resync(&self) {
    // A skipped map row would leave every cached physical binding stale, so
    // the map cache and all four engines are dropped together.
    self.backend.clear_all_cached();
    for state in self.lua.borrow_mut().values_mut() {
      state.registry = Rc::new(FunctionRegistry::new());
      state.script_store = Rc::new(ScriptStore::new());
      state.func_epoch = 0;
      state.last_sync_ms = 0;
    }
    self.script_epoch.borrow_mut().clear();
    let next_gen = self.acl_resync_gen.get().wrapping_add(1);
    self.acl_resync_gen.set(next_gen);
  }

  /// Wakes the blocked consumers of one changed physical key.
  ///
  /// Only a real `M` metadata row with a logical key after its fixed head can
  /// match a registered waiter; a versioned data row never does.
  pub fn apply_watch_event(&self, event: &WatchEvent) -> Result<usize> {
    let Some(key) = event.key() else {
      return Ok(0);
    };
    let Some((tenant_id, phys_db)) = user_key_scope(key) else {
      return Ok(0);
    };
    let Some(logical) = cdc_logical_key(key) else {
      return Ok(0);
    };
    // A cross-node CDC row invalidates the watched scope with the logical key
    // the transaction registered, so `EXEC` observes the conflict. The
    // physical scope keeps a same-named key of another database from aborting
    // this transaction.
    self
      .watch
      .borrow_mut()
      .touch_event(tenant_id, phys_db, logical);
    let Some(queue) = self.backend.get_cached_queue_phys(tenant_id, phys_db) else {
      return Ok(0);
    };
    if queue.blocked_cnt() == 0 {
      return Ok(0);
    }
    let translated = WatchEvent {
      payload: WatchPayload::Key(logical.to_vec()),
      resolved_ts: event.resolved_ts,
      kind: event.kind,
    };
    Ok(queue.on_watch_event(&translated)?)
  }

  /// Applies one ordered CDC change to pub/sub, Lua and blocked consumers.
  ///
  /// A catalog `SYS_CANCEL_SIGNAL` row addressed to this node carries a
  /// cross-node `CLIENT KILL`; a `SYS_VALKEY_PUBSUB` row carries a peer
  /// publication; a `SYS_VALKEY_FUNC` or epoch-key `SYS_VALKEY_SCRIPT` row
  /// invalidates exactly one tenant's registry; a metadata row change wakes the
  /// blocked queues with the kind implied by its persisted container type.
  pub fn apply_cdc_change(&self, change: &CdcChange) -> Result<usize> {
    let key = change.key.as_slice();
    if let Some((tenant_id, engine, kind, name)) = anydb_tenant::parse_acl_doc_key(key)
      && engine == EngineKind::Valkey
    {
      self.acl_dirty.borrow_mut().insert(tenant_id);
      {
        let mut map = self.acl_change_tso.borrow_mut();
        let slot = map.entry(tenant_id).or_insert(0);
        *slot = (*slot).max(change.commit_ts.get());
      }
      match AclDocKind::from_u8(kind) {
        Some(AclDocKind::User) => {
          advance_acl_user_change_tso(
            &self.acl_user_change_tso,
            tenant_id,
            name,
            change.commit_ts.get(),
          );
          let _killed =
            self
              .active
              .kill_stale_user_in_tenant(tenant_id, name, change.commit_ts, None);
        }
        Some(AclDocKind::Role) => {
          if let Some(tenant_name) = self.auth.tenant_name_of(tenant_id) {
            for user in self.auth.user_name_li_with_role(&tenant_name, name) {
              advance_acl_user_change_tso(
                &self.acl_user_change_tso,
                tenant_id,
                &user,
                change.commit_ts.get(),
              );
              let _killed =
                self
                  .active
                  .kill_stale_user_in_tenant(tenant_id, &user, change.commit_ts, None);
            }
          }
        }
        _ => {}
      }
      return Ok(1);
    }
    if key.starts_with(anydb_valkey_store::SYS_VALKEY_DB_MAP) {
      let Some((tenant_id, logical_db_id)) = anydb_valkey_store::parse_db_map_key(key) else {
        return Ok(0);
      };
      // A rotation moved the whole logical database onto another physical
      // range. Every cached engine and `WATCH` snapshot of this core must be
      // dropped before the next command can read the old range.
      let db_id = DatabaseId::new(logical_db_id);
      self.backend.invalidate_db(tenant_id, db_id);
      self.watch.borrow_mut().touch_db(tenant_id, db_id);
      return Ok(1);
    }
    if key.starts_with(&cancel_signal_prefix(self.node_id)) {
      let Some(value) = change.value.as_deref() else {
        return Ok(0);
      };
      let Ok((tenant_id, client_id)) = decode_cancel_signal_tail(self.node_id, key) else {
        return Ok(0);
      };
      if client_core_id(client_id) != self.core_id {
        return Ok(0);
      }
      // The fixed signal value binds the same client and must carry only the
      // trusted authentication mode; a forged publication cannot reach here.
      let Ok(signal) = CancelSignal::decode(value) else {
        return Ok(0);
      };
      if signal.auth != CancelAuth::Trusted
        || signal.reason != CancelReason::Terminate
        || u64::from(signal.pid) != (client_id & u64::from(u32::MAX))
      {
        return Ok(0);
      }
      return Ok(usize::from(
        self.active.kill_by_id(tenant_id, client_id) > 0,
      ));
    }
    if key.starts_with(anydb_valkey_store::SYS_VALKEY_PUBSUB) {
      let Some(value) = change.value.as_deref() else {
        return Ok(0);
      };
      let Ok((tenant_id, is_shard, channel)) = pubsub_row_parts(key) else {
        return Ok(0);
      };
      let Ok((origin_node, origin_core, payload)) = decode_pubsub_value(value) else {
        return Ok(0);
      };
      // Only the publishing core already fanned the row out locally. Sibling
      // cores of the same node have no shared subscriber registry, so they
      // still need this row; skipping the whole node would drop every
      // cross-core publication that never travelled through a mesh wake.
      if origin_node == self.node_id && origin_core == u64::from(self.core_id) {
        return Ok(0);
      }
      return Ok(
        self
          .pubsub
          .borrow_mut()
          .deliver_local(tenant_id, is_shard, &channel, payload),
      );
    }
    if let Some(tenant_id) =
      anydb_valkey_store::system_key_tenant(anydb_valkey_store::SYS_VALKEY_FUNC, key)
    {
      if let Some(state) = self.lua.borrow_mut().get_mut(&tenant_id) {
        state.registry = Rc::new(FunctionRegistry::new());
        state.func_epoch = 0;
        state.last_sync_ms = 0;
      }
      return Ok(1);
    }
    if let Some(tenant_id) =
      anydb_valkey_store::system_key_tenant(anydb_valkey_store::SYS_VALKEY_SCRIPT, key)
    {
      // Only the flush epoch row invalidates the cache; a `SCRIPT LOAD` row
      // must not self-clear, and another tenant must never be touched.
      if key != script_epoch_key(tenant_id).as_slice() {
        return Ok(0);
      }
      let mut map = self.script_epoch.borrow_mut();
      let Some(value) = change.value.as_deref() else {
        return Ok(0);
      };
      let Ok(epoch) = decode_epoch(Some(value)) else {
        return Ok(0);
      };
      // A delayed event may carry an older flush epoch. Accepting it would
      // clear a cache that a newer local or peer flush already refreshed.
      let slot = map.entry(tenant_id).or_insert(0);
      if epoch <= *slot {
        return Ok(1);
      }
      *slot = epoch;
      drop(map);
      if let Some(state) = self.lua.borrow_mut().get_mut(&tenant_id) {
        state.script_store = Rc::new(ScriptStore::new());
      }
      return Ok(1);
    }
    let Some(value) = change.value.as_deref() else {
      return Ok(0);
    };
    // One physical-row parse yields the tenant, database and logical key all at
    // once, so the watch bump and the blocked-queue lookup never re-decode.
    let Some(meta) = anydb_valkey_store::parse_meta_key(key) else {
      return Ok(0);
    };
    self
      .watch
      .borrow_mut()
      .touch_event(meta.tenant_id, meta.phys_db, meta.key);
    let Ok(decoded) = anydb_valkey_store::decode_meta(value) else {
      return Ok(0);
    };
    let kind = match decoded.kind {
      ValkeyType::List | ValkeyType::ZSet => WatchKind::BlockingList,
      ValkeyType::Stream => WatchKind::StreamRead,
      _ => return Ok(0),
    };
    let Some(queue) = self
      .backend
      .get_cached_queue_phys(meta.tenant_id, meta.phys_db)
    else {
      return Ok(0);
    };
    if queue.blocked_cnt() == 0 {
      return Ok(0);
    }
    Ok(queue.on_watch_event(&WatchEvent {
      payload: WatchPayload::Key(meta.key.to_vec()),
      resolved_ts: change.commit_ts,
      kind,
    })?)
  }
}

//! Per-core `!Send` single-`Isolate` multi-`Context` V8 worker runtime.

use std::{cell::Cell, ffi::c_void, rc::Rc, sync::Once};

use anydb_worker_spi::{FnPath, TriggerEvent, TriggerOutcome, WorkerReq, WorkerRes};
use size_lru::{AdaptiveCfg, MemProbe, SysMemProbe};
use v8::{
  Array, Context, ContextScope, CreateParams, Global, IsolateHandle, Local, ModuleStatus, Object,
  OwnedIsolate, Promise, PromiseState, String as V8String, V8,
};

use crate::{
  bridge::{HostSlot, V8HostBridge},
  cache::{CacheKey, CachedModule, EvictStats, ModuleCache},
  config::{BundleSpec, V8Cfg},
  convert::{
    HeaderPair, build_env_obj, drain_wait_until, extract_tc_err, extract_worker_res,
    get_optional_fn, get_prop, make_ctx_obj, make_event_obj, make_request_obj,
    map_response_to_outcome, parse_trigger_outcome, resolve_call_value, run_script_checked,
    set_str_prop,
  },
  error::{V8Err, V8Result},
  natives::{
    ModuleRegistry, compile_es_module, register_natives, resolve_dynamic_import_cb,
    resolve_module_cb,
  },
  prelude::{MOD_CF_SOCKETS, MOD_CF_WORKERS, PRELUDE_JS},
};

const OOM_HEADROOM_BYTE: usize = 4 * 1024 * 1024;

static V8_INIT: Once = Once::new();

fn ensure_v8_initialized() {
  V8_INIT.call_once(|| {
    let platform = v8::new_default_platform(0, false).make_shared();
    V8::initialize_platform(platform);
    V8::initialize();
  });
}

struct HeapGuard {
  oom_hit: Cell<bool>,
  handle: IsolateHandle,
}

unsafe extern "C" fn near_heap_limit_cb(
  data: *mut c_void,
  current_heap_limit: usize,
  _initial_heap_limit: usize,
) -> usize {
  // SAFETY: `data` points to `HeapGuard` owned by `V8Runtime`, unregistered before drop.
  let guard = unsafe { &*data.cast::<HeapGuard>() };
  guard.oom_hit.set(true);
  guard.handle.terminate_execution();
  current_heap_limit.saturating_add(OOM_HEADROOM_BYTE)
}

/// Thread-local `!Send` V8 runtime owning one `Isolate` and an adaptive `size_lru` module cache.
pub struct V8Runtime<P: MemProbe = SysMemProbe> {
  isolate: OwnedIsolate,
  heap_guard: *mut HeapGuard,
  max_heap_byte: usize,
  cache: ModuleCache<P>,
  cfg: V8Cfg,
}

impl<P: MemProbe> Drop for V8Runtime<P> {
  fn drop(&mut self) {
    self
      .isolate
      .remove_near_heap_limit_callback(near_heap_limit_cb, 0);
    // SAFETY: `heap_guard` was allocated with `Box::into_raw` and unregistered above.
    unsafe {
      drop(Box::from_raw(self.heap_guard));
    }
  }
}

impl V8Runtime<SysMemProbe> {
  /// Constructs a runtime probing host/container free memory via `SysMemProbe`.
  pub fn system(cfg: V8Cfg) -> Self {
    Self::new(cfg, SysMemProbe)
  }
}

impl<P: MemProbe> V8Runtime<P> {
  /// Constructs a single-core V8 runtime with custom memory `probe`.
  pub fn new(cfg: V8Cfg, probe: P) -> Self {
    ensure_v8_initialized();
    let max_heap = cfg.max_heap_byte.max(8 * 1024 * 1024);
    let init_heap = (max_heap / 4).max(2 * 1024 * 1024);
    let params = CreateParams::default().heap_limits(init_heap, max_heap);
    let mut isolate = v8::Isolate::new(params);
    isolate.set_host_import_module_dynamically_callback(resolve_dynamic_import_cb);
    let heap_guard = Box::into_raw(Box::new(HeapGuard {
      oom_hit: Cell::new(false),
      handle: isolate.thread_safe_handle(),
    }));
    isolate.add_near_heap_limit_callback(near_heap_limit_cb, heap_guard.cast());
    let cache = ModuleCache::new(cfg.initial_cache_byte, probe, cfg.adaptive_cfg);
    Self {
      isolate,
      heap_guard,
      max_heap_byte: max_heap,
      cache,
      cfg,
    }
  }

  /// Returns a thread-safe handle to interrupt runaway JavaScript via `terminate_execution`.
  pub fn terminate_handle(&self) -> IsolateHandle {
    self.isolate.thread_safe_handle()
  }

  /// Samples available memory and adjusts `size_lru` budget, notifying V8 GC when shrunk.
  pub fn adjust_cache_budget(&mut self) -> Option<usize> {
    let (next, shrunk) = self.cache.adjust_budget()?;
    if shrunk {
      self.isolate.low_memory_notification();
    }
    Some(next)
  }

  /// Returns number of warm cached module contexts.
  #[inline]
  pub fn cache_len(&self) -> usize {
    self.cache.len()
  }

  /// Returns accounted bytes in `size_lru`.
  #[inline]
  pub fn cache_size(&self) -> usize {
    self.cache.size()
  }

  /// Returns current dynamic byte budget in `size_lru`.
  #[inline]
  pub fn cache_max(&self) -> usize {
    self.cache.max()
  }

  /// Returns eviction counters recorded by `size_lru::OnRm`.
  #[inline]
  pub fn evict_stats(&self) -> EvictStats {
    self.cache.evict_stats()
  }

  /// Returns the configured runtime settings.
  #[inline]
  pub const fn cfg(&self) -> &V8Cfg {
    &self.cfg
  }

  /// Returns the adaptive budget config snapshot.
  pub fn adaptive_cfg(&self) -> AdaptiveCfg {
    self.cfg.adaptive_cfg
  }

  fn finish_oom_check<T>(&mut self, res: V8Result<T>) -> V8Result<T> {
    // SAFETY: `heap_guard` is valid for the lifetime of `self`.
    let hit = unsafe { (*self.heap_guard).oom_hit.replace(false) };
    if hit {
      self.isolate.cancel_terminate_execution();
      self.isolate.low_memory_notification();
      self
        .isolate
        .remove_near_heap_limit_callback(near_heap_limit_cb, self.max_heap_byte);
      self
        .isolate
        .add_near_heap_limit_callback(near_heap_limit_cb, self.heap_guard.cast());
      return Err(V8Err::MemoryLimit);
    }
    res
  }

  /// Ensures `path` is compiled and cached, returning its warm [`CacheKey`].
  fn ensure_cached(
    &mut self,
    path: &FnPath,
    bundle: &BundleSpec,
    host: Rc<dyn V8HostBridge>,
  ) -> V8Result<CacheKey> {
    let cache_key = CacheKey {
      tenant_id: path.tenant_id,
      module: path.module.clone(),
      etag: path
        .version
        .clone()
        .unwrap_or_else(|| Box::from("latest")),
    };
    if self.cache.get(&cache_key).is_some() {
      return Ok(cache_key);
    }

    let built = self.compile_bundle_context(bundle, host);
    let built = self.finish_oom_check(built)?;
    self.cache.insert(cache_key.clone(), built);
    Ok(cache_key)
  }

  fn compile_bundle_context(
    &mut self,
    bundle: &BundleSpec,
    host: Rc<dyn V8HostBridge>,
  ) -> V8Result<CachedModule> {
    v8::scope!(let handle_scope, &mut self.isolate);
    let context = Context::new(handle_scope, Default::default());
    context.set_slot(Rc::new(HostSlot { bridge: host }));
    let registry = Rc::new(ModuleRegistry::default());
    context.set_slot(Rc::clone(&registry));

    let scope = &mut ContextScope::new(handle_scope, context);
    let global = context.global(scope);
    register_natives(scope, global)?;

    // Execute runtime prelude once per warm context.
    run_script_checked(scope, PRELUDE_JS, "<anydb:prelude>")?;

    // Assemble env object with plain vars, D1 SQL bindings, and R2 bucket bindings.
    let env_obj = build_env_obj(
      scope,
      &bundle.env_var_li,
      &bundle.db_binding_li,
      &bundle.bucket_binding_li,
    )?;
    if let Some(k) = V8String::new(scope, "__anydb_env") {
      global.set(scope, k.into(), env_obj.into());
    }

    // Compile virtual Cloudflare modules first.
    let cf_workers = compile_es_module(scope, "cloudflare:workers", MOD_CF_WORKERS)?;
    registry.insert(
      String::from("cloudflare:workers"),
      Global::new(scope, cf_workers),
    );
    let cf_sockets = compile_es_module(scope, "cloudflare:sockets", MOD_CF_SOCKETS)?;
    registry.insert(
      String::from("cloudflare:sockets"),
      Global::new(scope, cf_sockets),
    );

    // Compile all bundle ESM chunks.
    let mut entry_mod = None;
    for (rel_path, bytes) in &bundle.chunk_map {
      if rel_path.ends_with(".wasm") {
        continue;
      }
      let src = str::from_utf8(bytes)
        .map_err(|_| V8Err::InvalidModule(format!("non-utf8 chunk `{rel_path}`").into()))?;
      let norm = rel_path
        .trim_start_matches("./")
        .trim_start_matches('/')
        .to_owned();
      let compiled = compile_es_module(scope, &norm, src)?;
      if norm == bundle.entry.as_ref() {
        entry_mod = Some(compiled);
      }
      registry.insert(norm, Global::new(scope, compiled));
    }
    let entry = entry_mod
      .ok_or_else(|| V8Err::InvalidModule(format!("missing entry `{}`", bundle.entry).into()))?;

    v8::tc_scope!(let tc, scope);
    if entry.instantiate_module(tc, resolve_module_cb).is_none() {
      return Err(extract_tc_err(tc, "module instantiate failed"));
    }
    let Some(eval_val) = entry.evaluate(tc) else {
      return Err(extract_tc_err(tc, "module evaluate failed"));
    };
    if let Ok(p) = Local::<Promise>::try_from(eval_val) {
      tc.perform_microtask_checkpoint();
      if p.state() == PromiseState::Rejected {
        let msg = p.result(tc).to_rust_string_lossy(tc);
        return Err(V8Err::Runtime(msg.into_boxed_str()));
      }
    }
    if entry.get_status() == ModuleStatus::Errored {
      let msg = entry.get_exception().to_rust_string_lossy(tc);
      return Err(V8Err::Runtime(msg.into_boxed_str()));
    }

    let ns_obj = Local::<Object>::try_from(entry.get_module_namespace())
      .map_err(|_| V8Err::InvalidModule(Box::from("namespace is not an object")))?;
    let default_key = V8String::new(tc, "default")
      .ok_or_else(|| V8Err::Runtime(Box::from("failed to allocate default key")))?;
    let default_val = ns_obj
      .get(tc, default_key.into())
      .ok_or_else(|| V8Err::MissingExport(Box::from("default")))?;
    let default_export = Local::<Object>::try_from(default_val)
      .map_err(|_| V8Err::MissingExport(Box::from("default export must be an object")))?;

    let trigger_fn = get_optional_fn(tc, default_export, "trigger");
    let trigger_batch_fn = get_optional_fn(tc, default_export, "triggerBatch");
    let fetch_fn = get_optional_fn(tc, default_export, "fetch");
    let scheduled_fn = get_optional_fn(tc, default_export, "scheduled");

    Ok(CachedModule {
      context: Global::new(tc, context),
      default_export: Global::new(tc, default_export),
      trigger_fn,
      trigger_batch_fn,
      fetch_fn,
      scheduled_fn,
      weight_byte: bundle.estimated_weight_byte(),
    })
  }

  /// Invokes an in-process trigger using zero-copy `BackingStore` payload (zero HTTP overhead).
  ///
  /// Prefers the native `trigger(event, env, ctx)` export; falls back to an
  /// in-memory `fetch(request, env, ctx)` call when only `fetch` is exported.
  pub fn invoke_trigger(
    &mut self,
    path: &FnPath,
    event: &TriggerEvent,
    bundle: &BundleSpec,
    host: Rc<dyn V8HostBridge>,
  ) -> V8Result<TriggerOutcome> {
    let key = self.ensure_cached(path, bundle, Rc::clone(&host))?;
    let (ctx_g, def_g, trig_g, fetch_g) = {
      let cached = self
        .cache
        .get(&key)
        .ok_or_else(|| V8Err::InvalidModule(Box::from("cache entry evicted")))?;
      (
        cached.context.clone(),
        cached.default_export.clone(),
        cached.trigger_fn.clone(),
        cached.fetch_fn.clone(),
      )
    };

    let isolate = &mut self.isolate;
    let res = (|| {
      v8::scope!(let handle_scope, isolate);
      let context = Local::new(handle_scope, &ctx_g);
      context.set_slot(Rc::new(HostSlot { bridge: host }));
      let scope = &mut ContextScope::new(handle_scope, context);
      let global = context.global(scope);
      let env_val = get_prop(scope, global, "__anydb_env")?;
      let ctx_arg = make_ctx_obj(scope)?;
      let default_obj = Local::new(scope, &def_g);

      v8::tc_scope!(let tc, scope);
      if let Some(trig_fn_g) = trig_g {
        let func = Local::new(tc, &trig_fn_g);
        let ev_obj = make_event_obj(tc, event)?;
        let call_res = func.call(tc, default_obj.into(), &[ev_obj.into(), env_val, ctx_arg.into()]);
        let result_val = resolve_call_value(tc, call_res)?;
        drain_wait_until(tc, global);
        Ok(parse_trigger_outcome(tc, result_val))
      } else if let Some(fetch_fn_g) = fetch_g {
        let func = Local::new(tc, &fetch_fn_g);
        let req_obj = make_request_obj(
          tc,
          "POST",
          path.sub_path.as_ref(),
          &[(
            Box::from("x-anydb-event-id"),
            event.event_id.to_string().into_boxed_str(),
          )],
          &event.payload,
        )?;
        let call_res = func.call(tc, default_obj.into(), &[req_obj, env_val, ctx_arg.into()]);
        let resp_val = resolve_call_value(tc, call_res)?;
        drain_wait_until(tc, global);
        Ok(map_response_to_outcome(tc, resp_val))
      } else {
        Err(V8Err::MissingExport(Box::from("trigger or fetch")))
      }
    })();
    self.finish_oom_check(res)
  }

  /// Dispatches a micro-batch of triggers inside a single V8 boundary crossing when supported.
  pub fn invoke_trigger_batch(
    &mut self,
    path: &FnPath,
    event_li: &[TriggerEvent],
    bundle: &BundleSpec,
    host: Rc<dyn V8HostBridge>,
  ) -> V8Result<Vec<TriggerOutcome>> {
    let key = self.ensure_cached(path, bundle, Rc::clone(&host))?;
    let (ctx_g, def_g, batch_g) = {
      let cached = self
        .cache
        .get(&key)
        .ok_or_else(|| V8Err::InvalidModule(Box::from("cache entry evicted")))?;
      (
        cached.context.clone(),
        cached.default_export.clone(),
        cached.trigger_batch_fn.clone(),
      )
    };
    let Some(batch_fn_g) = batch_g else {
      let mut out = Vec::with_capacity(event_li.len());
      for ev in event_li {
        out.push(self.invoke_trigger(path, ev, bundle, Rc::clone(&host))?);
      }
      return Ok(out);
    };

    let isolate = &mut self.isolate;
    let res = (|| {
      v8::scope!(let handle_scope, isolate);
      let context = Local::new(handle_scope, &ctx_g);
      context.set_slot(Rc::new(HostSlot { bridge: host }));
      let scope = &mut ContextScope::new(handle_scope, context);
      let global = context.global(scope);
      let env_val = get_prop(scope, global, "__anydb_env")?;
      let ctx_arg = make_ctx_obj(scope)?;
      let default_obj = Local::new(scope, &def_g);
      let func = Local::new(scope, &batch_fn_g);

      v8::tc_scope!(let tc, scope);
      let arr = Array::new(tc, event_li.len() as i32);
      for (idx, ev) in event_li.iter().enumerate() {
        let ev_obj = make_event_obj(tc, ev)?;
        arr.set_index(tc, idx as u32, ev_obj.into());
      }
      let call_res = func.call(tc, default_obj.into(), &[arr.into(), env_val, ctx_arg.into()]);
      let val = resolve_call_value(tc, call_res)?;
      drain_wait_until(tc, global);

      let Ok(out_arr) = Local::<Array>::try_from(val) else {
        return Ok(vec![parse_trigger_outcome(tc, val); event_li.len()]);
      };
      let mut out = Vec::with_capacity(out_arr.length() as usize);
      for i in 0..out_arr.length() {
        if let Some(item) = out_arr.get_index(tc, i) {
          out.push(parse_trigger_outcome(tc, item));
        }
      }
      Ok(out)
    })();
    self.finish_oom_check(res)
  }

  /// Invokes the default `fetch(request, env, ctx)` handler.
  pub fn invoke_fetch(
    &mut self,
    path: &FnPath,
    req: &WorkerReq,
    bundle: &BundleSpec,
    host: Rc<dyn V8HostBridge>,
  ) -> V8Result<WorkerRes> {
    let key = self.ensure_cached(path, bundle, Rc::clone(&host))?;
    let (ctx_g, def_g, fetch_g) = {
      let cached = self
        .cache
        .get(&key)
        .ok_or_else(|| V8Err::InvalidModule(Box::from("cache entry evicted")))?;
      (
        cached.context.clone(),
        cached.default_export.clone(),
        cached.fetch_fn.clone(),
      )
    };
    let Some(fetch_fn_g) = fetch_g else {
      return Err(V8Err::MissingExport(Box::from("fetch")));
    };

    let header_pairs: Vec<HeaderPair> = req
      .header_li
      .iter()
      .map(|h| (h.name.clone(), h.val.clone()))
      .collect();

    let isolate = &mut self.isolate;
    let res = (|| {
      v8::scope!(let handle_scope, isolate);
      let context = Local::new(handle_scope, &ctx_g);
      context.set_slot(Rc::new(HostSlot { bridge: host }));
      let scope = &mut ContextScope::new(handle_scope, context);
      let global = context.global(scope);
      let env_val = get_prop(scope, global, "__anydb_env")?;
      let ctx_arg = make_ctx_obj(scope)?;
      let default_obj = Local::new(scope, &def_g);
      let func = Local::new(scope, &fetch_fn_g);

      v8::tc_scope!(let tc, scope);
      let req_obj = make_request_obj(tc, req.method.as_str(), &req.url, &header_pairs, &req.body)?;
      let call_res = func.call(tc, default_obj.into(), &[req_obj, env_val, ctx_arg.into()]);
      let resp_val = resolve_call_value(tc, call_res)?;
      drain_wait_until(tc, global);
      extract_worker_res(tc, resp_val)
    })();
    self.finish_oom_check(res)
  }

  /// Invokes the default `scheduled(controller, env, ctx)` handler.
  pub fn invoke_scheduled(
    &mut self,
    path: &FnPath,
    cron: &str,
    scheduled_ms: u64,
    bundle: &BundleSpec,
    host: Rc<dyn V8HostBridge>,
  ) -> V8Result<()> {
    let key = self.ensure_cached(path, bundle, Rc::clone(&host))?;
    let (ctx_g, def_g, sched_g) = {
      let cached = self
        .cache
        .get(&key)
        .ok_or_else(|| V8Err::InvalidModule(Box::from("cache entry evicted")))?;
      (
        cached.context.clone(),
        cached.default_export.clone(),
        cached.scheduled_fn.clone(),
      )
    };
    let Some(sched_fn_g) = sched_g else {
      return Err(V8Err::MissingExport(Box::from("scheduled")));
    };

    let isolate = &mut self.isolate;
    let res = (|| {
      v8::scope!(let handle_scope, isolate);
      let context = Local::new(handle_scope, &ctx_g);
      context.set_slot(Rc::new(HostSlot { bridge: host }));
      let scope = &mut ContextScope::new(handle_scope, context);
      let global = context.global(scope);
      let env_val = get_prop(scope, global, "__anydb_env")?;
      let ctx_arg = make_ctx_obj(scope)?;
      let default_obj = Local::new(scope, &def_g);
      let func = Local::new(scope, &sched_fn_g);

      v8::tc_scope!(let tc, scope);
      let ctrl = Object::new(tc);
      set_str_prop(tc, ctrl, "cron", cron);
      if let Some(k) = V8String::new(tc, "scheduledTime") {
        let v = v8::Number::new(tc, scheduled_ms as f64);
        ctrl.set(tc, k.into(), v.into());
      }
      let call_res = func.call(tc, default_obj.into(), &[ctrl.into(), env_val, ctx_arg.into()]);
      let _ = resolve_call_value(tc, call_res)?;
      drain_wait_until(tc, global);
      Ok(())
    })();
    self.finish_oom_check(res)
  }
}

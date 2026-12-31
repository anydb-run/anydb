//! Function name index coverage and lookup-cost checks.

use std::{
  io::{self, Write},
  thread,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId};
use anydb_valkey_lua::{
  Error, FunctionRegistry, LuaHost, LuaVm, Result, ScriptStore, function_name_alloc_cnt,
};

use crate::support::{abort as token, block_on, new_vm};

/// Largest number of functions registered by one compiled test library.
///
/// Every library keeps its own constant table below the Lua `MAX_CONST` limit.
const CHUNK: usize = 500;
/// Lookups sampled for each function position and registry size.
const CALLS: usize = 10_000;
/// Allowed p50 growth between a one-function and a ten-thousand-function registry.
const MAX_P50_RATIO: f64 = 4.0;
/// Allowed p99 growth between a one-function and a ten-thousand-function registry.
const MAX_P99_RATIO: f64 = 8.0;

fn load<H: LuaHost>(
  vm: &mut LuaVm<H>,
  registry: &mut FunctionRegistry,
  src: &[u8],
  abort: &hio_sync::AbortToken,
) -> Result<usize> {
  block_on(vm.function_load(registry, src, abort))
}

fn registry_with<H: LuaHost>(vm: &mut LuaVm<H>, size: usize) -> FunctionRegistry {
  let mut registry = FunctionRegistry::new();
  let (_source, abort) = token();
  let mut start = 0;
  let mut lib_idx = 0;
  while start < size {
    let end = (start + CHUNK).min(size);
    let mut src = format!("#!lua name=lib{lib_idx}\n");
    for idx in start..end {
      let name = if idx == 0 {
        "First".to_owned()
      } else if idx + 1 == size {
        "Last".to_owned()
      } else {
        format!("func{idx}")
      };
      src.push_str(&format!(
        "redis.register_function('{name}', function() return {idx} end)\n"
      ));
    }
    load(vm, &mut registry, src.as_bytes(), &abort).expect("install library");
    start = end;
    lib_idx += 1;
  }
  registry
}

#[derive(Clone, Copy)]
struct Percentiles {
  p50: Duration,
  p99: Duration,
}

fn sample(
  registry: &FunctionRegistry,
  size: usize,
  label: &str,
  name: &[u8],
  expected: bool,
) -> Percentiles {
  assert_eq!(
    registry.contains_function(name),
    expected,
    "lookup {label} size={size}"
  );
  let mut samples = Vec::with_capacity(CALLS);
  for _ in 0..CALLS {
    let started = Instant::now();
    assert_eq!(registry.contains_function(name), expected);
    samples.push(started.elapsed());
  }
  samples.sort_unstable();
  let p50 = samples[CALLS / 2];
  let p99 = samples[CALLS * 99 / 100];
  let _ = writeln!(
    io::stderr(),
    "function lookup size={size} name={label} p50={p50:?} p99={p99:?}"
  );
  Percentiles { p50, p99 }
}

#[test]
fn function_lookup_uses_case_insensitive_index_without_name_allocations() {
  let mut vm = new_vm();
  let labels = ["first", "last", "missing"];
  let mut baseline: Option<[Percentiles; 3]> = None;
  for size in [1_usize, 1_000, 10_000] {
    let registry = registry_with(&mut vm, size);
    assert_eq!(registry.list().len(), size);
    assert!(registry.contains_function(b"FIRST"));
    assert!(registry.contains_function(b"last") || size == 1);
    assert!(!registry.contains_function(b"missing"));

    let before = function_name_alloc_cnt();
    let first = sample(&registry, size, labels[0], b"fIrSt", true);
    let last_query: &[u8] = if size == 1 { b"fIrSt" } else { b"LAST" };
    let last = sample(&registry, size, labels[1], last_query, true);
    let missing = sample(&registry, size, labels[2], b"absent", false);
    assert_eq!(
      function_name_alloc_cnt(),
      before,
      "lookups allocated temporary function names at size={size}"
    );

    let measured = [first, last, missing];
    if let Some(base) = baseline {
      for (index, label) in labels.iter().enumerate() {
        let p50_base = base[index].p50.as_secs_f64().max(1.0e-9);
        let p99_base = base[index].p99.as_secs_f64().max(1.0e-9);
        let p50_ratio = measured[index].p50.as_secs_f64() / p50_base;
        let p99_ratio = measured[index].p99.as_secs_f64() / p99_base;
        assert!(
          p50_ratio <= MAX_P50_RATIO,
          "lookup {label} p50 grew {p50_ratio:.2}x from size=1 to size={size}"
        );
        assert!(
          p99_ratio <= MAX_P99_RATIO,
          "lookup {label} p99 grew {p99_ratio:.2}x from size=1 to size={size}"
        );
      }
    } else {
      baseline = Some(measured);
    }
  }
}

#[test]
fn function_index_tracks_replacement_delete_and_flush() {
  let mut vm = new_vm();
  let mut registry = FunctionRegistry::new();
  let (_source, abort) = token();

  let lib = b"#!lua name=lib\n\
    redis.register_function('First', function() return 1 end)\n\
    redis.register_function('Last', function() return 2 end)\n";
  load(&mut vm, &mut registry, lib, &abort).expect("install library");
  assert_eq!(registry.list().len(), 2);
  assert!(registry.contains_function(b"first"));
  assert!(registry.contains_function(b"last"));

  let duplicate = b"#!lua name=lib\n\
    redis.register_function('first', function() return 3 end)\n\
    redis.register_function('FIRST', function() return 4 end)\n";
  let before = function_name_alloc_cnt();
  let err = block_on(vm.function_load_opt(&mut registry, duplicate, true, &abort))
    .expect_err("duplicate replacement");
  assert!(matches!(err, Error::Runtime("function already exists")));
  assert_eq!(
    function_name_alloc_cnt(),
    before,
    "failed replacement allocated temporary function names"
  );
  assert_eq!(registry.list().len(), 2);
  assert!(registry.contains_function(b"first"));
  assert!(registry.contains_function(b"last"));

  let before = function_name_alloc_cnt();
  registry.delete(b"lib").expect("delete");
  assert_eq!(
    function_name_alloc_cnt(),
    before,
    "delete allocated temporary function names"
  );
  assert!(registry.list().is_empty());
  assert!(!registry.contains_function(b"first"));
  assert!(!registry.contains_function(b"last"));

  let next = b"#!lua name=next\n\
    redis.register_function('LAST', function() return 5 end)\n";
  load(&mut vm, &mut registry, next, &abort).expect("install next");
  assert_eq!(registry.list()[0].name, b"LAST".to_vec());
  assert!(registry.contains_function(b"last"));

  registry.flush();
  assert!(registry.list().is_empty());
  assert!(!registry.contains_function(b"last"));
}

#[test]
fn function_sync_state_tracks_versions_and_reloads() {
  let mut store = ScriptStore::for_resource(OrgId::new(203), DatabaseId::new(1));
  assert_eq!(store.function_version(), None);
  assert!(store.functions_need_sync());

  store.set_function_registry(FunctionRegistry::new(), 1, 0);
  assert_eq!(store.function_version(), Some(1));
  assert!(!store.functions_need_sync());

  store.mark_functions_dirty();
  assert!(store.functions_need_sync());
  let seq = store.function_reload_seq();
  store.set_function_registry(FunctionRegistry::new(), 2, seq);
  assert_eq!(store.function_version(), Some(2));
  assert!(!store.functions_need_sync());

  store.mark_functions_stale(4);
  assert!(store.functions_need_sync());
  let seq = store.function_reload_seq();
  store.set_function_registry(FunctionRegistry::new(), 4, seq);
  assert_eq!(store.function_version(), Some(4));
  assert!(!store.functions_need_sync());

  store.set_function_registry(FunctionRegistry::new(), 3, store.function_reload_seq());
  assert_eq!(store.function_version(), Some(4));
  assert!(!store.functions_need_sync());
}

#[test]
fn function_reload_notice_forces_mirror_reload() {
  block_on(async {
    let mut store = ScriptStore::for_resource(OrgId::new(204), DatabaseId::new(1));
    store.set_function_registry(FunctionRegistry::new(), 5, 0);
    assert!(!store.functions_need_sync());

    let handle = thread::Builder::new()
      .name("function-index-bench".to_owned())
      .spawn(|| {
        let peer = ScriptStore::for_resource(OrgId::new(204), DatabaseId::new(1));
        peer.publish_function_reload_now();
      })
      .expect("spawn peer thread");
    handle.join().expect("peer thread");

    for _ in 0..256 {
      if store.functions_need_sync() {
        break;
      }
      hio::yield_now().await;
    }
    assert!(store.functions_need_sync());

    let seq = store.function_reload_seq();
    store.set_function_registry(FunctionRegistry::new(), 6, seq);
    assert_eq!(store.function_version(), Some(6));
    assert!(!store.functions_need_sync());
  });
}

#[test]
fn function_reload_during_load_keeps_mirror_unsynced() {
  block_on(async {
    let mut store = ScriptStore::for_resource(OrgId::new(205), DatabaseId::new(1));
    store.set_function_registry(FunctionRegistry::new(), 5, 0);
    assert!(!store.functions_need_sync());
    store.mark_functions_stale(8);
    assert!(store.functions_need_sync());
    let seq = store.function_reload_seq();

    let handle = thread::Builder::new()
      .name("function-reload-during-load".to_owned())
      .spawn(|| {
        let peer = ScriptStore::for_resource(OrgId::new(205), DatabaseId::new(1));
        peer.publish_function_reload_now();
      })
      .expect("spawn peer thread");
    handle.join().expect("peer thread");

    for _ in 0..256 {
      if store.function_reload_seq() > seq {
        break;
      }
      hio::yield_now().await;
    }
    assert!(store.function_reload_seq() > seq);
    // The forced reload keeps the installed version and required version
    // instead of erasing pending synchronization state.
    assert_eq!(store.function_version(), Some(5));
    assert!(store.functions_need_sync());

    // A snapshot assembled before the notice must not settle the mirror.
    store.set_function_registry(FunctionRegistry::new(), 6, seq);
    assert_eq!(store.function_version(), Some(6));
    assert!(store.functions_need_sync());

    let seq = store.function_reload_seq();
    store.set_function_registry(FunctionRegistry::new(), 8, seq);
    assert_eq!(store.function_version(), Some(8));
    assert!(!store.functions_need_sync());
  });
}

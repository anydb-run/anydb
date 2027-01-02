use std::rc::Rc;

use anydb_valkey_lua::{Error, FcallArgs, FunctionRegistry, LuaValue, LuaVm, Result, ScriptStore};

use crate::support::{abort as token, block_on, new_vm};

fn load<H: anydb_valkey_lua::LuaHost>(
  vm: &mut LuaVm<H>,
  registry: &mut FunctionRegistry,
  src: &[u8],
  abort: &hio_sync::AbortToken,
) -> Result<usize> {
  block_on(vm.function_load(registry, src, abort))
}

/// One FCALL invocation of the registry suites.
struct Call<'a> {
  name: &'a [u8],
  key_li: &'a [Vec<u8>],
  arg_li: &'a [Vec<u8>],
  read_only: bool,
}

fn call<H: anydb_valkey_lua::LuaHost>(
  vm: &mut LuaVm<H>,
  registry: &FunctionRegistry,
  call: Call<'_>,
  abort: &hio_sync::AbortToken,
) -> Result<LuaValue> {
  block_on(vm.fcall(
    registry,
    call.name,
    FcallArgs {
      key_li: call.key_li,
      arg_li: call.arg_li,
      read_only: call.read_only,
    },
    abort,
  ))
}

#[test]
fn script_store_loads_evaluates_and_evicts_by_sha1() {
  let mut store = ScriptStore::new();
  let digest = store.load(b"return 1 + 1").expect("load");
  let hex = ScriptStore::sha1hex(b"return 1 + 1");
  assert_eq!(hex.len(), 40);
  assert!(hex.iter().all(u8::is_ascii_hexdigit));
  assert_eq!(store.exists(&[hex.as_ref()]), vec![true]);

  let mut vm = new_vm();
  let (_source, abort) = token();
  let out = block_on(store.evalsha(&mut vm, &hex, &[], &[], &abort)).expect("evalsha");
  assert_eq!(out, LuaValue::Number(2.0));

  let proto = store.find(hex.as_ref()).expect("find");
  assert_eq!(
    block_on(vm.execute(&proto, &abort)).expect("execute"),
    LuaValue::Number(2.0)
  );
  assert_eq!(digest.len(), 20);
  let upper_hex: Vec<u8> = hex.iter().map(u8::to_ascii_uppercase).collect();
  assert_eq!(ScriptStore::digest_from_hex(&upper_hex), Some(digest));
  assert_eq!(ScriptStore::digest_from_hex(&hex[..39]), None);
  let mut bad_hex = hex.to_vec();
  bad_hex[0] = b'z';
  assert_eq!(ScriptStore::digest_from_hex(&bad_hex), None);
  assert!(store.find(&upper_hex).is_ok());

  store.flush();
  assert!(matches!(store.find(hex.as_ref()), Err(Error::NoScript)));
}

#[test]
fn eval_seeds_numeric_keys_and_argv() {
  let mut store = ScriptStore::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  let keys = vec![b"k1".to_vec(), b"k2".to_vec()];
  let args = vec![b"a".to_vec()];
  let out = block_on(store.eval(
    &mut vm,
    b"return #KEYS * 10 + #ARGV + #KEYS[2]",
    &keys,
    &args,
    &abort,
  ))
  .expect("eval");
  assert_eq!(out, LuaValue::Number(23.0));
}

const LIBRARY: &[u8] = b"#!lua name=mylib\n\
redis.register_function('hello', function(keys, args) return 'hi:' .. args[1] end)\n\
redis.register_function{function_name='count', callback=function(keys, args) return #keys end, flags={'no-writes'}}\n";

#[test]
fn function_registry_loads_lists_and_calls() {
  let mut registry = FunctionRegistry::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  let cnt = load(&mut vm, &mut registry, LIBRARY, &abort).expect("load library");
  assert_eq!(cnt, 2);

  let info_li = registry.list();
  assert_eq!(info_li.len(), 2);
  assert_eq!(info_li[0].library, b"mylib".to_vec());

  let out = call(
    &mut vm,
    &registry,
    Call {
      name: b"hello",
      key_li: &[],
      arg_li: &[b"bob".to_vec()],
      read_only: false,
    },
    &abort,
  )
  .expect("fcall hello");
  assert_eq!(out, LuaValue::text("hi:bob"));

  let out = call(
    &mut vm,
    &registry,
    Call {
      name: b"count",
      key_li: &[b"k".to_vec()],
      arg_li: &[],
      read_only: true,
    },
    &abort,
  )
  .expect("fcall ro");
  assert_eq!(out, LuaValue::Number(1.0));

  assert!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"hello",
        key_li: &[],
        arg_li: &[b"x".to_vec()],
        read_only: true,
      },
      &abort,
    )
    .is_err()
  );

  registry.delete(b"mylib").expect("delete");
  assert!(registry.list().is_empty());
  assert!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"hello",
        key_li: &[],
        arg_li: &[b"x".to_vec()],
        read_only: false,
      },
      &abort,
    )
    .is_err()
  );

  load(&mut vm, &mut registry, LIBRARY, &abort).expect("reload library");
  registry.flush();
  assert!(registry.list().is_empty());
}

#[test]
fn duplicate_library_loads_are_rejected() {
  let mut registry = FunctionRegistry::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  load(&mut vm, &mut registry, LIBRARY, &abort).expect("first load");
  assert!(load(&mut vm, &mut registry, LIBRARY, &abort).is_err());
}

#[test]
fn function_names_are_unique_across_libraries() {
  let mut registry = FunctionRegistry::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  const FIRST: &[u8] =
    b"#!lua name=lib_a\nredis.register_function('shared', function() return 1 end)\n";
  const SECOND: &[u8] =
    b"#!lua name=lib_b\nredis.register_function('shared', function() return 2 end)\n";
  load(&mut vm, &mut registry, FIRST, &abort).expect("first library loads");
  let err = load(&mut vm, &mut registry, SECOND, &abort).expect_err("shared name must be rejected");
  assert!(matches!(err, Error::Runtime("function already exists")));
}

const SERVER_GLOBAL_LIB: &[u8] = b"#!lua name=serverlib\n\
server.register_function('srv_pos', function(keys, args) return server.sha1hex(args[1] or '') end)\n\
server.register_function{function_name='srv_ro', callback=function(keys, args) return (keys[1] or '') .. ':' .. (args[1] or '') end, flags={'no-writes'}}\n";

#[test]
fn server_global_registers_and_calls_functions_like_redis() {
  let mut registry = FunctionRegistry::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  let cnt = load(&mut vm, &mut registry, SERVER_GLOBAL_LIB, &abort)
    .expect("load library via server global");
  assert_eq!(cnt, 2);

  let sha = call(
    &mut vm,
    &registry,
    Call {
      name: b"srv_pos",
      key_li: &[],
      arg_li: &[b"abc".to_vec()],
      read_only: false,
    },
    &abort,
  )
  .expect("fcall srv_pos");
  assert_eq!(
    sha,
    LuaValue::text("a9993e364706816aba3e25717850c26c9cd0d89d")
  );

  let ro = call(
    &mut vm,
    &registry,
    Call {
      name: b"srv_ro",
      key_li: &[b"k".to_vec()],
      arg_li: &[b"v".to_vec()],
      read_only: true,
    },
    &abort,
  )
  .expect("fcall_ro srv_ro");
  assert_eq!(ro, LuaValue::text("k:v"));
}

#[test]
fn read_only_call_requires_explicit_no_writes_flag() {
  let mut vm = new_vm();
  let mut registry = FunctionRegistry::new();
  let (_source, abort) = token();
  let lib = b"#!lua name=lib\nredis.register_function('test_RO',function() return 1 end)";
  load(&mut vm, &mut registry, lib, &abort).unwrap();
  let err = call(
    &mut vm,
    &registry,
    Call {
      name: b"test_RO",
      key_li: &[],
      arg_li: &[],
      read_only: true,
    },
    &abort,
  )
  .unwrap_err();
  assert!(matches!(err, Error::Runtime(_)));
}

#[test]
fn function_names_ignore_ascii_case_and_keep_original_spelling() {
  let mut vm = new_vm();
  let mut registry = FunctionRegistry::new();
  let (_source, abort) = token();

  let same_lib = b"#!lua name=mixed\n\
    redis.register_function('Hello', function() return 'ok' end)\n\
    redis.register_function('hello', function() return 'dup' end)\n";
  let err = load(&mut vm, &mut registry, same_lib, &abort).expect_err("same library conflict");
  assert!(matches!(err, Error::Runtime("function already exists")));
  assert!(registry.list().is_empty());

  let first_lib = b"#!lua name=LibA\n\
    redis.register_function('Hello', function(keys, args) return 'A:' .. args[1] end)\n";
  load(&mut vm, &mut registry, first_lib, &abort).expect("first library");

  let second_lib = b"#!lua name=LibB\n\
    redis.register_function('HELLO', function() return 'B' end)\n";
  let err = load(&mut vm, &mut registry, second_lib, &abort).expect_err("cross library conflict");
  assert!(matches!(err, Error::Runtime("function already exists")));

  let info_li = registry.list();
  assert_eq!(info_li.len(), 1);
  assert_eq!(info_li[0].library, b"LibA".to_vec());
  assert_eq!(info_li[0].name, b"Hello".to_vec());

  for name in [&b"hello"[..], &b"HELLO"[..], &b"HeLlO"[..]] {
    let out = call(
      &mut vm,
      &registry,
      Call {
        name,
        key_li: &[],
        arg_li: &[b"bob".to_vec()],
        read_only: false,
      },
      &abort,
    )
    .expect("mixed-case call");
    assert_eq!(out, LuaValue::text("A:bob"));
  }
}

#[test]
fn failed_mixed_case_replacement_preserves_old_callbacks() {
  let mut vm = new_vm();
  let mut registry = FunctionRegistry::new();
  let (_source, abort) = token();
  let original = b"#!lua name=swap\n\
    redis.register_function('Hello', function() return 'v1' end)\n";
  load(&mut vm, &mut registry, original, &abort).expect("original library");

  let duplicate = b"#!lua name=swap\n\
    redis.register_function('hello', function() return 'v2' end)\n\
    redis.register_function('HELLO', function() return 'v3' end)\n";
  let err = block_on(vm.function_load_opt(&mut registry, duplicate, true, &abort))
    .expect_err("duplicate replacement");
  assert!(matches!(err, Error::Runtime("function already exists")));
  assert_eq!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"HELLO",
        key_li: &[],
        arg_li: &[],
        read_only: false,
      },
      &abort,
    )
    .expect("old callback"),
    LuaValue::text("v1")
  );
  assert_eq!(registry.list()[0].name, b"Hello".to_vec());

  let other = b"#!lua name=other\n\
    redis.register_function('Taken', function() return 'other' end)\n";
  load(&mut vm, &mut registry, other, &abort).expect("other library");
  let conflicting = b"#!lua name=swap\n\
    redis.register_function('TAKEN', function() return 'v2' end)\n";
  let err = block_on(vm.function_load_opt(&mut registry, conflicting, true, &abort))
    .expect_err("cross-library replacement conflict");
  assert!(matches!(err, Error::Runtime("function already exists")));
  assert_eq!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"hello",
        key_li: &[],
        arg_li: &[],
        read_only: false,
      },
      &abort,
    )
    .expect("old callback after failed replace"),
    LuaValue::text("v1")
  );
}

#[test]
fn delete_flush_and_reuse_clear_case_folded_entries() {
  let mut vm = new_vm();
  let mut registry = FunctionRegistry::new();
  let (_source, abort) = token();
  let first = b"#!lua name=first\n\
    redis.register_function('Hello', function() return 'one' end)\n";
  load(&mut vm, &mut registry, first, &abort).expect("first library");
  registry.delete(b"first").expect("delete first");
  assert!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"hello",
        key_li: &[],
        arg_li: &[],
        read_only: false,
      },
      &abort,
    )
    .is_err()
  );

  let second = b"#!lua name=second\n\
    redis.register_function('hello', function() return 'two' end)\n";
  load(&mut vm, &mut registry, second, &abort).expect("reuse name");
  assert_eq!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"HELLO",
        key_li: &[],
        arg_li: &[],
        read_only: false,
      },
      &abort,
    )
    .expect("case-insensitive reuse"),
    LuaValue::text("two")
  );
  assert_eq!(registry.list()[0].name, b"hello".to_vec());

  let case_lib = b"#!lua name=Case\n\
    redis.register_function('Up', function() return 'up' end)\n";
  load(&mut vm, &mut registry, case_lib, &abort).expect("case-sensitive library name");
  assert!(matches!(
    registry.delete(b"CASE"),
    Err(Error::Runtime("library not found"))
  ));
  registry.delete(b"Case").expect("delete exact library");
  registry.flush();
  assert!(registry.list().is_empty());
  assert!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"Hello",
        key_li: &[],
        arg_li: &[],
        read_only: false,
      },
      &abort,
    )
    .is_err()
  );

  load(&mut vm, &mut registry, second, &abort).expect("reload after flush");
  assert_eq!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"hellO",
        key_li: &[],
        arg_li: &[],
        read_only: false,
      },
      &abort,
    )
    .expect("call after flush reload"),
    LuaValue::text("two")
  );
}

#[test]
fn read_only_calls_accept_mixed_case_names() {
  let mut vm = new_vm();
  let mut registry = FunctionRegistry::new();
  let (_source, abort) = token();
  let lib = b"#!lua name=roles\n\
    redis.register_function{function_name='ReadOnly', callback=function() return 'ro' end, flags={'no-writes'}}\n\
    redis.register_function('Writer', function() return 'rw' end)\n";
  load(&mut vm, &mut registry, lib, &abort).expect("roles library");
  for name in [&b"readonly"[..], &b"READONLY"[..], &b"ReadOnly"[..]] {
    let out = call(
      &mut vm,
      &registry,
      Call {
        name,
        key_li: &[],
        arg_li: &[],
        read_only: true,
      },
      &abort,
    )
    .expect("mixed-case read-only call");
    assert_eq!(out, LuaValue::text("ro"));
  }
  assert_eq!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"WRITER",
        key_li: &[],
        arg_li: &[],
        read_only: false,
      },
      &abort,
    )
    .expect("mixed-case write call"),
    LuaValue::text("rw")
  );
  let err = call(
    &mut vm,
    &registry,
    Call {
      name: b"writer",
      key_li: &[],
      arg_li: &[],
      read_only: true,
    },
    &abort,
  )
  .expect_err("read-only writer must fail");
  assert!(matches!(err, Error::Runtime(_)));
}

#[test]
fn cloned_script_stores_share_eviction_and_flush() {
  let mut store = ScriptStore::new();
  let mut peer = store.clone();
  let proto = anydb_valkey_lua::compile_source(b"return 1").unwrap();
  let mut digest_li = Vec::new();
  for index in 0u32..1025 {
    let mut digest = [0u8; 20];
    digest[..4].copy_from_slice(&index.to_be_bytes());
    store.insert_digest(&digest, Rc::clone(&proto));
    digest_li.push(digest);
  }
  assert_eq!(
    digest_li
      .iter()
      .filter(|digest| peer.contains_digest(digest))
      .count(),
    1024
  );
  peer.flush();
  assert!(!digest_li.iter().any(|digest| store.contains_digest(digest)));
}

#[test]
fn duplicate_replacement_rolls_back_the_entire_library() {
  let mut vm = new_vm();
  let mut registry = FunctionRegistry::new();
  let (_source, abort) = token();
  load(&mut vm, &mut registry, LIBRARY, &abort).unwrap();
  let original = registry.list();
  let replacement=b"#!lua name=mylib\nredis.register_function('hello', function() return 2 end)\nredis.register_function('hello', function() return 3 end)";
  let err = block_on(vm.function_load_opt(&mut registry, replacement, true, &abort)).unwrap_err();
  assert!(matches!(err, Error::Runtime("function already exists")));
  assert_eq!(registry.list(), original);
}

#[test]
fn visit_libraries_filters_before_visiting_functions_or_code() {
  type VisitedLib = (Vec<u8>, Vec<(Vec<u8>, Vec<Vec<u8>>)>, Option<Vec<u8>>);

  fn collect_registry(
    registry: &FunctionRegistry,
    with_code: bool,
    mut match_lib: impl FnMut(&[u8]) -> bool,
  ) -> (Vec<Vec<u8>>, Vec<VisitedLib>) {
    let mut checked = Vec::new();
    let mut visited = Vec::new();
    registry.visit_libraries(
      |name| {
        checked.push(name.to_vec());
        match_lib(name)
      },
      with_code,
      |name, func_li, source| {
        let funcs = func_li
          .map(|(func_name, flag_li)| (func_name.to_vec(), flag_li.to_vec()))
          .collect();
        visited.push((name.to_vec(), funcs, source.map(|raw| raw.to_vec())));
      },
    );
    (checked, visited)
  }

  let mut vm = new_vm();
  let mut registry = FunctionRegistry::new();
  let mut store = ScriptStore::new();
  let (_source, abort) = token();

  let alpha: &[u8] = b"#!lua name=alpha\n\
    redis.register_function('a1', function() return 1 end)\n\
    redis.register_function{function_name='a1_ro', callback=function() return 2 end, flags={'no-writes'}}\n";
  let beta: &[u8] = b"#!lua name=beta\n\
    redis.register_function('b1', function() return 3 end)\n";
  let empty: &[u8] = b"#!lua name=empty_lib\n";

  for src in [alpha, beta, empty] {
    load(&mut vm, &mut registry, src, &abort).expect("load registry library");
    let lib = block_on(vm.compile_function(src, &abort)).expect("compile store library");
    store
      .install_function(lib, false)
      .expect("install store library");
  }

  let all_names = vec![b"alpha".to_vec(), b"beta".to_vec(), b"empty_lib".to_vec()];
  let alpha_funcs = vec![
    (b"a1".to_vec(), Vec::new()),
    (b"a1_ro".to_vec(), vec![b"no-writes".to_vec()]),
  ];
  let beta_funcs = vec![(b"b1".to_vec(), Vec::new())];

  // Missing filter checks every library name without visiting any function or source.
  let (checked, visited) = collect_registry(&registry, true, |name| name == b"absent");
  assert_eq!(checked, all_names);
  assert!(visited.is_empty());

  // Exact filter without code skips unrelated libraries and omits source.
  let (checked, visited) = collect_registry(&registry, false, |name| name == b"alpha");
  assert_eq!(checked, all_names);
  assert_eq!(
    visited,
    vec![(b"alpha".to_vec(), alpha_funcs.clone(), None)]
  );

  // Empty library is still visited with an empty function list and raw source when requested.
  let (_, visited) = collect_registry(&registry, true, |name| name == b"empty_lib");
  assert_eq!(
    visited,
    vec![(b"empty_lib".to_vec(), Vec::new(), Some(empty.to_vec()))]
  );

  // Prefix filter selects only matching libraries.
  let (_, visited) = collect_registry(&registry, false, |name| name.starts_with(b"a"));
  assert_eq!(
    visited,
    vec![(b"alpha".to_vec(), alpha_funcs.clone(), None)]
  );

  // Full traversal without code visits each library and function once with None source.
  let (_, visited) = collect_registry(&registry, false, |_| true);
  assert_eq!(
    visited,
    vec![
      (b"alpha".to_vec(), alpha_funcs.clone(), None),
      (b"beta".to_vec(), beta_funcs.clone(), None),
      (b"empty_lib".to_vec(), Vec::new(), None),
    ]
  );

  // Full traversal with code returns exact raw source for each library.
  let (_, visited) = collect_registry(&registry, true, |_| true);
  assert_eq!(
    visited,
    vec![
      (b"alpha".to_vec(), alpha_funcs.clone(), Some(alpha.to_vec())),
      (b"beta".to_vec(), beta_funcs.clone(), Some(beta.to_vec())),
      (b"empty_lib".to_vec(), Vec::new(), Some(empty.to_vec())),
    ]
  );

  // ScriptStore forwarding preserves filtering, empty library, and with_code semantics.
  let mut store_visited = Vec::new();
  store.visit_function_libraries(
    |name| name == b"absent",
    true,
    |name, _, _| store_visited.push(name.to_vec()),
  );
  assert!(store_visited.is_empty());

  let mut store_visited: Vec<VisitedLib> = Vec::new();
  store.visit_function_libraries(
    |name| name.ends_with(b"lib") || name == b"beta",
    true,
    |name, func_li, source| {
      let funcs = func_li
        .map(|(func_name, flag_li)| (func_name.to_vec(), flag_li.to_vec()))
        .collect();
      store_visited.push((name.to_vec(), funcs, source.map(|raw| raw.to_vec())));
    },
  );
  assert_eq!(
    store_visited,
    vec![
      (b"beta".to_vec(), beta_funcs, Some(beta.to_vec())),
      (b"empty_lib".to_vec(), Vec::new(), Some(empty.to_vec())),
    ]
  );

  let mut store_no_code = Vec::new();
  store.visit_function_libraries(
    |_| true,
    false,
    |name, func_li, source| {
      store_no_code.push((name.to_vec(), func_li.count(), source.is_some()));
    },
  );
  assert_eq!(
    store_no_code,
    vec![
      (b"alpha".to_vec(), 2, false),
      (b"beta".to_vec(), 1, false),
      (b"empty_lib".to_vec(), 0, false),
    ]
  );
}

//! Native V8 callbacks for crypto, fetch, connect, D1 SQL, R2 object bindings, and ESM resolution.

use std::{cell::RefCell, rc::Rc};

use anydb_worker_spi::{
  HeaderItem, ObjGetOpt, ObjGetRes, ObjInfo, ObjListOpt, ObjOnlyIf, ObjPutMode, ObjPutOpt,
  ObjRange, SqlRes, SqlStmt, SqlVal, WorkerMethod, WorkerReq,
};
use hmac::{Hmac, KeyInit, Mac};
use ihash::{HashMap, HashMapExt};
use sha2::{Digest, Sha256};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_slice, to_string};
use v8::{
  Array, ArrayBuffer, Context, Data, FixedArray, Function, FunctionCallbackArguments, Global,
  Local, Module, ModuleStatus, Object, PinScope, Promise, PromiseResolver, ReturnValue,
  ScriptOrigin, String as V8String, Uint8Array, Value as V8Value, script_compiler,
};

use crate::{
  bridge::{HostSlot, ObjCall, ObjCallRes, SqlCallKind},
  error::{V8Err, V8Result},
};

type ModuleMap = HashMap<String, Global<Module>>;

/// Per-context ES module cache used by [`resolve_module_cb`] during instantiation.
pub struct ModuleRegistry {
  map: RefCell<ModuleMap>,
}

impl Default for ModuleRegistry {
  fn default() -> Self {
    Self {
      map: RefCell::new(HashMap::new()),
    }
  }
}

impl ModuleRegistry {
  /// Inserts a compiled module keyed by its normalized specifier.
  pub fn insert(&self, key: String, module: Global<Module>) {
    self.map.borrow_mut().insert(key, module);
  }

  /// Looks up a compiled module by specifier.
  pub fn get(&self, key: &str) -> Option<Global<Module>> {
    self.map.borrow().get(key).cloned()
  }
}

/// Registers all `__anydb_*` native host functions onto `global`.
pub fn register_natives(scope: &mut PinScope<'_, '_>, global: Local<'_, Object>) -> V8Result<()> {
  set_fn(scope, global, "__anydb_sha256", cb_sha256)?;
  set_fn(scope, global, "__anydb_hmac_sha256", cb_hmac_sha256)?;
  set_fn(scope, global, "__anydb_fetch_io", cb_fetch)?;
  set_fn(scope, global, "__anydb_connect_io", cb_connect)?;
  set_fn(scope, global, "__anydb_sql_io", cb_sql)?;
  set_fn(scope, global, "__anydb_obj_io", cb_obj)?;
  Ok(())
}

/// Compiles an ES module source string with explicit module `ScriptOrigin`.
pub fn compile_es_module<'s>(
  scope: &mut PinScope<'s, '_>,
  name: &str,
  src: &str,
) -> V8Result<Local<'s, Module>> {
  let code = V8String::new(scope, src)
    .ok_or_else(|| V8Err::Compile(Box::from("failed to allocate module source")))?;
  let res_name = V8String::new(scope, name)
    .ok_or_else(|| V8Err::Compile(Box::from("failed to allocate module name")))?;
  let origin = ScriptOrigin::new(
    scope,
    res_name.into(),
    0,
    0,
    false,
    0,
    None,
    false,
    false,
    true,
    None,
  );
  let mut source = script_compiler::Source::new(code, Some(&origin));
  script_compiler::compile_module(scope, &mut source)
    .ok_or_else(|| V8Err::Compile(format!("failed to compile module `{name}`").into()))
}

/// Stateless V8 callback resolving virtual Cloudflare modules and relative bundle chunks.
pub fn resolve_module_cb<'s>(
  context: Local<'s, Context>,
  specifier: Local<'s, V8String>,
  _import_attributes: Local<'s, FixedArray>,
  _referrer: Local<'s, Module>,
) -> Option<Local<'s, Module>> {
  v8::callback_scope!(unsafe scope, context);
  let raw_spec = specifier.to_rust_string_lossy(scope);
  let normalized = normalize_spec(&raw_spec);
  let reg: Rc<ModuleRegistry> = context.get_slot()?;
  let global_mod = reg.get(&normalized)?;
  Some(Local::new(scope, &global_mod))
}

/// Dynamic `import()` callback serving pre-registered bundle chunks from [`ModuleRegistry`].
pub fn resolve_dynamic_import_cb<'s, 'i>(
  scope: &mut PinScope<'s, 'i>,
  _host_defined_options: Local<'s, Data>,
  _resource_name: Local<'s, V8Value>,
  specifier: Local<'s, V8String>,
  _import_attributes: Local<'s, FixedArray>,
) -> Option<Local<'s, Promise>> {
  let resolver = PromiseResolver::new(scope)?;
  let promise = resolver.get_promise(scope);
  let raw_spec = specifier.to_rust_string_lossy(scope);
  let normalized = normalize_spec(&raw_spec);
  let Some(reg) = scope.get_current_context().get_slot::<ModuleRegistry>() else {
    if let Some(msg) = V8String::new(scope, "missing module registry") {
      let err = v8::Exception::error(scope, msg);
      resolver.reject(scope, err);
    }
    return Some(promise);
  };
  let Some(global_mod) = reg.get(&normalized) else {
    if let Some(msg) = V8String::new(scope, &format!("module not found: {normalized}")) {
      let err = v8::Exception::error(scope, msg);
      resolver.reject(scope, err);
    }
    return Some(promise);
  };
  let module = Local::new(scope, &global_mod);
  if module.get_status() == ModuleStatus::Uninstantiated
    && module.instantiate_module(scope, resolve_module_cb).is_none()
  {
    if let Some(msg) = V8String::new(scope, &format!("failed to instantiate: {normalized}")) {
      let err = v8::Exception::error(scope, msg);
      resolver.reject(scope, err);
    }
    return Some(promise);
  }
  if module.get_status() == ModuleStatus::Instantiated && module.evaluate(scope).is_none() {
    if let Some(msg) = V8String::new(scope, &format!("failed to evaluate: {normalized}")) {
      let err = v8::Exception::error(scope, msg);
      resolver.reject(scope, err);
    }
    return Some(promise);
  }
  if module.get_status() == ModuleStatus::Errored {
    let exc = module.get_exception();
    resolver.reject(scope, exc);
    return Some(promise);
  }
  let ns = module.get_module_namespace();
  resolver.resolve(scope, ns);
  Some(promise)
}

fn normalize_spec(raw: &str) -> String {
  if raw.starts_with("cloudflare:") {
    return raw.to_owned();
  }
  raw
    .trim_start_matches("./")
    .trim_start_matches('/')
    .to_owned()
}

fn set_fn(
  scope: &mut PinScope<'_, '_>,
  obj: Local<'_, Object>,
  name: &str,
  cb: impl v8::MapFnTo<v8::FunctionCallback>,
) -> V8Result<()> {
  let key = V8String::new(scope, name)
    .ok_or_else(|| V8Err::Runtime(Box::from("failed to allocate fn key")))?;
  let f = Function::new(scope, cb)
    .ok_or_else(|| V8Err::Runtime(Box::from("failed to create native fn")))?;
  obj.set(scope, key.into(), f.into());
  Ok(())
}

fn throw_msg(scope: &mut PinScope<'_, '_>, msg: &str) {
  if let Some(s) = V8String::new(scope, msg) {
    let err = v8::Exception::error(scope, s);
    scope.throw_exception(err);
  }
}

fn bytes_from_arg(scope: &mut PinScope<'_, '_>, val: Local<'_, V8Value>) -> Vec<u8> {
  if let Ok(u8arr) = Local::<Uint8Array>::try_from(val) {
    let len = u8arr.byte_length();
    let mut out = vec![0_u8; len];
    u8arr.copy_contents(&mut out);
    return out;
  }
  let _ = scope;
  Vec::new()
}

fn zero_copy_ab<'s>(scope: &mut PinScope<'s, '_>, data: Vec<u8>) -> Local<'s, ArrayBuffer> {
  let backing = ArrayBuffer::new_backing_store_from_vec(data).make_shared();
  ArrayBuffer::with_backing_store(scope, &backing)
}

fn host_slot(scope: &mut PinScope<'_, '_>) -> Option<Rc<HostSlot>> {
  scope.get_current_context().get_slot::<HostSlot>()
}

fn cb_sha256(
  scope: &mut PinScope<'_, '_>,
  args: FunctionCallbackArguments<'_>,
  mut rv: ReturnValue<'_, V8Value>,
) {
  let data = bytes_from_arg(scope, args.get(0));
  let digest = Sha256::digest(&data).to_vec();
  rv.set(zero_copy_ab(scope, digest).into());
}

fn cb_hmac_sha256(
  scope: &mut PinScope<'_, '_>,
  args: FunctionCallbackArguments<'_>,
  mut rv: ReturnValue<'_, V8Value>,
) {
  let key = bytes_from_arg(scope, args.get(0));
  let data = bytes_from_arg(scope, args.get(1));
  let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(&key) else {
    throw_msg(scope, "invalid HMAC key");
    return;
  };
  mac.update(&data);
  let out = mac.finalize().into_bytes().to_vec();
  rv.set(zero_copy_ab(scope, out).into());
}

fn cb_fetch(
  scope: &mut PinScope<'_, '_>,
  args: FunctionCallbackArguments<'_>,
  mut rv: ReturnValue<'_, V8Value>,
) {
  let Some(slot) = host_slot(scope) else {
    throw_msg(scope, "missing host slot");
    return;
  };
  let method_s = args.get(0).to_rust_string_lossy(scope);
  let url = args.get(1).to_rust_string_lossy(scope);
  let mut header_li = Vec::new();
  if let Ok(arr) = Local::<Array>::try_from(args.get(2)) {
    for i in 0..arr.length() {
      if let Some(pair_val) = arr.get_index(scope, i)
        && let Ok(pair) = Local::<Array>::try_from(pair_val)
        && let (Some(k), Some(v)) = (pair.get_index(scope, 0), pair.get_index(scope, 1))
      {
        header_li.push(HeaderItem::new(
          k.to_rust_string_lossy(scope),
          v.to_rust_string_lossy(scope),
        ));
      }
    }
  }
  let body = bytes_from_arg(scope, args.get(3));
  let method = match method_s.as_str() {
    "POST" => WorkerMethod::Post,
    "PUT" => WorkerMethod::Put,
    "DELETE" => WorkerMethod::Delete,
    "HEAD" => WorkerMethod::Head,
    "PATCH" => WorkerMethod::Patch,
    _ => WorkerMethod::Get,
  };
  let res = match slot.bridge.fetch(WorkerReq {
    method,
    url: url.into_boxed_str(),
    header_li,
    body,
  }) {
    Ok(r) => r,
    Err(err) => {
      throw_msg(scope, &err.to_string());
      return;
    }
  };
  let obj = Object::new(scope);
  if let Some(k) = V8String::new(scope, "status") {
    let val = v8::Integer::new(scope, i32::from(res.status));
    obj.set(scope, k.into(), val.into());
  }
  if let Some(k) = V8String::new(scope, "body") {
    let ab = zero_copy_ab(scope, res.body);
    obj.set(scope, k.into(), ab.into());
  }
  if let Some(k) = V8String::new(scope, "headers") {
    let hdr_arr = Array::new(scope, res.header_li.len() as i32);
    for (idx, h) in res.header_li.iter().enumerate() {
      let pair = Array::new(scope, 2);
      if let (Some(n), Some(v)) = (V8String::new(scope, &h.name), V8String::new(scope, &h.val)) {
        pair.set_index(scope, 0, n.into());
        pair.set_index(scope, 1, v.into());
        hdr_arr.set_index(scope, idx as u32, pair.into());
      }
    }
    obj.set(scope, k.into(), hdr_arr.into());
  }
  rv.set(obj.into());
}

fn cb_connect(
  scope: &mut PinScope<'_, '_>,
  args: FunctionCallbackArguments<'_>,
  mut rv: ReturnValue<'_, V8Value>,
) {
  let Some(slot) = host_slot(scope) else {
    throw_msg(scope, "missing host slot");
    return;
  };
  let host = args.get(0).to_rust_string_lossy(scope);
  let port = args.get(1).uint32_value(scope).unwrap_or(0) as u16;
  let tls = args.get(2).boolean_value(scope);
  let payload = bytes_from_arg(scope, args.get(3));
  match slot.bridge.connect(&host, port, tls, &payload) {
    Ok(reply) => rv.set(zero_copy_ab(scope, reply).into()),
    Err(err) => throw_msg(scope, &err.to_string()),
  }
}

fn cb_sql(
  scope: &mut PinScope<'_, '_>,
  args: FunctionCallbackArguments<'_>,
  mut rv: ReturnValue<'_, V8Value>,
) {
  let Some(slot) = host_slot(scope) else {
    throw_msg(scope, "missing host slot");
    return;
  };
  let binding = args.get(0).to_rust_string_lossy(scope);
  let kind_s = args.get(1).to_rust_string_lossy(scope);
  let stmts_json = args.get(2).to_rust_string_lossy(scope);
  let kind = match kind_s.as_str() {
    "raw" => SqlCallKind::Raw,
    "all" => SqlCallKind::All,
    "run" => SqlCallKind::Run,
    "exec" => SqlCallKind::Exec,
    _ => SqlCallKind::Batch,
  };
  let stmt_li = match parse_sql_stmt_li(stmts_json.as_bytes()) {
    Ok(li) => li,
    Err(err) => {
      throw_msg(scope, &err.to_string());
      return;
    }
  };
  let res_li = match slot.bridge.sql(&binding, kind, &stmt_li) {
    Ok(li) => li,
    Err(err) => {
      throw_msg(scope, &err.to_string());
      return;
    }
  };
  let json = encode_sql_res_li(&res_li);
  if let Some(s) = V8String::new(scope, &json) {
    rv.set(s.into());
  }
}

fn cb_obj(
  scope: &mut PinScope<'_, '_>,
  args: FunctionCallbackArguments<'_>,
  mut rv: ReturnValue<'_, V8Value>,
) {
  let Some(slot) = host_slot(scope) else {
    throw_msg(scope, "missing host slot");
    return;
  };
  let binding = args.get(0).to_rust_string_lossy(scope);
  let op = args.get(1).to_rust_string_lossy(scope);
  let arg_json = args.get(2).to_rust_string_lossy(scope);
  let parsed: Value = match from_slice(arg_json.as_bytes()) {
    Ok(v) => v,
    Err(e) => {
      throw_msg(scope, &e.to_string());
      return;
    }
  };
  let call = match op.as_str() {
    "head" => ObjCall::Head {
      key: Box::from(parsed.get("key").and_then(Value::as_str).unwrap_or("")),
    },
    "get" => ObjCall::Get {
      key: Box::from(parsed.get("key").and_then(Value::as_str).unwrap_or("")),
      opt: parse_get_opt(parsed.get("opt")),
    },
    "put" => ObjCall::Put {
      key: Box::from(parsed.get("key").and_then(Value::as_str).unwrap_or("")),
      data: bytes_from_arg(scope, args.get(3)),
      opt: parse_put_opt(parsed.get("opt")),
    },
    "delete" => {
      let mut key_li = Vec::new();
      if let Some(arr) = parsed.get("keyLi").and_then(Value::as_array) {
        for item in arr {
          if let Some(s) = item.as_str() {
            key_li.push(Box::from(s));
          }
        }
      }
      ObjCall::Delete { key_li }
    }
    _ => ObjCall::List {
      opt: parse_list_opt(&parsed),
    },
  };
  let res = match slot.bridge.obj(&binding, call) {
    Ok(r) => r,
    Err(err) => {
      throw_msg(scope, &err.to_string());
      return;
    }
  };
  match res {
    ObjCallRes::Head(None) | ObjCallRes::Put(None) => {
      rv.set(v8::null(scope).into());
    }
    ObjCallRes::Head(Some(info)) | ObjCallRes::Put(Some(info)) => {
      let obj = Object::new(scope);
      if let Some(k) = V8String::new(scope, "meta") {
        let meta = obj_info_to_v8(scope, &info);
        obj.set(scope, k.into(), meta.into());
      }
      rv.set(obj.into());
    }
    ObjCallRes::Get(ObjGetRes::NotFound) => {
      let obj = Object::new(scope);
      if let (Some(k), Some(v)) = (V8String::new(scope, "kind"), V8String::new(scope, "missing")) {
        obj.set(scope, k.into(), v.into());
      }
      rv.set(obj.into());
    }
    ObjCallRes::Get(ObjGetRes::PreconditionFailed(info)) => {
      let obj = Object::new(scope);
      if let (Some(k), Some(v)) = (V8String::new(scope, "kind"), V8String::new(scope, "precond")) {
        obj.set(scope, k.into(), v.into());
      }
      if let Some(k) = V8String::new(scope, "meta") {
        let meta = obj_info_to_v8(scope, &info);
        obj.set(scope, k.into(), meta.into());
      }
      rv.set(obj.into());
    }
    ObjCallRes::Get(ObjGetRes::Body(body)) => {
      let obj = Object::new(scope);
      if let (Some(k), Some(v)) = (V8String::new(scope, "kind"), V8String::new(scope, "body")) {
        obj.set(scope, k.into(), v.into());
      }
      if let Some(k) = V8String::new(scope, "meta") {
        let meta = obj_info_to_v8(scope, &body.info);
        obj.set(scope, k.into(), meta.into());
      }
      if let Some(k) = V8String::new(scope, "body") {
        let ab = zero_copy_ab(scope, body.data);
        obj.set(scope, k.into(), ab.into());
      }
      rv.set(obj.into());
    }
    ObjCallRes::Deleted(cnt) => {
      let n = v8::Integer::new_from_unsigned(scope, cnt as u32);
      rv.set(n.into());
    }
    ObjCallRes::List(list) => {
      let obj = Object::new(scope);
      if let Some(k) = V8String::new(scope, "objects") {
        let arr = Array::new(scope, list.object_li.len() as i32);
        for (i, info) in list.object_li.iter().enumerate() {
          let meta = obj_info_to_v8(scope, info);
          arr.set_index(scope, i as u32, meta.into());
        }
        obj.set(scope, k.into(), arr.into());
      }
      if let Some(k) = V8String::new(scope, "delimitedPrefixes") {
        let arr = Array::new(scope, list.delimited_prefix_li.len() as i32);
        for (i, p) in list.delimited_prefix_li.iter().enumerate() {
          if let Some(s) = V8String::new(scope, p) {
            arr.set_index(scope, i as u32, s.into());
          }
        }
        obj.set(scope, k.into(), arr.into());
      }
      if let Some(k) = V8String::new(scope, "truncated") {
        let b = v8::Boolean::new(scope, list.truncated);
        obj.set(scope, k.into(), b.into());
      }
      if let Some(k) = V8String::new(scope, "cursor") {
        let cur: Local<'_, V8Value> = match &list.cursor {
          Some(c) => V8String::new(scope, c).map_or_else(|| v8::null(scope).into(), Into::into),
          None => v8::null(scope).into(),
        };
        obj.set(scope, k.into(), cur);
      }
      rv.set(obj.into());
    }
  }
}

fn obj_info_to_v8<'s>(scope: &mut PinScope<'s, '_>, info: &ObjInfo) -> Local<'s, Object> {
  let obj = Object::new(scope);
  if let (Some(k), Some(v)) = (V8String::new(scope, "key"), V8String::new(scope, &info.key)) {
    obj.set(scope, k.into(), v.into());
  }
  if let Some(k) = V8String::new(scope, "size") {
    let v = v8::Number::new(scope, info.size_byte as f64);
    obj.set(scope, k.into(), v.into());
  }
  if let (Some(k), Some(v)) = (
    V8String::new(scope, "etag"),
    V8String::new(scope, &info.etag.to_string()),
  ) {
    obj.set(scope, k.into(), v.into());
  }
  if let Some(k) = V8String::new(scope, "crc32c") {
    let v = v8::Integer::new_from_unsigned(scope, info.crc32c);
    obj.set(scope, k.into(), v.into());
  }
  if let Some(k) = V8String::new(scope, "version") {
    let v = v8::Number::new(scope, info.version as f64);
    obj.set(scope, k.into(), v.into());
  }
  obj
}

fn parse_get_opt(val: Option<&Value>) -> ObjGetOpt {
  let Some(v) = val else {
    return ObjGetOpt::default();
  };
  let range = v.get("range").and_then(|r| {
    let offset = r.get("offset").and_then(Value::as_u64)?;
    let length = r.get("length").and_then(Value::as_u64)? as u32;
    Some(ObjRange { offset, length })
  });
  let only_if = v.get("onlyIf").map(|o| ObjOnlyIf {
    etag_matches: o.get("etagMatches").and_then(parse_etag_u64),
    etag_does_not_match: o.get("etagDoesNotMatch").and_then(parse_etag_u64),
  });
  ObjGetOpt { range, only_if }
}

fn parse_etag_u64(v: &Value) -> Option<u64> {
  v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

fn parse_put_opt(val: Option<&Value>) -> ObjPutOpt {
  let Some(v) = val else {
    return ObjPutOpt::default();
  };
  let mode = if v.get("onlyIfAbsent").and_then(Value::as_bool) == Some(true) {
    ObjPutMode::IfAbsent
  } else {
    ObjPutMode::Overwrite
  };
  ObjPutOpt {
    mode,
    content_type: v.get("contentType").and_then(Value::as_str).map(Box::from),
    custom_meta: Vec::new(),
  }
}

fn parse_list_opt(v: &Value) -> ObjListOpt {
  ObjListOpt {
    prefix: v.get("prefix").and_then(Value::as_str).map(Box::from),
    limit: v
      .get("limit")
      .and_then(Value::as_u64)
      .map_or(1000, |n| n as usize),
    cursor: v.get("cursor").and_then(Value::as_str).map(Box::from),
    delimiter: v.get("delimiter").and_then(Value::as_str).map(Box::from),
  }
}

fn parse_sql_stmt_li(raw: &[u8]) -> V8Result<Vec<SqlStmt>> {
  let parsed: Value = from_slice(raw).map_err(|e| V8Err::Codec(e.to_string().into()))?;
  let Some(arr) = parsed.as_array() else {
    return Err(V8Err::Codec(Box::from("expected SQL statement array")));
  };
  let mut out = Vec::with_capacity(arr.len());
  for item in arr {
    let sql = item.get("sql").and_then(Value::as_str).unwrap_or("");
    let mut param_li = Vec::new();
    if let Some(params) = item.get("params").and_then(Value::as_array) {
      for p in params {
        if p.is_null() {
          param_li.push(SqlVal::Null);
        } else if let Some(b) = p.as_bool() {
          param_li.push(SqlVal::Bool(b));
        } else if let Some(i) = p.as_i64() {
          param_li.push(SqlVal::I64(i));
        } else if let Some(f) = p.as_f64() {
          param_li.push(SqlVal::F64(f));
        } else if let Some(s) = p.as_str() {
          param_li.push(SqlVal::Text(Box::from(s)));
        } else {
          param_li.push(SqlVal::Text(Box::from(to_string(p).unwrap_or_default())));
        }
      }
    }
    out.push(SqlStmt::new(sql).with_param_li(param_li));
  }
  Ok(out)
}

fn encode_sql_res_li(res_li: &[SqlRes]) -> String {
  let mut out = String::from("[");
  for (ri, r) in res_li.iter().enumerate() {
    if ri > 0 {
      out.push(',');
    }
    out.push_str("{\"columns\":");
    out.push_str(&to_string(&r.col_li.iter().map(AsRef::as_ref).collect::<Vec<&str>>()).unwrap_or_else(|_| String::from("[]")));
    out.push_str(",\"rows\":[");
    for (row_i, row) in r.row_li.iter().enumerate() {
      if row_i > 0 {
        out.push(',');
      }
      out.push('[');
      for (ci, cell) in row.iter().enumerate() {
        if ci > 0 {
          out.push(',');
        }
        match cell {
          SqlVal::Null => out.push_str("null"),
          SqlVal::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
          SqlVal::I64(i) => out.push_str(&i.to_string()),
          SqlVal::F64(f) => out.push_str(&f.to_string()),
          SqlVal::Text(s) => out.push_str(&to_string(s.as_ref()).unwrap_or_else(|_| String::from("\"\""))),
          SqlVal::Blob(b) => out.push_str(&to_string(b).unwrap_or_else(|_| String::from("[]"))),
        }
      }
      out.push(']');
    }
    out.push_str(&format!(
      "],\"meta\":{{\"changes\":{},\"last_row_id\":{},\"duration_us\":{}}}}}",
      r.meta.changes,
      r.meta
        .last_row_id
        .map_or_else(|| String::from("null"), |id| id.to_string()),
      r.meta.duration_us
    ));
  }
  out.push(']');
  out
}

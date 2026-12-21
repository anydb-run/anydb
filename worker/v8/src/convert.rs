//! V8 value conversion, request/event construction, and TryCatch helpers.

use anydb_worker_spi::{HeaderItem, TriggerEvent, TriggerOutcome, WorkerRes};
use v8::{
  Array, ArrayBuffer, Function, Global, HandleScope, Local, Object, PinScope, PinnedRef, Promise,
  PromiseState, Script, String as V8String, TryCatch, Uint8Array, Value,
};

use crate::error::{V8Err, V8Result};

/// Header name/value pair owned across V8 scope boundaries.
pub type HeaderPair = (Box<str>, Box<str>);

pub fn run_script_checked<'s>(
  scope: &mut PinScope<'s, '_>,
  src: &str,
  name: &str,
) -> V8Result<Local<'s, Value>> {
  let code = V8String::new(scope, src)
    .ok_or_else(|| V8Err::Compile(format!("failed to allocate `{name}`").into()))?;
  v8::tc_scope!(let tc, scope);
  let script = Script::compile(tc, code, None)
    .ok_or_else(|| extract_tc_err(tc, &format!("compile `{name}` failed")))?;
  script
    .run(tc)
    .ok_or_else(|| extract_tc_err(tc, &format!("run `{name}` failed")))
}

pub fn build_env_obj<'s>(
  scope: &mut PinScope<'s, '_>,
  env_var_li: &[HeaderPair],
  db_binding_li: &[anydb_worker_spi::DbBindingSpec],
  bucket_binding_li: &[anydb_worker_spi::BucketBindingSpec],
) -> V8Result<Local<'s, Object>> {
  let env = Object::new(scope);
  for (k, v) in env_var_li {
    set_str_prop(scope, env, k, v);
  }
  let global = scope.get_current_context().global(scope);
  if !db_binding_li.is_empty() {
    let mk_db = get_fn(scope, global, "__anydb_make_db")?;
    for db in db_binding_li {
      if let (Some(k), Some(name)) = (
        V8String::new(scope, &db.binding),
        V8String::new(scope, &db.binding),
      ) && let Some(bound) = mk_db.call(scope, global.into(), &[name.into()])
      {
        env.set(scope, k.into(), bound);
      }
    }
  }
  if !bucket_binding_li.is_empty() {
    let mk_bucket = get_fn(scope, global, "__anydb_make_bucket")?;
    for bucket in bucket_binding_li {
      if let (Some(k), Some(name)) = (
        V8String::new(scope, &bucket.binding),
        V8String::new(scope, &bucket.binding),
      ) && let Some(bound) = mk_bucket.call(scope, global.into(), &[name.into()])
      {
        env.set(scope, k.into(), bound);
      }
    }
  }
  Ok(env)
}

pub fn make_ctx_obj<'s>(scope: &mut PinScope<'s, '_>) -> V8Result<Local<'s, Object>> {
  let ctx = Object::new(scope);
  let global = scope.get_current_context().global(scope);
  let wait_fn = get_prop(scope, global, "__anydb_wait_until")?;
  if let Some(k) = V8String::new(scope, "waitUntil") {
    ctx.set(scope, k.into(), wait_fn);
  }
  Ok(ctx)
}

pub fn make_event_obj<'s>(
  scope: &mut PinScope<'s, '_>,
  event: &TriggerEvent,
) -> V8Result<Local<'s, Object>> {
  let obj = Object::new(scope);
  if let Some(k) = V8String::new(scope, "eventId") {
    let v = v8::Number::new(scope, event.event_id as f64);
    obj.set(scope, k.into(), v.into());
  }
  set_str_prop(scope, obj, "sourcePath", &event.source_path);
  set_str_prop(scope, obj, "eventKind", &event.event_kind);
  if let Some(k) = V8String::new(scope, "attempt") {
    let v = v8::Integer::new_from_unsigned(scope, event.attempt);
    obj.set(scope, k.into(), v.into());
  }
  // Zero-copy BackingStore projection into Uint8Array with lazy .json().
  let len = event.payload.len();
  let backing = ArrayBuffer::new_backing_store_from_vec(event.payload.clone()).make_shared();
  let ab = ArrayBuffer::with_backing_store(scope, &backing);
  if let (Some(k), Some(u8arr)) = (
    V8String::new(scope, "payload"),
    Uint8Array::new(scope, ab, 0, len),
  ) {
    obj.set(scope, k.into(), u8arr.into());
  }
  let lazy_js = "(function(){ if (this._j === undefined) this._j = JSON.parse(new TextDecoder().decode(this.payload)); return this._j; })";
  let json_fn = run_script_checked(scope, lazy_js, "<anydb:lazy_json>")?;
  if let Some(k) = V8String::new(scope, "json") {
    obj.set(scope, k.into(), json_fn);
  }
  Ok(obj)
}

pub fn make_request_obj<'s>(
  scope: &mut PinScope<'s, '_>,
  method: &str,
  url: &str,
  headers: &[HeaderPair],
  body: &[u8],
) -> V8Result<Local<'s, Value>> {
  let global = scope.get_current_context().global(scope);
  let req_ctor = get_fn(scope, global, "Request")?;
  let url_v = V8String::new(scope, url)
    .ok_or_else(|| V8Err::Runtime(Box::from("failed to allocate request url")))?;
  let init = Object::new(scope);
  set_str_prop(scope, init, "method", method);
  let hdr = Object::new(scope);
  for (k, v) in headers {
    set_str_prop(scope, hdr, k, v);
  }
  if let Some(k) = V8String::new(scope, "headers") {
    init.set(scope, k.into(), hdr.into());
  }
  if !body.is_empty() {
    let backing = ArrayBuffer::new_backing_store_from_vec(body.to_vec()).make_shared();
    let ab = ArrayBuffer::with_backing_store(scope, &backing);
    if let (Some(k), Some(u8arr)) = (
      V8String::new(scope, "body"),
      Uint8Array::new(scope, ab, 0, body.len()),
    ) {
      init.set(scope, k.into(), u8arr.into());
    }
  }
  req_ctor
    .new_instance(scope, &[url_v.into(), init.into()])
    .map(Into::into)
    .ok_or_else(|| V8Err::Runtime(Box::from("failed to construct Request")))
}

pub fn resolve_call_value<'s, 'o: 's, 'i: 'o>(
  tc: &mut PinnedRef<'s, TryCatch<'_, 'o, HandleScope<'i>>>,
  call_res: Option<Local<'o, Value>>,
) -> V8Result<Local<'o, Value>> {
  let Some(val) = call_res else {
    return Err(extract_tc_err(tc, "invocation failed"));
  };
  tc.perform_microtask_checkpoint();
  if tc.has_caught() {
    return Err(extract_tc_err(tc, "invocation threw"));
  }
  if let Ok(p) = Local::<Promise>::try_from(val) {
    tc.perform_microtask_checkpoint();
    match p.state() {
      PromiseState::Fulfilled => Ok(p.result(tc)),
      PromiseState::Rejected => {
        let msg = p.result(tc).to_rust_string_lossy(tc);
        Err(V8Err::Runtime(msg.into_boxed_str()))
      }
      PromiseState::Pending => Ok(v8::undefined(tc).into()),
    }
  } else {
    Ok(val)
  }
}

pub fn drain_wait_until(scope: &mut PinScope<'_, '_>, global: Local<'_, Object>) {
  scope.perform_microtask_checkpoint();
  if let Some(k) = V8String::new(scope, "__anydb_wait_until_li") {
    let empty = Array::new(scope, 0);
    global.set(scope, k.into(), empty.into());
  }
}

pub fn extract_tc_err(
  tc: &mut PinnedRef<'_, TryCatch<'_, '_, HandleScope<'_>>>,
  fallback: &str,
) -> V8Err {
  if tc.has_terminated() {
    tc.cancel_terminate_execution();
    return V8Err::Terminated;
  }
  if let Some(exc) = tc.exception() {
    let msg = exc.to_rust_string_lossy(tc);
    return V8Err::Runtime(msg.into_boxed_str());
  }
  V8Err::Runtime(Box::from(fallback))
}

pub fn parse_trigger_outcome(scope: &mut PinScope<'_, '_>, val: Local<'_, Value>) -> TriggerOutcome {
  if val.is_undefined() || val.is_null() {
    return TriggerOutcome::Ack;
  }
  if let Ok(obj) = Local::<Object>::try_from(val) {
    let status = get_prop(scope, obj, "status")
      .ok()
      .map(|v| v.to_rust_string_lossy(scope))
      .unwrap_or_default();
    let code = get_prop(scope, obj, "code")
      .ok()
      .map(|v| v.to_rust_string_lossy(scope))
      .unwrap_or_else(|| String::from("TRIGGER_ERR"));
    let msg = get_prop(scope, obj, "msg")
      .ok()
      .map(|v| v.to_rust_string_lossy(scope))
      .unwrap_or_default();
    return match status.as_str() {
      "retry" => TriggerOutcome::Retry {
        code: code.into_boxed_str(),
        msg: msg.into_boxed_str(),
      },
      "reject" => TriggerOutcome::Reject {
        code: code.into_boxed_str(),
        msg: msg.into_boxed_str(),
      },
      _ => TriggerOutcome::Ack,
    };
  }
  TriggerOutcome::Ack
}

pub fn map_response_to_outcome(
  scope: &mut PinScope<'_, '_>,
  val: Local<'_, Value>,
) -> TriggerOutcome {
  match extract_worker_res(scope, val) {
    Ok(res) if (200..300).contains(&res.status) => TriggerOutcome::Ack,
    Ok(res) if res.status >= 500 => TriggerOutcome::Retry {
      code: format!("STATUS_{}", res.status).into_boxed_str(),
      msg: String::from_utf8_lossy(&res.body)
        .into_owned()
        .into_boxed_str(),
    },
    Ok(res) => TriggerOutcome::Reject {
      code: format!("STATUS_{}", res.status).into_boxed_str(),
      msg: String::from_utf8_lossy(&res.body)
        .into_owned()
        .into_boxed_str(),
    },
    Err(err) => TriggerOutcome::Retry {
      code: Box::from("RUNTIME_ERR"),
      msg: err.to_string().into_boxed_str(),
    },
  }
}

pub fn extract_worker_res(
  scope: &mut PinScope<'_, '_>,
  val: Local<'_, Value>,
) -> V8Result<WorkerRes> {
  let obj = Local::<Object>::try_from(val)
    .map_err(|_| V8Err::Runtime(Box::from("handler did not return Response object")))?;
  let status = get_prop(scope, obj, "status")
    .ok()
    .and_then(|v| v.uint32_value(scope))
    .unwrap_or(200) as u16;
  let mut header_li = Vec::new();
  if let Ok(hdr_val) = get_prop(scope, obj, "headers")
    && let Ok(hdr_obj) = Local::<Object>::try_from(hdr_val)
    && let Some(pairs_fn) = get_optional_fn(scope, hdr_obj, "toPairs")
  {
    let pairs_f = Local::new(scope, &pairs_fn);
    if let Some(arr_val) = pairs_f.call(scope, hdr_obj.into(), &[])
      && let Ok(arr) = Local::<Array>::try_from(arr_val)
    {
      for i in 0..arr.length() {
        if let Some(p_val) = arr.get_index(scope, i)
          && let Ok(pair) = Local::<Array>::try_from(p_val)
          && let (Some(k), Some(v)) = (pair.get_index(scope, 0), pair.get_index(scope, 1))
        {
          header_li.push(HeaderItem::new(
            k.to_rust_string_lossy(scope),
            v.to_rust_string_lossy(scope),
          ));
        }
      }
    }
  }
  let body_val = get_prop(scope, obj, "_body")?;
  let body = if let Ok(u8arr) = Local::<Uint8Array>::try_from(body_val) {
    let mut out = vec![0_u8; u8arr.byte_length()];
    u8arr.copy_contents(&mut out);
    out
  } else if let Ok(ab) = Local::<ArrayBuffer>::try_from(body_val) {
    match Uint8Array::new(scope, ab, 0, ab.byte_length()) {
      Some(u) => {
        let mut out = vec![0_u8; u.byte_length()];
        u.copy_contents(&mut out);
        out
      }
      None => Vec::new(),
    }
  } else if body_val.is_undefined() || body_val.is_null() {
    Vec::new()
  } else {
    body_val.to_rust_string_lossy(scope).into_bytes()
  };
  Ok(WorkerRes {
    status,
    header_li,
    body,
  })
}

pub fn get_prop<'s>(
  scope: &mut PinScope<'s, '_>,
  obj: Local<'_, Object>,
  name: &str,
) -> V8Result<Local<'s, Value>> {
  let key = V8String::new(scope, name)
    .ok_or_else(|| V8Err::Runtime(format!("alloc key `{name}`").into()))?;
  obj
    .get(scope, key.into())
    .ok_or_else(|| V8Err::Runtime(format!("missing prop `{name}`").into()))
}

pub fn get_fn<'s>(
  scope: &mut PinScope<'s, '_>,
  obj: Local<'_, Object>,
  name: &str,
) -> V8Result<Local<'s, Function>> {
  let v = get_prop(scope, obj, name)?;
  Local::<Function>::try_from(v)
    .map_err(|_| V8Err::MissingExport(format!("`{name}` is not a function").into()))
}

pub fn get_optional_fn(
  scope: &mut PinScope<'_, '_>,
  obj: Local<'_, Object>,
  name: &str,
) -> Option<Global<Function>> {
  let key = V8String::new(scope, name)?;
  let val = obj.get(scope, key.into())?;
  let f = Local::<Function>::try_from(val).ok()?;
  Some(Global::new(scope, f))
}

pub fn set_str_prop(scope: &mut PinScope<'_, '_>, obj: Local<'_, Object>, name: &str, val: &str) {
  if let (Some(k), Some(v)) = (V8String::new(scope, name), V8String::new(scope, val)) {
    obj.set(scope, k.into(), v.into());
  }
}

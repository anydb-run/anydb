use core::mem::size_of;
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  thread,
  time::Duration,
};

use anydb_obj_api::MemObjStore;
use anydb_worker_host::ObjHostAdapter;
use anydb_worker_spi::{
  BucketBindingSpec, DbBindingSpec, FnPath, ObjHost, SqlMeta, SqlRes, SqlStmt, SqlVal,
  TriggerEvent, TriggerOutcome, TriggerSource, WorkerMethod, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_v8::{
  BundleSpec, NoopHostBridge, ObjCall, ObjCallRes, SqlCallKind, V8Cfg, V8Err, V8HostBridge,
  V8Runtime,
};
use hio::Runtime;
use ihash::{HashMap, HashMapExt};
use size_lru::{AdaptiveCfg, MemProbe};

struct MockMemProbe {
  avail: Rc<Cell<Option<u64>>>,
}

impl MemProbe for MockMemProbe {
  fn available_bytes(&self) -> Option<u64> {
    self.avail.get()
  }
}

type ConnectLog = Vec<(String, u16, bool, Vec<u8>)>;

struct TestBridge {
  io: Runtime,
  obj: RefCell<Option<ObjHostAdapter<MemObjStore>>>,
  sql_log: RefCell<Vec<String>>,
  connect_log: RefCell<ConnectLog>,
}

impl TestBridge {
  fn new() -> Self {
    Self {
      io: Runtime::new().unwrap(),
      obj: RefCell::new(None),
      sql_log: RefCell::new(Vec::new()),
      connect_log: RefCell::new(Vec::new()),
    }
  }
}

impl V8HostBridge for TestBridge {
  fn fetch(&self, req: WorkerReq) -> WorkerResult<WorkerRes> {
    Ok(WorkerRes {
      status: 200,
      header_li: Vec::new(),
      body: format!("fetched:{}", req.url).into_bytes(),
    })
  }

  fn connect(&self, host: &str, port: u16, tls: bool, send_data: &[u8]) -> WorkerResult<Vec<u8>> {
    self
      .connect_log
      .borrow_mut()
      .push((host.to_owned(), port, tls, send_data.to_vec()));
    let mut reply = b"echo:".to_vec();
    reply.extend_from_slice(send_data);
    Ok(reply)
  }

  fn sql(&self, binding: &str, kind: SqlCallKind, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    self
      .sql_log
      .borrow_mut()
      .push(format!("{binding}:{kind:?}:{}", stmt_li.len()));
    Ok(
      stmt_li
        .iter()
        .map(|s| SqlRes {
          col_li: vec![Box::from("id"), Box::from("sql")],
          row_li: vec![vec![
            s.param_li.first().cloned().unwrap_or(SqlVal::I64(1)),
            SqlVal::Text(s.sql.clone()),
          ]],
          meta: SqlMeta {
            changes: 1,
            last_row_id: Some(7),
            duration_us: 12,
          },
        })
        .collect(),
    )
  }

  fn obj(&self, _binding: &str, call: ObjCall) -> WorkerResult<ObjCallRes> {
    let adapter = self
      .obj
      .borrow()
      .clone()
      .unwrap_or_else(|| ObjHostAdapter::new(MemObjStore::new()));
    self.io.block_on(async move {
      match call {
        ObjCall::Head { key } => Ok(ObjCallRes::Head(adapter.head(&key).await?)),
        ObjCall::Get { key, opt } => Ok(ObjCallRes::Get(adapter.get(&key, opt).await?)),
        ObjCall::Put { key, data, opt } => Ok(ObjCallRes::Put(adapter.put(&key, &data, opt).await?)),
        ObjCall::Delete { key_li } => {
          let refs: Vec<&str> = key_li.iter().map(AsRef::as_ref).collect();
          Ok(ObjCallRes::Deleted(adapter.delete_batch(&refs).await?))
        }
        ObjCall::List { opt } => Ok(ObjCallRes::List(adapter.list(opt).await?)),
      }
    })
  }
}

fn single_bundle(entry_src: &str) -> BundleSpec {
  let mut chunk_map = HashMap::new();
  chunk_map.insert(Box::from("index.js"), entry_src.as_bytes().to_vec());
  BundleSpec {
    entry: Box::from("index.js"),
    chunk_map,
    db_binding_li: Vec::new(),
    bucket_binding_li: Vec::new(),
    env_var_li: Vec::new(),
  }
}

#[test]
fn error_size_within_limit() {
  assert!(size_of::<V8Err>() <= 96);
}

#[test]
fn esm_multi_chunk_virtual_modules_and_wasm() {
  let mut rt = V8Runtime::system(V8Cfg::default());
  let mut chunk_map = HashMap::new();
  chunk_map.insert(
    Box::from("chunks/math.js"),
    b"export function wasmAdd(a, b) {
      const bytes = new Uint8Array([
        0x00,0x61,0x73,0x6d,0x01,0x00,0x00,0x00,0x01,0x07,0x01,
        0x60,0x02,0x7f,0x7f,0x01,0x7f,0x03,0x02,0x01,0x00,0x07,
        0x07,0x01,0x03,0x61,0x64,0x64,0x00,0x00,0x0a,0x09,0x01,
        0x07,0x00,0x20,0x00,0x20,0x01,0x6a,0x0b
      ]);
      const inst = new WebAssembly.Instance(new WebAssembly.Module(bytes));
      return inst.exports.add(a, b);
    }"
    .to_vec(),
  );
  chunk_map.insert(
    Box::from("index.js"),
    b"import { wasmAdd } from './chunks/math.js';
    import { env, waitUntil } from 'cloudflare:workers';
    import { connect } from 'cloudflare:sockets';
    export default {
      async fetch(req) {
        waitUntil(Promise.resolve('bg'));
        const { wasmAdd: dynAdd } = await import('./chunks/math.js');
        const u = new URL('https://example.com:8443/api/cert?domain=a.com&tag=v1#top');
        u.searchParams.append('tag', 'v2');
        u.searchParams.set('domain', 'b.com');
        const sock = connect({ hostname: '127.0.0.1', port: 9000 }, { secureTransport: 'on' });
        const reply = await sock.sendAndRecv('ping');
        const txt = new TextDecoder().decode(new Uint8Array(reply));
        return Response.json({
          sum: wasmAdd(19, 23),
          dynSum: dynAdd(10, 32),
          mode: env.MODE,
          sock: txt,
          host: u.hostname,
          port: u.port,
          path: u.pathname,
          hash: u.hash,
          domain: u.searchParams.get('domain'),
        });
      }
    };"
    .to_vec(),
  );

  let bundle = BundleSpec {
    entry: Box::from("index.js"),
    chunk_map,
    db_binding_li: Vec::new(),
    bucket_binding_li: Vec::new(),
    env_var_li: vec![(Box::from("MODE"), Box::from("prod"))],
  };
  let path = FnPath::parse_single(1, "/ops/wasm", Some("v1")).unwrap();
  let bridge = Rc::new(TestBridge::new());
  let host: Rc<dyn V8HostBridge> = bridge.clone();
  let req = WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("/"),
    header_li: Vec::new(),
    body: Vec::new(),
  };
  let res = rt.invoke_fetch(&path, &req, &bundle, host).unwrap();
  assert_eq!(res.status, 200);
  let body = String::from_utf8_lossy(&res.body);
  assert!(body.contains("\"sum\":42"), "body={body}");
  assert!(body.contains("\"dynSum\":42"), "body={body}");
  assert!(body.contains("\"mode\":\"prod\""), "body={body}");
  assert!(body.contains("\"sock\":\"echo:ping\""), "body={body}");
  assert!(body.contains("\"host\":\"example.com\""), "body={body}");
  assert!(body.contains("\"port\":\"8443\""), "body={body}");
  assert!(body.contains("\"path\":\"/api/cert\""), "body={body}");
  assert!(body.contains("\"hash\":\"#top\""), "body={body}");
  assert!(body.contains("\"domain\":\"b.com\""), "body={body}");
  assert_eq!(bridge.connect_log.borrow().len(), 1);
  assert!(bridge.connect_log.borrow()[0].2);
}

#[test]
fn in_process_trigger_micro_batch_and_fetch_fallback() {
  let mut rt = V8Runtime::system(V8Cfg::default());
  let src = r#"
    export default {
      trigger(ev) {
        const d = ev.json();
        if (d.action === 'retry') return { status: 'retry', code: 'BUSY', msg: 'later' };
        if (d.action === 'reject') return { status: 'reject', code: 'BAD', msg: 'nope' };
        return { status: 'ack' };
      },
      triggerBatch(events) {
        return events.map((ev) => ({
          status: ev.json().action === 'ok' ? 'ack' : 'reject',
          code: 'ITEM',
          msg: String(ev.eventId),
        }));
      },
    };
  "#;
  let bundle = single_bundle(src);
  let path = FnPath::parse_single(1, "/ops/trig", Some("e1")).unwrap();
  let host: Rc<dyn V8HostBridge> = Rc::new(NoopHostBridge);

  let ev_ack = TriggerEvent {
    event_id: 1,
    source: TriggerSource::Pg,
    source_path: Box::from("pg/cert"),
    event_kind: Box::from("insert"),
    ts: Default::default(),
    attempt: 1,
    payload: b"{\"action\":\"ok\"}".to_vec(),
  };
  let ev_retry = TriggerEvent {
    event_id: 2,
    payload: b"{\"action\":\"retry\"}".to_vec(),
    ..ev_ack.clone()
  };
  let ev_reject = TriggerEvent {
    event_id: 3,
    payload: b"{\"action\":\"reject\"}".to_vec(),
    ..ev_ack.clone()
  };

  assert_eq!(
    rt.invoke_trigger(&path, &ev_ack, &bundle, Rc::clone(&host))
      .unwrap(),
    TriggerOutcome::Ack
  );
  assert_eq!(rt.cache_len(), 1);
  assert!(matches!(
    rt.invoke_trigger(&path, &ev_retry, &bundle, Rc::clone(&host))
      .unwrap(),
    TriggerOutcome::Retry { .. }
  ));
  assert!(matches!(
    rt.invoke_trigger(&path, &ev_reject, &bundle, Rc::clone(&host))
      .unwrap(),
    TriggerOutcome::Reject { .. }
  ));
  let batch = rt
    .invoke_trigger_batch(&path, &[ev_ack, ev_reject], &bundle, Rc::clone(&host))
    .unwrap();
  assert_eq!(batch.len(), 2);
  assert_eq!(batch[0], TriggerOutcome::Ack);
  assert!(matches!(batch[1], TriggerOutcome::Reject { .. }));

  // Module exporting only fetch falls back cleanly in-memory.
  let fetch_only = single_bundle("export default { async fetch() { return new Response('ok'); } };");
  let p2 = FnPath::parse_single(1, "/ops/fallback", Some("e1")).unwrap();
  let ev = TriggerEvent {
    event_id: 9,
    source: TriggerSource::Pg,
    source_path: Box::from("pg/t"),
    event_kind: Box::from("insert"),
    ts: Default::default(),
    attempt: 1,
    payload: b"{}".to_vec(),
  };
  assert_eq!(rt.invoke_trigger(&p2, &ev, &fetch_only, host).unwrap(), TriggerOutcome::Ack);
}

#[test]
fn d1_sql_r2_bucket_crypto_and_scheduled() {
  let mut rt = V8Runtime::system(V8Cfg::default());
  let src = r#"
    function hex(buf) {
      return Array.from(new Uint8Array(buf)).map((b) => b.toString(16).padStart(2, '0')).join('');
    }
    export default {
      async fetch(req, env) {
        const all = await env.OPS.prepare('SELECT id FROM cert').bind(42).all();
        const first = await env.OPS.prepare('SELECT id FROM cert').bind(7).first('id');
        await env.OPS.batch([env.OPS.prepare('INSERT INTO a VALUES (1)')]);
        await env.CERTS.put('prod/a.pem', 'HELLO-CERT-DATA');
        const dup = await env.CERTS.put('prod/a.pem', 'OVERWRITE', { onlyIfAbsent: true });
        await env.CERTS.put('prod/b.pem', 'B');
        await env.CERTS.put('prod/sub/c.pem', 'C');
        const head = await env.CERTS.head('prod/a.pem');
        const missCond = await env.CERTS.get('prod/a.pem', { onlyIf: { etagMatches: '999999' } });
        const part = await env.CERTS.get('prod/a.pem', { range: { offset: 6, length: 4 }, onlyIf: { etagMatches: head.etag } });
        const notMatch = await env.CERTS.get('prod/a.pem', { onlyIf: { etagDoesNotMatch: head.etag } });
        const partText = await part.text();
        const page1 = await env.CERTS.list({ prefix: 'prod/', delimiter: '/', limit: 1 });
        const page2 = await env.CERTS.list({ prefix: 'prod/', delimiter: '/', limit: 10, cursor: page1.cursor });
        const delCnt = await env.CERTS.delete(['prod/a.pem', 'prod/b.pem', 'prod/sub/c.pem']);
        const dig = await crypto.subtle.digest('SHA-256', new TextEncoder().encode('abc'));
        const key = await crypto.subtle.importKey('raw', new TextEncoder().encode('k'), { name: 'HMAC' });
        const sig = await crypto.subtle.sign('HMAC', key, new TextEncoder().encode('msg'));
        return Response.json({
          first,
          allLen: all.results.length,
          size: head.size,
          dupNull: dup === null,
          missHasBody: typeof missCond.text === 'function',
          notMatchHasBody: typeof notMatch.text === 'function',
          partText,
          page1Trunc: page1.truncated,
          page1Objs: page1.objects.length,
          page2Prefixes: page2.delimitedPrefixes,
          delCnt,
          sha256: hex(dig),
          hmacLen: new Uint8Array(sig).length,
        });
      },
      async scheduled(ctrl, env) {
        await env.OPS.exec('UPDATE cert SET checked = 1');
        return ctrl.cron;
      },
    };
  "#;
  let mut chunk_map = HashMap::new();
  chunk_map.insert(Box::from("index.js"), src.as_bytes().to_vec());
  let bundle = BundleSpec {
    entry: Box::from("index.js"),
    chunk_map,
    db_binding_li: vec![DbBindingSpec {
      binding: Box::from("OPS"),
      tenant_id: 1,
      db_name: Box::from("ops"),
      read_only: false,
    }],
    bucket_binding_li: vec![BucketBindingSpec {
      binding: Box::from("CERTS"),
      tenant_id: 1,
      prefix: Box::from("tenant/1"),
      read_only: false,
    }],
    env_var_li: Vec::new(),
  };

  let bridge = Rc::new(TestBridge::new());
  *bridge.obj.borrow_mut() = Some(ObjHostAdapter::scoped(MemObjStore::new(), "tenant/1", false).unwrap());
  let host: Rc<dyn V8HostBridge> = bridge.clone();
  let path = FnPath::parse_single(1, "/ops/cert", Some("v1")).unwrap();
  let req = WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("/"),
    header_li: Vec::new(),
    body: Vec::new(),
  };
  let res = rt.invoke_fetch(&path, &req, &bundle, Rc::clone(&host)).unwrap();
  let body = String::from_utf8_lossy(&res.body);
  assert!(body.contains("\"first\":7"), "body={body}");
  assert!(body.contains("\"dupNull\":true"), "body={body}");
  assert!(body.contains("\"missHasBody\":false"), "body={body}");
  assert!(body.contains("\"notMatchHasBody\":false"), "body={body}");
  assert!(body.contains("\"partText\":\"CERT\""), "body={body}");
  assert!(body.contains("\"page1Trunc\":true"), "body={body}");
  assert!(body.contains("\"page1Objs\":1"), "body={body}");
  assert!(body.contains("\"page2Prefixes\":[\"prod/sub/\"]"), "body={body}");
  assert!(body.contains("\"delCnt\":3"), "body={body}");
  assert!(
    body.contains("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
    "body={body}"
  );
  assert!(body.contains("\"hmacLen\":32"), "body={body}");

  rt.invoke_scheduled(&path, "*/5 * * * *", 1_700_000_000_000, &bundle, host)
    .unwrap();
  assert!(bridge.sql_log.borrow().len() >= 4);
}

#[test]
fn size_lru_adaptive_shrink_and_recovery() {
  let avail = Rc::new(Cell::new(Some(100_000_u64)));
  let cfg = V8Cfg {
    max_heap_byte: 32 * 1024 * 1024,
    initial_cache_byte: 20_000,
    adaptive_cfg: AdaptiveCfg {
      ratio: 0.25,
      min_bytes: 1_500,
      max_bytes: 40_000,
      shard_cnt: 1,
      hysteresis_pct: 10,
    },
  };
  let mut rt = V8Runtime::new(cfg, MockMemProbe { avail: Rc::clone(&avail) });
  let host: Rc<dyn V8HostBridge> = Rc::new(NoopHostBridge);

  for i in 0..5 {
    let src = format!("export default {{ trigger() {{ return {{ status: 'ack', id: {i} }}; }} }};");
    let bundle = single_bundle(&src);
    let path = FnPath::parse_single(1, &format!("/m/{i}"), Some("v1")).unwrap();
    let ev = TriggerEvent {
      event_id: i,
      source: TriggerSource::Manual,
      source_path: Box::from("manual"),
      event_kind: Box::from("tick"),
      ts: Default::default(),
      attempt: 1,
      payload: Vec::new(),
    };
    assert_eq!(
      rt.invoke_trigger(&path, &ev, &bundle, Rc::clone(&host)).unwrap(),
      TriggerOutcome::Ack
    );
  }
  assert!(rt.cache_len() >= 3);

  // Drop available memory sharply -> budget shrinks and LHD evicts cold contexts.
  avail.set(Some(6_000));
  let shrunk = rt.adjust_cache_budget().unwrap();
  assert_eq!(shrunk, 1_500);
  assert!(rt.cache_size() <= rt.cache_max());
  assert!(rt.evict_stats().evict_cnt > 0);

  // Recover available memory -> budget grows smoothly.
  avail.set(Some(200_000));
  let grown = rt.adjust_cache_budget().unwrap();
  assert_eq!(grown, 40_000);
}

#[test]
fn context_isolation_and_termination_recovery() {
  let mut rt = V8Runtime::system(V8Cfg::default());
  let host: Rc<dyn V8HostBridge> = Rc::new(NoopHostBridge);

  let b_a = single_bundle("globalThis.secret = 'tenantA'; export default { fetch() { return new Response(globalThis.secret); } };");
  let b_b = single_bundle("export default { fetch() { return new Response(String(globalThis.secret ?? 'isolated')); } };");
  let req = WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("/"),
    header_li: Vec::new(),
    body: Vec::new(),
  };
  let ra = rt
    .invoke_fetch(&FnPath::parse_single(1, "/a", Some("1")).unwrap(), &req, &b_a, Rc::clone(&host))
    .unwrap();
  let rb = rt
    .invoke_fetch(&FnPath::parse_single(2, "/b", Some("1")).unwrap(), &req, &b_b, Rc::clone(&host))
    .unwrap();
  assert_eq!(ra.body, b"tenantA");
  assert_eq!(rb.body, b"isolated");

  // Runaway infinite loop interrupted cleanly by IsolateHandle::terminate_execution.
  let handle = rt.terminate_handle();
  let loop_bundle = single_bundle("export default { fetch() { while (true) {} } };");
  let err = thread::scope(|s| {
    let stopper = s.spawn(|| {
      thread::sleep(Duration::from_millis(50));
      handle.terminate_execution();
    });
    let res = rt
      .invoke_fetch(
        &FnPath::parse_single(3, "/loop", Some("1")).unwrap(),
        &req,
        &loop_bundle,
        Rc::clone(&host),
      )
      .unwrap_err();
    stopper.join().unwrap();
    res
  });
  assert_eq!(err, V8Err::Terminated);

  // Same Isolate keeps working cleanly after termination recovery.
  let rb2 = rt
    .invoke_fetch(&FnPath::parse_single(2, "/b", Some("1")).unwrap(), &req, &b_b, host)
    .unwrap();
  assert_eq!(rb2.body, b"isolated");
}

#[test]
fn memory_bomb_returns_memory_limit_and_recovers() {
  let cfg = V8Cfg {
    max_heap_byte: 12 * 1024 * 1024,
    ..V8Cfg::default()
  };
  let mut rt = V8Runtime::system(cfg);
  let host: Rc<dyn V8HostBridge> = Rc::new(NoopHostBridge);
  let req = WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("/"),
    header_li: Vec::new(),
    body: Vec::new(),
  };
  let bomb = single_bundle(
    "export default { fetch() { const arr = []; while (true) { arr.push('x'.repeat(16384)); } } };",
  );
  let err = rt
    .invoke_fetch(
      &FnPath::parse_single(10, "/bomb", Some("1")).unwrap(),
      &req,
      &bomb,
      Rc::clone(&host),
    )
    .unwrap_err();
  assert_eq!(err, V8Err::MemoryLimit);

  let ok_bundle =
    single_bundle("export default { fetch() { return new Response('alive'); } };");
  let res = rt
    .invoke_fetch(
      &FnPath::parse_single(11, "/ok", Some("1")).unwrap(),
      &req,
      &ok_bundle,
      host,
    )
    .unwrap();
  assert_eq!(res.body, b"alive");
}

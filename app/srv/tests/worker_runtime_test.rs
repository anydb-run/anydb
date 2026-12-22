#![cfg(feature = "worker_workerd")]

use std::rc::Rc;

use anydb_kv_mock::spi::MemKvStore;
use anydb_kv_spi::{KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_obj_api::{ObjKey, ObjStore};
use anydb_pg_engine::EngineCtx;
use anydb_srv::{worker_obj::KvObjStore, worker_runtime::WorkerdRuntime};
use anydb_worker_spi::{FnPath, TriggerEvent, TriggerSource};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hlc_clock::HlcTs;

const SCRIPT_B64: &str = "ZXhwb3J0IGRlZmF1bHQgewogIGFzeW5jIGZldGNoKCkgeyByZXR1cm4gbmV3IFJlc3BvbnNlKCdvaycpOyB9LAogIGFzeW5jIHNjaGVkdWxlZChjdHJsLCBlbnYpIHsKICAgIGF3YWl0IGVudi5BU1NFVFMucHV0KCdzY2hlZC50eHQnLCAnY3Jvbi1vaycpOwogIH0sCiAgYXN5bmMgdHJpZ2dlcihldmVudCwgZW52KSB7CiAgICBhd2FpdCBlbnYuQVNTRVRTLnB1dCgnZXZ0LScgKyBldmVudC5ldmVudF9pZCArICcudHh0JywgZXZlbnQucGF5bG9hZCk7CiAgICByZXR1cm4geyBzdGF0dXM6ICdhY2snIH07CiAgfSwKfTsK";

fn deploy_body() -> String {
  format!(
    r#"{{
      "manifest": {{
        "schema_ver": 1,
        "tenant_id": 7,
        "name": "ops",
        "entry": "index.js",
        "chunk_li": [{{"path":"index.js","kind":"esm","size":294,"crc32":"8b487e3e","encoding":"identity"}}],
        "bucket_li": [{{"binding":"ASSETS","prefix":"certs","read_only":false}}],
        "cron_li": ["* * * * *"],
        "compat_date": "2026-01-01",
        "etag": ""
      }},
      "chunk_li": [{{"path":"index.js","data_b64":"{SCRIPT_B64}"}}]
    }}"#
  )
}

#[test]
fn runtime_runs_cron_and_trigger_against_deployed_bundle() {
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let store = MemKvStore::new();
    let engine = Rc::new(
      EngineCtx::from_backend(store.clone(), &anydb_runtime::AnyDbConfig::default())
        .expect("engine"),
    );
    let runtime = WorkerdRuntime::new(engine, 64 * 1024 * 1024, 8).expect("worker runtime");
    let etag = runtime
      .deploy_json(deploy_body().as_bytes(), 0)
      .await
      .expect("deploy");
    assert!(!etag.is_empty());

    let outbox = KvTriggerOutbox::new(store.clone());
    let mut txn = store.begin(None).await.expect("txn");
    let item = OutboxItem {
      event: TriggerEvent {
        event_id: 42,
        source: TriggerSource::Manual,
        source_path: Box::from("manual/cert"),
        event_kind: Box::from("renew"),
        ts: HlcTs::new(1000, 0),
        attempt: 1,
        payload: b"hello".to_vec(),
      },
      tenant_id: 7,
      target_path: FnPath::parse_single(7, "/ops", None).expect("path"),
      is_alert_rule: false,
      next_attempt_ms: 1000,
      max_retry: 3,
      base_backoff_ms: 100,
    };
    outbox.enqueue_in_txn(&mut txn, &item).expect("enqueue");
    txn.commit(None).await.expect("commit");

    let (cron, trigger) = runtime.run_once(3600, 8, 8).await.expect("run_once");
    assert_eq!(cron.succeeded, 1);
    assert_eq!(trigger.delivered, 1);

    let adapter = KvObjStore::new(store.clone());
    let cron_data = adapter
      .get(&ObjKey::parse("tenant/7/certs/sched.txt").expect("key"))
      .await
      .expect("cron object");
    assert_eq!(cron_data, b"cron-ok");
    let evt_data = adapter
      .get(&ObjKey::parse("tenant/7/certs/evt-42.txt").expect("key"))
      .await
      .expect("trigger object");
    assert_eq!(evt_data, b"hello");

    let sql_payload = br#"{"event_id":43,"source_kind":0,"source_path":"pg/public/cert","event_kind":"insert","ts_ms":1000,"ts_logical":0,"attempt":1,"payload":[104,105],"tenant_id":7,"mod_name":"ops","sub_path":"/","version":null,"is_alert_rule":false,"next_attempt_ms":1000,"max_retry":3,"base_backoff_ms":100}"#;
    let sql_key = b"trg/outbox/00000000000000001000/00000000000000000043".to_vec();
    store
      .write_batch(
        &[WriteItem {
          key: sql_key,
          op: WriteOp::Put(sql_payload.to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("sql outbox");
    let (_, trigger_sql) = runtime.run_once(3600, 8, 8).await.expect("sql trigger");
    assert_eq!(trigger_sql.delivered, 1);
    let sql_data = adapter
      .get(&ObjKey::parse("tenant/7/certs/evt-43.txt").expect("key"))
      .await
      .expect("sql trigger object");
    assert_eq!(sql_data, b"hi");
  });
}

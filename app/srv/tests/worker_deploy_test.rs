#![cfg(any(feature = "worker_workerd", feature = "worker_mock"))]

use anydb_mock_kv::spi::MemKvStore;
use anydb_srv::worker_deploy::WorkerDeployService;

#[test]
fn deploy_request_persists_manifest_and_chunks() {
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let service = WorkerDeployService::new(MemKvStore::new());
    let body = r#"{
      "manifest": {
        "schema_ver": 1,
        "tenant_id": 7,
        "name": "ops",
        "entry": "index.js",
        "chunk_li": [{"path":"index.js","size":2,"crc32":"79dcdd47","encoding":"identity"}],
        "binding_li": [{"binding":"OPS","db_name":"ops-pg","read_only":false}],
        "bucket_li": [{"binding":"CERTS","prefix":"tenant/7","read_only":false}],
        "cron_li": ["* * * * *"],
        "compat_date": "2026-01-01",
        "etag": ""
      },
      "chunk_li": [{"path":"index.js","data_b64":"b2s="}]
    }"#;
    let manifest = service
      .deploy_json(body.as_bytes(), 100)
      .await
      .expect("deploy");
    assert_eq!(manifest.name, "ops");
    assert_eq!(manifest.chunk_li[0].crc32, "79dcdd47");
    let loaded = service
      .load_current(7, "ops")
      .await
      .expect("load")
      .expect("manifest");
    assert_eq!(loaded.etag, manifest.etag);
  });
}

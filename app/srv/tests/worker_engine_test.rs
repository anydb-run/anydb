#![cfg(any(feature = "worker_workerd", feature = "worker_mock"))]

use anydb_spi_tenant::TenantId;
use anydb_spi_worker::{
  FnPath, WorkerBundle, WorkerChunk, WorkerChunkKind, WorkerEngine, WorkerQuota,
};

fn test_bundle(module: &str, source: &[u8]) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(TenantId::new(3).expect("tid"), module, Some("v1")).expect("path"),
    compat_date: Box::from("2025-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: vec![WorkerChunk {
      path: Box::from("index.js"),
      kind: WorkerChunkKind::Esm,
      data: source.to_vec(),
    }],
    db_binding_li: Vec::new(),
    bucket_binding_li: Vec::new(),
    email_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

#[cfg(feature = "worker_workerd")]
#[test]
fn workerd_engine_constructs_and_preloads_on_hio_runtime() {
  use anydb_mock_worker::NoopWorkerHost;
  use anydb_srv::worker::{new_workerd_engine, workerd_enabled};

  assert!(workerd_enabled());
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let host = NoopWorkerHost;
    let mut engine = new_workerd_engine(&host, 8 * 1024 * 1024, 4).expect("engine");
    let bundle = test_bundle(
      "ops/check",
      b"export default { async fetch() { return new Response('ok'); } };",
    );
    engine.preload(&bundle).expect("preload");
    assert_eq!(engine.stats().cached_bundle_cnt, 1);
    assert_eq!(engine.evict(TenantId::new(3).expect("tid"), "ops/check"), 1);
    assert_eq!(engine.stats().cached_bundle_cnt, 0);
  });
}

#[cfg(feature = "worker_mock")]
#[test]
fn mock_engine_caches_and_evicts_bundles() {
  use anydb_srv::worker::{mock_enabled, new_mock_engine};

  assert!(mock_enabled());
  let mut engine = new_mock_engine();
  let bundle = test_bundle("ops/check", b"export default {};");
  engine.preload(&bundle).expect("preload");
  assert_eq!(engine.stats().cached_bundle_cnt, 1);
  assert!(engine.stats().cached_byte > 0);
  engine.set_mem_budget(4096);
  assert_eq!(engine.stats().budget_byte, 4096);
  assert_eq!(engine.evict(TenantId::new(3).expect("tid"), "ops/check"), 1);
  assert_eq!(engine.stats().cached_bundle_cnt, 0);
  assert_eq!(engine.stats().evict_cnt, 1);
}

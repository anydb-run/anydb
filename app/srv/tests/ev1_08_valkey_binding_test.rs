#![cfg(all(feature = "role-sql", feature = "worker_workerd"))]

use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_spi_worker::{
  FnPath, ValkeyBindingSpec, ValkeyCmd, ValkeyHost, ValkeyValue, WorkerBundle, WorkerQuota,
};
use anydb_srv::worker_host::{GenericWorkerHost, HostOpGate};
use anydb_tenant::TenantPlane;
use hio::Runtime;

fn cmd(parts: &[&[u8]]) -> ValkeyCmd {
  ValkeyCmd::new(parts.iter().map(|p| p.to_vec()).collect())
}

fn bundle_with_valkey(tid: TenantId, bindings: Vec<ValkeyBindingSpec>) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(tid, "ev1_08_valkey", Some("v1")).expect("path"),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: Vec::new(),
    bucket_binding_li: Vec::new(),
    email_binding_li: Vec::new(),
    valkey_binding_li: bindings,
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

#[test]
fn in_process_valkey_zero_tcp_exec_pipeline_acl_readonly_and_gate() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(kv.clone()).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_ok_row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "vk_ok", None)
      .await
      .expect("vk_ok");
    let tid = TenantId::new(t_ok_row.tenant_id).expect("tid");

    let gate = Rc::new(HostOpGate::default());
    let host = GenericWorkerHost::new(Rc::clone(&plane), MemObjStore::new(), gate).expect("host");
    host
      .prepare_bundle(&bundle_with_valkey(
        tid,
        vec![
          ValkeyBindingSpec {
            binding: Box::from("CACHE"),
            tenant_id: tid,
            db: 0,
            prefix: Box::from("app:"),
            read_only: false,
            allow_script: true,
          },
          ValkeyBindingSpec {
            binding: Box::from("CACHE_RO"),
            tenant_id: tid,
            db: 0,
            prefix: Box::from("app:"),
            read_only: true,
            allow_script: false,
          },
        ],
      ))
      .expect("prepare bundle");

    assert_eq!(host.active_binding_cnt(), 2);

    // Allowed prefix write + read + arithmetic + hash + multi-key + pipeline.
    let set_res = host
      .valkey_exec("CACHE", &cmd(&[b"SET", b"app:k1", b"v1"]))
      .await
      .expect("SET");
    assert_eq!(set_res, ValkeyValue::Simple(b"OK".to_vec()));

    let pipe_res = host
      .valkey_pipeline(
        "CACHE",
        &[
          cmd(&[b"GET", b"app:k1"]),
          cmd(&[b"INCR", b"app:cnt"]),
          cmd(&[b"HSET", b"app:h", b"f", b"hv"]),
          cmd(&[b"HGET", b"app:h", b"f"]),
          cmd(&[b"MGET", b"app:k1", b"app:missing"]),
          cmd(&[b"DEL", b"app:k1"]),
        ],
      )
      .await
      .expect("pipeline");
    assert_eq!(pipe_res.len(), 6);
    assert_eq!(pipe_res[0], ValkeyValue::Bulk(b"v1".to_vec()));
    assert_eq!(pipe_res[1], ValkeyValue::Integer(1));
    assert_eq!(pipe_res[2], ValkeyValue::Integer(1));
    assert_eq!(pipe_res[3], ValkeyValue::Bulk(b"hv".to_vec()));
    assert_eq!(
      pipe_res[4],
      ValkeyValue::Array(vec![ValkeyValue::Bulk(b"v1".to_vec()), ValkeyValue::Null])
    );
    assert_eq!(pipe_res[5], ValkeyValue::Integer(1));

    // Prefix ACL must reject cross-prefix access.
    let acl_err = host
      .valkey_exec("CACHE", &cmd(&[b"SET", b"other:k1", b"x"]))
      .await
      .expect("ACL error reply");
    assert!(matches!(acl_err, ValkeyValue::Error(_)));

    // Read-only binding permits reads and rejects writes.
    let ro_get = host
      .valkey_exec("CACHE_RO", &cmd(&[b"GET", b"app:cnt"]))
      .await
      .expect("RO GET");
    assert_eq!(ro_get, ValkeyValue::Bulk(b"1".to_vec()));

    let ro_set = host
      .valkey_exec("CACHE_RO", &cmd(&[b"SET", b"app:cnt", b"99"]))
      .await
      .expect("RO SET error reply");
    assert!(matches!(ro_set, ValkeyValue::Error(_)));

    // Usage totals recorded via ScopedBindingGate.
    let (ops, bytes) = host.scoped_gate().usage_totals(EngineId::VALKEY);
    assert!(ops >= 9);
    assert!(bytes > 0);

    // Tenant whose EngineMask excludes EngineId::VALKEY is blocked fail-closed.
    let blocked_kv = MemKvStore::new();
    let blocked_plane = Rc::new(TenantPlane::new(blocked_kv).expect("blocked plane"));
    blocked_plane
      .bootstrap_root(EngineMask::one(EngineId::PG).expect("pg bit"))
      .await
      .expect("pg-only root");
    let blocked_row = blocked_plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "vk_blocked", None)
      .await
      .expect("blocked tenant");
    let blocked_tid = TenantId::new(blocked_row.tenant_id).expect("blocked tid");
    let blocked_host = GenericWorkerHost::new(
      blocked_plane,
      MemObjStore::new(),
      Rc::new(HostOpGate::default()),
    )
    .expect("blocked host");
    blocked_host
      .prepare_bundle(&bundle_with_valkey(
        blocked_tid,
        vec![ValkeyBindingSpec {
          binding: Box::from("CACHE"),
          tenant_id: blocked_tid,
          db: 0,
          prefix: Box::from("app:"),
          read_only: false,
          allow_script: false,
        }],
      ))
      .expect("prepare blocked bundle");
    let err = blocked_host
      .valkey_exec("CACHE", &cmd(&[b"GET", b"app:k1"]))
      .await
      .expect_err("tenant without VALKEY mask must fail closed");
    assert!(err.to_string().contains("blocked"));
  }));
}

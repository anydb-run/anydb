#![cfg(feature = "worker_workerd")]

use std::rc::Rc;

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, FnPath, ObjChunkSource, ObjGetExRes, ObjGetOpt, ObjGetRes, ObjHost,
  ObjListExOpt, ObjListOpt, ObjPutExOpt, ObjPutOpt, WorkerBundle, WorkerErr, WorkerHost,
  WorkerQuota, WorkerResult,
};
use anydb_srv::worker_host::{GenericWorkerHost, HostOpGate};
use anydb_tenant::TenantPlane;
use hio::Runtime;

struct SliceChunks {
  chunk_li: Vec<Vec<u8>>,
  idx: usize,
}

impl ObjChunkSource for SliceChunks {
  async fn next_chunk(&mut self) -> WorkerResult<Vec<u8>> {
    let out = self.chunk_li.get(self.idx).cloned().unwrap_or_default();
    self.idx = self.idx.saturating_add(1);
    Ok(out)
  }
}

fn bucket(tid: TenantId, binding: &str, prefix: &str, read_only: bool) -> BucketBindingSpec {
  BucketBindingSpec {
    binding: Box::from(binding),
    tenant_id: tid,
    prefix: Box::from(prefix),
    read_only,
    jurisdiction: Default::default(),
    location_hint: Default::default(),
    default_consistency: Default::default(),
  }
}

fn bundle_with_buckets(tid: TenantId, buckets: Vec<BucketBindingSpec>) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(tid, "ev1_10_gate", Some("v1")).expect("path"),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: Vec::new(),
    bucket_binding_li: buckets,
    email_binding_li: Vec::new(),
    valkey_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

fn assert_obj_blocked(err: WorkerErr, needle: &str) {
  match err {
    WorkerErr::Obj(msg) => {
      assert!(
        msg.contains(needle),
        "expected object error containing `{needle}`, got `{msg}`"
      );
    }
    other => panic!("expected WorkerErr::Obj containing `{needle}`, got {other:?}"),
  }
}

fn assert_obj_read_only(err: WorkerErr, needle: &str) {
  match err {
    WorkerErr::EgressDenied(msg) => {
      assert!(
        msg.contains(needle),
        "expected egress denied error containing `{needle}`, got `{msg}`"
      );
    }
    other => panic!("expected WorkerErr::EgressDenied containing `{needle}`, got {other:?}"),
  }
}

#[test]
fn ev1_10_s3_scoped_gate_enforces_readonly_mask_freeze_and_meters_usage() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(kv).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "ev1_10_s3_ok", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(row.tenant_id).expect("tid");

    let host = GenericWorkerHost::new(
      Rc::clone(&plane),
      MemObjStore::new(),
      Rc::new(HostOpGate::default()),
    )
    .expect("host")
    .with_stream_store();
    host
      .prepare_bundle(&bundle_with_buckets(
        tid,
        vec![
          bucket(tid, "ASSETS", "assets", false),
          bucket(tid, "ASSETS_RO", "assets", true),
        ],
      ))
      .expect("prepare bundle");

    let rw = host.obj_binding("ASSETS").expect("rw binding");
    let ro = host.obj_binding("ASSETS_RO").expect("ro binding");

    // 1. Read/write methods on RW binding succeed and accumulate S3 usage metrics.
    let meta = rw
      .put("k1", b"alpha", ObjPutOpt::default())
      .await
      .expect("put")
      .expect("put meta");
    assert_eq!(meta.size_byte, 5);
    assert!(rw.head("k1").await.expect("head").is_some());
    assert!(matches!(
      rw.get("k1", ObjGetOpt::default()).await.expect("get"),
      ObjGetRes::Body(b) if b.data == b"alpha"
    ));
    assert_eq!(
      rw.list(ObjListOpt::default())
        .await
        .expect("list")
        .object_li
        .len(),
      1
    );

    let ex_meta = rw
      .put_ex("k2", b"beta-data", ObjPutExOpt::default())
      .await
      .expect("put_ex")
      .expect("put_ex meta");
    assert_eq!(ex_meta.meta.size_byte, 9);
    assert!(rw.head_ex("k2").await.expect("head_ex").is_some());
    assert!(matches!(
      rw.get_ex("k2", ObjGetOpt::default()).await.expect("get_ex"),
      ObjGetExRes::Inline { data, .. } if data == b"beta-data"
    ));
    assert_eq!(
      rw.read_chunk("k2", 0, 4).await.expect("read_chunk"),
      b"beta"
    );
    assert_eq!(
      rw.list_ex(ObjListExOpt::default())
        .await
        .expect("list_ex")
        .object_li
        .len(),
      2
    );

    let mut chunks = SliceChunks {
      chunk_li: vec![b"stream-".to_vec(), b"ok".to_vec()],
      idx: 0,
    };
    let stream_meta = rw
      .put_stream("k3", ObjPutExOpt::default(), &mut chunks)
      .await
      .expect("put_stream")
      .expect("stream meta");
    assert_eq!(stream_meta.meta.size_byte, 9);

    let (ops_before_del, bytes_before_del) = host.scoped_gate().usage_totals(EngineId::S3);
    assert_eq!(ops_before_del, 10);
    assert_eq!(bytes_before_del, 5 + 5 + 9 + 9 + 4 + 9);

    // 2. Read-only binding permits reads and rejects all mutating operations before storage.
    assert!(ro.head("k1").await.expect("ro head").is_some());
    assert!(matches!(
      ro.get("k1", ObjGetOpt::default()).await.expect("ro get"),
      ObjGetRes::Body(b) if b.data == b"alpha"
    ));
    assert_eq!(
      ro.list(ObjListOpt::default())
        .await
        .expect("ro list")
        .object_li
        .len(),
      3
    );
    assert!(ro.head_ex("k1").await.expect("ro head_ex").is_some());
    assert!(matches!(
      ro.get_ex("k1", ObjGetOpt::default())
        .await
        .expect("ro get_ex"),
      ObjGetExRes::Inline { .. }
    ));
    assert_eq!(
      ro.read_chunk("k1", 0, 5).await.expect("ro read_chunk"),
      b"alpha"
    );
    assert_eq!(
      ro.list_ex(ObjListExOpt::default())
        .await
        .expect("ro list_ex")
        .object_li
        .len(),
      3
    );

    assert_obj_read_only(
      ro.put("blocked", b"x", ObjPutOpt::default())
        .await
        .expect_err("ro put"),
      "read-only",
    );
    assert_obj_read_only(
      ro.put_ex("blocked", b"x", ObjPutExOpt::default())
        .await
        .expect_err("ro put_ex"),
      "read-only",
    );
    let mut ro_chunks = SliceChunks {
      chunk_li: vec![b"x".to_vec()],
      idx: 0,
    };
    assert_obj_read_only(
      ro.put_stream("blocked", ObjPutExOpt::default(), &mut ro_chunks)
        .await
        .expect_err("ro put_stream"),
      "read-only",
    );
    assert_obj_read_only(
      ro.delete_batch(&["k1"]).await.expect_err("ro delete_batch"),
      "read-only",
    );
    assert!(rw.head("k1").await.expect("k1 intact").is_some());

    // 3. Tenant freeze blocks both S3 reads and writes; unfreezing restores access.
    plane
      .set_suspended(TenantId::ROOT, tid, true)
      .await
      .expect("suspend tenant");
    assert_obj_blocked(rw.head("k1").await.expect_err("frozen head"), "blocked");
    assert_obj_blocked(
      rw.get("k1", ObjGetOpt::default())
        .await
        .expect_err("frozen get"),
      "blocked",
    );
    assert_obj_blocked(
      rw.put("k4", b"v", ObjPutOpt::default())
        .await
        .expect_err("frozen put"),
      "blocked",
    );
    assert_obj_blocked(
      rw.delete_batch(&["k1"])
        .await
        .expect_err("frozen delete_batch"),
      "blocked",
    );

    plane
      .set_suspended(TenantId::ROOT, tid, false)
      .await
      .expect("resume tenant");
    assert_eq!(rw.delete_batch(&["k3"]).await.expect("delete_batch"), 1);

    // 4. Tenant whose EngineMask omits EngineId::S3 fails closed across S3 operations.
    let masked_kv = MemKvStore::new();
    let masked_plane = Rc::new(TenantPlane::new(masked_kv).expect("masked plane"));
    masked_plane
      .bootstrap_root(EngineMask::one(EngineId::PG).expect("pg mask"))
      .await
      .expect("pg-only root");
    let masked_row = masked_plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "ev1_10_s3_masked", None)
      .await
      .expect("masked tenant");
    let masked_tid = TenantId::new(masked_row.tenant_id).expect("masked tid");
    let masked_host = GenericWorkerHost::new(
      masked_plane,
      MemObjStore::new(),
      Rc::new(HostOpGate::default()),
    )
    .expect("masked host");
    masked_host
      .prepare_bundle(&bundle_with_buckets(
        masked_tid,
        vec![bucket(masked_tid, "ASSETS", "assets", false)],
      ))
      .expect("prepare masked bundle");
    let masked_rw = masked_host.obj_binding("ASSETS").expect("masked rw");
    assert_obj_blocked(
      masked_rw.head("k1").await.expect_err("masked head"),
      "blocked",
    );
    assert_obj_blocked(
      masked_rw
        .put("k1", b"v", ObjPutOpt::default())
        .await
        .expect_err("masked put"),
      "blocked",
    );
  }));
}

#[cfg(feature = "role-sql")]
#[test]
fn ev1_10_sql_binding_blocks_frozen_and_masked_tenant() {
  use anydb_base::{OrgId, RoleId, TimeoutCeiling};
  use anydb_pg_engine::{AnyDbConfig, EngineCtx};
  use anydb_spi_type::DatabaseId;
  use anydb_spi_worker::{DbBindingSpec, SqlHost, SqlStmt};
  use anydb_srv::worker_host::{ServerSqlBinding, ServerWorkerHost};

  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(kv.clone()).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "ev1_10_pg_ok", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(row.tenant_id).expect("tid");

    let engine = Rc::new(
      EngineCtx::from_backend_with_plane(kv, Rc::clone(&plane), &AnyDbConfig::default())
        .expect("engine"),
    );
    let org_id = OrgId::new(tid.get());
    engine
      .ensure_org_id(org_id, "ev1_10_pg_ok", TimeoutCeiling::default())
      .await
      .expect("org");
    engine
      .ensure_database(org_id, "appdb", RoleId::new(1))
      .await
      .expect("db");

    let host = ServerWorkerHost::new(
      Rc::clone(&engine),
      MemObjStore::new(),
      &[DbBindingSpec {
        binding: Box::from("DB"),
        tenant_id: tid,
        db_name: Box::from("appdb"),
        read_only: false,
      }],
      &[],
    )
    .expect("sql host");
    let sql = host.sql_binding("DB").expect("sql binding");
    assert_eq!(
      sql.identity.db_id,
      DatabaseId::new(sql.identity.db_id.get())
    );
    assert_eq!(
      sql
        .query_all(&SqlStmt::new("SELECT 1"))
        .await
        .expect("select")
        .row_li
        .len(),
      1
    );

    plane
      .set_suspended(TenantId::ROOT, tid, true)
      .await
      .expect("suspend");
    let frozen_err = sql
      .query_all(&SqlStmt::new("SELECT 1"))
      .await
      .expect_err("frozen sql must fail");
    assert!(frozen_err.to_string().contains("blocked"));

    // Tenant whose EngineMask omits EngineId::PG also fails closed via both host and direct binding.
    let s3_only_mask = EngineMask::one(EngineId::S3).expect("s3 mask").raw();
    plane
      .mutate_tenant(TenantId::ROOT, tid, |meta| {
        meta.suspended = false;
        meta.engine_mask = s3_only_mask;
      })
      .await
      .expect("restrict to s3 mask");
    let masked_err = sql
      .query_all(&SqlStmt::new("SELECT 1"))
      .await
      .expect_err("masked sql must fail");
    assert!(masked_err.to_string().contains("blocked"));

    let direct_sql = ServerSqlBinding {
      engine: Rc::clone(&engine),
      identity: sql.identity.clone(),
      read_only: false,
      op_gate: Rc::new(HostOpGate::default()),
      trigger_ctx: Default::default(),
    };
    let direct_err = direct_sql
      .query_all(&SqlStmt::new("SELECT 1"))
      .await
      .expect_err("direct sql binding must also enforce engine mask");
    assert!(direct_err.to_string().contains("blocked"));
  }));
}

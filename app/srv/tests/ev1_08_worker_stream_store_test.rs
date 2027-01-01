#![cfg(feature = "worker_workerd")]

use std::rc::Rc;
#[cfg(feature = "role-obj")]
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::MAX_SMALL_OBJ_BYTE;
use anydb_spi_type::{EngineMask, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, FnPath, ObjChunkSource, ObjGetExRes, ObjGetOpt, ObjHost, ObjPutExOpt,
  WorkerBundle, WorkerHost, WorkerQuota, WorkerResult,
};
use anydb_srv::{
  worker_host::GenericCoreFactory,
  worker_runtime::{WorkerCoreFactory, WorkerCoreRunner},
};
use anydb_tenant::TenantPlane;
use hio::Runtime;

const STREAM_CHUNK_BYTE: usize = 256 * 1024;
const LARGE_PAYLOAD_BYTE: usize = MAX_SMALL_OBJ_BYTE + 128 * 1024;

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

fn make_large_chunks(total_len: usize, chunk_size: usize) -> (Vec<Vec<u8>>, Vec<u8>) {
  let mut expected = Vec::with_capacity(total_len);
  let mut chunk_li = Vec::new();
  let mut offset = 0_usize;
  while offset < total_len {
    let take = (total_len - offset).min(chunk_size);
    let mut chunk = vec![0_u8; take];
    for (idx, byte) in chunk.iter_mut().enumerate() {
      *byte = ((offset + idx) % 251) as u8;
    }
    expected.extend_from_slice(&chunk);
    chunk_li.push(chunk);
    offset += take;
  }
  (chunk_li, expected)
}

fn bundle_with_bucket(tid: TenantId, binding: &str, prefix: &str) -> WorkerBundle {
  WorkerBundle {
    path: FnPath::parse_single(tid, "ev1_08_stream", Some("v1")).expect("path"),
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from("index.js"),
    chunk_li: Vec::new(),
    db_binding_li: Vec::new(),
    bucket_binding_li: vec![BucketBindingSpec {
      binding: Box::from(binding),
      tenant_id: tid,
      prefix: Box::from(prefix),
      read_only: false,
      jurisdiction: Default::default(),
      location_hint: Default::default(),
      default_consistency: Default::default(),
    }],
    email_binding_li: Vec::new(),
    valkey_binding_li: Vec::new(),
    env_var_li: Vec::new(),
    quota: WorkerQuota::default(),
  }
}

async fn verify_large_stream_put_get<H: WorkerHost>(host: &H, binding: &str) {
  let obj = host.obj_binding(binding).expect("obj binding");
  let (chunk_li, expected) = make_large_chunks(LARGE_PAYLOAD_BYTE, STREAM_CHUNK_BYTE);
  let mut src = SliceChunks { chunk_li, idx: 0 };

  let meta = obj
    .put_stream("large/blob.bin", ObjPutExOpt::default(), &mut src)
    .await
    .expect("put_stream > 4 MiB must succeed")
    .expect("committed meta");
  assert_eq!(meta.meta.size_byte, LARGE_PAYLOAD_BYTE as u64);

  let get_res = obj
    .get_ex("large/blob.bin", ObjGetOpt::default())
    .await
    .expect("get_ex");
  let (mut off, mut rem) = match get_res {
    ObjGetExRes::Stream {
      total_len,
      offset,
      remaining,
      ..
    } => {
      assert_eq!(total_len, LARGE_PAYLOAD_BYTE as u64);
      assert_eq!(offset, 0);
      assert_eq!(remaining, LARGE_PAYLOAD_BYTE as u64);
      (offset, remaining)
    }
    other => panic!("expected ObjGetExRes::Stream for > 4 MiB object, got {other:?}"),
  };

  let mut reassembled = Vec::with_capacity(LARGE_PAYLOAD_BYTE);
  while rem > 0 {
    let take = usize::try_from(rem.min(STREAM_CHUNK_BYTE as u64)).expect("chunk len");
    let piece = obj
      .read_chunk("large/blob.bin", off, take)
      .await
      .expect("read_chunk");
    assert!(!piece.is_empty());
    off = off.saturating_add(piece.len() as u64);
    rem = rem.saturating_sub(piece.len() as u64);
    reassembled.extend_from_slice(&piece);
  }
  assert_eq!(reassembled, expected);
}

#[cfg(feature = "role-obj")]
struct CleanTempDir(PathBuf);

#[cfg(feature = "role-obj")]
impl Drop for CleanTempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

#[cfg(feature = "role-obj")]
fn disk_temp_dir(tag: &str) -> CleanTempDir {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  let dir = env::temp_dir().join(format!(
    "anydb-ev108-stream-{tag}-{}-{nanos}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp disk dir");
  CleanTempDir(dir)
}

#[test]
fn generic_core_factory_with_stream_store_streams_over_4mib() {
  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(kv).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "ev1_08_generic", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(row.tenant_id).expect("tid");

    let factory =
      GenericCoreFactory::new(Rc::clone(&plane), MemObjStore::new(), 8 * 1024 * 1024, 4)
        .with_stream_store();
    let (core, _gate) = factory.build().expect("build generic core");
    core
      .prepare_bundle(&bundle_with_bucket(tid, "ASSETS", "assets"))
      .expect("prepare bundle");
    verify_large_stream_put_get(core.host(), "ASSETS").await;

    #[cfg(feature = "role-obj")]
    {
      use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
      use anydb_spi_obj::ChecksumAlg;
      use anydb_srv::server::obj_adapter::{LocalDiskObj, NodeObjStore};

      let dir = disk_temp_dir("generic");
      let cfg = DiskCfg {
        root: dir.0.clone(),
        block_byte: 4096,
        sync_policy: SyncPolicy::Buffered,
        checksum_alg: ChecksumAlg::Crc32c,
      };
      let disk = DiskObjStore::open(cfg).await.expect("open disk store");
      let node_obj = NodeObjStore::Local(LocalDiskObj::new(disk), None);
      let node_factory =
        GenericCoreFactory::new(plane, node_obj, 8 * 1024 * 1024, 4).with_stream_store();
      let (node_core, _node_gate) = node_factory.build().expect("build node generic core");
      node_core
        .prepare_bundle(&bundle_with_bucket(tid, "ASSETS", "node_assets"))
        .expect("prepare node bundle");
      verify_large_stream_put_get(node_core.host(), "ASSETS").await;
    }
  }));
}

#[cfg(feature = "role-sql")]
#[test]
fn workerd_core_new_wires_stream_store_for_over_4mib_uploads() {
  use anydb_pg_engine::{AnyDbConfig, EngineCtx};
  use anydb_srv::{worker::WorkerdCore, worker_host::HostOpGate};

  Runtime::new().expect("runtime").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(kv.clone()).expect("plane"));
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let row = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "ev1_08_sql", None)
      .await
      .expect("tenant");
    let tid = TenantId::new(row.tenant_id).expect("tid");
    let engine = Rc::new(
      EngineCtx::from_backend_with_plane(kv, Rc::clone(&plane), &AnyDbConfig::default())
        .expect("engine"),
    );

    let mem_core = WorkerdCore::new_with_stream(
      Rc::clone(&engine),
      MemObjStore::new(),
      8 * 1024 * 1024,
      4,
      Rc::new(HostOpGate::default()),
    )
    .expect("workerd core new_with_stream");
    mem_core
      .prepare_bundle(&bundle_with_bucket(tid, "ASSETS", "mem_assets"))
      .expect("prepare mem bundle");
    verify_large_stream_put_get(mem_core.host(), "ASSETS").await;

    #[cfg(feature = "role-obj")]
    {
      use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy};
      use anydb_spi_obj::ChecksumAlg;
      use anydb_srv::server::obj_adapter::{LocalDiskObj, NodeObjStore};

      let dir = disk_temp_dir("sql");
      let cfg = DiskCfg {
        root: dir.0.clone(),
        block_byte: 4096,
        sync_policy: SyncPolicy::Buffered,
        checksum_alg: ChecksumAlg::Crc32c,
      };
      let disk = DiskObjStore::open(cfg).await.expect("open disk store");
      let node_obj = NodeObjStore::Local(LocalDiskObj::new(disk), None);
      let node_core = WorkerdCore::new(
        engine,
        node_obj,
        8 * 1024 * 1024,
        4,
        Rc::new(HostOpGate::default()),
      )
      .expect("workerd core new with NodeObjStore");
      node_core
        .prepare_bundle(&bundle_with_bucket(tid, "ASSETS", "node_assets"))
        .expect("prepare node bundle");
      verify_large_stream_put_get(node_core.host(), "ASSETS").await;
    }
  }));
}

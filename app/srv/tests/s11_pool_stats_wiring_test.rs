#![cfg(all(feature = "role-obj", feature = "role-s3"))]

//! Verifies end-to-end `S11` storage telemetry wiring from `S3Gateway` through `NodeObjStore`
//! (both direct `PoolCluster` and remote `PeerObjClient` -> `ObjRpcServer`) into `PoolCluster::storage_stats()`.

use core::{error::Error, str::from_utf8, time::Duration};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolStorageStats,
  single_drive_profile,
};
use anydb_obj_s3::key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX};
use anydb_obj_server::{ObjRpcServer, POOL_DRIVE_ID, PeerObjClient, PoolSlotHandle};
use anydb_s3_gateway::{
  CAP_S3_ALL, DirectFileBody, DirectFileDuplicate, S3GatewayCfg, S3Store, SigV4SignReq,
  bind_s3_gateway, meta::WriteIntentRecord, provision_s3_credential, sign_sigv4_headers,
};
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{EngineId, EngineMask, PoolId, PrincipalId, SetId, TenantId};
use anydb_srv::server::obj_adapter::NodeObjStore;
use anydb_tenant::TenantPlane;
use hio::{
  PlatDriver, Runtime, buf::LocalBuf, current_net_core, spawn_local, tcp::TcpStream as HioTcpStream,
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainMode};
use hio_rpc::{MultiPathRpcClient, PathMeta, PlaneMask, RpcClient};
use hio_trait::{AsyncReadRent, AsyncWriteRent};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

/// Builds a single-path `BULK` remote client targeting `drive_id` over `rpc`.
fn bulk_peer<S>(
  rpc: RpcClient<PlatDriver>,
  drive_id: u16,
  timeout: Duration,
) -> PeerObjClient<PlatDriver, S> {
  let conn = rpc.as_conn_client().conn().clone();
  let addr = conn.peer_addr();
  let mp = Rc::new(MultiPathRpcClient::<PlainConn<PlatDriver>>::with_default());
  let meta = PathMeta::new(addr).with_planes(PlaneMask::BULK);
  mp.add_path(meta, conn.clone())
    .expect("single bulk path fits");
  PeerObjClient::remote_conn_drive_multipath(mp, vec![(addr, conn)], drive_id, timeout)
    .expect("bulk client exposes one path")
}

async fn open_single_pool() -> TestResult<PoolCluster<MemObjStore, MemObjStore>> {
  let meta = MemObjStore::new();
  let drive = MemObjStore::new();
  let pool_cfg = PoolCfg::new(
    PoolId(1),
    single_drive_profile(4096),
    10,
    vec![ErasureSetCfg {
      set_id: SetId(1),
      drive_li: vec![DriveSpec::new("mem://s11-d0", drive)],
    }],
  );
  Ok(PoolCluster::open(meta, ClusterCfg::default(), vec![pool_cfg]).await?)
}

async fn setup_s3_creds(kv: &MemKvStore, slug: &str) -> TestResult<(String, Vec<u8>)> {
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, slug, Some(slug))
    .await?;
  let tid = TenantId::new(meta.tenant_id).ok_or("zero tenant id")?;
  let admin = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).ok_or("zero principal id")?,
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let principal = plane
    .create_principal(&admin, "s11-owner", CapMask::from_raw(CAP_S3_ALL))
    .await?;
  let secret = b"s11-pool-secret-key";
  let (ak, _) = provision_s3_credential(&plane, &admin, principal.principal_id, secret).await?;
  Ok((ak, secret.to_vec()))
}

async fn s3_call(
  addr: SocketAddr,
  method: &str,
  target: &str,
  creds: (&str, &[u8]),
  extra_headers: &[(&str, &str)],
  body: &[u8],
) -> TestResult<u16> {
  let host = addr.to_string();
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let (auth, amz_date, payload_hash) = sign_sigv4_headers(&SigV4SignReq {
    method,
    host: &host,
    path,
    raw_query,
    access_key: creds.0,
    secret: creds.1,
    region: "us-east-1",
    body,
  })?;
  let mut head = format!(
    "{method} {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: close\r\n",
    body.len(),
  );
  for (k, v) in extra_headers {
    head.push_str(&format!("{k}: {v}\r\n"));
  }
  head.push_str("\r\n");
  let mut wire = head.into_bytes();
  wire.extend_from_slice(body);

  let mut stream = HioTcpStream::connect(current_net_core(), addr).await?;
  let mut off = 0usize;
  while off < wire.len() {
    let end = (off + 64 * 1024).min(wire.len());
    let (res, _) = stream
      .write(LocalBuf::from_vec(wire[off..end].to_vec()))
      .await;
    let n = res?;
    assert!(n > 0);
    off += n;
  }
  let mut raw = Vec::new();
  loop {
    let (res, buf) = stream.read(vec![0u8; 64 * 1024]).await;
    let n = res?;
    if n == 0 {
      break;
    }
    raw.extend_from_slice(&buf[..n]);
    if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
      let head_str = from_utf8(&raw[..hdr_end])?;
      let status = head_str
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .ok_or("missing HTTP status")?
        .parse::<u16>()?;
      let _ = stream.close().await;
      return Ok(status);
    }
  }
  Err("incomplete HTTP response".into())
}

/// Ages persisted retired pack intents past the `RETIRED_PACK_GRACE_MS` window.
async fn expire_retired_pack_intents(kv: &MemKvStore) -> TestResult {
  let start = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 2];
  let end = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3];
  let pairs = kv
    .scan(&KeyRange::forward(start, end, 64), None, None)
    .await?;
  for pair in pairs {
    let mut rec: WriteIntentRecord = icode::decode(&pair.val)?;
    rec.created_ms = 0;
    let fence = kv.shard_fence(&pair.key)?;
    let item = WriteItem {
      key: pair.key,
      op: WriteOp::Put(icode::encode(&rec)),
      cond: WriteCond::None,
    };
    kv.write_batch(&[fence], &[item], None).await?;
  }
  Ok(())
}

async fn run_s11_lifecycle<O>(
  kv: MemKvStore,
  obj: O,
  pool: &PoolCluster<MemObjStore, MemObjStore>,
  slug: &str,
) -> TestResult
where
  O: ObjStore + ObjStreamStore + Clone + 'static,
  DirectFileDuplicate<O>: DirectFileBody,
{
  let (ak, sk) = setup_s3_creds(&kv, slug).await?;
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    cleanup_sweep_interval: None,
    ..S3GatewayCfg::default()
  };
  let stop = Shutdown::new();
  let bind_addr: SocketAddr = "127.0.0.1:0".parse()?;
  let bound = bind_s3_gateway(bind_addr, kv.clone(), obj.clone(), cfg, stop.clone())?;
  // Seal each packed PUT immediately so separate PUTs produce distinct pack volumes.
  bound.store().set_pack_batch_cfg(1, 1);
  let addr = bound.local_addr()?;
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(pool.storage_stats(), PoolStorageStats::default());
  assert_eq!(s3_call(addr, "PUT", "/bkt", creds, &[], b"").await?, 200);

  // 1. Packed PUT A (30_000 B) updates pack_total_bytes, pack_live_bytes, and dedup stats.
  let body_a = vec![0xA1_u8; 30_000];
  assert_eq!(
    s3_call(addr, "PUT", "/bkt/a.bin", creds, &[], &body_a).await?,
    200
  );
  obj.flush_stat_deltas().await;
  let st1 = pool.storage_stats();
  assert!(st1.pack_total_bytes >= 30_000);
  assert_eq!(st1.pack_live_bytes, 30_000);
  assert_eq!(st1.dedup_logical_bytes, 30_000);
  assert_eq!(st1.dedup_unique_bytes, 30_000);

  // 2. Packed PUT B (24_000 B) creates a second pack volume.
  let body_b = vec![0xB2_u8; 24_000];
  assert_eq!(
    s3_call(addr, "PUT", "/bkt/b.bin", creds, &[], &body_b).await?,
    200
  );
  obj.flush_stat_deltas().await;
  let st2 = pool.storage_stats();
  assert!(st2.pack_total_bytes > st1.pack_total_bytes);
  assert_eq!(st2.pack_live_bytes, 54_000);
  assert_eq!(st2.dedup_logical_bytes, 54_000);
  assert_eq!(st2.dedup_unique_bytes, 54_000);

  // 3. Zero-copy CopyObject A -> a_copy increases dedup_logical_bytes without changing unique/pack.
  assert_eq!(
    s3_call(
      addr,
      "PUT",
      "/bkt/a_copy.bin",
      creds,
      &[("x-amz-copy-source", "/bkt/a.bin")],
      b"",
    )
    .await?,
    200
  );
  obj.flush_stat_deltas().await;
  let st3 = pool.storage_stats();
  assert_eq!(st3.pack_total_bytes, st2.pack_total_bytes);
  assert_eq!(st3.pack_live_bytes, 54_000);
  assert_eq!(st3.dedup_logical_bytes, 84_000);
  assert_eq!(st3.dedup_unique_bytes, 54_000);

  // 4. Unversioned overwrite of a.bin with 20_000 B keeps a_copy.bin's 30_000 B blob alive.
  let body_a2 = vec![0xC3_u8; 20_000];
  assert_eq!(
    s3_call(addr, "PUT", "/bkt/a.bin", creds, &[], &body_a2).await?,
    200
  );
  obj.flush_stat_deltas().await;
  let st4 = pool.storage_stats();
  assert_eq!(st4.pack_live_bytes, 74_000);
  assert_eq!(st4.dedup_logical_bytes, 74_000);
  assert_eq!(st4.dedup_unique_bytes, 74_000);

  // 5. Deleting a_copy.bin frees the 30_000 B needle immediately while GV3_03 defers
  //    empty-pack deletion for RETIRED_PACK_GRACE_MS; aging the retired intent and flushing
  //    reclaims the empty pack while keeping b.bin & a.bin live.
  assert_eq!(
    s3_call(addr, "DELETE", "/bkt/a_copy.bin", creds, &[], b"").await?,
    204
  );
  obj.flush_stat_deltas().await;
  let st5 = pool.storage_stats();
  assert_eq!(st5.pack_live_bytes, 44_000);
  assert_eq!(st5.dedup_logical_bytes, 44_000);
  assert_eq!(st5.dedup_unique_bytes, 44_000);
  assert!(st5.pack_total_bytes >= 44_000);

  let sweeper = S3Store::new(kv.clone(), obj.clone())?;
  assert_eq!(sweeper.flush_retired_packs().await?, 0);
  obj.flush_stat_deltas().await;
  assert_eq!(pool.storage_stats().pack_total_bytes, st5.pack_total_bytes);

  expire_retired_pack_intents(&kv).await?;
  assert!(sweeper.flush_retired_packs().await? >= 1);
  obj.flush_stat_deltas().await;
  let st5_reclaimed = pool.storage_stats();
  assert_eq!(st5_reclaimed.pack_live_bytes, 44_000);
  assert_eq!(st5_reclaimed.dedup_logical_bytes, 44_000);
  assert_eq!(st5_reclaimed.dedup_unique_bytes, 44_000);
  assert!(st5_reclaimed.pack_total_bytes >= 44_000);
  assert!(st5_reclaimed.pack_total_bytes < st4.pack_total_bytes);

  // 6. Deleting remaining objects zeroes live/dedup counters immediately; shutting down the
  //    gateway drops its writer_id so flush_retired_packs returns pack_total_bytes cleanly to zero.
  assert_eq!(
    s3_call(addr, "DELETE", "/bkt/a.bin", creds, &[], b"").await?,
    204
  );
  assert_eq!(
    s3_call(addr, "DELETE", "/bkt/b.bin", creds, &[], b"").await?,
    204
  );
  obj.flush_stat_deltas().await;
  let st6 = pool.storage_stats();
  assert_eq!(st6.pack_live_bytes, 0);
  assert_eq!(st6.dedup_logical_bytes, 0);
  assert_eq!(st6.dedup_unique_bytes, 0);
  assert_eq!(st6.pack_total_bytes, st5_reclaimed.pack_total_bytes);

  stop.trigger();
  let _ = srv.await;
  assert!(sweeper.flush_retired_packs().await? >= 2);
  obj.flush_stat_deltas().await;
  let st6_reclaimed = pool.storage_stats();
  assert_eq!(st6_reclaimed.pack_total_bytes, 0);
  assert_eq!(st6_reclaimed.pack_live_bytes, 0);
  assert_eq!(st6_reclaimed.dedup_logical_bytes, 0);
  assert_eq!(st6_reclaimed.dedup_unique_bytes, 0);

  Ok(())
}

#[test]
fn s11_direct_pool_and_remote_node_obj_store_wire_s3_stats() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Direct PoolCluster backing S3Gateway.
    let kv_direct = MemKvStore::new();
    let pool_direct = open_single_pool().await?;
    run_s11_lifecycle(kv_direct, pool_direct.clone(), &pool_direct, "s11direct").await?;

    // 2. Remote NodeObjStore::Remote -> ObjRpcServer -> PoolCluster backing S3Gateway.
    let kv_remote = MemKvStore::new();
    let pool_remote = open_single_pool().await?;
    let pool_handle = PoolSlotHandle::new();
    pool_handle.set_pool(pool_remote.clone());
    let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback,
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )?;
    let rpc_addr = srv_ep.local_addr()?;
    let rpc_srv = ObjRpcServer::new_multi_with_pool_handle(
      srv_ep,
      vec![(MemObjStore::new(), [1_u8; 16])],
      pool_handle,
    )?;
    let rpc_task = spawn_local(async move {
      let _ = rpc_srv.serve().await;
    });

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback,
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )?;
    let conn = cli_ep.connect(rpc_addr).await?;
    let client: PeerObjClient<PlatDriver> =
      bulk_peer(RpcClient::new(conn), POOL_DRIVE_ID, Duration::from_secs(5));
    let node_obj = NodeObjStore::Remote(Rc::new(client));

    run_s11_lifecycle(kv_remote, node_obj, &pool_remote, "s11remote").await?;
    drop(rpc_task);
    Ok(())
  }))
}

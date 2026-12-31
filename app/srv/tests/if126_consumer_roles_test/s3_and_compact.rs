#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use core::time::Duration;
#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use std::fs;
#[cfg(feature = "role-s3")]
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream},
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
};

#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use anydb_net::Shutdown;
#[cfg(feature = "role-s3")]
use anydb_spi_kv::{KeyRange, KvStore};
#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use anydb_srv::{
  error::Error,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{node::boot_node_obj, node_kv::boot_node_kv},
};
#[cfg(feature = "role-s3")]
use {
  anydb_mock_kv::MemKvStore,
  anydb_spi_obj::{ObjKey, ObjStore, PutCond},
  anydb_spi_type::{EngineId, EngineMask},
  anydb_srv::server::run_generic_topology_until_unpinned,
  anydb_tenant::TenantPlane,
  hio_chan::mpmc,
};

#[cfg(feature = "role-s3")]
use super::support::free_tcp_port;
#[cfg(any(feature = "role-s3", feature = "role-compact"))]
use super::support::{
  base_consumer_cfg, drain_cnt, spawn_remote_kv_srv, spawn_remote_obj_srv, unique_dir,
};

#[cfg(feature = "role-s3")]
fn s3_signed_roundtrip(
  addr: SocketAddr,
  method: &str,
  target: &str,
  ak: &str,
  sk: &[u8],
  body: &[u8],
) -> (u16, Vec<u8>) {
  use std::{
    io::{Read, Write},
    net::Shutdown as StdShutdown,
    str::from_utf8,
  };
  let host = addr.to_string();
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let (auth, amz_date, payload_hash) =
    anydb_s3_gateway::sign_sigv4_headers(&anydb_s3_gateway::SigV4SignReq {
      method,
      host: &host,
      path,
      raw_query,
      access_key: ak,
      secret: sk,
      region: "us-east-1",
      body,
    })
    .expect("sign sigv4");
  let head = format!(
    "{method} {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut stream = TcpStream::connect(addr).expect("connect s3");
  stream
    .set_read_timeout(Some(Duration::from_secs(5)))
    .expect("timeout");
  stream.write_all(head.as_bytes()).expect("write head");
  stream.write_all(body).expect("write body");
  let _ = stream.shutdown(StdShutdown::Write);
  let mut raw = Vec::new();
  let _ = stream.read_to_end(&mut raw);
  let hdr_end = raw
    .windows(4)
    .position(|w| w == b"\r\n\r\n")
    .expect("http header end");
  let head_str = from_utf8(&raw[..hdr_end]).expect("utf8 head");
  let status = head_str
    .lines()
    .next()
    .and_then(|l| l.split_whitespace().nth(1))
    .and_then(|s| s.parse::<u16>().ok())
    .expect("status");
  (status, raw[hdr_end + 4..].to_vec())
}

#[cfg(feature = "role-s3")]
#[test]
fn if126_role_s3_single_feature_remote_obj_kv_and_readiness_check() {
  use core::str::from_utf8;

  use anydb_s3_gateway::{CAP_S3_READ, CAP_S3_WRITE, provision_s3_credential};
  use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
  use anydb_spi_type::{PrincipalId, TenantId};

  let dir = unique_dir("s3");
  let cfg_empty = base_consumer_cfg(&dir, vec![NodeRole::S3]);
  let err_empty = validate_node_roles(&cfg_empty, CompiledRoleMask::current(), &[])
    .expect_err("missing remote peers fails");
  assert!(
    err_empty.to_string().contains("KV and Object"),
    "{err_empty}"
  );

  let (seed_pairs, t1_cred, t2_cred) =
    hio::Runtime::new()
      .expect("rt seed")
      .block_on(Box::pin(async {
        let seed_kv = MemKvStore::new();
        let plane = TenantPlane::new(seed_kv.clone()).expect("plane");
        plane
          .bootstrap_root_atomic("admin", 1, b"pass", EngineMask::ALL)
          .await
          .expect("root");
        let mut creds = Vec::new();
        for (name, secret) in [
          ("acme", b"acme-secret-1".as_slice()),
          ("globex", b"globex-secret-2".as_slice()),
        ] {
          let meta = plane
            .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(name))
            .await
            .expect("tenant");
          let tid = TenantId::new(meta.tenant_id).expect("tid");
          let admin = AuthSession {
            tenant_id: tid,
            principal_id: PrincipalId::new(1).expect("p1"),
            engine_id: EngineId::S3,
            cap_mask: CapMask::ALL,
            trigger_ctx: TriggerCtx::new(0),
            is_system: false,
          };
          let p = plane
            .create_principal(
              &admin,
              &format!("{name}-u"),
              CapMask::from_raw(CAP_S3_READ | CAP_S3_WRITE),
            )
            .await
            .expect("principal");
          let (ak, _) = provision_s3_credential(&plane, &admin, p.principal_id, secret)
            .await
            .expect("provision s3");
          creds.push((ak, secret.to_vec()));
        }
        let pairs = seed_kv
          .scan(
            &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
            None,
            None,
          )
          .await
          .expect("dump seed")
          .into_iter()
          .map(|p| (p.key, p.val))
          .collect::<Vec<_>>();
        (pairs, creds[0].clone(), creds[1].clone())
      }));

  let (obj_addr, obj_cnt, obj_stop, obj_h) = spawn_remote_obj_srv();
  let (kv_addr, kv_ops, kv_stop, kv_h) = spawn_remote_kv_srv(seed_pairs);

  let mut cfg_no_kv = base_consumer_cfg(&dir, vec![NodeRole::S3]);
  cfg_no_kv.node.obj_peer_li = vec![obj_addr];
  let no_kv_err = validate_node_roles(&cfg_no_kv, CompiledRoleMask::current(), &[])
    .expect_err("missing kv_peer_li fails readiness");
  assert!(
    matches!(no_kv_err, Error::Invalid(ref msg) if msg.contains("KV and Object")),
    "unexpected role-s3 missing kv_peer_li error: {no_kv_err:?}"
  );

  let mut cfg_no_listen = cfg_no_kv.clone();
  cfg_no_listen.node.kv_peer_li = vec![kv_addr];
  cfg_no_listen.node.s3_listen = None;
  let no_listen_err = run_generic_topology_until_unpinned(cfg_no_listen, mpmc::null_async().1)
    .expect_err("missing s3_listen fails readiness");
  assert!(
    matches!(no_listen_err, Error::Invalid(ref msg) if msg.contains("s3_listen")),
    "unexpected role-s3 missing s3_listen error: {no_listen_err:?}"
  );

  let mut cfg_ok = cfg_no_kv;
  cfg_ok.node.kv_peer_li = vec![kv_addr];
  let s3_addr = cfg_ok.node.s3_listen.expect("s3_listen");
  let roles = validate_node_roles(&cfg_ok, CompiledRoleMask::current(), &[]).expect("roles");
  hio::Runtime::new().expect("rt").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = boot_node_obj(&cfg_ok, roles, 0, &stop)
      .await
      .expect("remote obj");
    assert_eq!(
      obj_hs.len(),
      1,
      "remote obj client must spawn only hot-refresh handle and bind 0 local storage listeners"
    );
    let obj_store = obj_opt.clone().expect("remote obj store");
    let key = ObjKey::parse("if126/s3.bin").expect("key");
    obj_store
      .put(&key, b"s3-remote-ok", PutCond::default())
      .await
      .expect("remote put");
    assert_eq!(
      obj_store.get(&key).await.expect("remote get").data,
      b"s3-remote-ok"
    );

    let (kv_opt, kv_hs) = boot_node_kv(&cfg_ok, roles, 9, 0, obj_opt, &stop)
      .await
      .expect("remote kv");
    let kv_store = kv_opt.expect("remote kv");
    assert_eq!(
      kv_store
        .get(b"if126:s3-probe", None, None)
        .await
        .expect("remote kv get"),
      None
    );
    stop.trigger();
    for h in obj_hs {
      let _ = h.await;
    }
    for h in kv_hs {
      let _ = h.await;
    }
  }));

  let (stop1, rx1) = mpmc::null_async();
  let cfg1 = cfg_ok.clone();
  let h1 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg1, rx1))
    .expect("spawn s3");
  let mut up = false;
  for _ in 0..80 {
    if TcpStream::connect(s3_addr).is_ok() {
      up = true;
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  assert!(up, "role-s3 gateway failed to bind {s3_addr}");

  let large_20k: Vec<u8> = (0..20_480).map(|i| (i % 241) as u8).collect();
  assert_eq!(
    s3_signed_roundtrip(s3_addr, "PUT", "/shared", &t1_cred.0, &t1_cred.1, b"").0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(s3_addr, "PUT", "/shared", &t2_cred.0, &t2_cred.1, b"").0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(s3_addr, "PUT", "/globex-only", &t2_cred.0, &t2_cred.1, b"").0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "PUT",
      "/shared/small.txt",
      &t1_cred.0,
      &t1_cred.1,
      b"acme-secret"
    )
    .0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "PUT",
      "/shared/big.bin",
      &t1_cred.0,
      &t1_cred.1,
      &large_20k
    )
    .0,
    200
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "PUT",
      "/shared/small.txt",
      &t2_cred.0,
      &t2_cred.1,
      b"globex-secret"
    )
    .0,
    200
  );
  let (cross_st, cross_body) =
    s3_signed_roundtrip(s3_addr, "GET", "/globex-only", &t1_cred.0, &t1_cred.1, b"");
  assert_eq!(cross_st, 404);
  assert!(
    from_utf8(&cross_body)
      .expect("utf8 error body")
      .contains("NoSuchBucket")
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "GET",
      "/shared/small.txt",
      &t1_cred.0,
      &t1_cred.1,
      b""
    )
    .1,
    b"acme-secret"
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "GET",
      "/shared/small.txt",
      &t2_cred.0,
      &t2_cred.1,
      b""
    )
    .1,
    b"globex-secret"
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr,
      "GET",
      "/shared/big.bin",
      &t1_cred.0,
      &t1_cred.1,
      b""
    )
    .1,
    large_20k
  );

  drop(stop1);
  h1.join().unwrap().unwrap();

  let s3_addr2 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port());
  cfg_ok.node.s3_listen = Some(s3_addr2);
  let (stop2, rx2) = mpmc::null_async();
  let h2 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg_ok, rx2))
    .expect("spawn s3 restart");
  let mut up2 = false;
  for _ in 0..80 {
    if TcpStream::connect(s3_addr2).is_ok() {
      up2 = true;
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  assert!(up2, "restarted role-s3 gateway failed to bind {s3_addr2}");
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr2,
      "GET",
      "/shared/big.bin",
      &t1_cred.0,
      &t1_cred.1,
      b""
    )
    .1,
    large_20k
  );
  assert_eq!(
    s3_signed_roundtrip(
      s3_addr2,
      "GET",
      "/shared/small.txt",
      &t2_cred.0,
      &t2_cred.1,
      b""
    )
    .1,
    b"globex-secret"
  );
  drop(stop2);
  h2.join().unwrap().unwrap();

  assert!(drain_cnt(&obj_cnt.puts) >= 2 && drain_cnt(&obj_cnt.gets) >= 3);
  assert!(drain_cnt(&kv_ops) >= 4);
  assert!(
    !dir.join("obj-core-0").exists(),
    "consumer role must create 0 local drives"
  );
  drop((obj_stop, kv_stop));
  obj_h.join().unwrap();
  kv_h.join().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(feature = "role-compact")]
#[test]
fn if126_role_compact_single_feature_remote_obj_kv_and_readiness_check() {
  use anydb_spi_kv::{KvStore, KvTxn};
  use anydb_srv::server::node::spawn_compact_worker;

  let dir = unique_dir("compact");
  let cfg_empty = base_consumer_cfg(&dir, vec![NodeRole::Compact]);
  let empty_err = validate_node_roles(&cfg_empty, CompiledRoleMask::current(), &[])
    .expect_err("compact without obj_peer_li/kv_peer_li must fail readiness");
  assert!(
    matches!(empty_err, Error::Invalid(ref msg) if msg.contains("KV and Object")),
    "unexpected role-compact missing peer error: {empty_err:?}"
  );

  let (obj_addr, obj_cnt, obj_stop, obj_h) = spawn_remote_obj_srv();
  let (kv_addr, kv_ops, kv_stop, kv_h) = spawn_remote_kv_srv(Vec::new());
  let mut cfg = base_consumer_cfg(&dir, vec![NodeRole::Compact]);
  cfg.node.obj_peer_li = vec![obj_addr];
  cfg.node.kv_peer_li = vec![kv_addr];
  cfg.node.compact_poll_ms = 50;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  hio::Runtime::new().expect("rt").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = boot_node_obj(&cfg, roles, 0, &stop)
      .await
      .expect("remote obj");
    assert_eq!(
      obj_hs.len(),
      1,
      "remote obj client must spawn only hot-refresh handle and bind 0 local storage listeners"
    );
    let (kv_opt, kv_hs) = boot_node_kv(&cfg, roles, 9, 0, obj_opt.clone(), &stop)
      .await
      .expect("remote kv");
    let kv_store = kv_opt.expect("remote kv");
    let fence = kv_store.shard_fence(b"if126:compact").expect("fence");
    let mut txn = kv_store.begin(None).await.expect("begin");
    txn
      .put(b"if126:compact".to_vec(), b"ok".to_vec())
      .expect("put");
    let _ = txn.commit(&[fence], None).await.expect("commit");
    assert_eq!(
      kv_store
        .get(b"if126:compact", None, None)
        .await
        .expect("get"),
      Some(b"ok".to_vec())
    );

    let compact_h = spawn_compact_worker(&cfg, roles, 0, obj_opt, &stop)
      .expect("spawn compact")
      .expect("compact handle");
    let mut saw_list = false;
    for _ in 0..40 {
      if obj_cnt.lists.try_recv().is_ok() {
        saw_list = true;
        break;
      }
      hio_exec::sleep(Duration::from_millis(25)).await;
    }
    assert!(saw_list, "compact worker must query remote ObjStore");
    stop.trigger();
    let _ = compact_h.await;
    for h in obj_hs {
      let _ = h.await;
    }
    for h in kv_hs {
      let _ = h.await;
    }
  }));
  assert!(drain_cnt(&kv_ops) >= 2);
  assert!(
    !dir.join("obj-core-0").exists(),
    "consumer role must create 0 local drives"
  );
  drop((obj_stop, kv_stop));
  obj_h.join().unwrap();
  kv_h.join().unwrap();
  let _ = fs::remove_dir_all(&dir);
}

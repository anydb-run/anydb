#![cfg(feature = "role-worker")]

#[cfg(all(feature = "role-obj", feature = "mail_send"))]
use core::cell::Cell;
#[cfg(all(feature = "role-obj", feature = "mail_send"))]
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

#[cfg(all(feature = "role-obj", feature = "mail_send"))]
use anydb_mail_core::{CreateAccountReq, InboundMessageInput, MailPlane};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
#[cfg(all(feature = "role-obj", feature = "mail_send"))]
use anydb_net::Shutdown;
#[cfg(all(feature = "role-obj", feature = "mail_send"))]
use anydb_spi_obj::ObjErr;
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore, PutCond};
#[cfg(all(feature = "role-obj", feature = "mail_send"))]
use anydb_spi_type::{EngineId, TenantId};
#[cfg(all(feature = "role-obj", feature = "mail_send", feature = "role-s3"))]
use anydb_srv::server::node::spawn_s3_gateway;
use anydb_srv::worker_deploy::WorkerDeployService;
#[cfg(all(feature = "role-obj", feature = "mail_send"))]
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::node::boot_node_obj,
};
#[cfg(all(feature = "role-obj", feature = "mail_send"))]
use clap_args::clap::Command;
use hio::Runtime;

#[cfg(all(feature = "role-obj", feature = "mail_send"))]
thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

#[cfg(all(feature = "role-obj", feature = "mail_send"))]
fn unique_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-worker-obj-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

#[cfg(all(feature = "role-obj", feature = "mail_send"))]
fn free_udp_pair() -> (SocketAddr, SocketAddr) {
  let sock = UdpSocket::bind("127.0.0.1:0").expect("bind udp");
  let port = sock.local_addr().expect("udp local").port();
  drop(sock);
  let peer_base = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port - 1);
  let obj_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  (peer_base, obj_addr)
}

#[cfg(all(feature = "role-obj", feature = "mail_send"))]
fn base_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

fn deploy_body(name: &str) -> String {
  format!(
    r#"{{
      "manifest": {{
        "schema_ver": 1,
        "tenant_id": 7,
        "name": "{name}",
        "entry": "index.js",
        "chunk_li": [{{"path":"index.js","size":2,"crc32":"79dcdd47","encoding":"identity"}}],
        "binding_li": [],
        "bucket_li": [],
        "cron_li": [],
        "compat_date": "2026-01-01",
        "etag": ""
      }},
      "chunk_li": [{{"path":"index.js","data_b64":"b2s="}}]
    }}"#
  )
}

#[cfg(all(feature = "role-obj", feature = "mail_send"))]
async fn verify_mail_and_worker_roundtrip<O: ObjStore + Clone + 'static>(
  kv: &MemKvStore,
  obj: O,
  bundle_name: &str,
) -> (u64, u64) {
  let tid = TenantId::new(7).expect("tenant");
  let mail = MailPlane::new(kv.clone(), obj.clone()).expect("mail plane");
  let (dom, _) = mail
    .create_domain(tid, "example.test", 0, 0, 1_000)
    .await
    .expect("create domain");
  let acct = mail
    .create_account(&CreateAccountReq {
      tenant_id: tid,
      domain_id: dom.domain_id,
      local_part: "alice",
      password: b"secret",
      principal_id: None,
      storage_quota_byte: 0,
      now_ms: 1_000,
    })
    .await
    .expect("create account");
  let raw_eml =
    b"From: bob@example.test\r\nTo: alice@example.test\r\nSubject: hi\r\n\r\nhello obj\r\n";
  let msg = mail
    .store_inbound_message(
      tid,
      acct.account_id,
      &InboundMessageInput {
        bucket_resource_id: 1,
        envelope_from: "bob@example.test",
        envelope_to_li: &[String::from("alice@example.test")],
        rfc_message_id: "<msg-1@example.test>",
        subject: "hi",
        snippet: "hello obj",
        auth_result_mask: 0,
        raw_eml,
        now_ms: 1_100,
      },
      &[],
    )
    .await
    .expect("store inbound message");
  assert_eq!(
    mail
      .read_message_raw(tid, acct.account_id, msg.message_id)
      .await
      .expect("read mail body"),
    raw_eml
  );

  let svc = WorkerDeployService::new(kv.clone(), obj);
  let manifest = svc
    .deploy_json(deploy_body(bundle_name).as_bytes(), 1_200)
    .await
    .expect("deploy bundle");
  assert_eq!(manifest.name, bundle_name);
  (acct.account_id, msg.message_id)
}

#[test]
fn worker_deploy_uses_injected_obj_store() {
  let runtime = Runtime::new().expect("runtime");
  runtime.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let key = ObjKey::parse("a/one").expect("key");
    obj
      .put(&key, b"hello", PutCond::overwrite())
      .await
      .expect("put");
    assert_eq!(obj.get(&key).await.expect("get").data, b"hello");
    let page = obj
      .list_page(&ListPageReq {
        prefix: Box::from("a/"),
        start_after: None,
        limit: 1,
      })
      .await
      .expect("page");
    assert_eq!(page.item_li.len(), 1);

    let deploy_obj = MemObjStore::new();
    let service = WorkerDeployService::new(kv, deploy_obj.clone());
    let manifest = service
      .deploy_json(deploy_body("obj_check").as_bytes(), 100)
      .await
      .expect("deploy");
    assert_eq!(manifest.name, "obj_check");
    let chunk_pages = deploy_obj
      .list_page(&ListPageReq {
        prefix: Box::from(""),
        start_after: None,
        limit: 8,
      })
      .await
      .expect("list chunks");
    assert!(!chunk_pages.item_li.is_empty());
  }));
}

#[cfg(all(feature = "role-obj", feature = "mail_send"))]
#[test]
fn if49_disk_obj_store_persists_mail_body_and_worker_bundle_across_restart() {
  let dir = unique_dir("disk_if49");
  let kv = MemKvStore::new();
  let mut cfg = base_cfg(&dir);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let raw_eml =
    b"From: bob@example.test\r\nTo: alice@example.test\r\nSubject: hi\r\n\r\nhello obj\r\n";

  let runtime = Runtime::new().expect("runtime");
  let (acct_id, msg_id) = runtime.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop)
      .await
      .expect("boot local DiskObjStore");
    let obj = obj_opt.expect("NodeObjStore");
    let ids = verify_mail_and_worker_roundtrip(&kv, obj, "disk_bundle").await;
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
    ids
  }));

  // Restart with a brand-new DiskObjStore opened against the same data_dir and read back both mail + bundle.
  let runtime2 = Runtime::new().expect("runtime2");
  runtime2.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&cfg, roles, 0, &stop)
      .await
      .expect("reopen DiskObjStore");
    let obj = obj_opt.expect("reopened NodeObjStore");
    let tid = TenantId::new(7).expect("tenant");
    let mail = MailPlane::new(kv.clone(), obj.clone()).expect("mail plane2");
    assert_eq!(
      mail
        .read_message_raw(tid, acct_id, msg_id)
        .await
        .expect("re-read mail"),
      raw_eml
    );
    let svc = WorkerDeployService::new(kv, obj);
    let loaded = svc
      .load_current(7, "disk_bundle")
      .await
      .expect("re-read worker manifest")
      .expect("persisted bundle");
    assert_eq!(loaded.name, "disk_bundle");
    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[cfg(all(feature = "role-obj", feature = "mail_send"))]
#[test]
fn if49_remote_obj_rpc_persists_mail_and_worker_and_propagates_failure() {
  let dir = unique_dir("remote_if49");
  let (peer_base, obj_rpc_addr) = free_udp_pair();
  let kv = MemKvStore::new();
  let raw_eml =
    b"From: bob@example.test\r\nTo: alice@example.test\r\nSubject: hi\r\n\r\nhello obj\r\n";

  let mut srv_cfg = base_cfg(&dir);
  srv_cfg.node.enabled_role_li = vec![NodeRole::Obj];
  srv_cfg.node.peer_listen = Some(peer_base);
  let srv_roles =
    validate_node_roles(&srv_cfg, CompiledRoleMask::current(), &[]).expect("srv roles");

  let mut cli_cfg = base_cfg(&dir);
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.node.enabled_role_li = vec![NodeRole::Mail];
  cli_cfg.node.obj_peer_li = vec![obj_rpc_addr];
  let cli_roles =
    validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");

  // Phase 1: write mail body + worker bundle from pure consumer remote NodeObjStore -> ObjRpcServer -> DiskObjStore.
  let runtime = Runtime::new().expect("runtime");
  let (acct_id, msg_id) = runtime.block_on(Box::pin(async {
    let srv_stop = Shutdown::new();
    let (srv_obj, srv_handles) = boot_node_obj(&srv_cfg, srv_roles, 0, &srv_stop)
      .await
      .expect("boot srv");
    let srv_store = srv_obj.expect("server NodeObjStore");
    let _ = srv_store
      .put(
        &ObjKey::parse("srv/liveness").expect("liveness key"),
        b"alive",
        PutCond::overwrite(),
      )
      .await
      .expect("server obj store must be writable");

    let (cli_obj_opt, _) = boot_node_obj(&cli_cfg, cli_roles, 0, &srv_stop)
      .await
      .expect("boot remote cli");
    let cli_obj = cli_obj_opt.expect("remote NodeObjStore");
    let ids = verify_mail_and_worker_roundtrip(&kv, cli_obj, "remote_bundle").await;

    srv_stop.trigger();
    for t in srv_handles {
      let _ = t.await;
    }
    ids
  }));
  drop(runtime);

  // Phase 2: restart ObjRpcServer on the same dir + verify remote client reads persisted mail & worker chunks,
  // then inject failure (shut down server) and verify both mail and worker ops return an error instead of falling back.
  let (peer_base2, obj_rpc_addr2) = free_udp_pair();
  srv_cfg.node.peer_listen = Some(peer_base2);
  cli_cfg.node.obj_peer_li = vec![obj_rpc_addr2];
  let runtime2 = Runtime::new().expect("runtime2");
  runtime2.block_on(Box::pin(async {
    let srv_stop = Shutdown::new();
    let (_, srv_handles) = boot_node_obj(&srv_cfg, srv_roles, 0, &srv_stop)
      .await
      .expect("reboot srv");

    let (cli_obj_opt, _) = boot_node_obj(&cli_cfg, cli_roles, 0, &srv_stop)
      .await
      .expect("reboot remote cli");
    let cli_obj = cli_obj_opt.expect("remote NodeObjStore2");
    let tid = TenantId::new(7).expect("tenant");
    let mail = MailPlane::new(kv.clone(), cli_obj.clone()).expect("mail plane2");
    assert_eq!(
      mail
        .read_message_raw(tid, acct_id, msg_id)
        .await
        .expect("remote readback mail"),
      raw_eml
    );
    let svc = WorkerDeployService::new(kv.clone(), cli_obj.clone());
    assert_eq!(
      svc
        .load_current(7, "remote_bundle")
        .await
        .expect("remote readback bundle")
        .expect("persisted remote bundle")
        .name,
      "remote_bundle"
    );

    // Inject backend failure: stop server and drop tasks before attempting write/deploy.
    srv_stop.trigger();
    for t in srv_handles {
      let _ = t.await;
    }
    let write_err = cli_obj
      .put(
        &ObjKey::parse("fail/after_stop").expect("key"),
        b"x",
        PutCond::overwrite(),
      )
      .await;
    assert!(
      matches!(write_err, Err(ObjErr::Backend(_))),
      "stopped remote ObjRpcServer must surface explicit backend error: {write_err:?}"
    );
    let deploy_err = svc
      .deploy_json(deploy_body("should_fail").as_bytes(), 2_000)
      .await;
    assert!(
      matches!(&deploy_err, Err(msg) if msg.starts_with("object store error:")),
      "WorkerDeployService must propagate object backend failure: {deploy_err:?}"
    );
  }));

  // Also ensure IF129 S3 gateway check remains cleanly accessible when compiled.
  #[cfg(feature = "role-s3")]
  let _ = spawn_s3_gateway;
  let _ = fs::remove_dir_all(&dir);
}

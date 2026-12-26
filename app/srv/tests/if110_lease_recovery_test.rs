//! Integration checks for `IF110` shard-takeover resource recovery and `P03` S3 gateway config forwarding.

#![recursion_limit = "256"]

use anydb_spi_tenant::EngineHub;
use anydb_spi_type::EngineId;
use anydb_srv::server::engine_hub::node_engine_hub;

#[cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
mod shared {
  use std::{
    env, fs,
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
    path::{Path, PathBuf},
    process,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_spi_type::EngineId;
  use anydb_srv::config::{self, DaemonCfg, FileCfg};
  use clap_args::clap::Command;

  pub(super) fn free_tcp_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
    listener.local_addr().expect("tcp addr")
  }

  pub(super) fn free_peer_block() -> SocketAddr {
    for _ in 0..48 {
      if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
        let base = u0.local_addr().expect("u0").port();
        if base < 65_000
          && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
          && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
        {
          drop((u0, u1, u2));
          return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
        }
      }
    }
    panic!("failed to reserve 3 consecutive UDP ports");
  }

  pub(super) fn unique_dir(tag: &str) -> PathBuf {
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!("anydb-if110-{tag}-{}-{nonce}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
  }

  pub(super) fn base_cfg(dir: &Path) -> DaemonCfg {
    let matches = config::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(["anydbd"])
      .expect("default matches");
    let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
    cfg.conf_dir = dir.to_path_buf();
    cfg.engine.data_dir = Some(dir.to_path_buf());
    cfg.engine.worker_core_cnt = 1;
    cfg.admin_listen = free_tcp_addr();
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
    cfg
  }
}

#[test]
fn if110_engine_hub_empty_and_compile_time_adapters_match_features() {
  let empty = EngineHub::empty();
  assert!(!empty.is_registered(EngineId::PG));
  assert!(!empty.is_registered(EngineId::DNS));
  assert!(!empty.is_registered(EngineId::MAIL));

  let hub = node_engine_hub();
  assert_eq!(hub.is_registered(EngineId::PG), cfg!(feature = "role-sql"));
  assert_eq!(hub.is_registered(EngineId::DNS), cfg!(feature = "dns"));
  assert_eq!(
    hub.is_registered(EngineId::MAIL),
    cfg!(feature = "mail_send")
  );
}

#[cfg(all(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus",
  feature = "role-sql"
))]
mod kv_recovery_tests {
  use core::{
    cell::{Cell, OnceCell},
    future::pending,
    pin::pin,
    ptr,
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
    time::Duration,
  };
  use std::{fs, rc::Rc};

  use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
  use anydb_kv_shard::{HotCfg, ShardMgr};
  use anydb_net::Shutdown;
  use anydb_obj_disk::{DiskCfg, DiskObjStore};
  use anydb_pg_engine::PgEngineAdapter;
  use anydb_spi_kv::KvStore;
  use anydb_spi_tenant::{
    AuthSession, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub,
    ProvisionReq, ProvisionRes, RetireReq, TenantResult, TriggerCtx, sys_table_id,
  };
  use anydb_spi_type::{EngineId, EngineMask, NodeId, PrincipalId, TenantId};
  use anydb_srv::{
    role::{CompiledRoleMask, NodeRole, validate_node_roles},
    server::{
      engine_hub::{ShardRecoveryArgs, node_engine_hub, recover_shard_resources_with_hub},
      kv_adapter::RemoteKvStore,
      node::boot_node_obj,
      node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
      node_topo::NodeShardCtrlCmd,
      node_witness::boot_node_witness_with_relay,
      obj_adapter::{LocalDiskObj, NodeObjStore},
    },
  };
  use anydb_tenant::{ResourceArgs, TenantPlane};
  use hio::{Runtime, current_driver, time::sleep};
  use hio_cache::{HybridCfg, RegionCfg};
  use hio_chan::mpmc;
  use hio_sync::{AbortSource, Notify};

  use super::shared::{base_cfg, free_peer_block, unique_dir};

  #[derive(Clone, Default)]
  struct HangingPgAdapter;

  impl EngineAdapterSpi for HangingPgAdapter {
    const ENGINE_ID: EngineId = EngineId::PG;
    const ENGINE_NAME: &'static str = "pg";

    fn credential_mode() -> CredentialMode {
      CredentialMode::Optional
    }

    fn validate_resource_name(name: &str) -> TenantResult<()> {
      PgEngineAdapter::validate_resource_name(name)
    }

    fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
      PgEngineAdapter::parse_config(bytes)
    }

    fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
      PgEngineAdapter::encode_credential(kind, bytes)
    }

    async fn provision(&self, _req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
      pending().await
    }

    async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
      Ok(())
    }
  }

  #[derive(Clone)]
  struct CountingRetirePgAdapter {
    retire_calls: Rc<Cell<usize>>,
  }

  impl EngineAdapterSpi for CountingRetirePgAdapter {
    const ENGINE_ID: EngineId = EngineId::PG;
    const ENGINE_NAME: &'static str = "pg";

    fn credential_mode() -> CredentialMode {
      CredentialMode::Optional
    }

    fn validate_resource_name(name: &str) -> TenantResult<()> {
      PgEngineAdapter::validate_resource_name(name)
    }

    fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
      PgEngineAdapter::parse_config(bytes)
    }

    fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
      PgEngineAdapter::encode_credential(kind, bytes)
    }

    async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
      Ok(ProvisionRes {
        resource_id: req.resource_id,
        incarnation: req.incarnation,
      })
    }

    async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
      self.retire_calls.set(self.retire_calls.get() + 1);
      Ok(())
    }
  }

  fn noop_waker() -> Waker {
    unsafe fn clone(_: *const ()) -> RawWaker {
      RawWaker::new(ptr::null(), &VTABLE)
    }
    unsafe fn noop(_: *const ()) {}
    static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);
    // SAFETY: No-op static vtable does not dereference the null data pointer.
    unsafe { Waker::from_raw(RawWaker::new(ptr::null(), &VTABLE)) }
  }

  fn resource_probe_key(tid: TenantId) -> Vec<u8> {
    let mut key = Vec::with_capacity(19);
    key.push(b's');
    key.push(8);
    key.extend_from_slice(&tid.get().to_be_bytes());
    key.extend_from_slice(&sys_table_id::RESOURCE.get().to_be_bytes());
    key.push(b'r');
    key
  }

  #[test]
  fn if110_shard_acquire_automatically_recovers_interrupted_resources_and_keeps_active() {
    let dir = unique_dir("acquire-recover");
    let peer1 = free_peer_block();
    let mut cfg1 = base_cfg(&dir);
    cfg1.engine.node_id = Some(1);
    cfg1.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
    cfg1.node.peer_listen = Some(peer1);
    cfg1.node.shard_count = Some(2);
    cfg1.node.init_shard_li = Some(vec![0, 1]);
    let roles = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("roles1");

    let target_tid = Runtime::new().expect("rt1").block_on(async {
      let stop = Shutdown::new();
      let mesh = KvNodeMesh::new(1, 2);
      let (obj_opt, mut hs) = boot_node_obj(&cfg1, roles, 0, &stop).await.expect("obj1");
      if let Some(wh) =
        boot_node_witness_with_relay(&cfg1, roles, 1, 0, Some(mesh.witness().clone()), &stop)
          .await
          .expect("witness1")
      {
        hs.push(wh);
      }
      let (kv_opt, khs) = boot_node_kv_with_mesh(
        &cfg1,
        roles,
        NodeKvBootOpts {
          node_id: 1,
          core_idx: 0,
          obj: obj_opt,
          mesh: Some(mesh.clone()),
        },
        &stop,
      )
      .await
      .expect("kv1");
      hs.extend(khs);
      let kv = kv_opt.expect("kv1 store");

      let plane = TenantPlane::new(kv.clone()).expect("plane1");
      plane
        .bootstrap_root(EngineMask::ALL)
        .await
        .expect("bootstrap root");

      // Create tenants until one hashes to shard 1.
      let mut shard1_tid = None;
      for i in 0..32_u32 {
        let meta = plane
          .create_tenant(
            TenantId::ROOT,
            TenantId::ROOT,
            &format!("t-if110-{i}"),
            None,
          )
          .await
          .expect("create tenant");
        let tid = TenantId::new(meta.tenant_id).expect("tid");
        if kv
          .shard_fence(&resource_probe_key(tid))
          .is_ok_and(|f| f.shard.0 == 1)
        {
          shard1_tid = Some(tid);
          break;
        }
      }
      let tid = shard1_tid.expect("found tenant hashing to shard 1");
      let caller = AuthSession {
        tenant_id: tid,
        principal_id: PrincipalId::new(1).expect("p1"),
        engine_id: EngineId::PG,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };

      // Provision one published PG resource that must survive takeover intact.
      let real_hub = node_engine_hub();
      plane
        .provision_resource(
          &real_hub,
          &ResourceArgs {
            caller: &caller,
            engine_id: EngineId::PG,
            namespace: "public",
            name: "keep_db",
            config: b"{}",
            password: None,
          },
        )
        .await
        .expect("provision active db");

      // Stage one interrupted RESOURCE_PROVISIONING entry by suspending inside HangingPgAdapter.
      let hang_hub = EngineHub::new(HangingPgAdapter);
      let waker = noop_waker();
      let mut cx = Context::from_waker(&waker);
      let hang_args = ResourceArgs {
        caller: &caller,
        engine_id: EngineId::PG,
        namespace: "public",
        name: "half_db",
        config: b"{}",
        password: None,
      };
      {
        let mut prov_fut = pin!(plane.provision_resource(&hang_hub, &hang_args));
        for _ in 0..64 {
          if let Poll::Ready(res) = prov_fut.as_mut().poll(&mut cx) {
            panic!("hanging adapter unexpectedly completed: {res:?}");
          }
          sleep(Duration::from_millis(5)).await;
          if plane
            .pending_retire_resources_of(tid)
            .await
            .is_ok_and(|li| li.len() == 2)
          {
            break;
          }
        }
      }
      let staged = plane
        .pending_retire_resources_of(tid)
        .await
        .expect("pending before shutdown");
      assert_eq!(staged.len(), 2);
      assert_eq!(plane.resources_of(tid).await.expect("active").len(), 1);

      // Drain shards 0 and 1 before stopping kv1 so active 15s leases and
      // persisted shard_override_li entries are released while KV staging data
      // (keep_db + interrupted half_db) stays intact for kv2 takeover recovery.
      for sid in [0_u64, 1_u64] {
        let (tx, rx) = mpmc::one_async();
        mesh
          .shard_ctrl_tx()
          .send(NodeShardCtrlCmd::Drain {
            shard_id: sid,
            expected_owner: None,
            expected_epoch: None,
            reply: tx,
          })
          .await
          .unwrap_or_else(|e| panic!("send drain {sid}: {e}"));
        rx.recv()
          .await
          .unwrap_or_else(|e| panic!("recv drain {sid}: {e}"))
          .unwrap_or_else(|e| panic!("drain shard {sid}: {e}"));
      }

      stop.trigger();
      for h in hs {
        let _ = h.await;
      }
      tid
    });

    // Reboot on the same data_dir with only shard 0 held initially (shard 1 unheld).
    let peer2 = free_peer_block();
    let mut cfg2 = base_cfg(&dir);
    cfg2.engine.node_id = Some(1);
    cfg2.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
    cfg2.node.peer_listen = Some(peer2);
    cfg2.node.shard_count = Some(2);
    cfg2.node.init_shard_li = Some(vec![0]);
    let roles2 = validate_node_roles(&cfg2, CompiledRoleMask::current(), &[]).expect("roles2");

    Runtime::new().expect("rt2").block_on(async {
      let stop = Shutdown::new();
      let mesh = KvNodeMesh::new(1, 2);
      let (obj_opt, mut hs) = boot_node_obj(&cfg2, roles2, 0, &stop).await.expect("obj2");
      if let Some(wh) =
        boot_node_witness_with_relay(&cfg2, roles2, 1, 0, Some(mesh.witness().clone()), &stop)
          .await
          .expect("witness2")
      {
        hs.push(wh);
      }
      let (kv_opt, khs) = boot_node_kv_with_mesh(
        &cfg2,
        roles2,
        NodeKvBootOpts {
          node_id: 1,
          core_idx: 0,
          obj: obj_opt,
          mesh: Some(mesh.clone()),
        },
        &stop,
      )
      .await
      .expect("kv2");
      hs.extend(khs);
      let kv = kv_opt.expect("kv2 store");
      let plane = TenantPlane::new(kv).expect("plane2");

      // Shard 1 is not held yet, so no unheld core may recover or touch shard 1.
      assert_eq!(mesh.lookup_shard_owner(1).await, None);

      // Acquire shard 1: lease loop automatically scans shard 1 and invokes recover_resources_with_abort.
      let (tx, rx) = mpmc::one_async();
      mesh
        .shard_ctrl_tx()
        .send(NodeShardCtrlCmd::Acquire {
          shard_id: 1,
          reply: tx,
        })
        .await
        .expect("send acq 1");
      let _ep = rx.recv().await.expect("recv acq").expect("acquire shard 1");

      let mut converged = false;
      for _ in 0..80 {
        if let Ok(pending) = plane.pending_retire_resources_of(target_tid).await
          && pending.len() == 1
        {
          converged = true;
          break;
        }
        sleep(Duration::from_millis(25)).await;
      }
      assert!(
        converged,
        "shard 1 acquisition must automatically retire the interrupted PROVISIONING resource"
      );
      let active = plane.resources_of(target_tid).await.expect("active after");
      assert_eq!(active.len(), 1);
      assert_eq!(active[0].name, "keep_db");

      // Re-acquiring shard 1 is idempotent (0 duplicate retirements, active resource preserved).
      let (tx2, rx2) = mpmc::one_async();
      mesh
        .shard_ctrl_tx()
        .send(NodeShardCtrlCmd::Acquire {
          shard_id: 1,
          reply: tx2,
        })
        .await
        .expect("send re-acq 1");
      let _ = rx2.recv().await.expect("recv re-acq").expect("re-acq ok");
      sleep(Duration::from_millis(50)).await;
      assert_eq!(
        plane
          .pending_retire_resources_of(target_tid)
          .await
          .expect("pending after re-acq")
          .len(),
        1
      );
      assert_eq!(
        plane
          .resources_of(target_tid)
          .await
          .expect("active 2")
          .len(),
        1
      );

      // An aborted shard recovery token must immediately stop without touching any resource.
      let abort_src = AbortSource::new();
      abort_src.abort();
      let retire_calls = Rc::new(Cell::new(0));
      let hub = EngineHub::new(CountingRetirePgAdapter {
        retire_calls: Rc::clone(&retire_calls),
      });
      let kv_cell = Rc::new(OnceCell::<RemoteKvStore>::new());
      let kv_ready = Rc::new(Notify::new());
      let mgr = mesh
        .dispatch_for_core(
          0,
          NodeId::new(1),
          Rc::new(
            ShardMgr::new(
              NodeId::new(1),
              5_000,
              NodeObjStore::Local(LocalDiskObj::new(
                DiskObjStore::open(DiskCfg::new(dir.join("n_obj")))
                  .await
                  .expect("disk obj"),
              )),
              HybridCache::with_cfg(
                HybridCfg::new(4 * 1024 * 1024),
                open_region_cache(
                  current_driver(),
                  RegionCfg::new(dir.join("n_cache"), 4, 4 * 1024 * 1024),
                )
                .await
                .expect("region"),
                NodeObjStore::Local(LocalDiskObj::new(
                  DiskObjStore::open(DiskCfg::new(dir.join("n_obj2")))
                    .await
                    .expect("disk obj2"),
                )),
                HybridAdmit::default(),
              ),
              HotCfg::default(),
            )
            .expect("shard mgr"),
          ),
        )
        .expect("dispatch")
        .mgr;
      recover_shard_resources_with_hub(
        ShardRecoveryArgs {
          shard_id: 1,
          core_idx: 0,
          mgr,
          kv_cell,
          kv_ready,
          stop: stop.clone(),
          abort: abort_src.token(),
        },
        &hub,
      )
      .await;
      assert_eq!(retire_calls.get(), 0);

      stop.trigger();
      for h in hs {
        let _ = h.await;
      }
    });

    let _ = fs::remove_dir_all(&dir);
  }
}

#[cfg(all(
  feature = "role-s3",
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-consensus"
))]
#[test]
fn p03_spawn_s3_gateway_honors_s3_module_listen_and_virtual_host_domain() {
  use core::time::Duration;
  use std::{
    fs,
    io::{Read, Write},
    net::TcpStream,
  };

  use anydb_net::Shutdown;
  use anydb_srv::{
    config::{ResolvedTlsCfg, S3ModuleCfg},
    role::{CompiledRoleMask, NodeRole, validate_node_roles},
    server::{
      node::{boot_node_obj, spawn_s3_gateway},
      node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
      node_witness::boot_node_witness_with_relay,
    },
  };
  use hio::{Runtime, spawn_blocking};
  use shared::{base_cfg, free_peer_block, free_tcp_addr, unique_dir};

  let dir = unique_dir("p03-s3cfg");
  let s3_addr = free_tcp_addr();
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![
    NodeRole::Obj,
    NodeRole::Kv,
    NodeRole::Consensus,
    NodeRole::S3,
  ];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.s3_listen = None;
  cfg.dir_services.s3 = Some(S3ModuleCfg {
    listen: Some(s3_addr),
    tls_listen: None,
    tls: ResolvedTlsCfg::default(),
    region: None,
    virtual_host_domain_li: vec![String::from("s3.example.test")],
    inline_max_byte: None,
    pack_volume_byte: None,
    storage_class_li: Vec::new(),
  });
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");

  Runtime::new().expect("rt s3").block_on(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 1);
    let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, 0, &stop).await.expect("obj");
    if let Some(wh) =
      boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(mesh.witness().clone()), &stop)
        .await
        .expect("witness")
    {
      hs.push(wh);
    }
    let (kv_opt, khs) = boot_node_kv_with_mesh(
      &cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: obj_opt.clone(),
        mesh: Some(mesh),
      },
      &stop,
    )
    .await
    .expect("kv");
    hs.extend(khs);

    let s3_hs = spawn_s3_gateway(&cfg, roles, 0, kv_opt.as_ref(), obj_opt, &stop)
      .expect("spawn_s3_gateway must accept S3ModuleCfg.listen when node.s3_listen is None");
    assert_eq!(s3_hs.len(), 1);
    hs.extend(s3_hs);

    let status_line = spawn_blocking(move || {
      let mut stream = TcpStream::connect_timeout(&s3_addr, Duration::from_secs(2))
        .expect("connect to S3ModuleCfg.listen");
      stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout");
      stream
        .write_all(
          b"GET / HTTP/1.1\r\nHost: missingbucket.s3.example.test\r\nConnection: close\r\n\r\n",
        )
        .expect("write HTTP request");
      let mut buf = [0_u8; 256];
      let n = stream.read(&mut buf).expect("read HTTP response");
      String::from_utf8_lossy(&buf[..n]).into_owned()
    })
    .await
    .expect("join blocking http");
    assert!(
      status_line.starts_with("HTTP/1.1 "),
      "expected real S3 HTTP/1.1 response, got: {status_line:?}"
    );

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });

  let _ = fs::remove_dir_all(&dir);
}

//! Regression tests for `GV1_23`:
//! - `S3BucketAdapter` lives in `anydb_spi_obj` and registers under `role-kv` or `role-s3` without pulling `anydb_obj_s3` into `role-kv`.
//! - `ServiceEngineHub` and `NodeEngineHub` share the single service chain definition.
//! - Pure `role-kv` storage nodes recover and retire interrupted S3 buckets independently on shard takeover without `role-s3` or `role-sql`.

#![recursion_limit = "256"]

#[cfg(any(feature = "role-kv", feature = "role-s3"))]
#[test]
fn gv1_23_node_and_service_hubs_register_s3_under_kv_or_s3_roles() {
  use anydb_obj_s3::{S3BucketAdapter as ObjS3BucketAdapter, key::cleanup_bucket_key};
  use anydb_spi_obj::{S3BucketAdapter as SpiS3BucketAdapter, s3_cleanup_bucket_key};
  use anydb_spi_tenant::{EngineAdapterSpi, TenantErr};
  use anydb_spi_type::{EngineId, ResourceId};
  use anydb_srv::{server::engine_hub::node_engine_hub, service::service_engine_hub};

  let svc_hub = service_engine_hub();
  let node_hub = node_engine_hub();
  assert!(svc_hub.is_registered(EngineId::S3));
  assert!(node_hub.is_registered(EngineId::S3));
  assert!(!svc_hub.is_registered(EngineId::PG));
  assert_eq!(
    svc_hub.credential_mode(EngineId::PG),
    Err(TenantErr::EngineNotRegistered)
  );
  assert_eq!(
    node_hub.is_registered(EngineId::PG),
    cfg!(feature = "role-sql")
  );
  assert_eq!(
    svc_hub.validate_resource_name(EngineId::S3, "gv1-23-bucket"),
    Ok(())
  );
  assert_eq!(
    node_hub.validate_resource_name(EngineId::S3, "gv1-23-bucket"),
    Ok(())
  );

  let rid = ResourceId::new(4242).expect("resource id");
  assert_eq!(
    SpiS3BucketAdapter::retirement_key(rid),
    Some(s3_cleanup_bucket_key(rid.get()))
  );
  assert_eq!(
    ObjS3BucketAdapter::retirement_key(rid),
    Some(cleanup_bucket_key(rid.get()))
  );
}

#[cfg(all(not(feature = "role-kv"), not(feature = "role-s3")))]
#[test]
fn gv1_23_node_hub_omits_s3_when_neither_kv_nor_s3_is_compiled() {
  use anydb_spi_type::EngineId;
  use anydb_srv::server::engine_hub::node_engine_hub;

  let node_hub = node_engine_hub();
  assert!(!node_hub.is_registered(EngineId::S3));
}

#[cfg(feature = "role-kv")]
#[test]
fn gv1_23_role_kv_retires_s3_bucket_via_node_engine_hub_on_mem_kv() {
  use anydb_mock_kv::MemKvStore;
  use anydb_spi_kv::KvStore;
  use anydb_spi_obj::s3_cleanup_bucket_key;
  use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
  use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
  use anydb_srv::server::engine_hub::node_engine_hub;
  use anydb_tenant::{ResourceArgs, TenantPlane};
  use hio::MockRuntime;

  MockRuntime::new()
    .expect("mock runtime")
    .block_on(Box::pin(async {
      let kv = MemKvStore::new();
      let plane = TenantPlane::new(kv.clone()).expect("plane");
      plane.bootstrap_root(EngineMask::ALL).await.expect("root");
      let tenant = plane
        .create_tenant(
          TenantId::ROOT,
          TenantId::ROOT,
          "kv-retire-org",
          Some("kv-retire-org"),
        )
        .await
        .expect("create tenant");
      let tid = TenantId::new(tenant.tenant_id).expect("tid");
      let caller = AuthSession {
        tenant_id: tid,
        principal_id: PrincipalId::new(1).expect("p1"),
        engine_id: EngineId::S3,
        cap_mask: CapMask::ALL,
        trigger_ctx: TriggerCtx::new(0),
        is_system: false,
      };
      let hub = node_engine_hub();
      let bucket = plane
        .provision_resource(
          &hub,
          &ResourceArgs {
            caller: &caller,
            namespace: "default",
            engine_id: EngineId::S3,
            name: "pure-kv-retire-bucket",
            config: b"{}",
            password: None,
          },
        )
        .await
        .expect("provision S3 bucket via role-kv node_engine_hub");
      assert!(
        kv.get(&s3_cleanup_bucket_key(bucket.resource_id), None, None)
          .await
          .expect("check cleanup key before retire")
          .is_none()
      );

      let _ = plane
        .retire_resource(&hub, &caller, bucket.resource_id, false)
        .await
        .expect("retire S3 bucket via role-kv node_engine_hub");
      assert!(
        kv.get(&s3_cleanup_bucket_key(bucket.resource_id), None, None)
          .await
          .expect("check cleanup key after retire")
          .is_some()
      );
      assert!(
        plane
          .pending_retire_resources_of(tid)
          .await
          .expect("pending resources")
          .is_empty()
      );
    }));
}

#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
#[test]
fn gv1_23_pure_storage_takeover_retires_interrupted_s3_bucket() {
  use core::{cell::Cell, time::Duration};
  use std::{
    env, fs,
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
    path::{Path, PathBuf},
    process,
    rc::Rc,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_net::Shutdown;
  use anydb_spi_kv::KvStore;
  use anydb_spi_obj::s3_cleanup_bucket_key;
  use anydb_spi_tenant::{
    AuthSession, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub,
    ProvisionReq, ProvisionRes, RetireReq, TenantResult, TriggerCtx,
  };
  use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
  use anydb_srv::{
    config::{self, DaemonCfg, FileCfg},
    role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
    server::{
      ListenerHandle,
      bootstrap::await_listener_li,
      kv_adapter::NodeKvBackend,
      node::{WitnessBootOpts, boot_node_obj, boot_node_witness_with_relay_and_cluster_identity},
      node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
      node_topo::NodeShardCtrlCmd,
    },
  };
  use anydb_tenant::{ResourceArgs, TenantPlane};
  use clap_args::clap::Command;
  use hio::{Runtime, spawn_local, time::sleep};
  use hio_chan::mpmc;
  use hio_sync::Notify;

  #[derive(Clone)]
  struct HangingS3Adapter {
    entered: Rc<Cell<bool>>,
    wake: Rc<Notify>,
  }

  impl EngineAdapterSpi for HangingS3Adapter {
    const ENGINE_ID: EngineId = EngineId::S3;
    const ENGINE_NAME: &'static str = "s3";

    fn credential_mode() -> CredentialMode {
      CredentialMode::Optional
    }

    fn validate_resource_name(_name: &str) -> TenantResult<()> {
      Ok(())
    }

    fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
      Ok(bytes.to_vec())
    }

    fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
      Ok(CredentialPayload::new(kind, bytes.to_vec()))
    }

    async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
      self.entered.set(true);
      self.wake.notified().await;
      Ok(ProvisionRes {
        resource_id: req.resource_id,
        incarnation: req.incarnation,
      })
    }

    async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
      Ok(())
    }
  }

  fn free_tcp_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
    listener.local_addr().expect("tcp addr")
  }

  fn free_peer_block() -> SocketAddr {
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

  fn unique_dir(tag: &str) -> PathBuf {
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let dir = env::temp_dir().join(format!("anydb-gv1-23-{tag}-{}-{nonce}", process::id()));
    fs::create_dir(&dir).expect("create temp dir");
    dir
  }

  fn storage_cfg(dir: &Path, peer_base: SocketAddr, node_id: u32) -> DaemonCfg {
    let matches = config::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(["anydbd"])
      .expect("default matches");
    let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
    cfg.conf_dir = dir.to_path_buf();
    cfg.engine.shared.data_dir = Some(dir.to_path_buf());
    cfg.engine.shared.worker_core_cnt = 1;
    cfg.engine.shared.node_id = Some(node_id);
    cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
    cfg.node.peer_listen = Some(peer_base);
    cfg.node.consensus_peer_li = vec![(1, SocketAddr::new(peer_base.ip(), peer_base.port() + 2))];
    cfg.node.cluster_id = Some(1);
    cfg.node.shard_count = Some(2);
    cfg.node.init_shard_li = Some(vec![0, 1]);
    cfg.node.nvme_li = vec![NvmeDeviceCfg {
      path: dir.to_path_buf(),
      ..NvmeDeviceCfg::default()
    }];
    cfg.admin_listen = free_tcp_addr();
    cfg.node.s3_enabled = false;
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
    cfg
  }

  async fn boot_storage_node(
    cfg: &DaemonCfg,
    roles: ResolvedRoles,
  ) -> (Shutdown, KvNodeMesh, NodeKvBackend, Vec<ListenerHandle>) {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, cfg.node.shard_count.unwrap_or(1));
    if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let (obj, mut handle_li) = Box::pin(boot_node_obj(cfg, roles, 0, &stop))
      .await
      .expect("obj");
    let witness = Box::pin(boot_node_witness_with_relay_and_cluster_identity(
      cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(mesh.witness().clone()),
        cluster_identity: None,
      },
      &stop,
    ))
    .await
    .expect("witness");
    handle_li.extend(witness);
    let (kv, kv_li) = Box::pin(boot_node_kv_with_mesh(
      cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj,
        mesh: Some(mesh.clone()),
      },
      &stop,
    ))
    .await
    .expect("kv");
    handle_li.extend(kv_li);
    (stop, mesh, kv.expect("kv store"), handle_li)
  }

  async fn drain_all_shards(mesh: &KvNodeMesh, kv: &NodeKvBackend) {
    for sid in [0_u64, 1_u64] {
      let mut ep = None;
      for i in 0..256_u32 {
        let k = format!("gv1-23-probe-{i}").into_bytes();
        if let Ok(f) = kv.shard_fence(&k)
          && f.shard.0 == sid
        {
          ep = Some(f.epoch.0);
          break;
        }
      }
      let (tx, rx) = mpmc::one_async();
      mesh
        .shard_ctrl_tx()
        .send(NodeShardCtrlCmd::Drain {
          shard_id: sid,
          expected_owner: 1,
          expected_epoch: ep.expect("shard epoch"),
          reply: tx,
        })
        .await
        .expect("send drain");
      rx.recv().await.expect("recv drain").expect("drain shard");
    }
  }

  async fn stage_interrupted_s3_bucket(
    plane: &Rc<TenantPlane<NodeKvBackend>>,
    tid: TenantId,
  ) -> u64 {
    let caller = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(1).expect("p1"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let entered = Rc::new(Cell::new(false));
    let wake = Rc::new(Notify::new());
    let hang_hub = EngineHub::new(HangingS3Adapter {
      entered: Rc::clone(&entered),
      wake: Rc::clone(&wake),
    });
    let plane_task = Rc::clone(plane);
    let task = spawn_local(Box::pin(async move {
      let _ = Box::pin(plane_task.provision_resource(
        &hang_hub,
        &ResourceArgs {
          caller: &caller,
          engine_id: EngineId::S3,
          namespace: "default",
          name: "interrupted-bucket",
          config: b"{}",
          password: None,
        },
      ))
      .await;
    }));
    while !entered.get() {
      sleep(Duration::from_millis(5)).await;
    }
    let pending = Box::pin(plane.pending_retire_resources_of(tid))
      .await
      .expect("pending resource");
    assert_eq!(pending.len(), 1);
    let bucket_id = pending[0].resource_id;
    // A dropped join handle only detaches the task, so waking the adapter
    // would let it publish the resource as ACTIVE instead of leaving it
    // interrupted. Abort cancels the pending provisioning future.
    task.abort();
    bucket_id
  }

  async fn run_phase1(cfg1: &DaemonCfg, roles1: ResolvedRoles) -> (TenantId, u64) {
    let (stop, mesh, kv, handle_li) = Box::pin(boot_storage_node(cfg1, roles1)).await;
    let plane = Rc::new(TenantPlane::new(kv.clone()).expect("plane1"));
    Box::pin(plane.bootstrap_root(EngineMask::ALL))
      .await
      .expect("bootstrap root");

    let mut tid = None;
    for i in 0..64_u32 {
      let meta = Box::pin(plane.create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        &format!("gv1-23-shard1-{i}"),
        None,
      ))
      .await
      .expect("create tenant");
      let cand = TenantId::new(meta.tenant_id).expect("tid");
      let mut key = Vec::with_capacity(10);
      key.push(b's');
      key.push(8);
      key.extend_from_slice(&cand.get().to_be_bytes());
      if kv.shard_fence(&key).expect("fence").shard.0 == 1 {
        tid = Some(cand);
        break;
      }
    }
    let tid = tid.expect("tenant mapped to shard 1");
    let bucket_id = Box::pin(stage_interrupted_s3_bucket(&plane, tid)).await;
    Box::pin(drain_all_shards(&mesh, &kv)).await;
    drop(plane);
    stop.trigger();
    Box::pin(await_listener_li(&stop, handle_li))
      .await
      .expect("stop node1");
    drop((mesh, kv));
    (tid, bucket_id)
  }

  async fn run_phase2(
    cfg2: &DaemonCfg,
    roles2: ResolvedRoles,
    target_tid: TenantId,
    staged_bucket_id: u64,
  ) {
    let (stop, mesh, kv, handle_li) = Box::pin(boot_storage_node(cfg2, roles2)).await;
    let plane = TenantPlane::new(kv.clone()).expect("plane2");
    assert_eq!(mesh.lookup_shard_owner(1).await, None);
    let (tx, rx) = mpmc::one_async();
    mesh
      .shard_ctrl_tx()
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 1,
        reply: tx,
      })
      .await
      .expect("send acquire");
    rx.recv()
      .await
      .expect("recv acquire")
      .expect("acquire shard 1");

    let mut converged = false;
    for _ in 0..80 {
      if Box::pin(plane.pending_retire_resources_of(target_tid))
        .await
        .is_ok_and(|pending| pending.is_empty())
      {
        converged = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(
      converged,
      "role-kv takeover must retire interrupted S3 bucket even without role-s3 or role-sql"
    );
    assert!(
      Box::pin(kv.get(&s3_cleanup_bucket_key(staged_bucket_id), None, None))
        .await
        .expect("read cleanup key")
        .is_some()
    );

    stop.trigger();
    Box::pin(await_listener_li(&stop, handle_li))
      .await
      .expect("stop node2");
    drop((mesh, kv));
  }

  let dir = unique_dir("storage-retire");
  let peer_base = free_peer_block();
  let cfg1 = storage_cfg(&dir, peer_base, 1);
  let roles1 = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[]).expect("roles1");
  let rt = Runtime::new().expect("storage runtime");

  let (target_tid, staged_bucket_id) = rt.block_on(Box::pin(run_phase1(&cfg1, roles1)));

  let mut cfg2 = storage_cfg(&dir, free_peer_block(), 1);
  cfg2.node.init_shard_li = Some(vec![0]);
  let roles2 = validate_node_roles(&cfg2, CompiledRoleMask::current(), &[]).expect("roles2");

  rt.block_on(Box::pin(run_phase2(
    &cfg2,
    roles2,
    target_tid,
    staged_bucket_id,
  )));

  let _ = fs::remove_dir_all(&dir);
}

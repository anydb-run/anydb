use core::{error::Error, pin::pin, time::Duration};
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  thread::Builder as ThreadBuilder,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cron_sched::KvCronStore;
use anydb_kv_shard::lease_rpc::{
  LeaseBeginHandoffReq, LeasePublishReq, LeaseRevokeReq, LeaseRpcResp, LeaseViewReq,
  M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_REVOKE, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_spi_cron::{CronAction, CronJobMeta, CronRunStatus, CronStore};
use anydb_spi_type::{EngineMask, JobId, TenantId};
use anydb_srv::{
  config::build_cfg_from_dir_with_mask,
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, validate_dir_services, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv, boot_node_kv_with_mesh},
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
    run_generic_topology_until_unpinned,
  },
};
use anydb_tenant::TenantPlane;
use anydb_worker_trigger::{KvTriggerOutbox, TriggerOutbox};
use hio::{Either, PlatDriver, Runtime, current_net_core, select, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

use super::support::{
  TestResult, empty_matches, free_peer_block, free_tcp_port, full_mask, peer_offset,
  spawn_kv_storage_node, unique_dir, write_nt,
};

async fn view_lease(
  rpc: &RpcClient<PlatDriver>,
  shard: u64,
) -> Result<Option<WireLeaseView>, Box<dyn Error>> {
  match rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq { shard, sync: true },
      CallOpts::default().with_timeout(Duration::from_secs(3)),
    )
    .await?
  {
    LeaseRpcResp::View(v) => Ok(v),
    other => Err(format!("unexpected lease view response: {other:?}").into()),
  }
}

fn is_transient_lock_err(msg: &str) -> bool {
  msg.contains("key locked") || msg.contains("transaction conflict")
}

#[test]
fn sy1_42_cron_nt_lease_ttl_ms_and_heartbeat_ms_affect_runtime() -> TestResult {
  // Part A: cron.nt tick_ms + max_concurrent wiring.
  let kv_dir = unique_dir("cron-kv")?;
  let (kv_peer, _admin, kv_stop, kv_h) = spawn_kv_storage_node(&kv_dir, 41, Some(400), Some(40))?;
  let seed_dir = unique_dir("cron-seed")?;
  let mut seed_cfg =
    build_cfg_from_dir_with_mask(&empty_matches()?, &kv_dir, CompiledRoleMask::current())?;
  seed_cfg.conf_dir = seed_dir.clone();
  seed_cfg.engine.shared.data_dir = None;
  seed_cfg.node.peer_listen = None;
  seed_cfg.node.enabled_role_li = vec![NodeRole::Cron];
  seed_cfg.node.kv_peer_li = vec![kv_peer];
  let seed_roles = validate_node_roles(&seed_cfg, CompiledRoleMask::current(), &[])?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mut boot_res = boot_node_kv(&seed_cfg, seed_roles, 42, 0, None, &stop).await;
    for _ in 0..40 {
      if boot_res.is_ok() {
        break;
      }
      sleep(Duration::from_millis(25)).await;
      boot_res = boot_node_kv(&seed_cfg, seed_roles, 42, 0, None, &stop).await;
    }
    let (kv_opt, kv_hs) = boot_res?;
    let kv = kv_opt.ok_or("missing seed kv")?;
    let plane = TenantPlane::new(kv.clone()).map_err(|e| format!("{e:?}"))?;
    let _ = plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .map_err(|e| format!("{e:?}"))?;
    let cron_store = KvCronStore::new(kv);
    let now_sec = i64::try_from(
      SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs()),
    )?;
    for idx in 1..=5_u64 {
      let jid = JobId::new(idx).ok_or("valid job id")?;
      cron_store
        .upsert_job(CronJobMeta {
          job_id: jid,
          tenant_id: TenantId::ROOT,
          username: Box::from(""),
          name: Box::from(format!("sy1-42-job-{idx}")),
          expr: Box::from("* * * * *"),
          tz_offset_sec: 0,
          action: CronAction::WorkerFn {
            target: Box::from("ops/__scheduled"),
            payload: format!("payload-{idx}").into_bytes(),
          },
          enabled: true,
          next_fire_sec: now_sec.saturating_sub(60),
        })
        .await?;
    }
    stop.trigger();
    for h in kv_hs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;

  let cron_dir1 = unique_dir("cron-slow")?;
  let c1_port = free_tcp_port()?;
  write_nt(
    &cron_dir1,
    "node.nt",
    &format!(
      "node_id: 43\n\
       worker_core_cnt: 1\n\
       kv_enabled: false\n\
       consensus_enabled: false\n\
       admin_listen: 127.0.0.1:{c1_port}\n\
       kv_peer_li:\n  - {kv_peer}\n",
    ),
  )?;
  write_nt(&cron_dir1, "cron.nt", "tick_ms: 5000\nmax_concurrent: 2\n")?;
  let cron_cfg1 =
    build_cfg_from_dir_with_mask(&empty_matches()?, &cron_dir1, CompiledRoleMask::current())?;
  let (c1_stop, c1_rx) = mpmc::null_async();
  let c1_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cron_cfg1, c1_rx))?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (kv_opt, kv_hs) = boot_node_kv(&seed_cfg, seed_roles, 44, 0, None, &stop).await?;
    let kv = kv_opt.ok_or("missing check kv")?;
    let outbox = KvTriggerOutbox::new(kv.clone());
    let cron_store = KvCronStore::new(kv);
    let mut fired_two = false;
    for _ in 0..60 {
      outbox.refresh_tenants();
      match outbox.poll_ready(u64::MAX, 16).await {
        Ok(items) if items.len() == 2 => {
          fired_two = true;
          break;
        }
        Ok(_) => {}
        Err(e) if is_transient_lock_err(&e.to_string()) => {}
        Err(e) => return Err(e.into()),
      }
      sleep(Duration::from_millis(30)).await;
    }
    assert!(
      fired_two,
      "max_concurrent=2 did not enqueue exact batch of 2 jobs"
    );
    sleep(Duration::from_millis(300)).await;
    let items_after = {
      let mut out = Vec::new();
      let mut done = false;
      for attempt in 0..20 {
        outbox.refresh_tenants();
        match outbox.poll_ready(u64::MAX, 16).await {
          Ok(v) => {
            out = v;
            done = true;
            break;
          }
          Err(e) if is_transient_lock_err(&e.to_string()) && attempt + 1 < 20 => {
            sleep(Duration::from_millis(20)).await;
          }
          Err(e) => return Err(e.into()),
        }
      }
      assert!(done, "poll_ready timed out under transient lock contention");
      out
    };
    assert_eq!(
      items_after.len(),
      2,
      "tick_ms=5000 fired extra jobs within 300ms: count={}",
      items_after.len()
    );
    let mut succeeded_cnt = 0_usize;
    for id in 1..=5_u64 {
      let jid = JobId::new(id).ok_or("valid job id")?;
      let mut runs = Vec::new();
      let mut got = false;
      for attempt in 0..20 {
        match cron_store.list_run(TenantId::ROOT, jid, None, 4).await {
          Ok(v) => {
            runs = v;
            got = true;
            break;
          }
          Err(e) if is_transient_lock_err(&e.to_string()) && attempt + 1 < 20 => {
            sleep(Duration::from_millis(20)).await;
          }
          Err(e) => return Err(e.into()),
        }
      }
      assert!(got, "list_run timed out under transient lock contention");
      if runs.iter().any(|r| r.status == CronRunStatus::Succeeded) {
        succeeded_cnt += 1;
      }
    }
    assert_eq!(
      succeeded_cnt, 2,
      "got {succeeded_cnt} succeeded cron jobs instead of 2"
    );
    stop.trigger();
    for h in kv_hs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  drop(c1_stop);
  let _ = c1_h.join();

  // Fast cron tick (40ms, max_concurrent=5) drains the remaining 3 due jobs promptly.
  let cron_dir2 = unique_dir("cron-fast")?;
  let c2_port = free_tcp_port()?;
  write_nt(
    &cron_dir2,
    "node.nt",
    &format!(
      "node_id: 45\n\
       worker_core_cnt: 1\n\
       kv_enabled: false\n\
       consensus_enabled: false\n\
       admin_listen: 127.0.0.1:{c2_port}\n\
       kv_peer_li:\n  - {kv_peer}\n",
    ),
  )?;
  write_nt(&cron_dir2, "cron.nt", "tick_ms: 40\nmax_concurrent: 5\n")?;
  let cron_cfg2 =
    build_cfg_from_dir_with_mask(&empty_matches()?, &cron_dir2, CompiledRoleMask::current())?;
  let (c2_stop, c2_rx) = mpmc::null_async();
  let c2_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cron_cfg2, c2_rx))?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (kv_opt, kv_hs) = boot_node_kv(&seed_cfg, seed_roles, 46, 0, None, &stop).await?;
    let kv = kv_opt.ok_or("missing check kv 2")?;
    let outbox = KvTriggerOutbox::new(kv);
    let mut all_five = false;
    for _ in 0..60 {
      outbox.refresh_tenants();
      match outbox.poll_ready(u64::MAX, 16).await {
        Ok(items) if items.len() == 5 => {
          all_five = true;
          break;
        }
        Ok(_) => {}
        Err(e) if is_transient_lock_err(&e.to_string()) => {}
        Err(e) => return Err(e.into()),
      }
      sleep(Duration::from_millis(30)).await;
    }
    assert!(
      all_five,
      "cron.nt tick_ms=40/max_concurrent=5 did not fire remaining 3 due jobs"
    );
    stop.trigger();
    for h in kv_hs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  drop(c2_stop);
  let _ = c2_h.join();
  drop(kv_stop);
  let _ = kv_h.join();

  // Part B: Verify lease_ttl_ms and heartbeat_ms directly control Witness lease TTL and fast renewal.
  let l_dir = unique_dir("lease-hb")?;
  let l_data = l_dir.join("data");
  fs::create_dir_all(&l_data)?;
  let l_peer = free_peer_block()?;
  let l_data_disp = l_data.display();
  write_nt(
    &l_dir,
    "node.nt",
    &format!(
      "node_id: 51\n\
       worker_core_cnt: 1\n\
       data_dir: {l_data_disp}\n\
       peer_listen: {l_peer}\n\
       consensus:\n  cluster_id: 1\n  shard_count: 2\n  lease_ttl_ms: 900\n  heartbeat_ms: 35\n",
    ),
  )?;
  write_nt(&l_dir, "obj.nt", "enabled: true\n")?;
  let l_cfg = build_cfg_from_dir_with_mask(&empty_matches()?, &l_dir, CompiledRoleMask::current())?;
  let l_roles = validate_node_roles(&l_cfg, CompiledRoleMask::current(), &[])?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 1);
    if let Some(dir) = l_cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let (obj_opt, mut hs) = boot_node_obj(&l_cfg, l_roles, 0, &stop).await?;
    if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
      &l_cfg,
      l_roles,
      WitnessBootOpts {
        node_id: 51,
        core_idx: 0,
        relay: Some(mesh.witness().clone()),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    {
      hs.push(wh);
    }
    let (kv_opt, khs) = boot_node_kv_with_mesh(
      &l_cfg,
      l_roles,
      NodeKvBootOpts {
        node_id: 51,
        core_idx: 0,
        obj: obj_opt,
        mesh: Some(mesh),
      },
      &stop,
    )
    .await?;
    hs.extend(khs);
    let _kv = kv_opt.ok_or("missing kv with short lease_ttl_ms")?;

    let view_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 52)),
    )?;
    let w_rpc = RpcClient::new(view_ep.connect(peer_offset(l_peer, 2)).await?);
    let lv = view_lease(&w_rpc, 0)
      .await?
      .ok_or("missing witness shard 0 lease")?;
    assert_eq!(
      lv.ttl_ms, 900,
      "lease_ttl_ms=900 was not applied (got ttl_ms={})",
      lv.ttl_ms
    );
    // Poll within 3.0s (still well under the 5s default 15_000/3 step) past one 300ms renewal step
    // so fsync jitter under parallel test load never causes a false negative.
    let mut renewed = lv;
    for _ in 0..75 {
      sleep(Duration::from_millis(40)).await;
      renewed = view_lease(&w_rpc, 0)
        .await?
        .ok_or("missing renewed shard 0 lease")?;
      if renewed.seq > lv.seq {
        break;
      }
    }
    assert!(
      renewed.seq > lv.seq,
      "short lease_ttl_ms=900 renewal did not advance seq (before={}, after={})",
      lv.seq,
      renewed.seq
    );
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;

  let _ = fs::remove_dir_all(&kv_dir);
  let _ = fs::remove_dir_all(&seed_dir);
  let _ = fs::remove_dir_all(&cron_dir1);
  let _ = fs::remove_dir_all(&cron_dir2);
  let _ = fs::remove_dir_all(&l_dir);
  Ok(())
}

#[test]
fn sy1_42_dir_services_rejects_every_unsupported_or_invalid_field() -> TestResult {
  let cases: [(&str, &str, &str); 17] = [
    ("obj.nt", "pool_li:\n  - name: p\n    ec: 1+2\n", "pool_li"),
    (
      "s3.nt",
      "listen: 127.0.0.1:19001\ntls_listen: 127.0.0.1:19443\n",
      "tls_listen",
    ),
    (
      "s3.nt",
      "listen: 127.0.0.1:19001\ntls:\n  mode: allow\n",
      "tls override",
    ),
    (
      "s3.nt",
      "listen: 127.0.0.1:19001\nregion: us-east-1\n",
      "region",
    ),
    (
      "s3.nt",
      "listen: 127.0.0.1:19001\ninline_max_byte: 4096\n",
      "inline_max_byte",
    ),
    (
      "s3.nt",
      "listen: 127.0.0.1:19001\npack_volume_byte: 65536\n",
      "pack_volume_byte",
    ),
    (
      "s3.nt",
      "listen: 127.0.0.1:19001\nstorage_class_li:\n  - name: hot\n",
      "storage_class_li",
    ),
    (
      "s3.nt",
      "listen: 127.0.0.1:19001\nvirtual_host_domain_li:\n  - a.test\n  - b.test\n",
      "virtual_host_domain_li",
    ),
    ("worker.nt", "max_workers: 0\n", "worker.nt"),
    (
      "node.nt",
      "node_id: 1\nconsensus:\n  election_timeout_ms: 500\n",
      "election_timeout_ms",
    ),
    (
      "node.nt",
      "node_id: 1\nconsensus:\n  lease_ttl_ms: 0\n",
      "lease_ttl_ms",
    ),
    (
      "node.nt",
      "node_id: 1\nconsensus:\n  heartbeat_ms: 0\n",
      "heartbeat_ms",
    ),
    (
      "node.nt",
      "node_id: 1\nconsensus:\n  witness_li:\n    - 127.0.0.1:19000\n",
      "witness_li",
    ),
    (
      "node.nt",
      "node_id: 1\npeer_endpoint_li: 127.0.0.1:19001\nconsensus:\n  seed_li:\n    - 127.0.0.1:19002\n",
      "seed_li",
    ),
    (
      "node.nt",
      "node_id: 1\nconsensus:\n  consensus_peer_li:\n    - 1@127.0.0.1:19001\n  witness_li:\n    - 2@127.0.0.1:19002\n",
      "witness_li",
    ),
    (
      "compact.nt",
      "poll_ms: 100\nheartbeat_ms: 200\nlease_timeout_ms: 200\n",
      "lease_timeout_ms",
    ),
    ("cron.nt", "tick_ms: 0\n", "tick_ms"),
  ];

  let mut rejected_cnt = 0_usize;
  for (idx, (file, body, needle)) in cases.iter().enumerate() {
    let dir = unique_dir(&format!("reject-{idx}"))?;
    if *file != "node.nt" {
      write_nt(&dir, "node.nt", "node_id: 1\n")?;
    }
    write_nt(&dir, file, body)?;
    let built = build_cfg_from_dir_with_mask(&empty_matches()?, &dir, full_mask());
    // Service-level fields pass schema assembly and are rejected by validate_dir_services.
    let checked = match built {
      Ok(cfg) => validate_dir_services(&cfg),
      Err(err) => {
        let _ = fs::remove_dir_all(&dir);
        assert_ne!(
          idx, 0,
          "case 0 ({file}) must build before validate_dir_services rejects it: {err}"
        );
        Err(err)
      }
    };
    let _ = fs::remove_dir_all(&dir);
    match checked {
      Err(SrvError::Invalid(msg)) => {
        assert!(
          msg.contains(needle),
          "case {idx} ({file}) rejected with `{msg}`, missing `{needle}`"
        );
        rejected_cnt += 1;
      }
      other => panic!("case {idx} ({file}) must return Error::Invalid, got {other:?}"),
    }
  }
  assert_eq!(rejected_cnt, cases.len());
  Ok(())
}

async fn reserve_second_shard(
  rpc: &RpcClient<PlatDriver>,
) -> Result<LeaseRevokeReq, Box<dyn Error>> {
  let opts = || CallOpts::default().with_timeout(Duration::from_secs(3));
  let (shard, owner) = (1, 51);
  let reserve: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_BEGIN_HANDOFF,
      &LeaseBeginHandoffReq { shard, owner },
      opts(),
    )
    .await?;
  let LeaseRpcResp::Grant { epoch, .. } = reserve else {
    return Err(format!("reserve second shard: {reserve:?}").into());
  };
  let published: LeaseRpcResp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_PUBLISH,
      &LeasePublishReq {
        shard,
        owner,
        epoch,
        ttl_ms: 30_000,
      },
      opts(),
    )
    .await?;
  let LeaseRpcResp::Grant { seq, .. } = published else {
    return Err(format!("publish second shard: {published:?}").into());
  };
  Ok(LeaseRevokeReq {
    shard,
    owner,
    epoch,
    seq,
  })
}

#[test]
fn startup_renews_first_grant_while_next_shard_is_held() -> TestResult {
  let dir = unique_dir("startup-renew")?;
  let data = dir.join("data");
  fs::create_dir_all(&data)?;
  let peer = free_peer_block()?;
  write_nt(
    &dir,
    "node.nt",
    &format!(
      "node_id: 51\nworker_core_cnt: 1\ndata_dir: {}\npeer_listen: {peer}\nconsensus:\n  cluster_id: 1\n  lease_ttl_ms: 900\n  heartbeat_ms: 35\n",
      data.display()
    ),
  )?;
  write_nt(&dir, "obj.nt", "enabled: true\n")?;
  let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, &dir, CompiledRoleMask::current())?;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 1);
    if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let (obj, mut handles) = boot_node_obj(&cfg, roles, 0, &stop).await?;
    handles.push(
      boot_node_witness_with_relay_and_cluster_identity(
        &cfg,
        roles,
        WitnessBootOpts {
          node_id: 51,
          core_idx: 0,
          relay: Some(mesh.witness().clone()),
          cluster_identity: None,
        },
        &stop,
      )
      .await?
      .ok_or("missing local witness")?,
    );
    let endpoint = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 52)),
    )?;
    let rpc = RpcClient::new(endpoint.connect(peer_offset(peer, 2)).await?);
    // An unexpired same-owner grant forces the second acquire into bounded backoff.
    // Release it only after the witness observes renewal of the first grant.
    let held = reserve_second_shard(&rpc).await?;
    let mut boot = pin!(boot_node_kv_with_mesh(
      &cfg,
      roles,
      NodeKvBootOpts {
        node_id: 51,
        core_idx: 0,
        obj,
        mesh: Some(mesh)
      },
      &stop,
    ));
    let observe = async {
      for _ in 0..75 {
        sleep(Duration::from_millis(40)).await;
        if let Some(view) = view_lease(&rpc, 0).await?
          && view.seq > 1
        {
          return Ok::<_, Box<dyn Error>>(view);
        }
      }
      Err("first grant was not renewed during blocked startup".into())
    };
    let first = match select(boot.as_mut(), observe).await {
      Either::Left(result) => {
        let _ = result?;
        return Err("boot bypassed the active lease on shard 1".into());
      }
      Either::Right(result) => result?,
    };
    assert_eq!(first.owner, Some(51));
    assert_eq!(first.ttl_ms, 900);
    let revoked: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_REVOKE,
        &held,
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await?;
    assert_eq!(revoked, LeaseRpcResp::Unit);
    let (kv, kv_handles) = boot.await?;
    handles.extend(kv_handles);
    let _kv = kv.ok_or("missing KV after releasing shard 1")?;
    let next = view_lease(&rpc, 0).await?.ok_or("missing first grant")?;
    assert_eq!((next.owner, next.epoch), (first.owner, first.epoch));
    assert!(next.seq >= first.seq);
    let second = view_lease(&rpc, 1).await?.ok_or("missing second grant")?;
    assert_eq!(second.owner, Some(51));
    assert!(second.epoch > held.epoch);
    assert_eq!(view_lease(&rpc, 63).await?.and_then(|v| v.owner), Some(51));
    stop.trigger();
    for handle in handles {
      let _ = handle.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  fs::remove_dir_all(dir)?;
  Ok(())
}

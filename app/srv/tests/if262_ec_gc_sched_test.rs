//! Integration tests for IF262 single-owner bounded EC GC production scheduling.

#![cfg(feature = "role-obj")]

#[path = "support/socket_dir.rs"]
mod socket_dir;

use core::{
  cell::Cell,
  error::Error,
  future::ready,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};
use std::{
  fs,
  net::UdpSocket,
  path::Path,
  rc::Rc,
  sync::{Arc, Mutex},
};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, GcPassBudget, PoolCfg, PoolCluster,
  single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamPutInit,
};
use anydb_spi_type::{EngineId, Epoch, PoolId, SetId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, validate_node_roles},
  server::{
    ListenerHandle,
    node::boot_node_obj,
    node_obj::{EcGcObs, ObjGcLoopCfg, spawn_ec_gc_loop_with_cfg},
    obj_adapter::NodeObjStore,
  },
};
use clap_args::clap::Command;
use hio::{Runtime, rt::run_each_unpinned_with};
use hio_chan::mpmc;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type SchedCluster = PoolCluster<SchedDrive, MemObjStore>;

#[derive(Default)]
struct DriveMetrics {
  deletes: Cell<usize>,
  puts: Cell<usize>,
  fail_after_puts: Cell<Option<usize>>,
  force_offline: Cell<bool>,
}

#[derive(Clone)]
struct SchedDrive {
  inner: MemObjStore,
  metrics: Rc<DriveMetrics>,
}

impl SchedDrive {
  fn new(metrics: Rc<DriveMetrics>) -> Self {
    Self {
      inner: MemObjStore::new(),
      metrics,
    }
  }

  fn check_online(&self) -> ObjResult<()> {
    if self.metrics.force_offline.get() {
      Err(ObjErr::Backend(Box::from("injected offline drive")))
    } else {
      Ok(())
    }
  }
}

impl ObjStore for SchedDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.check_online()?;
    let next = self.metrics.puts.get() + 1;
    self.metrics.puts.set(next);
    if self
      .metrics
      .fail_after_puts
      .get()
      .is_some_and(|n| next >= n)
    {
      self.metrics.force_offline.set(true);
      return Err(ObjErr::Backend(Box::from("injected mid-stream failure")));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.check_online()?;
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.check_online()?;
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.check_online()?;
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.check_online()?;
    self.metrics.deletes.set(self.metrics.deletes.get() + 1);
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.check_online()?;
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.check_online()?;
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn key(raw: &str) -> TestResult<ObjKey> {
  let parsed = ObjKey::parse(raw).map_err(|err| format!("invalid test key `{raw}`: {err}"))?;
  Ok(parsed)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn make_cluster_drives(metrics: &Rc<DriveMetrics>) -> (Vec<SchedDrive>, PoolCfg<SchedDrive>) {
  let drives: Vec<_> = (0..6)
    .map(|_| SchedDrive::new(Rc::clone(metrics)))
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("sched-d{i}"), d.clone()))
    .collect();
  let mut profile = single_drive_profile(4 * 4096);
  profile.data_cnt = 4;
  profile.parity_cnt = 2;
  let pool_cfg = PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  (drives, pool_cfg)
}

async fn open_sched_cluster(
  meta: &MemObjStore,
  pool_cfg: PoolCfg<SchedDrive>,
  existing: bool,
  gc_grace: Duration,
) -> TestResult<SchedCluster> {
  let cfg = ClusterCfg {
    gc_grace,
    ..ClusterCfg::default()
  };
  if existing {
    let cluster = PoolCluster::open_existing(meta.clone(), cfg, vec![pool_cfg])
      .await
      .map_err(|err| format!("open existing sched pool: {err}"))?;
    Ok(cluster)
  } else {
    let cluster = PoolCluster::open(meta.clone(), cfg, vec![pool_cfg])
      .await
      .map_err(|err| format!("open sched pool: {err}"))?;
    Ok(cluster)
  }
}

async fn join_gc(h: ListenerHandle) -> TestResult {
  h.await
    .map_err(|err| format!("gc loop join failed: {err}"))??;
  Ok(())
}

async fn gc_intent_cnt(meta: &MemObjStore) -> TestResult<usize> {
  let page = meta
    .list_page(&ListPageReq::prefix("sys/pool/gc/", 128))
    .await
    .map_err(|err| format!("list gc intents: {err}"))?;
  Ok(page.item_li.len())
}

async fn count_drive_shards(drive: &MemObjStore, frag: &str) -> TestResult<usize> {
  let mut cursor = None;
  let mut total = 0_usize;
  loop {
    let page = drive
      .list_page(&ListPageReq {
        prefix: String::new().into(),
        start_after: cursor,
        limit: 256,
      })
      .await
      .map_err(|err| format!("list shards: {err}"))?;
    total += page
      .item_li
      .iter()
      .filter(|m| m.key.as_str().contains(frag))
      .count();
    if !page.truncated || page.next_cursor.is_none() {
      return Ok(total);
    }
    cursor = page.next_cursor;
  }
}

async fn assert_all_drive_shards(drives: &[SchedDrive], frag: &str, want: usize) -> TestResult {
  for (idx, d) in drives.iter().enumerate() {
    let got = count_drive_shards(&d.inner, frag).await?;
    assert_eq!(got, want, "drive {idx} shard count mismatch for `{frag}`");
  }
  Ok(())
}

async fn put_two_chunk_stream(cluster: &SchedCluster, k: &ObjKey, fill: u8) -> TestResult {
  let mut init = StreamPutInit::new(k.clone(), raw_absent());
  init.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
  let mut left = 2_usize;
  cluster
    .put_stream(init, || {
      ready(Ok((left > 0).then(|| {
        left -= 1;
        vec![fill; DEFAULT_HOT_CHUNK_BYTE]
      })))
    })
    .await?;
  Ok(())
}

fn fast_gc_cfg(obs: EcGcObs, budget: GcPassBudget) -> ObjGcLoopCfg {
  ObjGcLoopCfg {
    initial_delay: Duration::ZERO,
    idle_interval: Duration::from_millis(5),
    active_pause: Duration::from_millis(1),
    retry_backoff: Duration::from_millis(5),
    max_backoff: Duration::from_millis(20),
    budget,
    obs: Some(obs),
  }
}

fn node_ec_cfg(dir: &Path, peer: Option<SocketAddr>, cores: usize) -> TestResult<DaemonCfg> {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .map_err(|err| format!("default cli matches: {err}"))?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())
    .map_err(|err| format!("default daemon cfg: {err}"))?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = cores;
  cfg.engine.shared.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.peer_listen = peer;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let mut nvme_li = Vec::with_capacity(2);
  for name in ["d0", "d1"] {
    let path = dir.join(name);
    fs::create_dir_all(&path).map_err(|err| format!("create drive dir: {err}"))?;
    nvme_li.push(NvmeDeviceCfg {
      path,
      io_budget_cost: 2048,
      ec_k: 1,
      ec_m: 1,
    });
  }
  cfg.node.nvme_li = nvme_li;
  Ok(cfg)
}

fn reserve_two_udp_ports() -> TestResult<(SocketAddr, [UdpSocket; 2])> {
  for _ in 0..32 {
    let Ok(s0) = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)) else {
      continue;
    };
    let port = s0
      .local_addr()
      .map_err(|err| format!("reserved udp local addr: {err}"))?
      .port();
    if port < 2 || port == u16::MAX {
      continue;
    }
    let s1_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port + 1);
    if let Ok(s1) = UdpSocket::bind(s1_addr) {
      return Ok((
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port),
        [s0, s1],
      ));
    }
  }
  Err("failed to reserve 2 consecutive UDP ports".into())
}

#[test]
fn if262_sched_zero_orphans_no_deletes_and_clean_shutdown() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let metrics = Rc::new(DriveMetrics::default());
    let (drives, pool_cfg) = make_cluster_drives(&metrics);
    let cluster = open_sched_cluster(&meta, pool_cfg, false, Duration::ZERO).await?;

    let live_small = key("if262-sched/live-small")?;
    let live_stream = key("if262-sched/live-stream")?;
    let small_data = vec![0x3C_u8; 16 * 1024];
    cluster
      .put_ec(&live_small, &small_data, raw_absent())
      .await?;
    put_two_chunk_stream(&cluster, &live_stream, 0x4D).await?;

    let obs = EcGcObs::new();
    let stop = Shutdown::new();
    let handle = spawn_ec_gc_loop_with_cfg(
      cluster.clone(),
      &stop,
      fast_gc_cfg(obs.clone(), GcPassBudget::default()),
    )?;

    let snap = obs.wait_passes(3).await;
    assert!(snap.passes >= 3);
    assert_eq!(snap.scanned, 0);
    assert_eq!(snap.reclaimed_intents, 0);
    assert_eq!(snap.deleted_shards, 0);
    assert!(!snap.has_more && !snap.budget_exhausted);
    assert_eq!(metrics.deletes.get(), 0);
    assert_eq!(cluster.get_ec(&live_small).await?, small_data);
    assert_all_drive_shards(&drives, "if262-sched/live-small", 1).await?;
    assert_all_drive_shards(&drives, "if262-sched/live-stream", 2).await?;

    stop.trigger();
    join_gc(handle).await?;
    assert!(obs.snapshot().stopped);
    Ok(())
  }))
}

#[test]
fn if262_sched_bounded_budget_resumes_across_pages_and_reopen() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let metrics = Rc::new(DriveMetrics::default());
    let (drives, pool_cfg) = make_cluster_drives(&metrics);
    let cluster = open_sched_cluster(&meta, pool_cfg.clone(), false, Duration::ZERO).await?;

    let live_key = key("if262-page/live")?;
    let live_data = vec![0x5E_u8; 20 * 1024];
    cluster.put_ec(&live_key, &live_data, raw_absent()).await?;
    for idx in 0..6_u8 {
      let ok_key = key(&format!("if262-page/orphan-{idx}"))?;
      put_two_chunk_stream(&cluster, &ok_key, 0x70 + idx).await?;
      assert!(cluster.delete_ec(&ok_key).await?);
    }
    assert_eq!(gc_intent_cnt(&meta).await?, 6);

    let budget = GcPassBudget {
      max_intents: 2,
      max_deleted_shards: Some(12),
      max_duration: None,
    };
    let obs1 = EcGcObs::new();
    let stop1 = Shutdown::new();
    let h1 = spawn_ec_gc_loop_with_cfg(cluster.clone(), &stop1, fast_gc_cfg(obs1.clone(), budget))?;

    let mid = obs1
      .wait_until(|s| s.passes >= 2 && s.reclaimed_intents >= 1 && s.reclaimed_intents < 6)
      .await;
    assert!(mid.budget_exhausted || mid.cursor_active);
    assert!(mid.deleted_shards <= mid.passes * 12);
    stop1.trigger();
    join_gc(h1).await?;
    assert!(obs1.snapshot().stopped);

    let remaining_after_phase1 = gc_intent_cnt(&meta).await?;
    assert!(
      remaining_after_phase1 > 0 && remaining_after_phase1 < 6,
      "partial bounded run must leave work for reopen: remaining={remaining_after_phase1}"
    );
    assert_eq!(cluster.get_ec(&live_key).await?, live_data);
    drop(cluster);

    let reopened = open_sched_cluster(&meta, pool_cfg, true, Duration::ZERO).await?;
    let obs2 = EcGcObs::new();
    let stop2 = Shutdown::new();
    let h2 =
      spawn_ec_gc_loop_with_cfg(reopened.clone(), &stop2, fast_gc_cfg(obs2.clone(), budget))?;

    let done = obs2
      .wait_until(|s| !s.has_more && !s.cursor_active && s.reclaimed_intents > 0)
      .await;
    assert_eq!(
      obs1.snapshot().reclaimed_intents + done.reclaimed_intents,
      6
    );
    assert_eq!(gc_intent_cnt(&meta).await?, 0);
    assert_all_drive_shards(&drives, "if262-page/orphan-", 0).await?;
    assert_all_drive_shards(&drives, "if262-page/live", 1).await?;
    assert_eq!(reopened.get_ec(&live_key).await?, live_data);

    stop2.trigger();
    join_gc(h2).await?;
    assert!(obs2.snapshot().stopped);
    Ok(())
  }))
}

#[test]
fn if262_sched_preserves_unknown_pinned_offline_and_converges_3_rounds() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    // Part A: head unknown/corrupt entry and pinned extent never stall safe cleanup.
    let meta = MemObjStore::new();
    let metrics = Rc::new(DriveMetrics::default());
    let (drives, pool_cfg) = make_cluster_drives(&metrics);
    let cluster = open_sched_cluster(&meta, pool_cfg, false, Duration::ZERO).await?;

    let head_corrupt = key("sys/pool/gc/0000000000000000/0000000000000001/head-unknown")?;
    meta
      .put(&head_corrupt, b"UNKNOWN_TAIL", raw_absent())
      .await?;

    let pinned_key = key("if262-pin/reader-pinned")?;
    cluster
      .put_ec(&pinned_key, &vec![0x22_u8; 20 * 1024], raw_absent())
      .await?;
    let (_plan, pin_guard) = cluster
      .inspect_ec_heal_plan_pinned(&pinned_key)
      .await?
      .ok_or("missing pinned heal plan for reader-pinned key")?;
    assert!(cluster.delete_ec(&pinned_key).await?);

    let safe_key = key("if262-pin/safe-behind-head")?;
    cluster
      .put_ec(&safe_key, &vec![0x33_u8; 20 * 1024], raw_absent())
      .await?;
    assert!(cluster.delete_ec(&safe_key).await?);

    let obs = EcGcObs::new();
    let stop = Shutdown::new();
    let handle = spawn_ec_gc_loop_with_cfg(
      cluster.clone(),
      &stop,
      fast_gc_cfg(obs.clone(), GcPassBudget::default()),
    )?;

    let s1 = obs
      .wait_until(|s| s.reclaimed_intents >= 1 && s.retry_later >= 2)
      .await;
    assert_eq!(s1.reclaimed_intents, 1);
    assert_all_drive_shards(&drives, "if262-pin/safe-behind-head", 0).await?;
    assert_all_drive_shards(&drives, "if262-pin/reader-pinned", 1).await?;

    drop(pin_guard);
    let s2 = obs.wait_until(|s| s.reclaimed_intents >= 2).await;
    assert_eq!(s2.reclaimed_intents, 2);
    assert_all_drive_shards(&drives, "if262-pin/reader-pinned", 0).await?;
    meta.head(&head_corrupt).await?;

    stop.trigger();
    join_gc(handle).await?;
    assert!(obs.snapshot().stopped);

    // Part B: 3 rounds of failed stream write -> drive offline retry -> drive recovery auto-reclaim.
    for round in 0..3_usize {
      let r_meta = MemObjStore::new();
      let r_metrics = Rc::new(DriveMetrics::default());
      let (r_drives, r_cfg) = make_cluster_drives(&r_metrics);
      let r_pool = open_sched_cluster(&r_meta, r_cfg, false, Duration::ZERO).await?;

      let live_key = key(&format!("if262-r{round}/live"))?;
      let live_val = vec![0x8A_u8; 20 * 1024];
      r_pool.put_ec(&live_key, &live_val, raw_absent()).await?;

      let fail_key = key(&format!("if262-r{round}/aborted-stream"))?;
      let puts_before = r_metrics.puts.get();
      // Chunk 0 writes 6 shards (one per drive); fail on chunk 1 first drive put.
      r_metrics.fail_after_puts.set(Some(puts_before + 7));
      assert!(
        put_two_chunk_stream(&r_pool, &fail_key, 0x9B)
          .await
          .is_err()
      );
      r_metrics.fail_after_puts.set(None);
      assert_eq!(gc_intent_cnt(&r_meta).await?, 1);

      let r_obs = EcGcObs::new();
      let r_stop = Shutdown::new();
      let r_handle = spawn_ec_gc_loop_with_cfg(
        r_pool.clone(),
        &r_stop,
        fast_gc_cfg(r_obs.clone(), GcPassBudget::default()),
      )?;

      let while_offline = r_obs.wait_until(|s| s.retry_later >= 1).await;
      assert_eq!(while_offline.reclaimed_intents, 0);
      assert_eq!(gc_intent_cnt(&r_meta).await?, 1);

      r_metrics.force_offline.set(false);
      let recovered = r_obs
        .wait_until(|s| s.reclaimed_intents >= 1 && !s.has_more)
        .await;
      assert_eq!(recovered.reclaimed_intents, 1);
      assert_eq!(gc_intent_cnt(&r_meta).await?, 0);
      assert_all_drive_shards(&r_drives, fail_key.as_str(), 0).await?;
      assert_all_drive_shards(&r_drives, live_key.as_str(), 1).await?;
      assert_eq!(r_pool.get_ec(&live_key).await?, live_val);

      r_stop.trigger();
      join_gc(r_handle).await?;
      assert!(r_obs.snapshot().stopped);
    }
    Ok(())
  }))
}

#[test]
fn if262_boot_node_obj_wires_single_owner_gc_on_core0_only_and_stops() -> TestResult {
  // Single-core boot without peer_listen wires heal, gc, and stats background handles.
  let dir_single = socket_dir::unique_dir("if262_boot1");
  let cfg_single = node_ec_cfg(&dir_single, None, 1)?;
  let roles_single = validate_node_roles(&cfg_single, CompiledRoleMask::current(), &[])?;
  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, handles) = boot_node_obj(&cfg_single, roles_single, 0, &stop).await?;
    assert_eq!(
      handles.len(),
      4,
      "single-core EC boot must spawn exactly heal + gc + rebalance + stats background handles"
    );
    let Some(NodeObjStore::Pool(pool, _)) = obj_opt else {
      return Err("expected local Pool store on core 0".into());
    };
    let k = key("if262-boot/live")?;
    pool.put_ec(&k, b"boot-ok", raw_absent()).await?;
    assert_eq!(pool.get_ec(&k).await?, b"boot-ok");
    stop.trigger();
    for h in handles {
      h.await.map_err(|err| format!("handle join: {err}"))??;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;
  fs::remove_dir_all(&dir_single)?;

  // Two-core boot: only core 0 owns PoolCluster and spawns background loops; core 1 is Remote.
  let dir_multi = socket_dir::unique_dir("if262_boot2");
  let (peer_addr, held_socks) = reserve_two_udp_ports()?;
  let cfg_multi = node_ec_cfg(&dir_multi, Some(peer_addr), 2)?;
  let roles_multi = validate_node_roles(&cfg_multi, CompiledRoleMask::current(), &[])?;
  let sock_guard = Arc::new(Mutex::new(Some(held_socks)));
  let (c1_done_tx, c1_done_rx) = mpmc::one_async::<()>();
  let res_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let cfg = cfg_multi.clone();
      let guard = Arc::clone(&sock_guard);
      let c1_tx = (ctx.core_idx == 1).then(|| c1_done_tx.clone());
      let c1_rx = (ctx.core_idx == 0).then(|| c1_done_rx.clone());
      async move {
        let stop = Shutdown::new();
        if ctx.core_idx == 0 {
          let mut held = guard.lock().map_err(|err| format!("udp guard: {err}"))?;
          drop(held.take());
        }
        let res = boot_node_obj(&cfg, roles_multi, ctx.core_idx, &stop)
          .await
          .map_err(|err| err.to_string());
        if let Some(tx) = c1_tx {
          let _ = tx.try_send(());
        }
        if let Some(rx) = c1_rx {
          let _ = rx.recv().await;
        }
        let (obj_opt, handles) = res?;
        let handle_cnt = handles.len();
        let is_pool = matches!(obj_opt, Some(NodeObjStore::Pool(..)));
        #[cfg(feature = "quic-mtls")]
        let is_remote = matches!(
          obj_opt,
          Some(NodeObjStore::Remote(_) | NodeObjStore::RemotePeer(_))
        );
        #[cfg(not(feature = "quic-mtls"))]
        let is_remote = matches!(obj_opt, Some(NodeObjStore::Remote(_)));
        stop.trigger();
        for h in handles {
          h.await
            .map_err(|err| err.to_string())?
            .map_err(|err| err.to_string())?;
        }
        Ok::<(usize, bool, bool, usize), String>((ctx.core_idx, is_pool, is_remote, handle_cnt))
      }
    },
  )?;
  for item in res_li {
    let (core_idx, is_pool, is_remote, handle_cnt) = item?;
    if core_idx == 0 {
      assert!(is_pool && !is_remote);
      assert_eq!(
        handle_cnt, 5,
        "core 0 spawns rpc + heal + gc + rebalance + stats handles"
      );
    } else {
      assert!(!is_pool && is_remote);
      assert_eq!(handle_cnt, 0, "non-zero core must spawn 0 GC/heal handles");
    }
  }
  fs::remove_dir_all(&dir_multi)?;
  Ok(())
}

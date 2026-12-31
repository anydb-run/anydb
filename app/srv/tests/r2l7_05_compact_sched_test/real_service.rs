use core::{fmt::Debug, future::Future};
use std::{
  io::{Read, Write},
  net::{Ipv4Addr, Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  thread::{self, JoinHandle},
  time::Duration,
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_kv_compact_worker::{
  GcLoopCfg, LoopCfg, WorkerLoopEvent, load_live_sst_snapshot_from_obj, run_worker_and_gc_loop,
};
use anydb_net::Shutdown;
use anydb_spi_compact::{CompactErr, CompactionJob};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStreamStore, PutCond,
  RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    ListenerHandle,
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    kv_adapter::NodeKvBackend,
    node::boot_node_obj,
    node_kv::boot_node_kv,
    obj_adapter::NodeObjStore,
    run_generic_topology_until_unpinned,
  },
};
use hio::{spawn_local, time::sleep};
use hio_chan::{CloseHandle, mpmc};

use super::*;

type Srv = (CloseHandle<mpmc::Null>, JoinHandle<SrvResult<()>>);
type Cli = (NodeObjStore, NodeKvBackend, Shutdown, Vec<ListenerHandle>);

fn e2b<E: Debug>(err: E) -> String {
  format!("{err:?}")
}

async fn close(cli: Cli, (tx, join): Srv) -> TestResult {
  cli.2.trigger();
  for h in cli.3 {
    let _ = h.await;
  }
  drop((cli.0, cli.1, tx));
  Ok(join.join().map_err(|_| "node thread failed")??)
}

fn send_uds_init(sock: &Path) -> TestResult {
  let mut s = None;
  for _ in 0..200 {
    if let Ok(conn) = StdUnixStream::connect(sock) {
      s = Some(conn);
      break;
    }
    thread::sleep(Duration::from_millis(25));
  }
  let mut s = s.ok_or_else(|| format!("failed to connect admin UDS {}", sock.display()))?;
  s.set_read_timeout(Some(Duration::from_secs(5)))?;
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  s.read_exact(&mut hdr)?;
  let mut buf = vec![0u8; decode_uds_frame_len(hdr)?];
  s.read_exact(&mut buf)?;
  let _: AdminUdsChallenge = decode_uds_payload(&buf)?;
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  s.write_all(&encode_uds_frame(&req)?)?;
  s.flush()?;
  s.read_exact(&mut hdr)?;
  let mut rbuf = vec![0u8; decode_uds_frame_len(hdr)?];
  s.read_exact(&mut rbuf)?;
  let resp: AdminUdsResponse = decode_uds_payload(&rbuf)?;
  if !resp.ok {
    return Err(format!("admin uds init failed: {:?}", resp.message).into());
  }
  Ok(())
}

fn spawn_node(cfg: DaemonCfg, name: &str) -> Result<Srv, Box<dyn Error>> {
  let (admin, uds) = (cfg.admin_listen, cfg.admin_uds.clone());
  let (stop_tx, stop_rx) = mpmc::null_async();
  let join = thread::Builder::new()
    .name(name.into())
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))?;
  let wait_code = |want: &str| -> TestResult {
    let req = format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n");
    for _ in 0..400 {
      if let Ok(mut s) = TcpStream::connect(admin) {
        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
        let _ = s.write_all(req.as_bytes());
        let _ = s.shutdown(StdShutdown::Write);
        let mut out = String::new();
        if s.read_to_string(&mut out).is_ok() && out.starts_with(want) {
          return Ok(());
        }
      }
      thread::sleep(Duration::from_millis(40));
    }
    Err(format!("admin {admin} never returned /healthz {want}").into())
  };
  if let Some(ref sock) = uds {
    wait_code("HTTP/1.1 503")?;
    send_uds_init(sock)?;
  }
  wait_code("HTTP/1.1 200")?;
  Ok((stop_tx, join))
}

async fn connect(kv: SocketAddr, obj: SocketAddr) -> Result<Cli, Box<dyn Error>> {
  let m = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&m, FileCfg::default())?;
  cfg.engine.shared.node_id = Some(41);
  cfg.engine.shared.data_dir = None;
  cfg.admin_uds = None;
  cfg.admin_listen = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
  cfg.node.enabled_role_li = vec![NodeRole::Compact];
  cfg.node.kv_peer_li = vec![kv];
  cfg.node.obj_peer_li = vec![obj];
  cfg
    .engine_li
    .iter_mut()
    .for_each(|e| e.enabled &= e.kind != EngineId::PG);
  let stop = Shutdown::new();
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let (obj_o, mut hs) = boot_node_obj(&cfg, roles, 0, &stop).await?;
  let (kv_o, kv_hs) = boot_node_kv(&cfg, roles, 41, 0, obj_o.clone(), &stop).await?;
  hs.extend(kv_hs);
  Ok((obj_o.ok_or("no obj")?, kv_o.ok_or("no kv")?, stop, hs))
}

fn spawn_worker<O: ObjStore + ObjStreamStore + Clone + 'static>(
  obj: O,
  id: &'static str,
  last_error: Rc<Cell<Option<String>>>,
) -> (Shutdown, hio::JoinHandle<()>) {
  let stop = Shutdown::new();
  let wait = stop.clone();
  let gc = GcLoopCfg {
    grace_ms: 150,
    sweep_interval_ms: 50,
    max_entries: 65_536,
    scope_quota: 4_096,
  };
  let cfg = LoopCfg {
    worker_id: Box::from(id),
    poll_ms: 50,
    heartbeat_ms: 100,
    lease_timeout_ms: 1500,
    shutdown_grace_ms: 200,
    max_job_cnt: 1,
    bottommost_level: 1,
    staging_dir: None,
  };
  let h = spawn_local(async move {
    let _ = run_worker_and_gc_loop(
      obj,
      &cfg,
      gc,
      wait.wait(),
      move |event: WorkerLoopEvent<'_>| {
        last_error.set(Some(format!("{event:?}")));
      },
    )
    .await;
  });
  (stop, h)
}

async fn live_snap(obj: &NodeObjStore) -> Result<(Vec<SstId>, u64), Box<dyn Error>> {
  let s = load_live_sst_snapshot_from_obj(obj, "0")
    .await
    .map_err(e2b)?
    .ok_or("no manifest")?;
  Ok((s.live_sst_li, s.manifest_ver))
}

async fn wait_job(
  cs: &CompactionsStore<NodeObjStore>,
  id: Option<anydb_spi_type::JobId>,
  want: CompactionJobState,
) -> Result<CompactionJob, Box<dyn Error>> {
  for _ in 0..2400 {
    let st = cs.load_latest().await.map_err(e2b)?;
    if let Some(j) = st
      .job_li
      .into_iter()
      .find(|j| id.is_none_or(|x| j.id == x) && j.state == want)
    {
      return Ok(j);
    }
    sleep(Duration::from_millis(25)).await;
  }
  Err("timed out waiting for compaction job".into())
}

/// Stall the first worker after upload and observe the replacement worker's report.
#[derive(Clone)]
struct WorkerProbe {
  inner: NodeObjStore,
  phase: Rc<Cell<u8>>,
  stale: Rc<Cell<u64>>,
  usage: Rc<Cell<Vec<u8>>>,
  usage_key: ObjKey,
}

macro_rules! fwd_obj {
  ($(async fn $m:ident($($a:ident: $t:ty),*) -> $r:ty;)*) => {
    $(async fn $m(&self $(, $a: $t)*) -> $r { self.inner.$m($($a),*).await })*
  };
}

impl ObjStore for WorkerProbe {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let phase = &self.phase;
    if key.as_str() == "compactions/0/head.acmp" && phase.get() == 1 {
      phase.set(2);
      while phase.get() == 2 {
        sleep(Duration::from_millis(5)).await;
      }
    }
    let meta = self.inner.put(key, data, cond).await?;
    if *key == self.usage_key {
      self.usage.set(data.to_vec());
    }
    Ok(meta)
  }
  fwd_obj! {
    async fn get(k: &ObjKey) -> ObjResult<ObjData>;
    async fn range_read(k: &ObjKey, r: RangeSpec) -> ObjResult<Vec<u8>>;
    async fn head(k: &ObjKey) -> ObjResult<ObjMeta>;
    async fn delete(k: &ObjKey, c: DeleteCond) -> ObjResult<bool>;
    async fn list_page(r: &ListPageReq) -> ObjResult<ListPage>;
    async fn fence_epoch(s: &str, e: Epoch) -> ObjResult<Epoch>;
  }
}

impl ObjStreamStore for WorkerProbe {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>>(
    &self,
    init: StreamPutInit,
    next_chunk: F,
  ) -> ObjResult<ObjMeta> {
    let sid = init
      .key
      .as_str()
      .strip_prefix("shard/0/sst/")
      .and_then(|s| s.parse().ok());
    let meta = self.inner.put_stream(init, next_chunk).await?;
    if let Some(id) = sid.filter(|_| self.phase.get() == 0) {
      self.stale.set(id);
      self.phase.set(1);
    }
    Ok(meta)
  }
  async fn get_stream<F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>>(
    &self,
    req: StreamGetReq,
    on_chunk: F,
  ) -> ObjResult<u64> {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[test]
fn r2l7_05_real_service_auto_sched_interrupt_reclaim_ausg_and_reopen() -> TestResult {
  let root = unique_dir("real-srv")?;
  fs::create_dir_all(root.join("data"))?;
  let admin = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
  let lo = Ipv4Addr::LOCALHOST;
  let peer = (0..48)
    .find_map(|_| {
      let b = UdpSocket::bind((lo, 0)).ok()?.local_addr().ok()?.port();
      let ok =
        b < 65_000 && UdpSocket::bind((lo, b + 1)).is_ok() && UdpSocket::bind((lo, b + 2)).is_ok();
      ok.then(|| SocketAddr::from((lo, b)))
    })
    .ok_or("no 3 UDP ports")?;
  let n = format!(
    "node_id: 31\nworker_core_cnt: 1\ndata_dir: {}\nadmin_listen: 127.0.0.1:{admin}\npeer_listen: {peer}\nconsensus:\n  cluster_id: 1\n  shard_count: 1\n  init_shard_li:\n    - 0\n",
    root.join("data").display()
  );
  write_nt(&root, "node.nt", &n)?;
  write_nt(&root, "obj.nt", "enabled: true\n")?;
  let c = "poll_ms: 50\nheartbeat_ms: 100\nlease_timeout_ms: 1500\ngc_grace_ms: 150\nmax_job_cnt: 1\nbottommost_level: 1\n";
  write_nt(&root, "compact.nt", c)?;
  let m = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = build_cfg_from_dir_with_mask(&m, &root, CompiledRoleMask::current())?;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  let uds_sock = PathBuf::from(format!("/tmp/anydb-r2l7-05-{}.sock", process::id()));
  let _ = fs::remove_file(&uds_sock);
  cfg.admin_uds = Some(uds_sock.clone());
  let obj_addr = SocketAddr::from((lo, peer.port() + 1));
  let srv1 = spawn_node(cfg.clone(), "r2l7-05-node")?;
  let _ = fs::remove_file(&uds_sock);
  cfg.admin_uds = None;

  Runtime::new()?.block_on(Box::pin(async {
    let c1 = connect(peer, obj_addr).await?;
    let mut cs = CompactionsStore::new(c1.0.clone(), "0")
      .with_shard(ShardId(0))
      .with_epoch(Epoch(1));
    let wi = |k: &[u8], v: Option<&[u8]>| WriteItem {
      key: k.to_vec(),
      op: v.map_or(WriteOp::Delete, |b| WriteOp::Put(b.to_vec())),
      cond: WriteCond::None,
    };
    let [k1, ov, dl] = [[b'x', 0, 0, 1, 1], [b'x', 0, 0, 1, 2], [b'x', 0, 0, 1, 3]];
    let f = [c1.1.shard_fence(&k1).map_err(e2b)?];
    let s1 = [
      wi(&k1, Some(b"v1")),
      wi(&ov, Some(b"v0")),
      wi(&dl, Some(b"vx")),
    ];
    c1.1.write_batch(&f, &s1, None).await.map_err(e2b)?;
    let s2 = [wi(&ov, Some(b"v3")), wi(&dl, None)];
    c1.1.write_batch(&f, &s2, None).await.map_err(e2b)?;
    for r in 1..=400_u32 {
      if live_snap(&c1.0).await?.0.len() >= 4 {
        break;
      }
      let val = vec![r as u8; 65_536];
      let items: Vec<_> = (0..48_u8)
        .map(|i| wi(&[b'x', 0, 0, 1, b'b', i], Some(&val)))
        .collect();
      c1.1.write_batch(&f, &items, None).await.map_err(e2b)?;
    }
    assert!(live_snap(&c1.0).await?.0.len() >= 4);
    // Coordinator auto-submits; worker A stalls before mark_compacted, worker B completes + .ausg.
    let job = wait_job(&cs, None, CompactionJobState::Submitted).await?;
    assert!(job.epoch == Epoch(1) && job.input_sst_li.len() >= 4);
    let (jid, inputs, base_ver) = (job.id, job.input_sst_li, job.manifest_ver);
    let stall = WorkerProbe {
      inner: c1.0.clone(),
      phase: Rc::default(),
      stale: Rc::default(),
      usage: Rc::default(),
      usage_key: anydb_kv_compact_worker::bottommost_usage_key("0", jid)?,
    };
    let last_error = Rc::new(Cell::new(None));
    let (stop_a, ha) = spawn_worker(stall.clone(), "worker-a", Rc::clone(&last_error));
    let cl = wait_job(&cs, Some(jid), CompactionJobState::Running).await?;
    assert!(cl.epoch == Epoch(2) && cl.worker_id.as_deref() == Some("worker-a"));
    for _ in 0..800 {
      if stall.phase.get() == 2 {
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    let stale = SstId(stall.stale.get());
    let ph = stall.phase.get();
    assert!(
      ph == 2 && stale.0 > 0,
      "phase={ph} stale={} worker={:?}",
      stale.0,
      last_error.take()
    );
    for &id in &inputs {
      assert!(sst_exists(&c1.0, "0", id).await?);
    }
    let rec = wait_job(&cs, Some(jid), CompactionJobState::Submitted).await?;
    assert!(rec.epoch.0 >= 3 && rec.worker_id.is_none());
    let (stop_b, hb) = spawn_worker(stall.clone(), "worker-b", Rc::clone(&last_error));
    let cm = wait_job(&cs, Some(jid), CompactionJobState::Committed).await?;
    let new_id = cm.output_sst_li[0];
    assert!(cm.epoch.0 >= 4 && cm.worker_id.as_deref() == Some("worker-b") && new_id != stale);
    let cver = cm.published_manifest_ver.ok_or("no published ver")?;
    let (live, mver) = live_snap(&c1.0).await?;
    assert!(cver > base_ver && mver >= cver && live.contains(&new_id));
    for r in 0..800_u16 {
      let st = cs.load_latest().await.map_err(e2b)?;
      if st.watermark.min_manifest_ver >= cver {
        break;
      }
      assert!(r < 799, "watermark did not advance");
      sleep(Duration::from_millis(25)).await;
    }
    // Reconciliation may already have consumed the object by the time we see the commit.
    let usage = stall.usage.take();
    assert!(usage.len() >= 24 && usage.starts_with(b"AUSG"));
    let crc = u32::from_le_bytes(<[u8; 4]>::try_from(&usage[usage.len() - 4..]).map_err(e2b)?);
    assert_eq!(crc32c_simd::crc32c(&usage[..usage.len() - 4]), crc);
    // Confirm stale epoch cannot publish, SafeGc sweeps obsolete SSTs, and reopen preserves state.
    stall.phase.set(3);
    stop_a.trigger();
    let _ = ha.await;
    let fin = wait_job(&cs, Some(jid), CompactionJobState::Committed).await?;
    assert!(fin.output_sst_li == [new_id] && !live_snap(&c1.0).await?.0.contains(&stale));
    cs.sync_epoch().await.map_err(e2b)?;
    let err = cs
      .mark_compacted(jid, "worker-a", Epoch(2), vec![stale], 0)
      .await;
    assert!(matches!(err, Err(CompactErr::StaleEpoch { .. })));
    let mut gone = false;
    let mut report_ready = false;
    for _ in 0..160 {
      gone = !sst_exists(&c1.0, "0", stale).await?;
      for &id in &inputs {
        gone &= !sst_exists(&c1.0, "0", id).await?;
      }
      if gone {
        report_ready = if cfg!(any(feature = "role-sql", feature = "role-s3")) {
          matches!(c1.0.head(&stall.usage_key).await, Err(ObjErr::NotFound))
        } else {
          c1.0.get(&stall.usage_key).await.map_err(e2b)?.data == usage
        };
      }
      if report_ready {
        break;
      }
      sleep(Duration::from_millis(50)).await;
    }
    assert!(
      gone,
      "uncollected inputs={inputs:?} or stale={stale:?}, worker={:?}",
      last_error.take()
    );
    assert!(sst_exists(&c1.0, "0", new_id).await?);
    assert!(
      report_ready,
      "unexpected usage report state after compaction"
    );
    stop_b.trigger();
    let _ = hb.await;
    close(c1, srv1).await?;
    let srv2 = spawn_node(cfg, "r2l7-05-reopen")?;
    let c2 = connect(peer, obj_addr).await?;
    let (live2, mver2) = live_snap(&c2.0).await?;
    assert!(live2.contains(&new_id) && mver2 >= cver && !live2.contains(&stale));
    assert!(inputs.iter().all(|id| !live2.contains(id)));
    let (g1, g2, g3) = (
      c2.1.get(&k1, None, None).await.map_err(e2b)?,
      c2.1.get(&ov, None, None).await.map_err(e2b)?,
      c2.1.get(&dl, None, None).await.map_err(e2b)?,
    );
    assert!(g1.as_deref() == Some(b"v1") && g2.as_deref() == Some(b"v3") && g3.is_none());
    close(c2, srv2).await
  }))?;
  let _ = fs::remove_dir_all(&root);
  Ok(())
}

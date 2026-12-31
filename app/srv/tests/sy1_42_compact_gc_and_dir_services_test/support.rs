use core::{cell::Cell, error::Error, future::Future, pin::pin, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle as ThreadJoinHandle, sleep as std_sleep},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::sst_obj_key;
use anydb_kv_format::{
  CodecKind, DEFAULT_BLOCK_SIZE, EntryKind, FilterKeyDomain, Manifest, SstBuilder, SstMeta,
  encode_manifest,
};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_server::ObjRpcServer;
use anydb_spi_compact::{
  CompactScheduler, CompactionManifestFence, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use anydb_srv::{
  config::{build_cfg_from_dir_with_mask, configure_cmd},
  role::CompiledRoleMask,
  server::run_generic_topology_until_unpinned,
};
use clap_args::clap::{ArgMatches, Command};
use hio::{JoinHandle as LocalJoinHandle, current_net_core, select, spawn_local, time::sleep};
use hio_chan::{CloseHandle, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};

pub(super) type TestResult = Result<(), Box<dyn Error>>;

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(super) fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let seq = SEQ.with(|c| {
    let next = c.get() + 1;
    c.set(next);
    next
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-sy1-42-{tag}-{}-{seq}-{nonce}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

pub(super) fn free_tcp_port() -> Result<u16, Box<dyn Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?.port())
}

pub(super) fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 1))
        && let Ok(u2) = UdpSocket::bind((IpAddr::V4(Ipv4Addr::LOCALHOST), base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to reserve 3 consecutive UDP ports".into())
}

pub(super) fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

pub(super) fn write_nt(dir: &Path, name: &str, body: &str) -> TestResult {
  fs::write(dir.join(name), body)?;
  Ok(())
}

pub(super) fn empty_matches() -> Result<ArgMatches, Box<dyn Error>> {
  Ok(configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?)
}

pub(super) fn full_mask() -> CompiledRoleMask {
  CompiledRoleMask {
    sql: true,
    kv: true,
    obj: true,
    s3: true,
    consensus: true,
    worker: true,
    cron: true,
    compact: true,
    dns: true,
    mail: true,
  }
}

pub(super) type SstEntry<'a> = (&'a [u8], EntryKind, &'a [u8]);
pub(super) type SpawnedObjSrv = (SocketAddr, LocalJoinHandle<()>);

pub(super) fn build_sst(
  entries: &[SstEntry<'_>],
  block_size: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut builder = SstBuilder::new(block_size).with_small_sst_omit_filter(true);
  for &(key, kind, val) in entries {
    builder.push(key, kind, val)?;
  }
  Ok(builder.finish()?.bytes)
}

pub(super) fn build_raw_sst(
  entries: &[SstEntry<'_>],
  block_size: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut builder = SstBuilder::new(block_size)
    .with_compression(CodecKind::Raw)
    .with_small_sst_omit_filter(true);
  for &(key, kind, val) in entries {
    builder.push(key, kind, val)?;
  }
  Ok(builder.finish()?.bytes)
}

#[derive(Clone)]
pub(super) struct ObservedObj {
  pub(super) inner: MemObjStore,
  pub(super) list_cnt: Rc<Cell<usize>>,
  pub(super) compactions_cas_puts: Rc<Cell<usize>>,
  pub(super) inflight_reads: Rc<Cell<usize>>,
  pub(super) peak_inflight_reads: Rc<Cell<usize>>,
  sst_read_delay_ms: u64,
}

impl ObservedObj {
  pub(super) fn new(inner: MemObjStore, sst_read_delay_ms: u64) -> Self {
    Self {
      inner,
      list_cnt: Rc::new(Cell::new(0)),
      compactions_cas_puts: Rc::new(Cell::new(0)),
      inflight_reads: Rc::new(Cell::new(0)),
      peak_inflight_reads: Rc::new(Cell::new(0)),
      sst_read_delay_ms,
    }
  }

  async fn track_sst_delay(&self, key: &ObjKey) {
    if self.sst_read_delay_ms == 0 || !key.as_str().contains("/sst/") {
      return;
    }
    let cur = self.inflight_reads.get() + 1;
    self.inflight_reads.set(cur);
    if cur > self.peak_inflight_reads.get() {
      self.peak_inflight_reads.set(cur);
    }
    sleep(Duration::from_millis(self.sst_read_delay_ms)).await;
    self
      .inflight_reads
      .set(self.inflight_reads.get().saturating_sub(1));
  }
}

impl ObjStore for ObservedObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("compactions/") && key.as_str().ends_with("/head.acmp") {
      self
        .compactions_cas_puts
        .set(self.compactions_cas_puts.get() + 1);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.track_sst_delay(key).await;
    self.inner.get(key).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.track_sst_delay(key).await;
    self.inner.range_read(key, range).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.list_cnt.set(self.list_cnt.get() + 1);
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for ObservedObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

pub(super) fn spawn_observed_obj_srv_local(
  obs: ObservedObj,
  stop: &Shutdown,
) -> Result<SpawnedObjSrv, Box<dyn Error>> {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute {
      gen_id: 0x33,
      core_id: 0,
    }),
  )?;
  let addr = ep.local_addr()?;
  let srv = ObjRpcServer::new(ep, obs);
  let stop_bg = stop.clone();
  let handle = spawn_local(async move {
    let mut serve = pin!(srv.serve());
    let _ = select(stop_bg.wait(), &mut serve).await;
  });
  Ok((addr, handle))
}

pub(super) async fn sst_exists_in(
  obj: &MemObjStore,
  scope: &str,
  id: u64,
) -> Result<bool, Box<dyn Error>> {
  let key = sst_obj_key(scope, SstId(id))?;
  match obj.head(&key).await {
    Ok(_) => Ok(true),
    Err(ObjErr::NotFound) => Ok(false),
    Err(err) => Err(err.into()),
  }
}

pub(super) async fn seed_safegc_fixture(
  obj: &MemObjStore,
  scope: &str,
  shard_id: u64,
) -> TestResult {
  let store = CompactionsStore::new(obj.clone(), scope);
  let fence = CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver: 1,
    min_l0_ulid_ms: 10,
  };
  let job = store
    .plan_jobs(ShardId::new(shard_id), vec![SstId(1)], 1, fence, 10)
    .await?;
  let claimed = store
    .claim_job("seed-worker", 20)
    .await?
    .ok_or("missing seeded claim")?;
  store
    .mark_compacted(claimed.id, "seed-worker", claimed.epoch, vec![SstId(2)], 30)
    .await?;
  store
    .commit_job(
      PublishedManifestProof {
        shard: ShardId::new(shard_id),
        job_id: job.id,
        job_epoch: claimed.epoch,
        base_manifest_ver: 1,
        published_manifest_ver: 2,
        output_sst_li: vec![SstId(2)],
      },
      40,
    )
    .await?;
  store
    .update_gc_watermark(GcWatermark {
      min_wal_seq: 0,
      min_manifest_ver: 2,
    })
    .await?;

  let bytes1 = build_sst(&[(b"a", EntryKind::Put, b"old")], DEFAULT_BLOCK_SIZE)?;
  let bytes2 = build_sst(&[(b"a", EntryKind::Put, b"live")], DEFAULT_BLOCK_SIZE)?;
  obj
    .put(
      &sst_obj_key(scope, SstId(1))?,
      &bytes1,
      PutCond::if_absent(),
    )
    .await?;
  obj
    .put(
      &sst_obj_key(scope, SstId(2))?,
      &bytes2,
      PutCond::if_absent(),
    )
    .await?;
  let manifest_key = ObjKey::parse(&format!("shard/{shard_id}/manifest"))?;
  let manifest_bytes = encode_manifest(&Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 2,
    next_sst_id: 10,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![SstMeta::new(
      2,
      1,
      b"a".to_vec(),
      b"z".to_vec(),
      64,
      1,
      FilterKeyDomain::FullKey,
    )],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  })?;
  obj
    .put(&manifest_key, &manifest_bytes, PutCond::overwrite())
    .await?;
  Ok(())
}

pub(super) type KvSrvGuard = (
  SocketAddr,
  SocketAddr,
  CloseHandle<mpmc::Null>,
  ThreadJoinHandle<()>,
);

pub(super) fn spawn_kv_storage_node(
  dir: &Path,
  node_id: u32,
  lease_ttl_ms: Option<u64>,
  heartbeat_ms: Option<u64>,
) -> Result<KvSrvGuard, Box<dyn Error>> {
  let admin_port = free_tcp_port()?;
  let peer_base = free_peer_block()?;
  let data_dir = dir.join("data");
  let uds_dir = dir.join("uds");
  fs::create_dir_all(&data_dir)?;
  fs::create_dir_all(&uds_dir)?;
  let data_disp = data_dir.display();
  let uds_disp = uds_dir.display();
  let mut node_nt = format!(
    "node_id: {node_id}\n\
     worker_core_cnt: 1\n\
     data_dir: {data_disp}\n\
     uds_dir: {uds_disp}\n\
     admin_listen: 127.0.0.1:{admin_port}\n\
     peer_listen: {peer_base}\n\
     consensus:\n  cluster_id: 1\n  shard_count: 1\n",
  );
  if let Some(ttl) = lease_ttl_ms {
    node_nt.push_str(&format!("  lease_ttl_ms: {ttl}\n"));
  }
  if let Some(hb) = heartbeat_ms {
    node_nt.push_str(&format!("  heartbeat_ms: {hb}\n"));
  }
  write_nt(dir, "node.nt", &node_nt)?;
  write_nt(dir, "obj.nt", "enabled: true\n")?;
  let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, CompiledRoleMask::current())?;
  let admin_addr = cfg.admin_listen;
  let (stop_tx, stop_rx) = mpmc::null_async();
  let (ready_tx, ready_rx) = mpmc::bounded_block::<()>(1);
  let join = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .name(format!("sy1-42-kv-{node_id}"))
    .spawn(move || {
      let _ = ready_tx.try_send(());
      let _ = run_generic_topology_until_unpinned(cfg, stop_rx);
    })?;
  let _ = ready_rx.recv();
  for _ in 0..80 {
    if TcpStream::connect_timeout(&admin_addr, Duration::from_millis(50)).is_ok() {
      return Ok((peer_base, admin_addr, stop_tx, join));
    }
    std_sleep(Duration::from_millis(25));
  }
  Err("timed out waiting for kv storage node".into())
}

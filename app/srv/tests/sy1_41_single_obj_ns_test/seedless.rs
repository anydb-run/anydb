//! `FD1_06` seedless single-node regression: the durable virtual shard domain survives core-count changes.

use core::error::Error;
use std::collections::BTreeSet;

use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_obj::ObjErr;
use anydb_srv::role::ResolvedRoles;
use hio::Runtime;

use super::{
  CompiledRoleMask, DaemonCfg, Duration, EngineId, KvStore, ListPageReq, NodeRole, ObjKey,
  ObjStore, Path, PgClient, Shutdown, SocketAddr, TcpStream, TestResult, ThreadBuilder, WriteCond,
  WriteItem, WriteOp, assert_single_obj_dir_only, base_daemon_cfg, boot_node_kv, boot_node_obj,
  build_remote_cli_cfg, find_key_for_shard, free_peer_block, free_tcp_addr, fs, join_topology,
  mpmc, peer_offset, pg_client_cfg, run_topology_until_unpinned, std_sleep, stop_and_join,
  unique_dir, validate_node_roles, wait_ready, write_shard_bulk,
};

const SEEDLESS_SHARD_CNT: u32 = 64;
const ROUTE_ALG_MEMENTO_V1: u16 = 1;
const SHARD_FORMAT_KEY: &str = "sys/kv/shard_format";
const SHARD_FORMAT_MAGIC: [u8; 4] = *b"ADSF";
const SHARD_FORMAT_LEN: usize = 28;
const PROBE_SHARD: u64 = 2;
const PROBE_PREFIX: &str = "fd1s";
const PROBE_VAL: &[u8] = b"seedless-shard-2-value";
const BULK_PREFIX: &str = "fd1s-bulk";
const BULK_VAL_BYTE: usize = 24_576;
const BULK_ROUND_CNT: u32 = 16;
const SQL_ROW_CNT: usize = 12;
const CONFLICT_SHARD_CNT: u32 = 3;

type SeedlessCfgOut = (DaemonCfg, SocketAddr);

struct SeedlessRecord {
  key: Vec<u8>,
  val: Vec<u8>,
  shard: u64,
  epoch: u64,
}

fn seedless_pg_cfg(dir: &Path, worker_core_cnt: usize) -> Result<SeedlessCfgOut, Box<dyn Error>> {
  let peer_base = free_peer_block()?;
  let mut cfg = base_daemon_cfg(dir, worker_core_cnt, 1, true)?;
  let pg_addr = free_tcp_addr()?;
  cfg.node.cluster_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Sql, NodeRole::Kv, NodeRole::Obj];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.s3_enabled = false;
  cfg.node.s3_listen = None;
  cfg.node.shard_count = None;
  cfg.node.init_shard_li = None;
  cfg.node.consensus_learner = false;
  cfg.node.consensus_peer_li.clear();
  cfg.node.kv_peer_li.clear();
  cfg.node.obj_peer_li.clear();
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = true;
    pg.plain_listen = pg_addr;
  }
  Ok((cfg, pg_addr))
}

fn list_disk_keys(dir: &Path, prefix: &str) -> Result<Vec<String>, Box<dyn Error>> {
  Runtime::new()?.block_on(Box::pin(async {
    let disk = DiskObjStore::open_dir(DiskCfg::new(dir.join("obj-core-0"))).await?;
    let mut out = Vec::new();
    let mut req = ListPageReq::prefix(prefix, 256);
    loop {
      let page = disk.list_page(&req).await?;
      out.extend(page.item_li.iter().map(|meta| meta.key.as_str().to_owned()));
      if !page.truncated {
        break;
      }
      req.start_after = page.next_cursor;
      if req.start_after.is_none() {
        break;
      }
    }
    out.sort();
    Ok::<Vec<String>, Box<dyn Error>>(out)
  }))
}

fn persisted_shard_format(dir: &Path) -> Result<Option<(u32, u16)>, Box<dyn Error>> {
  Runtime::new()?.block_on(Box::pin(async {
    let disk = DiskObjStore::open_dir(DiskCfg::new(dir.join("obj-core-0"))).await?;
    let key = ObjKey::parse(SHARD_FORMAT_KEY)?;
    match disk.get(&key).await {
      Ok(obj) => {
        let raw = &obj.data;
        if raw.len() != SHARD_FORMAT_LEN || raw[0..4] != SHARD_FORMAT_MAGIC {
          return Err("invalid shard format record header".into());
        }
        let route_alg_ver = u16::from_le_bytes([raw[6], raw[7]]);
        let shard_count = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
        Ok::<Option<(u32, u16)>, Box<dyn Error>>(Some((shard_count, route_alg_ver)))
      }
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }))
}

fn shard_scope_ids(dir: &Path) -> Result<BTreeSet<u64>, Box<dyn Error>> {
  let ids: BTreeSet<u64> = list_disk_keys(dir, "shard/")?
    .iter()
    .filter_map(|key| key.split('/').nth(1).and_then(|id| id.parse::<u64>().ok()))
    .collect();
  Ok(ids)
}

fn verify_pg_rows(pg: SocketAddr, app: &str) -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let mut client = PgClient::connect(&pg_client_cfg(pg.port(), app))
      .await
      .map_err(|e| format!("{e:?}"))?;
    let res = client
      .query("SELECT id, payload FROM sy1_41_fd1_items ORDER BY id")
      .await
      .map_err(|e| format!("{e:?}"))?;
    assert_eq!(
      res.row_cnt(),
      SQL_ROW_CNT,
      "all {SQL_ROW_CNT} rows must survive the core-count change"
    );
    for (idx, row) in res.row_li.iter().enumerate() {
      let id = idx + 1;
      assert_eq!(row[0].as_deref(), Some(format!("{id}").as_bytes()));
      assert_eq!(row[1].as_deref(), Some(format!("row-{id:02}").as_bytes()));
    }
    client.close().await;
    Ok::<(), Box<dyn Error>>(())
  }))
}

fn verify_kv_readback(
  cli_cfg: &DaemonCfg,
  cli_roles: ResolvedRoles,
  rec: &SeedlessRecord,
) -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = Box::pin(boot_node_obj(cli_cfg, cli_roles, 0, &stop)).await?;
    let (kv_opt, kv_hs) = Box::pin(boot_node_kv(cli_cfg, cli_roles, 9, 0, obj_opt, &stop)).await?;
    let kv = kv_opt.ok_or("missing remote kv client")?;
    let fence = kv.shard_fence(&rec.key).map_err(|e| format!("{e:?}"))?;
    assert_eq!(
      fence.shard.0, rec.shard,
      "key must keep its virtual shard id across core-count changes"
    );
    assert!(
      fence.epoch.0 > 0,
      "lease epoch must stay non-zero (prior epoch {})",
      rec.epoch
    );
    let got = kv
      .get(&rec.key, None, None)
      .await
      .map_err(|e| format!("{e:?}"))?;
    assert_eq!(
      got.as_deref(),
      Some(rec.val.as_slice()),
      "committed shard {} value must stay reachable",
      rec.shard
    );
    stop_and_join(&stop, kv_hs, obj_hs).await;
    Ok::<(), Box<dyn Error>>(())
  }))
}

fn assert_shard_manifest(dir: &Path) -> TestResult {
  let manifest_prefix = format!("shard/{PROBE_SHARD}/manifest");
  assert!(
    !list_disk_keys(dir, &manifest_prefix)?.is_empty(),
    "shard {PROBE_SHARD} manifest edits must persist"
  );
  Ok(())
}

#[test]
fn sy1_41_seedless_shard_domain_survives_core_cnt_changes() -> TestResult {
  let dir = unique_dir("fd1_seedless")?;
  let cli_dir = unique_dir("fd1_seedless_cli")?;

  // Phase 1: seedless 3-core node (Sql + Kv + Obj, implicit witness) publishes the durable default domain.
  let (cfg1, pg1) = seedless_pg_cfg(&dir, 2)?;
  let roles1 = validate_node_roles(&cfg1, CompiledRoleMask::current(), &[])?;
  assert!(roles1.sql && roles1.kv && roles1.obj && !roles1.consensus);
  assert!(
    cfg1.node.shard_count.is_none()
      && cfg1.node.init_shard_li.is_none()
      && cfg1.node.consensus_peer_li.is_empty()
      && cfg1.node.kv_peer_li.is_empty()
      && cfg1.node.obj_peer_li.is_empty(),
    "phase 1 must take the seedless single-node branch"
  );
  let peer1 = cfg1
    .node
    .peer_listen
    .ok_or("seedless node requires non-zero peer_listen")?;
  assert_ne!(peer1.port(), 0);
  let admin1 = cfg1.admin_listen;
  let (stop_tx1, stop_rx1) = mpmc::null_async();
  let h1 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .name(String::from("sy1_41_fd1_phase1"))
    .spawn(move || run_topology_until_unpinned(cfg1, stop_rx1))?;
  wait_ready(admin1, Some(pg1))?;
  assert_single_obj_dir_only(&dir, 2);

  Runtime::new()?.block_on(Box::pin(async {
    let mut pg = PgClient::connect(&pg_client_cfg(pg1.port(), "sy1-41-fd1-p1"))
      .await
      .map_err(|e| format!("{e:?}"))?;
    pg.query("CREATE TABLE sy1_41_fd1_items (id INT PRIMARY KEY, payload TEXT)")
      .await
      .map_err(|e| format!("{e:?}"))?;
    for id in 1..=SQL_ROW_CNT {
      let sql = format!("INSERT INTO sy1_41_fd1_items (id, payload) VALUES ({id}, 'row-{id:02}')");
      pg.query(&sql).await.map_err(|e| format!("{e:?}"))?;
    }
    pg.close().await;
    Ok::<(), Box<dyn Error>>(())
  }))?;

  let mut cli_cfg = build_remote_cli_cfg(&cli_dir, vec![NodeRole::Compact])?;
  cli_cfg.node.kv_peer_li = vec![peer1];
  cli_cfg.node.obj_peer_li = vec![peer_offset(peer1, 1)];
  let cli_roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[])?;

  let recorded = Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (obj_opt, obj_hs) = Box::pin(boot_node_obj(&cli_cfg, cli_roles, 0, &stop)).await?;
    let (kv_opt, kv_hs) = Box::pin(boot_node_kv(&cli_cfg, cli_roles, 9, 0, obj_opt, &stop)).await?;
    let kv = kv_opt.ok_or("missing remote kv client in phase 1")?;
    let key = find_key_for_shard(&kv, PROBE_SHARD, PROBE_PREFIX)?;
    let fence = [kv.shard_fence(&key).map_err(|e| format!("{e:?}"))?];
    assert_eq!(fence[0].shard.0, PROBE_SHARD);
    kv.write_batch(
      &fence,
      &[WriteItem {
        key: key.clone(),
        op: WriteOp::Put(PROBE_VAL.to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .map_err(|e| format!("{e:?}"))?;
    write_shard_bulk(
      &kv,
      PROBE_SHARD,
      BULK_PREFIX,
      BULK_VAL_BYTE,
      BULK_ROUND_CNT,
      &fence,
    )
    .await?;
    let got = kv
      .get(&key, None, None)
      .await
      .map_err(|e| format!("{e:?}"))?;
    assert_eq!(got.as_deref(), Some(PROBE_VAL));
    stop_and_join(&stop, kv_hs, obj_hs).await;
    Ok::<_, Box<dyn Error>>(SeedlessRecord {
      key,
      val: PROBE_VAL.to_vec(),
      shard: PROBE_SHARD,
      epoch: fence[0].epoch.0,
    })
  }))?;

  drop(stop_tx1);
  join_topology(h1)?;
  assert_single_obj_dir_only(&dir, 2);
  let durable = Some((SEEDLESS_SHARD_CNT, ROUTE_ALG_MEMENTO_V1));
  assert_eq!(persisted_shard_format(&dir)?, durable);
  let scope1 = shard_scope_ids(&dir)?;
  assert!(scope1.iter().all(|&id| id < u64::from(SEEDLESS_SHARD_CNT)));
  assert!(
    scope1.contains(&PROBE_SHARD),
    "shard {PROBE_SHARD} must hold persistent objects"
  );
  assert_shard_manifest(&dir)?;

  // Phase 2: drain and reopen on 2 cores without explicit shard_count.
  let (cfg2, pg2) = seedless_pg_cfg(&dir, 1)?;
  let peer2 = cfg2
    .node
    .peer_listen
    .ok_or("seedless node requires non-zero peer_listen")?;
  let admin2 = cfg2.admin_listen;
  let (stop_tx2, stop_rx2) = mpmc::null_async();
  let h2 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .name(String::from("sy1_41_fd1_phase2"))
    .spawn(move || run_topology_until_unpinned(cfg2, stop_rx2))?;
  wait_ready(admin2, Some(pg2))?;
  assert_single_obj_dir_only(&dir, 1);
  verify_pg_rows(pg2, "sy1-41-fd1-p2")?;
  cli_cfg.node.kv_peer_li = vec![peer2];
  cli_cfg.node.obj_peer_li = vec![peer_offset(peer2, 1)];
  verify_kv_readback(&cli_cfg, cli_roles, &recorded)?;
  drop(stop_tx2);
  join_topology(h2)?;
  assert_single_obj_dir_only(&dir, 1);
  assert_eq!(persisted_shard_format(&dir)?, durable);
  assert_eq!(shard_scope_ids(&dir)?, scope1, "shrink must not add shards");
  assert_shard_manifest(&dir)?;

  // Phase 3: reverse expansion to 4 cores keeps the same durable domain.
  let (cfg3, pg3) = seedless_pg_cfg(&dir, 3)?;
  let peer3 = cfg3
    .node
    .peer_listen
    .ok_or("seedless node requires non-zero peer_listen")?;
  let admin3 = cfg3.admin_listen;
  let (stop_tx3, stop_rx3) = mpmc::null_async();
  let h3 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .name(String::from("sy1_41_fd1_phase3"))
    .spawn(move || run_topology_until_unpinned(cfg3, stop_rx3))?;
  wait_ready(admin3, Some(pg3))?;
  assert_single_obj_dir_only(&dir, 3);
  verify_pg_rows(pg3, "sy1-41-fd1-p3")?;
  cli_cfg.node.kv_peer_li = vec![peer3];
  cli_cfg.node.obj_peer_li = vec![peer_offset(peer3, 1)];
  verify_kv_readback(&cli_cfg, cli_roles, &recorded)?;
  drop(stop_tx3);
  join_topology(h3)?;
  assert_single_obj_dir_only(&dir, 3);
  assert_eq!(persisted_shard_format(&dir)?, durable);
  assert_eq!(shard_scope_ids(&dir)?, scope1, "expand must not add shards");
  assert_shard_manifest(&dir)?;

  // Phase 4: an explicitly conflicting shard_count fails closed before serving or writing shards.
  let (mut bad_cfg, pg4) = seedless_pg_cfg(&dir, 1)?;
  bad_cfg.node.shard_count = Some(CONFLICT_SHARD_CNT);
  let bad_admin = bad_cfg.admin_listen;
  let (bad_stop_tx, bad_stop_rx) = mpmc::null_async();
  let bad_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .name(String::from("sy1_41_fd1_conflict"))
    .spawn(move || run_topology_until_unpinned(bad_cfg, bad_stop_rx))?;
  for _ in 0..150 {
    if bad_h.is_finished() {
      break;
    }
    std_sleep(Duration::from_millis(40));
  }
  if !bad_h.is_finished() {
    drop(bad_stop_tx);
    let _ = bad_h.join();
    let _ = (fs::remove_dir_all(&dir), fs::remove_dir_all(&cli_dir));
    return Err("conflicting shard_count must fail closed before serving".into());
  }
  let bad_res = bad_h
    .join()
    .map_err(|_| String::from("conflict topology thread panicked"))?;
  match bad_res {
    Err(err) => assert!(
      err.to_string().contains("shard format"),
      "conflicting shard_count must report a shard format conflict, got {err}"
    ),
    Ok(()) => assert!(
      TcpStream::connect(pg4).is_err() && TcpStream::connect(bad_admin).is_err(),
      "conflicting shard_count must never become ready"
    ),
  }
  assert_eq!(persisted_shard_format(&dir)?, durable);
  assert_eq!(
    shard_scope_ids(&dir)?,
    scope1,
    "conflict must not take over shards or create manifest edits"
  );
  let _ = (fs::remove_dir_all(&dir), fs::remove_dir_all(&cli_dir));
  Ok(())
}

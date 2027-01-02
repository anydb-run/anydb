use core::{error::Error, time::Duration};
use std::{
  fs,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::sst_obj_key;
use anydb_kv_format::{
  DEFAULT_BLOCK_SIZE, EntryKind, FOOTER_LEN, FilterKeyDomain, Manifest, SstFooter, SstMeta,
  encode_manifest,
};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_compact::{
  CompactScheduler, CompactionJobState, CompactionManifestFence, GcWatermark,
  PublishedManifestProof, SstId,
};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use anydb_srv::{
  config::build_cfg_from_dir_with_mask,
  role::{CompiledRoleMask, validate_node_roles},
  server::{
    node::{boot_node_obj, spawn_compact_worker},
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{Runtime, time::sleep};

use super::support::{
  ObservedObj, TestResult, build_raw_sst, build_sst, empty_matches, free_peer_block, free_tcp_port,
  seed_safegc_fixture, spawn_observed_obj_srv_local, sst_exists_in, unique_dir, write_nt,
};

#[test]
fn sy1_42_compact_worker_safe_gc_deletes_obsolete_sst_and_honors_grace_window() -> TestResult {
  let node_rs = include_str!("../../src/server/node.rs");
  assert!(
    !node_rs.contains("run_worker_loop("),
    "node.rs still invokes run_worker_loop directly"
  );
  assert!(
    node_rs.contains("run_worker_and_gc_loop("),
    "node.rs must wire run_worker_and_gc_loop"
  );

  // Phase A: compact.nt gc_grace_ms=60 deletes obsolete SST after grace while preserving live SST and KV snapshots.
  let dir_fast = unique_dir("safegc-fast")?;
  let work_dir = dir_fast.join("compact-scratch");
  let data_dir = dir_fast.join("data");
  let uds_dir = dir_fast.join("uds");
  fs::create_dir_all(&data_dir)?;
  fs::create_dir_all(&uds_dir)?;
  let peer_base = free_peer_block()?;
  let admin_port = free_tcp_port()?;
  let data_disp = data_dir.display();
  let uds_disp = uds_dir.display();
  let work_disp = work_dir.display();
  write_nt(
    &dir_fast,
    "node.nt",
    &format!(
      "node_id: 21\n\
       worker_core_cnt: 1\n\
       consensus_enabled: true\n\
       data_dir: {data_disp}\n\
       uds_dir: {uds_disp}\n\
       admin_listen: 127.0.0.1:{admin_port}\n\
       peer_listen: {peer_base}\n\
       consensus:\n  cluster_id: 1\n",
    ),
  )?;
  write_nt(&dir_fast, "obj.nt", "enabled: true\n")?;
  write_nt(
    &dir_fast,
    "compact.nt",
    &format!(
      "work_dir: {work_disp}\n\
       poll_ms: 40\n\
       heartbeat_ms: 60\n\
       lease_timeout_ms: 300\n\
       gc_grace_ms: 60\n\
       max_job_cnt: 2\n\
       bottommost_level: 5\n",
    ),
  )?;
  let cfg_fast =
    build_cfg_from_dir_with_mask(&empty_matches()?, &dir_fast, CompiledRoleMask::current())?;
  let roles_fast = validate_node_roles(&cfg_fast, CompiledRoleMask::current(), &[])?;

  Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 1);
    if let Some(dir) = cfg_fast.engine.shared.data_dir.as_deref() {
      let _ = mesh.plan_cache_budget_for_dir(dir);
    }
    let (obj_opt, mut hs) = boot_node_obj(&cfg_fast, roles_fast, 0, &stop).await?;
    if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
      &cfg_fast,
      roles_fast,
      WitnessBootOpts {
        node_id: 21,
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
      &cfg_fast,
      roles_fast,
      NodeKvBootOpts {
        node_id: 21,
        core_idx: 0,
        obj: obj_opt.clone(),
        mesh: Some(mesh),
      },
      &stop,
    )
    .await?;
    hs.extend(khs);
    let kv = kv_opt.ok_or("missing local kv")?;
    let obj = obj_opt.clone().ok_or("missing local obj")?;

    let fence = kv.shard_fence(b"k:sy1_42:snap")?;
    let mut write_txn = kv.begin(None).await?;
    write_txn.put(b"k:sy1_42:snap".to_vec(), b"snap-ok".to_vec())?;
    let _ = write_txn.commit(&[fence], None).await?;
    let snap_txn = kv.begin(None).await?;

    let scope = "88";
    let store = CompactionsStore::new(obj.clone(), scope);
    let m_fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 10,
    };
    let job = store
      .plan_jobs(ShardId::new(88), vec![SstId(1)], 1, m_fence, 10)
      .await?;
    let claimed = store
      .claim_job("seed-w", 20)
      .await?
      .ok_or("missing seeded claim")?;
    store
      .mark_compacted(claimed.id, "seed-w", claimed.epoch, vec![SstId(2)], 30)
      .await?;
    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(88),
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
    let sst1_bytes = build_sst(&[(b"a", EntryKind::Put, b"old")], DEFAULT_BLOCK_SIZE)?;
    let sst2_bytes = build_sst(&[(b"a", EntryKind::Put, b"live")], DEFAULT_BLOCK_SIZE)?;
    obj
      .put(
        &sst_obj_key(scope, SstId(1))?,
        &sst1_bytes,
        PutCond::if_absent(),
      )
      .await?;
    obj
      .put(
        &sst_obj_key(scope, SstId(2))?,
        &sst2_bytes,
        PutCond::if_absent(),
      )
      .await?;
    let m_key = ObjKey::parse("shard/88/manifest")?;
    let m_bytes = encode_manifest(&Manifest {
      shard_id: 88,
      epoch: 1,
      edit_seq: 2,
      next_sst_id: 10,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![SstMeta::new(
        2,
        1,
        (b"a".to_vec(), b"z".to_vec()),
        64,
        1,
        FilterKeyDomain::FullKey,
      )],
      checkpoints: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    })?;
    obj.put(&m_key, &m_bytes, PutCond::overwrite()).await?;

    assert!(
      !work_dir.exists(),
      "work_dir must not exist prior to spawn_compact_worker"
    );
    if let Some(ch) = spawn_compact_worker(&cfg_fast, roles_fast, 0, Some(obj.clone()), &stop)? {
      hs.push(ch);
    }
    assert!(
      !work_dir.exists(),
      "spawn_compact_worker must not create compact.nt work_dir"
    );

    let orphan_key = sst_obj_key(scope, SstId(1))?;
    let live_key = sst_obj_key(scope, SstId(2))?;
    let mut swept = false;
    for _ in 0..80 {
      if matches!(obj.head(&orphan_key).await, Err(ObjErr::NotFound)) {
        swept = true;
        break;
      }
      sleep(Duration::from_millis(50)).await;
    }
    assert!(
      swept,
      "obsolete SST 1 was not garbage collected after gc_grace_ms"
    );
    obj.head(&live_key).await?;
    assert_eq!(
      snap_txn.get(b"k:sy1_42:snap", None).await?.as_deref(),
      Some(b"snap-ok".as_slice()),
      "active KV snapshot read broke after safe GC"
    );
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }))?;

  // Phase B: Increasing compact.nt gc_grace_ms to 30000 prevents premature deletion.
  let dir_slow = unique_dir("safegc-slow")?;
  Runtime::new()?.block_on(Box::pin(async {
    let mem = MemObjStore::new();
    let obs = ObservedObj::new(mem.clone(), 0);
    let stop = Shutdown::new();
    let (srv_addr, srv_task) = spawn_observed_obj_srv_local(obs, &stop)?;
    write_nt(
      &dir_slow,
      "node.nt",
      &format!(
        "node_id: 22\n\
         kv_enabled: false\n\
         consensus_enabled: false\n\
         kv_peer_li:\n  - {srv_addr}\n\
         obj_peer_li:\n  - {srv_addr}\n",
      ),
    )?;
    write_nt(
      &dir_slow,
      "compact.nt",
      "poll_ms: 40\nheartbeat_ms: 60\nlease_timeout_ms: 300\ngc_grace_ms: 30000\nmax_job_cnt: 1\nbottommost_level: 6\n",
    )?;
    let cfg_slow =
      build_cfg_from_dir_with_mask(&empty_matches()?, &dir_slow, CompiledRoleMask::current())?;
    let roles_slow = validate_node_roles(&cfg_slow, CompiledRoleMask::current(), &[])?;

    seed_safegc_fixture(&mem, "88", 88).await?;
    let (obj_opt, mut hs) = boot_node_obj(&cfg_slow, roles_slow, 0, &stop).await?;
    if let Some(ch) = spawn_compact_worker(&cfg_slow, roles_slow, 0, obj_opt, &stop)? {
      hs.push(ch);
    }
    sleep(Duration::from_millis(650)).await;
    assert!(
      sst_exists_in(&mem, "88", 1).await?,
      "gc_grace_ms=30000 still deleted orphan SST prematurely"
    );
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    let _ = srv_task.await;
    Ok::<(), Box<dyn Error>>(())
  }))?;

  let _ = fs::remove_dir_all(&dir_fast);
  let _ = fs::remove_dir_all(&dir_slow);
  Ok(())
}

#[test]
fn sy1_42_compact_nt_all_knobs_affect_runtime_behavior() -> TestResult {
  // 1. poll_ms=5000 and lease_timeout_ms=60000 hold stale lease and minimize list polls.
  let dir_slow = unique_dir("compact-slow")?;
  Runtime::new()?.block_on(Box::pin(async {
    let mem_slow = MemObjStore::new();
    let obs_slow = ObservedObj::new(mem_slow.clone(), 0);
    let stop = Shutdown::new();
    let (srv_addr, srv_task) = spawn_observed_obj_srv_local(obs_slow.clone(), &stop)?;
    write_nt(
      &dir_slow,
      "node.nt",
      &format!(
        "node_id: 31\n\
         kv_enabled: false\n\
         consensus_enabled: false\n\
         kv_peer_li:\n  - {srv_addr}\n\
         obj_peer_li:\n  - {srv_addr}\n",
      ),
    )?;
    write_nt(
      &dir_slow,
      "compact.nt",
      "poll_ms: 5000\nheartbeat_ms: 50\nlease_timeout_ms: 60000\ngc_grace_ms: 60000\nmax_job_cnt: 1\nbottommost_level: 6\n",
    )?;
    let cfg_slow =
      build_cfg_from_dir_with_mask(&empty_matches()?, &dir_slow, CompiledRoleMask::current())?;
    let roles_slow = validate_node_roles(&cfg_slow, CompiledRoleMask::current(), &[])?;

    let store = CompactionsStore::new(mem_slow.clone(), "91");
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 10,
    };
    let stale_ms = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
      .saturating_sub(800);
    let _ = store
      .plan_jobs(ShardId::new(91), vec![SstId(1)], 1, fence, stale_ms)
      .await?;
    let _ = store
      .claim_job("dead-worker", stale_ms)
      .await?
      .ok_or("claim stale job")?;

    let (obj_opt, mut hs) = boot_node_obj(&cfg_slow, roles_slow, 0, &stop).await?;
    if let Some(ch) = spawn_compact_worker(&cfg_slow, roles_slow, 0, obj_opt, &stop)? {
      hs.push(ch);
    }
    sleep(Duration::from_millis(280)).await;
    let rec = store.load_record().await?;
    assert_eq!(
      rec.state.job_li[0].worker_id.as_deref(),
      Some("dead-worker"),
      "lease_timeout_ms=60000 reclaimed an 800ms lease prematurely"
    );
    assert!(
      obs_slow.list_cnt.get() <= 3,
      "poll_ms=5000 polled more frequently than configured"
    );
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    let _ = srv_task.await;
    Ok::<(), Box<dyn Error>>(())
  }))?;

  // 2. poll_ms=40, heartbeat_ms=25, lease_timeout_ms=200, max_job_cnt=2, bottommost_level=5.
  let dir_hi = unique_dir("compact-hi")?;
  Runtime::new()?.block_on(Box::pin(async {
    let mem_hi = MemObjStore::new();
    let obs_hi = ObservedObj::new(mem_hi.clone(), 45);
    let stop = Shutdown::new();
    let (srv_addr, srv_task) = spawn_observed_obj_srv_local(obs_hi.clone(), &stop)?;
    write_nt(
      &dir_hi,
      "node.nt",
      &format!(
        "node_id: 32\n\
         kv_enabled: false\n\
         consensus_enabled: false\n\
         kv_peer_li:\n  - {srv_addr}\n\
         obj_peer_li:\n  - {srv_addr}\n",
      ),
    )?;
    write_nt(
      &dir_hi,
      "compact.nt",
      "poll_ms: 40\nheartbeat_ms: 25\nlease_timeout_ms: 200\ngc_grace_ms: 60000\nmax_job_cnt: 2\nbottommost_level: 5\n",
    )?;
    let cfg_hi =
      build_cfg_from_dir_with_mask(&empty_matches()?, &dir_hi, CompiledRoleMask::current())?;
    let roles_hi = validate_node_roles(&cfg_hi, CompiledRoleMask::current(), &[])?;

    let mut entries = Vec::new();
    let owned_keys: Vec<Vec<u8>> = (0..52_u32)
      .map(|i| format!("key-{i:04}").into_bytes())
      .collect();
    for (idx, k) in owned_keys.iter().enumerate() {
      let kind = if idx == 0 {
        EntryKind::Delete
      } else {
        EntryKind::Put
      };
      let val: &[u8] = if idx == 0 { b"" } else { &[b'v'; 4096] };
      entries.push((k.as_slice(), kind, val));
    }
    let multi_block_sst = build_raw_sst(&entries, 4096)?;

    for (sid, scope) in [(101_u64, "101"), (102_u64, "102")] {
      mem_hi
        .put(
          &sst_obj_key(scope, SstId(1))?,
          &multi_block_sst,
          PutCond::if_absent(),
        )
        .await?;
      let store = CompactionsStore::new(mem_hi.clone(), scope);
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1,
        min_l0_ulid_ms: 10,
      };
      let stale_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .saturating_sub(800);
      let _ = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(sid),
          input_sst_li: vec![SstId(1)],
          target_level: 5,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: true,
          input_level_li: vec![(4, SstId(1))],
          now_ms: stale_ms,
        })
        .await?;
      let _ = store
        .claim_job("dead-worker", stale_ms)
        .await?
        .ok_or("claim stale 101/102")?;
    }

    let before_cas = obs_hi.compactions_cas_puts.get();
    let (obj_opt, mut hs) = boot_node_obj(&cfg_hi, roles_hi, 0, &stop).await?;
    if let Some(ch) = spawn_compact_worker(&cfg_hi, roles_hi, 0, obj_opt, &stop)? {
      hs.push(ch);
    }

    let s101 = CompactionsStore::new(mem_hi.clone(), "101");
    let s102 = CompactionsStore::new(mem_hi.clone(), "102");
    let mut done = false;
    for _ in 0..80 {
      let r1 = s101.load_record().await?;
      let r2 = s102.load_record().await?;
      if r1.state.job_li[0].state == CompactionJobState::Compacted
        && r2.state.job_li[0].state == CompactionJobState::Compacted
      {
        done = true;
        break;
      }
      sleep(Duration::from_millis(40)).await;
    }
    assert!(
      done,
      "jobs 101/102 were not reclaimed and compacted under lease_timeout_ms=200"
    );
    let after_cas = obs_hi.compactions_cas_puts.get();
    let delta = after_cas.saturating_sub(before_cas);
    assert!(
      delta > 4,
      "heartbeat_ms=25 did not emit progress heartbeats during multi-block merge: delta={delta}, sst_len={}, peak_inflight={}",
      multi_block_sst.len(),
      obs_hi.peak_inflight_reads.get()
    );
    assert!(
      obs_hi.peak_inflight_reads.get() >= 2,
      "max_job_cnt=2 did not run concurrent SST reads across scopes"
    );
    let r1 = s101.load_record().await?;
    let out_id = r1.state.job_li[0]
      .output_sst_li
      .first()
      .copied()
      .ok_or("missing compacted output SST id")?;
    let out_bytes = mem_hi.get(&sst_obj_key("101", out_id)?).await?.data;
    assert!(out_bytes.len() >= FOOTER_LEN, "output SST truncated");
    let footer = SstFooter::decode(&out_bytes[out_bytes.len() - FOOTER_LEN..])?;
    assert_eq!(
      footer.entry_cnt, 51,
      "bottommost_level=5 should drop Delete tombstone leaving 51 entries, got {}",
      footer.entry_cnt
    );

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
    let _ = srv_task.await;
    Ok::<(), Box<dyn Error>>(())
  }))?;

  let _ = fs::remove_dir_all(&dir_slow);
  let _ = fs::remove_dir_all(&dir_hi);
  Ok(())
}

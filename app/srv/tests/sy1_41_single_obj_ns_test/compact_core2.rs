//! Multi-core compaction integration test: shard 2 owned by core 2 is flushed and compacted by core 0.

use core::time::Duration;
use std::fs;

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_spi_compact::{CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore};
use anydb_spi_type::{Epoch, JobId, ShardId};
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node::{boot_node_obj, spawn_compact_worker},
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{rt::run_each_unpinned_with, time::sleep};
use hio_chan::mpmc;

use super::{
  Shutdown, TestResult, assert_single_obj_dir_only, base_daemon_cfg, find_key_for_shard,
  free_peer_block, unique_dir, write_shard_bulk,
};

/// Reads the highest manifest edit sequence persisted for shard 2 in the object store.
async fn manifest_edit_ver<B: ObjStore>(obj: &B) -> Result<u64, String> {
  let req = ListPageReq::prefix("shard/2/manifest.edit/", 256);
  let page = obj.list_page(&req).await.map_err(|e| e.to_string())?;
  let mut max_ver = 0_u64;
  for meta in &page.item_li {
    let raw = meta.key.as_str().strip_prefix("shard/2/manifest.edit/");
    if let Some(seq) = raw.and_then(|s| s.parse::<u64>().ok()) {
      max_ver = max_ver.max(seq);
    }
  }
  Ok(max_ver)
}

/// Waits for the single compaction job planned by the test and validates every output SST.
async fn await_compaction_job<B: ObjStore>(
  obj: &B,
  store: &CompactionsStore<B>,
  job_id: JobId,
  base_manifest_ver: u64,
) -> Result<u64, String> {
  let mut last_state = None;
  for _ in 0..480 {
    let st = store.load_latest().await.map_err(|e| e.to_string())?;
    // Foreign jobs in the shared store are ignored so the core 0 worker is never credited for them.
    let Some(job) = st.job_li.iter().find(|job| job.id == job_id) else {
      sleep(Duration::from_millis(25)).await;
      continue;
    };
    last_state = Some(job.state);
    // A commit can finish between polls, so a missed transient `Compacted` must be proven by the
    // manifest version it published; terminal states report immediately.
    let durable = match job.state {
      CompactionJobState::Compacted => true,
      CompactionJobState::Committed => match job.published_manifest_ver {
        Some(ver) if ver > base_manifest_ver => true,
        Some(ver) => {
          return Err(format!(
            "job {job_id} published manifest ver {ver}, not past {base_manifest_ver}"
          ));
        }
        None => return Err(format!("job {job_id} committed without manifest proof")),
      },
      CompactionJobState::Failed => {
        let reason = job.err_msg.as_deref().unwrap_or("no message");
        return Err(format!("job {job_id} failed: {reason}"));
      }
      CompactionJobState::Submitted | CompactionJobState::Running => false,
    };
    if !durable {
      sleep(Duration::from_millis(25)).await;
      continue;
    }
    let worker = job.worker_id.as_deref().unwrap_or_default();
    if !worker.ends_with("-core-0") {
      return Err(format!("job {job_id} ran outside core 0: {worker:?}"));
    }
    if job.output_sst_li.is_empty() {
      return Err(format!("job {job_id} became durable with no output SST"));
    }
    let mut total_out_bytes = 0_u64;
    for out_id in &job.output_sst_li {
      let out_key =
        ObjKey::parse(&format!("shard/2/sst/{:020}", out_id.0)).map_err(|e| e.to_string())?;
      let meta = obj.head(&out_key).await.map_err(|e| e.to_string())?;
      let out_data = obj.get(&out_key).await.map_err(|e| e.to_string())?;
      if meta.size_byte == 0 || out_data.data.is_empty() {
        return Err(format!("job {job_id} output {out_key} is empty"));
      }
      if out_data.meta.key != out_key || out_data.meta.size_byte != meta.size_byte {
        return Err(format!(
          "job {job_id} output {out_key} readback mismatch, head size {} and get size {}",
          meta.size_byte, out_data.meta.size_byte
        ));
      }
      total_out_bytes = total_out_bytes.saturating_add(meta.size_byte);
    }
    if job.state == CompactionJobState::Committed {
      // A committed job only counts once its manifest edit is readable from the object store.
      let live_ver = manifest_edit_ver(obj).await?;
      if live_ver <= base_manifest_ver {
        return Err(format!(
          "job {job_id} manifest {live_ver} <= {base_manifest_ver}"
        ));
      }
    }
    return Ok(total_out_bytes);
  }
  Err(format!(
    "core 0 compact worker timed out on job {job_id}, state {last_state:?}"
  ))
}

#[test]
fn sy1_41_worker_core2_kv_shard_objects_compacted_by_role_compact() -> TestResult {
  let dir = unique_dir("compact_core2")?;
  let peer_base = free_peer_block()?;
  let mut cfg = base_daemon_cfg(&dir, 4, 1, true)?;
  cfg.node.enabled_role_li = vec![
    NodeRole::Obj,
    NodeRole::Kv,
    NodeRole::Consensus,
    NodeRole::Compact,
  ];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(4);
  cfg.node.init_shard_li = Some(vec![0, 1, 2, 3]);
  cfg.node.compact_poll_ms = 40;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let mesh = KvNodeMesh::new(4, 4);
  if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
    let _ = mesh.plan_cache_budget_for_dir(dir);
  }
  let (done_tx, done_rx) = mpmc::bounded_async::<()>(4);

  struct DoneGuard(Option<hio_chan::MAsyncTx<mpmc::Ring<()>>>);
  impl Drop for DoneGuard {
    fn drop(&mut self) {
      if let Some(tx) = self.0.take() {
        for _ in 0..3 {
          let _ = tx.try_send(());
        }
      }
    }
  }

  let outcome_li = run_each_unpinned_with(
    4,
    |_, _, b| b,
    move |ctx| {
      let c = cfg.clone();
      let m = mesh.clone();
      let d_tx = (ctx.core_idx == 2).then(|| done_tx.clone());
      let d_rx = (ctx.core_idx != 2).then(|| done_rx.clone());
      async move {
        let stop = Shutdown::new();
        let (obj_opt, mut hs) = boot_node_obj(&c, roles, ctx.core_idx, &stop)
          .await
          .map_err(|e| e.to_string())?;
        if let Some(wh) = boot_node_witness_with_relay_and_cluster_identity(
          &c,
          roles,
          WitnessBootOpts {
            node_id: 1,
            core_idx: ctx.core_idx,
            relay: Some(m.witness().clone()),
            cluster_identity: None,
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?
        {
          hs.push(wh);
        }
        let (kv_opt, khs) = boot_node_kv_with_mesh(
          &c,
          roles,
          NodeKvBootOpts {
            node_id: 1,
            core_idx: ctx.core_idx,
            obj: obj_opt.clone(),
            mesh: Some(m),
          },
          &stop,
        )
        .await
        .map_err(|e| e.to_string())?;
        hs.extend(khs);
        let obj = obj_opt.ok_or_else(|| String::from("missing obj backend"))?;
        let kv = kv_opt.ok_or_else(|| String::from("missing kv backend"))?;

        if ctx.core_idx == 0
          && let Some(compact_h) = spawn_compact_worker(&c, roles, 0, Some(obj.clone()), &stop)
            .map_err(|e| e.to_string())?
        {
          hs.push(compact_h);
        }

        let mut core2_summary = None;
        if ctx.core_idx == 2 {
          let _done_guard = DoneGuard(d_tx);
          // Shard 2 is owned by worker core 2 (`2 % 4 == 2`); write > 8*16 MiB (max_imm_layers=4) to trigger >= 2 SST flushes.
          let s2_key = find_key_for_shard(&kv, 2, "c2").map_err(|e| e.to_string())?;
          let fence = [kv.shard_fence(&s2_key).map_err(|e| format!("{e:?}"))?];
          write_shard_bulk(&kv, 2, "c2-bulk", 32_768, 92, &fence).await?;

          let mut sst_ids = Vec::new();
          for _ in 0..160 {
            let req = ListPageReq::prefix("shard/2/sst/", 32);
            let page = obj.list_page(&req).await.map_err(|e| e.to_string())?;
            sst_ids.clear();
            for meta in &page.item_li {
              if let Some(raw_id) = meta.key.as_str().strip_prefix("shard/2/sst/")
                && let Ok(id) = raw_id.parse::<u64>()
              {
                sst_ids.push(SstId(id));
              }
            }
            if sst_ids.len() >= 2 {
              break;
            }
            sleep(Duration::from_millis(25)).await;
          }
          if sst_ids.len() < 2 {
            return Err(format!(
              "expected >= 2 SSTs flushed by core 2, got {}",
              sst_ids.len()
            ));
          }

          // Persisted manifest edits observed before planning bound any later commit proof.
          let live_manifest_ver = manifest_edit_ver(&obj).await?;
          let comp_store = CompactionsStore::new(obj.clone(), "2");
          let planned = comp_store
            .plan_job_with_meta(PlanJobOpts {
              shard: ShardId::new(2),
              input_sst_li: sst_ids.clone(),
              target_level: 6,
              fence: CompactionManifestFence {
                compactor_epoch: Epoch(1),
                manifest_ver: 1,
                min_l0_ulid_ms: 1,
              },
              tier_spec: None,
              key_range: CompactionRange::full(),
              max_output_bytes: 0,
              can_drop_tombstones: false,
              input_level_li: sst_ids.iter().map(|&id| (0_u8, id)).collect(),
              now_ms: 100,
            })
            .await
            .map_err(|e| e.to_string())?;

          // Only the job planned above may satisfy this check; the helper rejects foreign jobs.
          let proof_base = planned.manifest_ver.max(live_manifest_ver);
          let out_size_byte =
            await_compaction_job(&obj, &comp_store, planned.id, proof_base).await?;
          core2_summary = Some((sst_ids.len(), out_size_byte));
        } else if let Some(rx) = d_rx {
          let _ = rx.recv().await;
        }

        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        Ok::<Option<(usize, u64)>, String>(core2_summary)
      }
    },
  )?;
  let mut core2_verified = None;
  for res in outcome_li {
    if let Some(summary) = res? {
      core2_verified = Some(summary);
    }
  }
  let (in_sst_cnt, out_size_byte) = core2_verified.ok_or("missing core 2 compaction summary")?;
  assert!(in_sst_cnt >= 2);
  assert!(out_size_byte > 0);
  assert_single_obj_dir_only(&dir, 3);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

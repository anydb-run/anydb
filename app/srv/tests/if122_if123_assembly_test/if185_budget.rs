#[cfg(feature = "role-kv")]
#[test]
fn if185_cache_budget_probes_once_in_startup_plan_and_caps_total() {
  use core::cell::Cell;

  use anydb_srv::server::node_kv::{KvNodeMesh, plan_cache_budget};

  const MIB: usize = 1024 * 1024;
  const GIB: u64 = 1024 * 1024 * 1024;

  // 1, 4, 64 selected cores each run the probe at most once during planning.
  for cores in [1_usize, 4, 64] {
    let probe_cnt = Cell::new(0_usize);
    let mesh = KvNodeMesh::new_with_mem_probe(cores, cores as u32, || {
      probe_cnt.set(probe_cnt.get() + 1);
      Some(4 * GIB)
    });
    assert_eq!(
      probe_cnt.get(),
      1,
      "planning must probe memory at most once for {cores} cores"
    );
    let budget = mesh
      .cache_budget()
      .expect("4 GiB across selected cores is valid");
    let total_dram = budget.dram_cap.saturating_mul(cores);
    assert!(
      total_dram <= usize::try_from(GIB).unwrap(),
      "total DRAM budget {total_dram} exceeded 1 GiB for {cores} cores"
    );
  }

  // Simulated 4 GiB / 64 cores yields 16 MiB/core (1 GiB total), never inflated to 64 MiB/core (4 GiB total).
  let b64 = plan_cache_budget(64, Some(4 * GIB)).expect("4 GiB / 64 cores valid");
  assert_eq!(b64.dram_cap, 16 * MIB);
  assert_eq!(b64.dram_cap * 64, 1024 * MIB);

  // Insufficient total memory for 64 cores returns diagnosable error instead of exceeding total/4.
  let err_low = plan_cache_budget(64, Some(512 * 1024 * 1024))
    .expect_err("512 MiB across 64 cores below minimum per-core cache budget must reject");
  assert!(
    err_low.contains("below minimum KV cache budget"),
    "{err_low}"
  );

  // Probe failure refuses silent budget expansion.
  let probe_fail_cnt = Cell::new(0_usize);
  let fail_mesh = KvNodeMesh::new_with_mem_probe(4, 4, || {
    probe_fail_cnt.set(probe_fail_cnt.get() + 1);
    None
  });
  assert_eq!(probe_fail_cnt.get(), 1);
  let err_probe = fail_mesh
    .cache_budget()
    .expect_err("probe failure must not silently expand budget");
  assert!(
    err_probe.to_string().contains("memory probe failed"),
    "{err_probe}"
  );
}

#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
#[test]
fn if185_worker_core_kv_boot_performs_zero_sync_probes_and_propagates_budget_error() {
  use core::cell::Cell;
  use std::{
    env, fs,
    path::PathBuf,
    process,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_net::Shutdown;
  use anydb_spi_kv::KvStore;
  use anydb_srv::{
    error::Error as SrvError,
    role::{CompiledRoleMask, NodeRole, validate_node_roles},
    server::{
      node::boot_node_obj,
      node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
      node_witness::boot_node_witness_with_relay,
    },
  };
  use hio::rt::run_each_unpinned_with;
  use hio_chan::mpmc;

  use crate::common::{base_cfg_without_dir, free_peer_block, free_tcp_port};

  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir: PathBuf = env::temp_dir().join(format!(
    "anydb-if185-boot-{}-{nonce}-{}",
    process::id(),
    free_tcp_port()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");

  let mut cfg = base_cfg_without_dir(vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]);
  cfg.conf_dir = dir.clone();
  cfg.engine.data_dir = Some(dir.clone());
  cfg.engine.worker_core_cnt = 2;
  cfg.node.peer_listen = Some(free_peer_block());
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");

  // Failed probe rejects worker core KV boot cleanly before opening region cache.
  let fail_mesh = KvNodeMesh::new_with_mem_probe(1, 2, || None);
  let fail_cfg = cfg.clone();
  hio::Runtime::new().expect("rt fail").block_on(async {
    let stop = Shutdown::new();
    let res = boot_node_kv_with_mesh(
      &fail_cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: None,
        mesh: Some(fail_mesh),
      },
      &stop,
    )
    .await;
    assert!(
      matches!(
        res,
        Err(SrvError::Invalid(ref msg)) if msg.contains("memory") || msg.contains("probe")
      ),
      "failed memory probe must reject KV boot: {:?}",
      res.err()
    );
  });

  // 2-core boot consumes the single startup-planned budget with 0 probes inside worker cores.
  let probe_cnt = Cell::new(0_usize);
  let mesh = KvNodeMesh::new_with_mem_probe(2, 2, || {
    probe_cnt.set(probe_cnt.get() + 1);
    Some(4 * 1024 * 1024 * 1024)
  });
  assert_eq!(probe_cnt.get(), 1);

  let (c0_tx, c0_rx) = mpmc::one_async::<bool>();
  let (c1_tx, c1_rx) = mpmc::one_async::<bool>();
  let out_li = run_each_unpinned_with(
    2,
    |_, _, b| b,
    move |ctx| {
      let c = cfg.clone();
      let m = mesh.clone();
      let tx = if ctx.core_idx == 0 {
        c0_tx.clone()
      } else {
        c1_tx.clone()
      };
      let rx = if ctx.core_idx == 0 {
        c1_rx.clone()
      } else {
        c0_rx.clone()
      };
      async move {
        let stop = Shutdown::new();
        let mut hs = Vec::new();
        let boot_res: Result<(), String> = async {
          let (obj_opt, obj_hs) = boot_node_obj(&c, roles, ctx.core_idx, &stop)
            .await
            .map_err(|e| e.to_string())?;
          hs.extend(obj_hs);
          if let Some(wh) = boot_node_witness_with_relay(
            &c,
            roles,
            1,
            ctx.core_idx,
            Some(m.witness().clone()),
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
              obj: obj_opt,
              mesh: Some(m),
            },
            &stop,
          )
          .await
          .map_err(|e| e.to_string())?;
          hs.extend(khs);
          let kv = kv_opt.ok_or_else(|| String::from("expected KV backend"))?;
          let _ = kv.epoch();
          Ok(())
        }
        .await;
        match boot_res {
          Ok(()) => {
            let _ = tx.try_send(true);
            let _ = rx.recv().await;
            stop.trigger();
            for h in hs {
              let _ = h.await;
            }
            Ok::<(), String>(())
          }
          Err(err) => {
            let _ = tx.try_send(false);
            stop.trigger();
            for h in hs {
              let _ = h.await;
            }
            Err(err)
          }
        }
      }
    },
  )
  .expect("run 2-core boot");
  for res in out_li {
    res.expect("worker core kv boot succeeded");
  }
  assert_eq!(probe_cnt.get(), 1);
  let _ = fs::remove_dir_all(&dir);
}

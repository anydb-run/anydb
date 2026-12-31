#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
use std::{error::Error as StdError, path::Path};

#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
use anydb_srv::server::node_kv::KvNodeMesh;

#[cfg(feature = "role-kv")]
use crate::common::test_reject;
use crate::common::{TestResult, test_ctx};

#[cfg(feature = "role-kv")]
#[test]
fn if185_cache_budget_probes_once_in_startup_plan_and_caps_total() -> TestResult {
  use core::cell::Cell;
  use std::{
    path::Path,
    sync::{
      Arc,
      atomic::{AtomicUsize, Ordering},
    },
  };

  use anydb_srv::server::node_kv::{KvNodeMesh, plan_cache_budget};
  use hio::rt::run_each_unpinned_with;

  const MIB: usize = 1024 * 1024;
  const GIB: u64 = 1024 * 1024 * 1024;

  // 1, 4, 64 selected cores repeat 3 deterministic rounds with at most one probe each.
  let mut base = None;
  for _round in 0..3 {
    let mut li = Vec::new();
    for cores in [1_usize, 4, 64] {
      let probe_cnt = Arc::new(AtomicUsize::new(0));
      let disk_probe_cnt = Arc::new(AtomicUsize::new(0));
      let mesh = KvNodeMesh::new_with_probes(
        cores,
        cores as u32,
        || {
          probe_cnt.fetch_add(1, Ordering::SeqCst);
          Some(4 * GIB)
        },
        || {
          disk_probe_cnt.fetch_add(1, Ordering::SeqCst);
          Some(64 * GIB)
        },
      );
      assert_eq!(disk_probe_cnt.load(Ordering::SeqCst), 1);
      assert_eq!(
        probe_cnt.load(Ordering::SeqCst),
        1,
        "planning must probe memory at most once for {cores} cores"
      );
      let budget = mesh.cache_budget()?;
      let total_dram = budget.dram_cap.saturating_mul(cores);
      let dir = Path::new("if185-injected-disk-budget");
      let cloned = mesh.clone();
      for cached_mesh in [&mesh, &cloned] {
        let cached = cached_mesh.plan_cache_budget_for_dir(dir)?;
        assert_eq!(cached.dram_cap, budget.dram_cap);
        assert_eq!(cached.region_byte, budget.region_byte);
        assert_eq!(cached.region_cnt, budget.region_cnt);
      }
      assert_eq!(probe_cnt.load(Ordering::SeqCst), 1);
      assert_eq!(disk_probe_cnt.load(Ordering::SeqCst), 1);
      let gib = test_ctx(usize::try_from(GIB), "gib")?;
      assert!(
        total_dram <= gib,
        "total DRAM budget {total_dram} exceeded 1 GiB for {cores} cores"
      );
      let mem_count = Arc::clone(&probe_cnt);
      let disk_count = Arc::clone(&disk_probe_cnt);
      let out_li = test_ctx(
        run_each_unpinned_with(
          cores,
          |_, _, builder| builder,
          move |_| {
            let mesh = mesh.clone();
            let mem_count = Arc::clone(&mem_count);
            let disk_count = Arc::clone(&disk_count);
            async move {
              let before = (
                mem_count.load(Ordering::SeqCst),
                disk_count.load(Ordering::SeqCst),
              );
              let plan = match mesh.resolve_cache_budget_for_dir(dir) {
                Ok(plan) => plan,
                Err(err) => return Err(format!("worker cached budget: {err}")),
              };
              Ok::<_, String>((
                plan,
                before,
                (
                  mem_count.load(Ordering::SeqCst),
                  disk_count.load(Ordering::SeqCst),
                ),
              ))
            }
          },
        ),
        "simulated worker loops",
      )?;
      assert_eq!(out_li.len(), cores);
      let mut disk_total = 0;
      for item in out_li {
        let (plan, before, after) = test_ctx(item, "worker cached budget")?;
        assert_eq!(before, (1, 1));
        assert_eq!(after, before, "worker must not probe");
        disk_total += plan.disk_total_cap();
      }
      assert!(disk_total <= 64 * GIB / 4);
      assert_eq!(probe_cnt.load(Ordering::SeqCst), 1);
      assert_eq!(disk_probe_cnt.load(Ordering::SeqCst), 1);
      let sub = budget.sub_budget_for_cores(cores);
      let payload = sub.wal_cache_byte
        + sub.fixed_buf_byte
        + sub.write_buf_byte
        + sub.index_byte
        + sub.admit_byte
        + sub.write_queue_byte
        + sub.block_cache_byte;
      assert_eq!(
        (payload, sub.payload_total_byte()),
        (budget.dram_cap, budget.dram_cap)
      );
      li.push((cores, budget, sub));
    }
    assert_eq!(*base.get_or_insert_with(|| li.clone()), li);
  }

  // Simulated 4 GiB / 64 cores yields 16 MiB/core (1 GiB total), never inflated to 64 MiB/core (4 GiB total).
  let b64 = test_ctx(
    plan_cache_budget(64, Some(4 * GIB)),
    "4 GiB / 64 cores valid",
  )?;
  assert_eq!(b64.dram_cap, 16 * MIB);
  assert_eq!(b64.dram_cap * 64, 1024 * MIB);

  // Insufficient total memory for 64 cores returns diagnosable error instead of exceeding total/4.
  let err_low = test_reject(plan_cache_budget(64, Some(512 * 1024 * 1024)), "low cache")?;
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
  let err_probe = test_reject(fail_mesh.cache_budget(), "probe failure")?;
  assert!(
    err_probe.to_string().contains("memory probe failed"),
    "{err_probe}"
  );
  Ok(())
}

#[cfg(feature = "role-kv")]
#[test]
fn if185_disk_probe_failure_and_small_capacity_stay_cached() -> TestResult {
  use core::cell::Cell;
  use std::path::Path;

  use anydb_srv::server::node_kv::KvNodeMesh;

  const GIB: u64 = 1024 * 1024 * 1024;

  for _round in 0..3 {
    for avail in [None, Some(0), Some(256 * 1024)] {
      let mem_cnt = Cell::new(0_usize);
      let disk_cnt = Cell::new(0_usize);
      let mesh = KvNodeMesh::new_with_probes(
        4,
        4,
        || {
          mem_cnt.set(mem_cnt.get() + 1);
          Some(4 * GIB)
        },
        || {
          disk_cnt.set(disk_cnt.get() + 1);
          avail
        },
      );
      assert_eq!((mem_cnt.get(), disk_cnt.get()), (1, 1));
      let dir = Path::new("if185-failed-disk-budget");
      let first = test_reject(mesh.plan_cache_budget_for_dir(dir), "disk capacity")?;
      assert!(first.contains("disk"), "unexpected disk rejection: {first}");
      let cloned = mesh.clone();
      let repeated = test_reject(cloned.plan_cache_budget_for_dir(dir), "disk cached")?;
      assert_eq!(first, repeated);
      assert_eq!((mem_cnt.get(), disk_cnt.get()), (1, 1));
    }
  }
  Ok(())
}

#[cfg(feature = "role-kv")]
#[test]
fn if185_memory_error_remains_cached_with_startup_disk_probe() -> TestResult {
  use core::cell::Cell;
  use std::path::Path;

  use anydb_srv::server::node_kv::KvNodeMesh;

  const MIB: u64 = 1024 * 1024;

  for _round in 0..3 {
    for mem_byte in [None, Some(0), Some(512 * MIB)] {
      let mem_cnt = Cell::new(0_usize);
      let disk_cnt = Cell::new(0_usize);
      let mesh = KvNodeMesh::new_with_probes(
        64,
        64,
        || {
          mem_cnt.set(mem_cnt.get() + 1);
          mem_byte
        },
        || {
          disk_cnt.set(disk_cnt.get() + 1);
          Some(64 * 1024 * MIB)
        },
      );
      assert_eq!((mem_cnt.get(), disk_cnt.get()), (1, 1));
      let dir = Path::new("if185-memory-error");
      let first = test_reject(mesh.plan_cache_budget_for_dir(dir), "memory capacity")?;
      assert!(
        first.contains("memory"),
        "unexpected memory rejection: {first}"
      );
      let cloned = mesh.clone();
      let cached = test_reject(cloned.plan_cache_budget_for_dir(dir), "memory cached")?;
      assert_eq!(first, cached);
      assert_eq!((mem_cnt.get(), disk_cnt.get()), (1, 1));
    }
  }
  Ok(())
}

#[cfg(feature = "role-kv")]
#[test]
fn if185_sub_budget_conserves_payload_and_keeps_core_grants_independent() -> TestResult {
  use anydb_srv::server::node_kv::{CacheBudgetPlan, CacheSubBudget};

  const MIB: usize = 1024 * 1024;
  let plan = CacheBudgetPlan {
    dram_cap: 128 * MIB,
    region_cnt: 4,
    region_byte: 32 * MIB as u64,
  };
  let hot = plan.sub_budget_for_cores(4);
  let cold = plan.sub_budget_for_cores(4);
  assert_eq!(hot, cold, "cold cores must not donate their startup grant");
  assert_eq!(hot.payload_total_byte(), plan.dram_cap);
  assert_eq!(hot.wal_cache_byte, 16 * MIB);
  assert_eq!(
    hot.fixed_buf_byte,
    hot.fixed_buf_slot_cnt * hot.fixed_buf_block_byte
  );
  assert!(hot.block_cache_byte > 0 && hot.index_byte > 0 && hot.admit_byte > 0);
  assert!(hot.write_queue_byte > 0 && hot.write_queue_item_cnt > 0);
  assert_eq!(hot.extra_resident_byte(), hot.recover_window_byte);
  assert!(hot.extra_resident_byte() > 0);
  assert_eq!(hot.daily_write_byte(), hot.write_rate_bps * 86_400);
  assert_eq!(hot.write_rate_bps * 4, plan.sub_budget().write_rate_bps);
  assert!(hot.write_burst_byte <= hot.write_queue_byte as u64);
  assert!(hot.write_buf_byte < plan.region_byte as usize);
  for zero in [
    CacheBudgetPlan {
      dram_cap: 0,
      ..plan
    },
    CacheBudgetPlan {
      region_cnt: 0,
      ..plan
    },
    CacheBudgetPlan {
      region_byte: 0,
      ..plan
    },
  ] {
    let sub = zero.sub_budget();
    assert_eq!(sub, CacheSubBudget::default());
    assert_eq!(sub.payload_total_byte(), 0);
    assert_eq!(sub.extra_resident_byte(), 0);
    assert_eq!(sub.daily_write_byte(), 0);
  }
  assert_eq!(hot.validate_for_plan(&plan), Ok(()));
  let mut over = hot;
  over.block_cache_byte = over.block_cache_byte.saturating_add(1);
  let over_err = test_reject(over.validate_for_plan(&plan), "payload over grant")?;
  assert!(
    over_err.contains("exceeds DRAM grant"),
    "payload over grant must reject: {over_err}"
  );
  let mut bad_fixed = hot;
  bad_fixed.fixed_buf_byte = bad_fixed.fixed_buf_byte.saturating_add(1);
  assert!(bad_fixed.validate_for_plan(&plan).is_err());
  Ok(())
}

#[cfg(feature = "role-kv")]
#[test]
fn if185_host_mem_override_isolated() -> TestResult {
  use std::{env, ffi::OsString, process::Command};

  use anydb_srv::server::node_kv::probe_host_mem_bytes;

  use crate::common::test_err;

  const CHILD: &str = "ANYDB_IF185_MEM_CHILD";
  if let Some(expected) = env::var_os(CHILD) {
    let Some(expected) = expected.to_str() else {
      return Err(test_err("child expected value", "non-UTF8"));
    };
    let expected = if expected == "none" {
      None
    } else {
      Some(4_294_967_296)
    };
    assert_eq!(probe_host_mem_bytes(), expected);
    return Ok(());
  }
  let mut case_li = vec![
    (OsString::from("not-a-number"), "none"),
    (OsString::from(""), "none"),
    (OsString::from("   "), "none"),
    (OsString::from("-1"), "none"),
    (OsString::from("18446744073709551616"), "none"),
    (OsString::from("0"), "none"),
    (OsString::from(" 4294967296 "), "valid"),
  ];
  #[cfg(unix)]
  {
    use std::os::unix::ffi::OsStringExt;
    case_li.push((OsString::from_vec(vec![0xff]), "none"));
  }
  for (raw, expected) in case_li {
    let output = Command::new(test_ctx(env::current_exe(), "test executable")?)
      .args([
        "if185_host_mem_override_isolated",
        "--nocapture",
        "--test-threads=1",
      ])
      .env(CHILD, expected)
      .env("ANYDB_HOST_MEM_BYTES", raw)
      .output()
      .map_err(|err| test_err("isolated memory probe child", err))?;
    assert!(
      output.status.success(),
      "child failed: {}",
      String::from_utf8_lossy(&output.stderr)
    );
    assert!(
      String::from_utf8_lossy(&output.stdout).contains("1 passed"),
      "child must execute the probe test"
    );
  }
  Ok(())
}

#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
fn if185_assert_boot_rejected(dir: &Path, mesh: KvNodeMesh) -> TestResult {
  use anydb_net::Shutdown;
  use anydb_srv::{
    error::Error,
    role::{CompiledRoleMask, NodeRole, validate_node_roles},
    server::node_kv::{NodeKvBootOpts, boot_node_kv_with_mesh},
  };

  use crate::common::{base_cfg_without_dir, free_peer_block, test_ctx, test_err};

  let mut cfg = base_cfg_without_dir(vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus])?;
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.conf_dir = dir.to_path_buf();
  cfg.node.peer_listen = Some(free_peer_block()?);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let _ = mesh.plan_cache_budget_for_dir(dir);
  let rt = test_ctx(hio::Runtime::new(), "rejection runtime")?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let result = boot_node_kv_with_mesh(
      &cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: None,
        mesh: Some(mesh),
      },
      &stop,
    )
    .await;
    let Err(Error::Invalid(message)) = result else {
      return Err(test_err(
        "capacity rejection",
        "expected capacity rejection before cache open",
      ));
    };
    assert!(
      !message.contains("ObjStore"),
      "capacity must fail before object-store validation: {message}"
    );
    assert!(
      message.contains("memory") || message.contains("disk") || message.contains("data_dir"),
      "unexpected boot rejection: {message}"
    );
    Ok::<(), Box<dyn StdError>>(())
  }))?;
  assert!(
    !dir.join("cache-core-0").exists(),
    "rejection must not create cache files"
  );
  Ok(())
}

#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
#[test]
fn if185_startup_rejects_bad_capacity_and_directory_without_cache_files() -> TestResult {
  use std::{fs, path::Path};

  use anydb_srv::server::node_kv::{KvNodeMesh, plan_cache_budget_with_regions};

  use crate::common::{test_err, unique_dir};

  const GIB: u64 = 1024 * 1024 * 1024;
  for _round in 0..3 {
    for (mem, disk) in [
      (None, Some(GIB)),
      (Some(0), Some(GIB)),
      (Some(GIB), Some(0)),
      (Some(GIB), Some(256 * 1024)),
    ] {
      let root = unique_dir("if185_reject_capacity")?;
      let dir = root.join("data");
      if185_assert_boot_rejected(&dir, KvNodeMesh::new_with_probes(1, 1, || mem, || disk))?;
      assert!(
        !dir.exists(),
        "capacity rejection must not create data directory"
      );
      fs::remove_dir(root).map_err(|err| test_err("remove capacity fixture", err))?;
    }
    if185_assert_boot_rejected(
      Path::new(""),
      KvNodeMesh::new_with_mem_probe(1, 1, || Some(GIB)),
    )?;
    let root = unique_dir("if185_reject_file")?;
    let dir = root.join("file");
    fs::write(&dir, b"not a directory").map_err(|err| test_err("directory blocker", err))?;
    if185_assert_boot_rejected(&dir, KvNodeMesh::new_with_mem_probe(1, 1, || Some(GIB)))?;
    assert!(dir.is_file());
    fs::remove_file(&dir).map_err(|err| test_err("remove blocker", err))?;
    fs::remove_dir(root).map_err(|err| test_err("remove file fixture", err))?;

    let root = unique_dir("if185_reject_region")?;
    let dir = root.join("data");
    // Production boot cannot inject a custom plan, so reject the invalid plan at its public planner.
    let error = test_reject(
      plan_cache_budget_with_regions(1, Some(GIB), 1, Some(GIB)),
      "one region",
    )?;
    assert!(error.contains("region_cnt"));
    assert!(!dir.exists());
    assert!(!dir.join("cache-core-0").exists());
    fs::remove_dir(root).map_err(|err| test_err("remove region fixture", err))?;
  }
  Ok(())
}

#[cfg(all(
  unix,
  feature = "role-kv",
  feature = "role-obj",
  feature = "role-consensus"
))]
#[test]
fn if185_startup_rejects_unreadable_directory_without_cache_files() -> TestResult {
  use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};

  use anydb_srv::server::node_kv::KvNodeMesh;

  use crate::common::{test_err, unique_dir};

  // SAFETY: geteuid has no arguments and cannot invalidate Rust memory.
  if unsafe { libc::geteuid() } == 0 {
    return Ok(());
  }
  struct RestoreDir(PathBuf);
  impl Drop for RestoreDir {
    fn drop(&mut self) {
      let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o700));
      let _ = fs::remove_dir_all(&self.0);
    }
  }
  for _round in 0..3 {
    let dir = unique_dir("if185_reject_permission")?;
    let _restore = RestoreDir(dir.clone());
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o000))
      .map_err(|err| test_err("remove access", err))?;
    if185_assert_boot_rejected(
      &dir,
      KvNodeMesh::new_with_mem_probe(1, 1, || Some(1024 * 1024 * 1024)),
    )?;
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
      .map_err(|err| test_err("restore access", err))?;
    assert!(!dir.join("cache-core-0").exists());
    let entries = fs::read_dir(&dir).map_err(|err| test_err("read restored directory", err))?;
    assert_eq!(entries.count(), 0);
    fs::remove_dir(&dir).map_err(|err| test_err("remove empty directory", err))?;
  }
  Ok(())
}

#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
#[test]
fn if185_worker_core_kv_boot_performs_zero_sync_probes_and_propagates_budget_error() -> TestResult {
  use std::{
    fs,
    sync::{
      Arc,
      atomic::{AtomicUsize, Ordering},
    },
  };

  use anydb_net::Shutdown;
  use anydb_spi_kv::KvStore;
  use anydb_srv::{
    error::Error as SrvError,
    role::{CompiledRoleMask, NodeRole, validate_node_roles},
    server::{
      bootstrap::await_listener_li,
      node::boot_node_obj,
      node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh, probe_dir_avail_bytes},
      node_witness::boot_node_witness_with_relay,
    },
  };
  use hio::rt::run_each_unpinned_with;
  use hio_chan::mpmc;

  use crate::common::{node_cfg, test_ctx, unique_dir};

  let dir = unique_dir("if185_boot")?;
  let mut cfg = node_cfg(&dir, vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus])?;
  cfg.engine.shared.worker_core_cnt = 2;
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;

  // Failed probe rejects worker core KV boot cleanly before opening region cache.
  let fail_mesh = KvNodeMesh::new_with_mem_probe(1, 2, || None);
  let fail_cfg = cfg.clone();
  let fail_rt = test_ctx(hio::Runtime::new(), "rt fail")?;
  fail_rt.block_on(Box::pin(async {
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
  }));

  // 2-core boot consumes both startup probes without probing again in workers.
  let probe_cnt = Arc::new(AtomicUsize::new(0));
  let disk_probe_cnt = Arc::new(AtomicUsize::new(0));
  let mesh = KvNodeMesh::new_with_probes(
    2,
    2,
    || {
      probe_cnt.fetch_add(1, Ordering::SeqCst);
      Some(4 * 1024 * 1024 * 1024)
    },
    || {
      disk_probe_cnt.fetch_add(1, Ordering::SeqCst);
      probe_dir_avail_bytes(&dir)
    },
  );
  assert_eq!(probe_cnt.load(Ordering::SeqCst), 1);
  assert_eq!(disk_probe_cnt.load(Ordering::SeqCst), 1);

  test_ctx(mesh.plan_cache_budget_for_dir(&dir), "pre-loop budget plan")?;
  let worker_mem_count = Arc::clone(&probe_cnt);
  let worker_disk_count = Arc::clone(&disk_probe_cnt);
  let (c0_tx, c0_rx) = mpmc::one_async::<bool>();
  let (c1_tx, c1_rx) = mpmc::one_async::<bool>();
  let out_li = test_ctx(
    run_each_unpinned_with(
      2,
      |_, _, b| b,
      move |ctx| {
        let c = cfg.clone();
        let mem_count = Arc::clone(&worker_mem_count);
        let disk_count = Arc::clone(&worker_disk_count);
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
          let before = (
            mem_count.load(Ordering::SeqCst),
            disk_count.load(Ordering::SeqCst),
          );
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
          let _ = tx.try_send(boot_res.is_ok());
          if boot_res.is_ok() {
            let _ = rx.recv().await;
          }
          stop.trigger();
          let drain_res = await_listener_li(&stop, hs)
            .await
            .map_err(|err| err.to_string());
          assert_eq!(before, (1, 1));
          assert_eq!(
            (
              mem_count.load(Ordering::SeqCst),
              disk_count.load(Ordering::SeqCst)
            ),
            before
          );
          (boot_res, drain_res)
        }
      },
    ),
    "worker KV boot",
  )?;
  assert_eq!(out_li.len(), 2, "expected one result per worker core");
  assert!(
    out_li
      .iter()
      .all(|(boot, drain)| boot.is_ok() && drain.is_ok()),
    "worker KV boot and listener shutdown by core: {out_li:?}"
  );
  assert_eq!(probe_cnt.load(Ordering::SeqCst), 1);
  assert_eq!(disk_probe_cnt.load(Ordering::SeqCst), 1);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[cfg(all(feature = "role-kv", feature = "role-obj", feature = "role-consensus"))]
#[test]
fn if185_aborted_startup_leaves_no_residual_regions_across_three_rounds() -> TestResult {
  use std::{
    fs,
    sync::{
      Arc,
      atomic::{AtomicUsize, Ordering},
    },
  };

  use anydb_net::Shutdown;
  use anydb_srv::{
    role::{CompiledRoleMask, NodeRole, validate_node_roles},
    server::node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
  };

  use crate::common::{node_cfg, test_ctx, test_err, unique_dir};

  const GIB: u64 = 1024 * 1024 * 1024;
  for _round in 0..3 {
    let dir = unique_dir("if185_aborted")?;
    let cfg = node_cfg(&dir, vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus])?;
    let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
    let (mem_cnt, disk_cnt) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (mem_probe, disk_probe) = (Arc::clone(&mem_cnt), Arc::clone(&disk_cnt));
    let mesh = KvNodeMesh::new_with_probes(
      1,
      1,
      move || {
        mem_probe.fetch_add(1, Ordering::SeqCst);
        Some(4 * GIB)
      },
      move || {
        disk_probe.fetch_add(1, Ordering::SeqCst);
        Some(64 * GIB)
      },
    );
    let stop = Shutdown::new();
    // A pre-triggered stop must abort before any cache region is opened.
    stop.trigger();
    let rt = test_ctx(hio::Runtime::new(), "abort runtime")?;
    rt.block_on(Box::pin(async {
      let result = boot_node_kv_with_mesh(
        &cfg,
        roles,
        NodeKvBootOpts {
          node_id: 1,
          core_idx: 0,
          obj: None,
          mesh: Some(mesh),
        },
        &stop,
      )
      .await;
      let (backend, handles) = test_ctx(
        result,
        "pre-triggered shutdown must abort boot before opening cache",
      )?;
      assert!(
        backend.is_none(),
        "aborted startup must not return a KV backend"
      );
      for h in handles {
        let _ = h.await;
      }
      Ok::<(), Box<dyn StdError>>(())
    }))?;
    assert_eq!(
      (
        mem_cnt.load(Ordering::SeqCst),
        disk_cnt.load(Ordering::SeqCst)
      ),
      (1, 1),
      "aborted startup must probe memory and disk exactly once"
    );
    let entries = fs::read_dir(&dir).map_err(|err| test_err("read aborted fixture", err))?;
    for entry in entries {
      let entry = entry.map_err(|err| test_err("dir entry", err))?;
      let name = entry.file_name();
      let name = name.to_string_lossy();
      assert!(
        !name.starts_with("cache-core-") && !name.ends_with(".acache"),
        "aborted startup left residual cache entry: {name}"
      );
    }
    fs::remove_dir_all(&dir).map_err(|err| test_err("remove aborted fixture", err))?;
  }
  Ok(())
}

//! GV1_05 regressions: non-blocking `HioSpill` I/O, instance/tenant/core byte quotas,
//! and startup orphan spill cleanup.

use core::{
  future::Future,
  pin::pin,
  str::from_utf8,
  task::{Context, Poll, Waker},
};
#[cfg(unix)]
use std::ffi::OsStr;
use std::{
  env, error, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  thread,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_base::{TimeoutBudget, TimeoutCeiling};
#[cfg(any(feature = "pg_abi", feature = "builtin_all"))]
use anydb_pg_engine::AnyDbBuilder;
use anydb_pg_engine::{
  AnyDbConfig, EmbedSqlSession, SharedEngineCfg,
  auth::try_auth_lookup,
  tier2::{
    HioSpill, core_spill_limit_bytes, core_spill_used_bytes, set_core_spill_limit_bytes,
    tenant_spill_used_bytes,
  },
};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_trigger::{HostFailure, TransitionSpill};
use hio::{MockRuntime, Runtime, join, try_spawn_local};
#[cfg(unix)]
use hio::{
  current_driver,
  proc::{ProcSpawnDriver, SpawnOpt},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_exec::sleep;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// RAII temporary spill root cleaned up on drop.
struct TempSpillDir(PathBuf);

impl TempSpillDir {
  fn new(label: &str) -> Result<Self, Box<dyn error::Error>> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |dur| dur.as_nanos());
    let path = env::temp_dir().join(format!("anydb-gv1-05-{label}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempSpillDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

/// Restores the core spill limit when a quota test exits.
struct CoreLimitGuard(usize);

impl CoreLimitGuard {
  fn install(limit: usize) -> Self {
    Self(set_core_spill_limit_bytes(limit))
  }
}

impl Drop for CoreLimitGuard {
  fn drop(&mut self) {
    let _ = set_core_spill_limit_bytes(self.0);
  }
}

async fn exec_ok(sess: &mut support::MockSession, sql: &str) -> TestResult {
  let abort = AbortSource::new();
  sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  Ok(())
}

async fn scalar_text(
  sess: &mut support::MockSession,
  sql: &str,
) -> Result<Option<String>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let mut out = sess
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(None);
  };
  Ok(
    batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .and_then(|raw| from_utf8(raw).ok())
      .map(str::to_owned),
  )
}

#[test]
fn gv1_05_spill_enforces_instance_tenant_and_core_quotas_without_leaks() -> TestResult {
  let root = TempSpillDir::new("quota")?;
  let rt = MockRuntime::new()?;
  let (final_used, final_tenant_a, final_tenant_b) = rt.block_on(Box::pin(async {
    let baseline_core = core_spill_used_bytes();
    let _limit_guard = CoreLimitGuard::install(baseline_core.saturating_add(160));

    // Instance cap: allow two 40-byte writes, reject the third with SQLSTATE 53100,
    // and verify discard reclaims the budget cleanly.
    let mut inst = HioSpill::new(Some(root.path().to_path_buf())).with_max_bytes(96);
    let h1 = inst.write(vec![b'a'; 40]).await?;
    let h2 = inst.write(vec![b'b'; 40]).await?;
    assert_eq!(inst.used_bytes(), 80);
    assert_eq!(core_spill_used_bytes(), baseline_core + 80);

    let inst_err = inst
      .write(vec![b'c'; 40])
      .await
      .err()
      .ok_or("expected instance quota error")?;
    assert_eq!(inst_err.sqlstate(), "53100");
    assert_eq!(inst.used_bytes(), 80);
    assert_eq!(inst.segment_cnt(), 2);

    inst.discard(h1).await?;
    assert_eq!(inst.used_bytes(), 40);
    let h3 = inst.write(vec![b'd'; 40]).await?;
    assert_eq!(inst.used_bytes(), 80);
    assert_eq!(inst.read(h3).await?, vec![b'd'; 40]);
    inst.discard(h2).await?;
    inst.discard(h3).await?;
    assert_eq!(inst.used_bytes(), 0);

    // Tenant cap: two instances for tenant 701 share one 90-byte tenant cap,
    // while tenant 702 has its own isolated tenant cap under the core ceiling.
    {
      let mut t701_a = HioSpill::new(Some(root.path().to_path_buf()))
        .with_tenant_id(701)
        .with_tenant_max_bytes(90);
      let mut t701_b = HioSpill::new(Some(root.path().to_path_buf()))
        .with_tenant_id(701)
        .with_tenant_max_bytes(90);
      let _ = t701_a.write(vec![1; 50]).await?;
      assert_eq!(tenant_spill_used_bytes(701), 50);

      let tenant_err = t701_b
        .write(vec![2; 50])
        .await
        .err()
        .ok_or("expected tenant quota error")?;
      assert_eq!(tenant_err.sqlstate(), "53100");
      assert_eq!(tenant_spill_used_bytes(701), 50);

      let mut t702 = HioSpill::new(Some(root.path().to_path_buf()))
        .with_tenant_id(702)
        .with_tenant_max_bytes(90);
      let _ = t702.write(vec![3; 80]).await?;
      assert_eq!(tenant_spill_used_bytes(702), 80);

      // Core cap (baseline + 160): 50 + 80 = 130 used; another 40 bytes exceeds core limit.
      let mut t703 = HioSpill::new(Some(root.path().to_path_buf()))
        .with_tenant_id(703)
        .with_tenant_max_bytes(200);
      let core_err = t703
        .write(vec![4; 40])
        .await
        .err()
        .ok_or("expected core quota error")?;
      assert_eq!(core_err.sqlstate(), "53100");
      assert_eq!(core_spill_used_bytes(), baseline_core + 130);
    }

    // Dropping the tenant spill handles must release both core and per-tenant bytes.
    Ok::<_, Box<dyn error::Error>>((
      core_spill_used_bytes() - baseline_core,
      tenant_spill_used_bytes(701),
      tenant_spill_used_bytes(702),
    ))
  }))?;

  assert_eq!(final_used, 0);
  assert_eq!(final_tenant_a, 0);
  assert_eq!(final_tenant_b, 0);
  assert!(core_spill_limit_bytes() > 0);
  Ok(())
}

/// Spawns and reaps a trivial helper child so its PID is guaranteed dead and valid.
#[cfg(unix)]
fn dead_child_pid(rt: &Runtime) -> Result<u32, Box<dyn error::Error>> {
  rt.block_on(Box::pin(async {
    let raw_args = [OsStr::new("-c"), OsStr::new("exit 0")];
    let arg_li = raw_args
      .iter()
      .map(|arg| Path::new(arg).into())
      .collect::<Vec<_>>();
    let opt = SpawnOpt::new().with_arg_li(&arg_li);
    let spawned = current_driver().proc_spawn(Path::new("sh").into(), &opt, &[])?;
    let status = wait_proc_exit(spawned.pid).await?;
    if status != ProcExitStatus::Exited(0) {
      return Err(format!("dead helper exited with {status:?}").into());
    }
    Ok::<u32, Box<dyn error::Error>>(spawned.pid)
  }))
}

/// Returns `0` on platforms where `probe_os_pid` treats only pid `0` as exited.
#[cfg(not(unix))]
fn dead_child_pid(_rt: &Runtime) -> Result<u32, Box<dyn error::Error>> {
  Ok(0)
}

#[test]
fn gv1_05_startup_sweep_cleans_dead_pid_and_unowned_orphans_preserving_live() -> TestResult {
  let explicit_dir = TempSpillDir::new("sweep-explicit")?;
  let auto_dir = TempSpillDir::new("sweep-auto")?;
  let count_dir = TempSpillDir::new("sweep-count")?;
  let rt = Runtime::new()?;
  let dead_pid = dead_child_pid(&rt)?;
  let dead_name_owned = format!("transition-{dead_pid}-ThreadId(1)-1-0.spill");
  let dead_name = dead_name_owned.as_str();
  let stale_same_pid_name = format!(
    "transition-{}-{:?}-999999-0.spill",
    process::id(),
    thread::current().id()
  );
  fs::write(explicit_dir.path().join(dead_name), b"dead-pid-orphan")?;
  fs::write(
    explicit_dir.path().join(&stale_same_pid_name),
    b"same-pid-orphan",
  )?;
  fs::write(auto_dir.path().join(dead_name), b"auto-dead-pid-orphan")?;
  fs::write(count_dir.path().join(dead_name), b"count-dead-pid-orphan")?;
  fs::write(
    count_dir.path().join(&stale_same_pid_name),
    b"count-same-pid-orphan",
  )?;

  let (removed_cnt, count_removed, live_payload, auto_orphan_exists) =
    rt.block_on(Box::pin(async {
      // Keep one live segment in `explicit_dir` to ensure orphan sweep preserves live files.
      let mut live_spill = HioSpill::new(Some(explicit_dir.path().to_path_buf()));
      let live_handle = live_spill.write(b"live-segment".to_vec()).await?;

      // `count_dir` was never passed to `HioSpill::new`, so no scheduled background
      // sweep can race here and the explicit sweep must report both orphans.
      let count_removed = HioSpill::sweep_orphans(count_dir.path()).await?;
      let removed_cnt = HioSpill::sweep_orphans(explicit_dir.path()).await?;

      // `HioSpill::new` may have scheduled a sweep for `explicit_dir` that raced
      // with the explicit sweep, so wait until every orphan is gone.
      for _ in 0..40 {
        let dead_exists = explicit_dir.path().join(dead_name).exists();
        let stale_exists = explicit_dir.path().join(&stale_same_pid_name).exists();
        if !dead_exists && !stale_exists {
          break;
        }
        sleep(Duration::from_millis(5)).await;
      }

      let live_payload = live_spill.read(live_handle).await?;
      live_spill.discard(live_handle).await?;

      // Constructing `HioSpill::new(Some(auto_dir))` schedules a non-blocking startup sweep.
      let _auto_spill = HioSpill::new(Some(auto_dir.path().to_path_buf()));
      for _ in 0..40 {
        if !auto_dir.path().join(dead_name).exists() {
          break;
        }
        sleep(Duration::from_millis(5)).await;
      }
      let auto_orphan_exists = auto_dir.path().join(dead_name).exists();
      Ok::<_, Box<dyn error::Error>>((removed_cnt, count_removed, live_payload, auto_orphan_exists))
    }))?;

  assert_eq!(count_removed, 2);
  assert!(removed_cnt <= 2);
  assert!(!count_dir.path().join(dead_name).exists());
  assert!(!count_dir.path().join(&stale_same_pid_name).exists());
  assert!(!explicit_dir.path().join(dead_name).exists());
  assert!(!explicit_dir.path().join(&stale_same_pid_name).exists());
  assert_eq!(live_payload, b"live-segment");
  assert!(!auto_orphan_exists);
  Ok(())
}

#[test]
fn gv1_05_async_spill_write_read_discard_cooperates_with_reactor_timers() -> TestResult {
  let root = TempSpillDir::new("nonblocking")?;
  let rt = Runtime::new()?;
  let (tick_cnt, roundtrip_ok, remaining_used) = rt.block_on(Box::pin(async {
    let baseline = core_spill_used_bytes();
    let timer_task = try_spawn_local(async {
      let mut ticks = 0usize;
      for _ in 0..6 {
        sleep(Duration::from_millis(2)).await;
        ticks += 1;
      }
      ticks
    })
    .map_err(|err| err.to_string())?;

    let spill_task = async {
      let mut spill = HioSpill::new(Some(root.path().to_path_buf()));
      let mut handles = Vec::new();
      for idx in 0_u8..8 {
        let payload = vec![idx; 8192];
        let handle = spill.write(payload).await?;
        handles.push((handle, idx));
      }
      let mut ok = true;
      for (handle, idx) in &handles {
        let data = spill.read(*handle).await?;
        if data.len() != 8192 || !data.iter().all(|b| b == idx) {
          ok = false;
        }
      }
      for (handle, _) in handles {
        spill.discard(handle).await?;
      }
      // Exercise non-blocking `Drop` cleanup inside the active reactor.
      let mut dropped = HioSpill::new(Some(root.path().to_path_buf()));
      let _ = dropped.write(vec![0x5a; 4096]).await?;
      drop(dropped);
      Ok::<bool, Box<dyn error::Error>>(ok)
    };

    let (ticks_res, spill_res) = join(timer_task, spill_task).await;
    let tick_cnt = ticks_res.map_err(|err| err.to_string())?;
    let roundtrip_ok = spill_res?;
    Ok::<_, Box<dyn error::Error>>((tick_cnt, roundtrip_ok, core_spill_used_bytes() - baseline))
  }))?;

  assert_eq!(tick_cnt, 6);
  assert!(roundtrip_ok);
  assert_eq!(remaining_used, 0);
  Ok(())
}

#[test]
fn gv1_05_statement_trigger_transition_spill_scans_async_under_runtime() -> TestResult {
  let rt = Runtime::new()?;
  let (sum_text, core_after) = rt.block_on(Box::pin(async {
    let baseline = core_spill_used_bytes();
    let cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        work_mem: 1,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let (org, db, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let lookup = try_auth_lookup(org, db, role)?;
    let mut sess = EmbedSqlSession::new(engine, lookup.identity);

    exec_ok(
      &mut sess,
      "CREATE TABLE gv1_src (id int8 PRIMARY KEY, tag text)",
    )
    .await?;
    exec_ok(&mut sess, "CREATE TABLE gv1_out (total_sum int8)").await?;
    exec_ok(
      &mut sess,
      "CREATE FUNCTION gv1_sum_new() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO gv1_out SELECT coalesce(sum(id), 0) FROM new_rows; \
         RETURN NULL; \
       END $$",
    )
    .await?;
    exec_ok(
      &mut sess,
      "CREATE TRIGGER gv1_trg AFTER INSERT ON gv1_src \
       REFERENCING NEW TABLE AS new_rows \
       FOR EACH STATEMENT EXECUTE FUNCTION gv1_sum_new()",
    )
    .await?;
    exec_ok(
      &mut sess,
      "INSERT INTO gv1_src SELECT g, repeat('x', 128) FROM generate_series(1, 32) AS g",
    )
    .await?;

    let sum_text = scalar_text(&mut sess, "SELECT total_sum::text FROM gv1_out").await?;
    Ok::<_, Box<dyn error::Error>>((sum_text, core_spill_used_bytes() - baseline))
  }))?;

  assert_eq!(sum_text.as_deref(), Some("528"));
  assert_eq!(core_after, 0);
  Ok(())
}

#[test]
fn gv1_05_spill_write_guard_rolls_back_on_error_and_future_cancel() -> TestResult {
  let root = TempSpillDir::new("write-guard")?;
  let blocked_root = root.path().join("blocked_file");
  fs::write(&blocked_root, b"not-a-directory")?;
  let cancel_dir = TempSpillDir::new("write-cancel")?;

  let rt = Runtime::new()?;
  let (swept_cancelled_cnt, final_core_delta, final_t704, final_t705) =
    rt.block_on(Box::pin(async {
      let baseline_core = core_spill_used_bytes();

      // 1. Disk write error: `SpillWriteGuard` must release quota and keep segment count zero.
      let mut fail_spill = HioSpill::new(Some(blocked_root))
        .with_tenant_id(704)
        .with_tenant_max_bytes(256)
        .with_max_bytes(256);
      let write_err = fail_spill
        .write(vec![b'e'; 64])
        .await
        .err()
        .ok_or("expected disk write failure on non-directory spill root")?;
      assert!(!write_err.to_string().is_empty());
      assert_eq!(fail_spill.used_bytes(), 0);
      assert_eq!(fail_spill.segment_cnt(), 0);
      assert_eq!(tenant_spill_used_bytes(704), 0);
      assert_eq!(core_spill_used_bytes(), baseline_core);

      // 2. Cancelled future (`drop` after first `Pending` poll): `SpillWriteGuard` must
      //    release quota, schedule residual file cleanup, and unregister the live handle.
      let mut cancel_spill = HioSpill::new(Some(cancel_dir.path().to_path_buf()))
        .with_tenant_id(705)
        .with_tenant_max_bytes(32 * 1024)
        .with_max_bytes(32 * 1024);
      let mut cancelled_by_drop = false;
      let ready_handle = {
        let mut cx = Context::from_waker(Waker::noop());
        let mut write_fut = pin!(cancel_spill.write(vec![0xab; 16_384]));
        match write_fut.as_mut().poll(&mut cx) {
          Poll::Pending => {
            cancelled_by_drop = true;
            None
          }
          Poll::Ready(Ok(handle)) => Some(handle),
          Poll::Ready(Err(err)) => return Err(err.into()),
        }
      };
      if let Some(handle) = ready_handle {
        cancel_spill.discard(handle).await?;
      }
      assert!(
        cancelled_by_drop,
        "expected in-flight async spill write to suspend on first poll"
      );
      assert_eq!(cancel_spill.used_bytes(), 0);
      assert_eq!(cancel_spill.segment_cnt(), 0);
      assert_eq!(tenant_spill_used_bytes(705), 0);
      assert_eq!(core_spill_used_bytes(), baseline_core);

      for _ in 0..40 {
        let has_spill = fs::read_dir(cancel_dir.path())?
          .flatten()
          .any(|entry| entry.path().extension().and_then(|s| s.to_str()) == Some("spill"));
        if !has_spill {
          break;
        }
        sleep(Duration::from_millis(5)).await;
      }

      // Write a second segment on the same `HioSpill` instance to obtain its `tag`,
      // then verify the cancelled handle `(tag, 0)` was unregistered from `live_handle_map`.
      let live_h = cancel_spill.write(b"live-after-cancel".to_vec()).await?;
      let tag = live_h.0 >> 32;
      let cancelled_local = live_h.0 & u64::from(u32::MAX);
      assert_eq!(cancelled_local, 1);
      let stale_cancelled_name = format!(
        "transition-{}-{:?}-{tag}-0.spill",
        process::id(),
        thread::current().id()
      );
      fs::write(cancel_dir.path().join(&stale_cancelled_name), b"residual")?;
      let swept_cancelled_cnt = HioSpill::sweep_orphans(cancel_dir.path()).await?;
      assert!(!cancel_dir.path().join(&stale_cancelled_name).exists());
      assert_eq!(cancel_spill.read(live_h).await?, b"live-after-cancel");
      cancel_spill.discard(live_h).await?;

      Ok::<_, Box<dyn error::Error>>((
        swept_cancelled_cnt,
        core_spill_used_bytes() - baseline_core,
        tenant_spill_used_bytes(704),
        tenant_spill_used_bytes(705),
      ))
    }))?;

  assert_eq!(swept_cancelled_cnt, 1);
  assert_eq!(final_core_delta, 0);
  assert_eq!(final_t704, 0);
  assert_eq!(final_t705, 0);
  Ok(())
}

#[cfg(feature = "pg_abi")]
#[test]
fn gv1_05_extension_install_and_update_cooperate_with_reactor_timers() -> TestResult {
  let ext_dir = TempSpillDir::new("ext-async")?;
  fs::write(
    ext_dir.path().join("gv1_05_dep.control"),
    "comment = 'GV1_05 dep'\ndefault_version = '1.0'\nrelocatable = true\n",
  )?;
  fs::write(
    ext_dir.path().join("gv1_05_dep--1.0.sql"),
    "CREATE TABLE gv1_05_dep_tbl (id int4 PRIMARY KEY);\n",
  )?;
  fs::write(
    ext_dir.path().join("gv1_05_probe.control"),
    "comment = 'GV1_05 probe'\ndefault_version = '1.0'\nrelocatable = true\nrequires = 'gv1_05_dep'\n",
  )?;
  fs::write(
    ext_dir.path().join("gv1_05_probe--1.0.sql"),
    "CREATE TABLE gv1_05_probe_tbl (id int4 PRIMARY KEY, dep_id int4);\n",
  )?;
  fs::write(
    ext_dir.path().join("gv1_05_probe--1.0--2.0.sql"),
    "ALTER TABLE gv1_05_probe_tbl ADD COLUMN note text;\n",
  )?;

  let rt = Runtime::new()?;
  let (tick_cnt, ext_ver, probe_note) = rt.block_on(Box::pin(async {
    let timer_task = try_spawn_local(async {
      let mut ticks = 0usize;
      for _ in 0..6 {
        sleep(Duration::from_millis(2)).await;
        ticks += 1;
      }
      ticks
    })
    .map_err(|err| err.to_string())?;

    let ext_task = async {
      let instance = support::BuildMock::build_mock(
        AnyDbBuilder::new(AnyDbConfig::default()).with_native_dir(ext_dir.path()),
      )
      .await?;
      let mut session = instance.session()?;
      session
        .execute("CREATE EXTENSION gv1_05_probe CASCADE")
        .await
        .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
      session
        .execute("ALTER EXTENSION gv1_05_probe UPDATE TO '2.0'")
        .await
        .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
      session
        .execute("INSERT INTO gv1_05_probe_tbl VALUES (1, 10, 'async-ok')")
        .await
        .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
      let ver_out = session
        .execute("SELECT extversion FROM pg_extension WHERE extname = 'gv1_05_probe'")
        .await
        .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
      let note_out = session
        .execute("SELECT note FROM gv1_05_probe_tbl WHERE id = 1")
        .await
        .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
      let ext_ver = ver_out
        .row_li
        .first()
        .and_then(|row| row.first())
        .and_then(|cell| cell.as_deref())
        .and_then(|raw| from_utf8(raw).ok())
        .map(str::to_owned);
      let probe_note = note_out
        .row_li
        .first()
        .and_then(|row| row.first())
        .and_then(|cell| cell.as_deref())
        .and_then(|raw| from_utf8(raw).ok())
        .map(str::to_owned);
      Ok::<_, Box<dyn error::Error>>((ext_ver, probe_note))
    };

    let (ticks_res, ext_res) = join(timer_task, ext_task).await;
    let tick_cnt = ticks_res.map_err(|err| err.to_string())?;
    let (ext_ver, probe_note) = ext_res?;
    Ok::<_, Box<dyn error::Error>>((tick_cnt, ext_ver, probe_note))
  }))?;

  assert_eq!(tick_cnt, 6);
  assert_eq!(ext_ver.as_deref(), Some("2.0"));
  assert_eq!(probe_note.as_deref(), Some("async-ok"));
  Ok(())
}

#[cfg(feature = "builtin_all")]
#[test]
fn gv1_05_builtin_extension_ddl_cooperates_with_reactor_timers() -> TestResult {
  let rt = Runtime::new()?;
  let (tick_cnt, ext_cnt) = rt.block_on(Box::pin(async {
    let timer_task = try_spawn_local(async {
      let mut ticks = 0usize;
      for _ in 0..6 {
        sleep(Duration::from_millis(2)).await;
        ticks += 1;
      }
      ticks
    })
    .map_err(|err| err.to_string())?;

    let ext_task = async {
      let instance =
        support::BuildMock::build_mock(AnyDbBuilder::new(AnyDbConfig::default())).await?;
      let mut session = instance.session()?;
      session
        .execute("CREATE EXTENSION pg_trgm")
        .await
        .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
      let out = session
        .execute("SELECT count(*)::text FROM pg_extension WHERE extname = 'pg_trgm'")
        .await
        .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
      let ext_cnt = out
        .row_li
        .first()
        .and_then(|row| row.first())
        .and_then(|cell| cell.as_deref())
        .and_then(|raw| from_utf8(raw).ok())
        .map(str::to_owned);
      Ok::<_, Box<dyn error::Error>>(ext_cnt)
    };

    let (ticks_res, ext_res) = join(timer_task, ext_task).await;
    let tick_cnt = ticks_res.map_err(|err| err.to_string())?;
    let ext_cnt = ext_res?;
    Ok::<_, Box<dyn error::Error>>((tick_cnt, ext_cnt))
  }))?;

  assert_eq!(tick_cnt, 6);
  assert_eq!(ext_cnt.as_deref(), Some("1"));
  Ok(())
}

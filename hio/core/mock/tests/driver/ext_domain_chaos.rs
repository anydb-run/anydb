//! Integration and Miri chaos tests for `FsBulkDirDriver`, `ShmDriver`, `ProcSpawnDriver`,
//! `TtyDriver`, and `MountWatchDriver` on [`MockDriver`].

use std::{io, path::Path, slice};

use hio_mock::MockDriver;
use hio_trait::{
  DriverCfg, FsBulkDirDriver, FsDriver, IntoPathView, MountEvent, MountEventKind, MountWatchDriver,
  OpenOpt, PathOwned, PathView, ProcExitStatus, ProcSignal, ProcSpawnDriver, ShmDriver, ShmRegion,
  SpawnOpt, StdioMode, TtyDriver, TtyInfo, VolumeInfo, WatchDriver,
};

use super::block_on;

#[test]
fn fs_bulk_birth_time_toggle_and_case_sensitivity() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");

  block_on(&drv, async {
    drv
      .fs_mkdir_all(Path::new("/bulk").into_path_view())
      .await
      .expect("mkdir");
    let f = drv
      .file_open(
        Path::new("/bulk/item.txt").into_path_view(),
        OpenOpt {
          create: true,
          write: true,
          ..OpenOpt::new()
        },
      )
      .await
      .expect("create");
    let (wr, _) = drv.file_write_at(&f, b"abc".to_vec(), 0).await;
    assert_eq!(wr.expect("write"), 3);
    drv.file_close(f).await.expect("close");

    drv.set_volume_info(VolumeInfo {
      case_insensitive: true,
      block_size: 16_384,
      total_byte: 4096 * 1000,
      avail_byte: 4096 * 500,
    });
    let vol = drv
      .fs_volume_info(Path::new("/bulk").into_path_view())
      .await
      .expect("volume info");
    assert!(vol.case_insensitive);
    assert_eq!(vol.block_size, 16_384);

    let list_with_birth = drv
      .fs_read_dir_bulk(Path::new("/bulk").into_path_view())
      .await
      .expect("bulk");
    assert_eq!(list_with_birth.len(), 1);
    assert!(list_with_birth[0].birthtime_ns.is_some());
    assert_eq!(list_with_birth[0].size, 3);

    drv.set_birth_time_supported(false);
    let list_no_birth = drv
      .fs_read_dir_bulk(Path::new("/bulk").into_path_view())
      .await
      .expect("bulk no birth");
    assert_eq!(list_no_birth[0].birthtime_ns, None);
  });
}

#[test]
fn shm_driver_create_adopt_oob_and_miri_raw_alias() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let shm_a = drv.shm_create(8192).expect("shm_create");
  let raw = drv.shm_raw_handle(&shm_a);
  // SAFETY: exercising out-of-bounds adoption length rejection.
  let oob_res = unsafe { drv.shm_from_raw(raw, 16_384) };
  assert_eq!(
    oob_res.err().expect("oob must fail").kind(),
    io::ErrorKind::InvalidInput
  );

  // SAFETY: `raw` is a live region of 8192 bytes; `shm_b` maps the exact same backing region.
  let shm_b = unsafe { drv.shm_from_raw(raw, 8192) }.expect("shm_from_raw");
  let payload = 0xCAFE_BABE_1234_5678u64.to_le_bytes();
  // SAFETY: `shm_a` owns an 8192-byte zeroed allocation exclusively writable byte-by-byte.
  unsafe {
    shm_a
      .as_mut_ptr()
      .copy_from_nonoverlapping(payload.as_ptr(), payload.len())
  };
  // SAFETY: `shm_b` maps the exact same live 8192-byte region without mutable aliasing.
  let observed = unsafe { slice::from_raw_parts(shm_b.as_ptr(), payload.len()) };
  assert_eq!(observed, &payload);

  drop(shm_a);
  drop(shm_b);
  // SAFETY: verifying stale handle rejection after all owners drop.
  let stale_res = unsafe { drv.shm_from_raw(raw, 4096) };
  assert!(stale_res.is_err());
}

#[test]
fn proc_spawn_allowlist_suspend_resume_and_tty_raw_guard() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");

  let arg_li = [PathView::new(b"--probe")];
  let env_li = [(PathView::new(b"OPENOS"), PathView::new(b"1"))];
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&env_li)
    .with_cwd(Some(Path::new("/z").into_path_view()))
    .with_stdin(StdioMode::Pipe)
    .with_stdout(StdioMode::Pipe)
    .with_stderr(StdioMode::Null);
  let spawned = drv
    .proc_spawn(Path::new("/z/argus.exe").into_path_view(), &opt, &[7, 9])
    .expect("proc_spawn");
  assert!(spawned.stdin.is_some());
  assert!(spawned.stdout.is_some());
  assert!(spawned.stderr.is_none());

  let rec = drv.proc_record(spawned.pid).expect("proc_record");
  assert_eq!(rec.inherit_li, vec![7, 9]);
  assert!(!rec.suspended);

  drv
    .proc_kill(spawned.pid, ProcSignal::Suspend)
    .expect("suspend");
  assert!(drv.proc_record(spawned.pid).expect("rec").suspended);

  drv
    .proc_kill(spawned.pid, ProcSignal::Resume)
    .expect("resume");
  assert!(!drv.proc_record(spawned.pid).expect("rec").suspended);

  drv.proc_kill(spawned.pid, ProcSignal::Kill).expect("kill");
  let exit = block_on(&drv, drv.proc_wait_exit(spawned.pid)).expect("proc_wait_exit");
  assert_eq!(exit, ProcExitStatus::Signaled(9));

  // TTY guard RAII balance.
  drv.set_tty_info(
    1,
    TtyInfo {
      is_tty: true,
      col: 132,
      row: 43,
    },
  );
  assert_eq!(drv.tty_raw_depth(1), 0);
  {
    let g1 = drv.tty_set_raw(1).expect("raw 1");
    let g2 = drv.tty_set_raw(1).expect("raw 2");
    assert_eq!(drv.tty_raw_depth(1), 2);
    drop(g1);
    assert_eq!(drv.tty_raw_depth(1), 1);
    drop(g2);
  }
  assert_eq!(drv.tty_raw_depth(1), 0);
}

#[test]
fn mount_watch_event_injection_and_close() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");

  let watch = drv.mount_watch_open().expect("mount_watch_open");
  drv.push_mount_event(MountEvent {
    kind: MountEventKind::Mounted,
    mount_point: PathOwned::from("/Volumes/WinDisk"),
    fs_type: String::from("apfs"),
    vol_info: VolumeInfo::default(),
  });

  let mut ev_li = Vec::new();
  let cnt = block_on(&drv, drv.mount_watch_next(&watch, &mut ev_li)).expect("mount_watch_next");
  assert_eq!(cnt, 1);
  assert_eq!(
    ev_li[0].mount_point.as_view(),
    Path::new("/Volumes/WinDisk").into_path_view()
  );
  let cur_li = block_on(&drv, drv.mount_list()).expect("mount_list");
  assert!(
    cur_li
      .iter()
      .any(|ev| ev.mount_point.as_view() == Path::new("/Volumes/WinDisk").into_path_view())
  );
  drv.mount_watch_close(watch).expect("close mount watch");
}

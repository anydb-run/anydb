//! Regression coverage for CLI exit status on failing probes and stdout failures.

use std::{
  env,
  ffi::OsString,
  fs,
  io::{self, ErrorKind, Write},
  path::{Path, PathBuf},
  process,
};

use anydb_cli::{
  cli::parse_arg_from,
  command::backup::manifest::{
    BACKUP_ROOT_FORMAT_VER, BackupRootManifest, BackupSlotPin, CAP_DICT_KEY_PIN, CAP_LOG_SPAN,
    CAP_MULTI_SHARD, CAP_NON_CONTIGUOUS_PHYS_ID, CatalogWatermark, ShardBackupSpan,
  },
  error::Error as CliError,
};
use hio::{
  current_driver,
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;

struct FailWriter {
  fail_on_flush: bool,
  kind: ErrorKind,
}

impl Write for FailWriter {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    if !self.fail_on_flush {
      return Err(io::Error::new(self.kind, "simulated stdout write failure"));
    }
    Ok(buf.len())
  }

  fn flush(&mut self) -> io::Result<()> {
    if self.fail_on_flush {
      return Err(io::Error::new(self.kind, "simulated stdout flush failure"));
    }
    Ok(())
  }
}

/// An unreachable PostgreSQL port must make `doctor` exit with status 1.
#[hio::test]
async fn doctor_exits_cleanly_on_unreachable_port() -> io::Result<()> {
  let raw_arg_li = [
    "--host",
    "127.0.0.1",
    "--port",
    "1",
    "--sslmode",
    "disable",
    "doctor",
  ];
  let arg_li: Vec<PathView<'_>> = raw_arg_li
    .iter()
    .map(|arg| PathView::new(arg.as_bytes()))
    .collect();
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(
      PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb"))),
      &opt,
      &[],
    )
    .expect("spawn anydb doctor");
  let exit = wait_proc_exit(child.pid).await.expect("wait anydb doctor");

  assert!(
    matches!(exit, ProcExitStatus::Exited(1)),
    "doctor must exit with status 1, got {exit:?}"
  );
  Ok(())
}

#[test]
fn parse_arg_from_propagates_stdout_write_and_flush_errors() {
  for flag in ["--help", "--version", "--vv"] {
    for (fail_on_flush, kind) in [
      (false, ErrorKind::BrokenPipe),
      (true, ErrorKind::StorageFull),
    ] {
      let mut out = FailWriter {
        fail_on_flush,
        kind,
      };
      let err = parse_arg_from([OsString::from("anydb"), OsString::from(flag)], &mut out)
        .expect_err("stdout error on early CLI flag must propagate");
      assert!(
        matches!(err, CliError::Io(ref io_err) if io_err.kind() == kind),
        "expected {kind:?} for {flag}, got {err:?}"
      );
    }
  }
}

#[cfg(unix)]
#[hio::test]
async fn cli_binary_exits_nonzero_when_stdout_fails_on_dev_full() -> io::Result<()> {
  if !Path::new("/dev/full").exists() {
    return Ok(());
  }
  let bin = env!("CARGO_BIN_EXE_anydb");

  // Early version flag path in `cli.rs`.
  let ver_args = [
    PathView::new(b"-c"),
    PathView::new(br#""$1" --version >/dev/full"#),
    PathView::new(b"sh"),
    PathView::from(Path::new(bin)),
  ];
  let opt = SpawnOpt::new()
    .with_arg_li(&ver_args)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(PathView::new(b"/bin/sh"), &opt, &[])
    .expect("spawn sh for version");
  let exit = wait_proc_exit(child.pid).await.expect("wait version");
  assert!(
    matches!(exit, ProcExitStatus::Exited(1)),
    "--version to /dev/full must exit 1, got {exit:?}"
  );

  // Command `Ok(())` buffered flush path in `main.rs`.
  let dir: PathBuf = env::temp_dir().join(format!("anydb_cli_exit_full_{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let obj_dir = dir.join("objs");
  fs::create_dir_all(obj_dir.join("sst"))?;
  fs::write(obj_dir.join("sst/0001"), b"data")?;
  let root = BackupRootManifest {
    format_ver: BACKUP_ROOT_FORMAT_VER,
    min_reader_ver: BACKUP_ROOT_FORMAT_VER,
    cap_mask: CAP_MULTI_SHARD | CAP_LOG_SPAN | CAP_NON_CONTIGUOUS_PHYS_ID | CAP_DICT_KEY_PIN,
    root_epoch: 1,
    parent_root_epoch: None,
    consistent_read_ts: 1_000,
    cluster_id: 1,
    keyspace_id: 1,
    slot_li: vec![BackupSlotPin {
      name: String::from("slot"),
      confirmed_flush_lsn: 10,
      restart_lsn: 9,
    }],
    shard_li: vec![ShardBackupSpan {
      shard_id: 1,
      manifest_seq: 1,
      wal_replay_start_seq: 1,
      wal_retained_min_seq: 1,
      wal_flushed_seq: 1,
      sst_obj_li: vec![String::from("sst/0001")],
    }],
    catalog: CatalogWatermark {
      next_phys_table_id: 10,
      next_phys_index_id: 10,
      next_pg_oid: 100,
      preserved_phys_id_li: vec![1],
      dict_ver: 1,
      key_ref: String::from("keys/v1"),
    },
  };
  let root_path = dir.join("root.abr");
  fs::write(&root_path, root.encode().expect("encode root"))?;
  let root_text = root_path.display().to_string();
  let obj_text = obj_dir.display().to_string();

  let cmd_args = [
    PathView::new(b"-c"),
    PathView::new(
      br#""$1" backup preflight-restore --root "$2" --obj-dir "$3" --reader-ver 1 --max-ver 1 --caps 0xf --dict-ver 1 --key-ref keys/v1 >/dev/full"#,
    ),
    PathView::new(b"sh"),
    PathView::from(Path::new(bin)),
    PathView::new(root_text.as_bytes()),
    PathView::new(obj_text.as_bytes()),
  ];
  let opt = SpawnOpt::new()
    .with_arg_li(&cmd_args)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(PathView::new(b"/bin/sh"), &opt, &[])
    .expect("spawn sh for preflight");
  let exit = wait_proc_exit(child.pid).await.expect("wait preflight");
  let _ = fs::remove_dir_all(&dir);
  assert!(
    matches!(exit, ProcExitStatus::Exited(1)),
    "successful command flushing to /dev/full must exit 1, got {exit:?}"
  );
  Ok(())
}

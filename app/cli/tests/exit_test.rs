//! Regression coverage for CLI exit status on failing doctor probes.

use std::{io, path::Path};

use hio::{
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;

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
  let child = hio::current_driver()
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

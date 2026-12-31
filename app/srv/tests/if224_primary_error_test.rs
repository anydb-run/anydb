//! Regression tests for IF224: stop-induced `"aborted on stop"` errors must
//! never mask primary startup failures such as `AddrInUse`.

use core::time::Duration;
use std::{
  io::{Error as IoError, ErrorKind},
  net::TcpListener,
  rc::Rc,
};

use anydb_net::Shutdown;
use anydb_runtime_meta::RuntimeMetric;
use anydb_srv::{
  admin::http::AdminState,
  config::{self, FileCfg},
  error::Error,
  server::bootstrap::{
    ServerBootstrap, finish_serve, is_stop_abort_error, merge_failures, prefer_primary_error,
  },
};
use clap_args::clap::Command;
use hio::Runtime;
use hio_exec::timeout;

#[test]
fn if224_stop_abort_never_masks_primary_addr_in_use_error() {
  let addr_in_use = || Error::Io(IoError::new(ErrorKind::AddrInUse, "address already in use"));
  let abort_err = || Error::Stopped;
  assert!(is_stop_abort_error(&abort_err()));
  assert!(!is_stop_abort_error(&addr_in_use()));
  // Legacy English text must not be guessed as a stop abort anymore.
  assert!(!is_stop_abort_error(&Error::Server(String::from(
    "aborted on stop",
  ))));

  let first = prefer_primary_error(abort_err(), addr_in_use());
  assert!(
    matches!(first, Error::Io(ref err) if err.kind() == ErrorKind::AddrInUse),
    "abort must yield to AddrInUse: {first:?}"
  );

  let second = prefer_primary_error(addr_in_use(), abort_err());
  assert!(
    matches!(second, Error::Io(ref err) if err.kind() == ErrorKind::AddrInUse),
    "primary AddrInUse must win: {second:?}"
  );

  let merged_a =
    merge_failures(Some(abort_err()), Some(addr_in_use())).expect("merged failure must exist");
  assert!(
    matches!(merged_a, Error::Io(ref err) if err.kind() == ErrorKind::AddrInUse),
    "merge_failures(abort, primary) must prefer primary: {merged_a:?}"
  );

  let merged_b =
    merge_failures(Some(addr_in_use()), Some(abort_err())).expect("merged failure must exist");
  assert!(
    matches!(merged_b, Error::Io(ref err) if err.kind() == ErrorKind::AddrInUse),
    "merge_failures(primary, abort) must preserve primary: {merged_b:?}"
  );
}

#[test]
fn if224_finish_serve_preserves_admin_addr_in_use_over_worker_abort_on_stop() {
  let occupied = TcpListener::bind("127.0.0.1:0").expect("bind occupied port");
  let occupied_addr = occupied.local_addr().expect("occupied addr");

  let cfg = config::build_cfg(
    &config::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from([
        "anydbd",
        "--admin-listen",
        &occupied_addr.to_string(),
        "--shutdown-grace-ms",
        "200",
      ])
      .expect("parse args"),
    FileCfg::default(),
  )
  .expect("build cfg");

  let rt = Runtime::new().expect("create runtime");
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let boot = ServerBootstrap::new(&cfg, stop, Rc::new(RuntimeMetric::new()));
    *boot.failure_handle().borrow_mut() = Some(Error::Stopped);

    let admin_state = AdminState::new(
      boot.snapshot(1, 0),
      Some(Rc::clone(boot.metric())),
      Some(Rc::clone(boot.stat_li())),
      None,
    );
    boot.spawn_admin(cfg.admin_listen, admin_state);

    timeout(Duration::from_secs(2), boot.drain_under_grace(Vec::new()))
      .await
      .expect("drain_under_grace must converge");

    let err = finish_serve(&boot).expect_err("finish_serve must report bind failure");
    assert!(
      !is_stop_abort_error(&err),
      "finish_serve must not return stop-abort when admin failed: {err:?}"
    );
  }));
}

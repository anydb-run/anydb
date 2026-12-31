//! Process signal handling of the server: `serve_h3` arms SIGINT and SIGTERM
//! only for a caller-provided shutdown latch.

use hio_exec::{spawn_local, yield_now};
use hio_quic::{EndpointCfg, ServerCfg};
use hio_quic_dcid::DcidRoute;
use hio_srv::{H3Cfg, Response, Router, SrvCfg};

use super::common::{Runtime, bind_dual_stack, tls_pair};

/// Reads the process signal mask installed by `signal(SIG...)` handlers.
fn caught_signal_mask() -> u64 {
  use std::fs;
  let status = fs::read_to_string("/proc/self/status").expect("process status");
  let raw = status
    .lines()
    .find_map(|line| line.strip_prefix("SigCgt:"))
    .expect("SigCgt line")
    .trim();
  u64::from_str_radix(raw, 16).expect("hex signal mask")
}

#[test]
fn serve_h3_without_flag_does_not_arm_signals() {
  // nextest runs every case in its own process, so no sibling test has armed a
  // signal handler before this point.
  let runtime = Runtime::new().expect("runtime");
  runtime.block_on(async {
    let (server, sock, addr) = bind_dual_stack(SrvCfg::new());
    let (_, server_tls) = tls_pair();
    let h3 = H3Cfg::new(
      addr,
      ServerCfg {
        cfg: EndpointCfg::default().with_identity(DcidRoute::new(0, 0)),
        tls: server_tls,
      },
    );
    let task = spawn_local(async move {
      let _ = server
        .serve_h3_with_sock(
          Router::new().get("/", || async { Response::ok("ok") }),
          sock,
          h3,
        )
        .await;
    });
    // Let `serve_h3` run its first poll, which reaches the accept loop and would
    // arm the signal handlers if it had a caller latch.
    for _ in 0..8 {
      yield_now().await;
    }
    let mask = caught_signal_mask();
    assert_eq!(mask & (1 << (1 - 1)), 0, "SIGINT must stay unhandled");
    assert_eq!(mask & (1 << (14 - 1)), 0, "SIGTERM must stay unhandled");
    task.abort();
  });
}

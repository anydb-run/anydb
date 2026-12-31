//! OS subprocess `SIGKILL` (`kill -9`) crash, takeover, and same-node rejoin E2E test (`IF37`).

mod flow;
mod harness;

use core::time::Duration;
use std::{
  os::unix::process::ExitStatusExt,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::Instant,
};

use anydb_spi_cluster::MemberState;
use anydb_spi_type::NodeId;
use flow::{run_cli_worker, wait_witness_down};
use harness::{
  ChildGuard, TempDirGuard, assert_witness_members_unchanged, free_peer_block, free_tcp_addr,
  peer_off, send_uds_init_single, send_uds_witness_status, wait_healthz_status, write_node_conf,
};
use hio::Runtime;
use hio_chan::mpmc;

use super::socket_dir::unique_dir;

#[test]
fn if37_os_subprocess_sigkill_crash_and_same_node_rejoin() {
  let dir = TempDirGuard(unique_dir("37sk"));
  let [pw1, pw2, pw3, p9, p10, p11] = [(); 6].map(|_| free_peer_block());
  let w_li = [peer_off(pw1, 2), peer_off(pw2, 2), peer_off(pw3, 2)];
  let o9 = peer_off(p9, 1);
  let [aw1, aw2, aw3, a9, a10, a11] = [(); 6].map(|_| free_tcp_addr());
  let uds10 = dir.0.join("admin10.sock");

  let w_confs = [
    (1_u32, aw1, pw1, "w1"),
    (2, aw2, pw2, "w2"),
    (3, aw3, pw3, "w3"),
  ]
  .map(|(id, aw, pw, tag)| {
    let uds = dir.0.join(format!("admin_{tag}.sock"));
    (
      aw,
      write_node_conf(&dir.0, (tag, id, aw, pw), &w_li, None, Some(&uds), true),
    )
  });
  let c9_dir = write_node_conf(&dir.0, ("o9", 9, a9, p9), &w_li, None, None, false);
  let c10_dir = write_node_conf(
    &dir.0,
    ("k10", 10, a10, p10),
    &w_li,
    Some(o9),
    Some(&uds10),
    true,
  );
  let c11_dir = write_node_conf(&dir.0, ("k11", 11, a11, p11), &w_li, Some(o9), None, true);

  let w_uds = ["w1", "w2", "w3"].map(|tag| dir.0.join(format!("admin_{tag}.sock")));
  let mut gw_li: Vec<ChildGuard> = w_confs
    .iter()
    .enumerate()
    .map(|(i, (_, conf))| ChildGuard::spawn(["w1", "w2", "w3"][i], conf, "consensus"))
    .collect();
  for (i, g) in gw_li.iter_mut().enumerate() {
    let mut ready = false;
    for _ in 0..200 {
      let resp = send_uds_witness_status(&w_uds[i], g);
      if resp.ok && resp.message.contains("\"member_li\":[1,2,3]") {
        ready = true;
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
    assert!(ready, "witness {} not ready", w_uds[i].display());
  }
  assert_witness_members_unchanged(&w_uds);

  let mut g9 = ChildGuard::spawn("obj9", &c9_dir, "obj");
  assert!(wait_healthz_status(&mut g9, a9, 160), "obj node 9 ready");
  let mut g10 = ChildGuard::spawn("kv10", &c10_dir, "kv");
  let mut g11 = ChildGuard::spawn("kv11", &c11_dir, "kv");
  let _ = send_uds_init_single(&uds10, &mut g10);
  assert!(
    wait_healthz_status(&mut g10, a10, 160) && wait_healthz_status(&mut g11, a11, 160),
    "kv OS nodes ready"
  );
  assert_witness_members_unchanged(&w_uds);

  let (ready_tx, ready_rx) = mpmc::one_async::<(u64, u64)>();
  let (takeover_tx, takeover_rx) = mpmc::one_async::<u64>();
  let (rejoined_tx, rejoined_rx) = mpmc::one_async::<()>();
  let (done_tx, done_rx) = mpmc::one_async::<()>();
  let cli_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || {
      Runtime::new()
        .expect("rt")
        .block_on(Box::pin(run_cli_worker(
          w_li,
          p11,
          ready_tx,
          takeover_tx,
          rejoined_rx,
          done_tx,
        )));
    })
    .expect("spawn cli");

  let (target_sid, _) = loop {
    g10.assert_running();
    g11.assert_running();
    if let Ok(r) = ready_rx.try_recv() {
      break r;
    }
    std_sleep(Duration::from_millis(20));
  };
  assert_witness_members_unchanged(&w_uds);

  let kill_status = g11.kill_sigkill();
  assert_eq!(kill_status.signal(), Some(9), "got {kill_status}");

  let dl = Instant::now() + Duration::from_secs(45);
  let mut took_over = false;
  while Instant::now() < dl {
    g10.assert_running();
    if takeover_rx.try_recv().is_ok() {
      took_over = true;
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let snap = wait_witness_down(w_li[0]);
  assert!(took_over, "shard {target_sid} not taken over");
  assert!(
    snap
      .member_li
      .iter()
      .any(|m| m.id == NodeId(11) && m.state == MemberState::Down)
  );
  assert_witness_members_unchanged(&w_uds);

  // Respawn node 11 OS process with identical node_id and retained storage dir.
  let mut g11_rejoin = ChildGuard::spawn("kv11_rejoin", &c11_dir, "kv");
  assert!(
    wait_healthz_status(&mut g11_rejoin, a11, 160),
    "rejoined kv11 ready"
  );
  assert_witness_members_unchanged(&w_uds);
  let _ = rejoined_tx.try_send(());

  while done_rx.try_recv().is_err() {
    g10.assert_running();
    g11_rejoin.assert_running();
    assert!(!cli_h.is_finished(), "client thread panicked early");
    std_sleep(Duration::from_millis(30));
  }
  cli_h.join().expect("join cli");
  assert_witness_members_unchanged(&w_uds);
  drop((g11_rejoin, g10, g9, gw_li.pop()));
  drop(gw_li);
}

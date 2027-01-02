use core::time::Duration;
use std::{
  fs,
  net::SocketAddr,
  path::Path,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
};

use anydb_admin_proto::AdminUdsRequest;
use anydb_net::Shutdown;
use anydb_srv::{
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node_witness::{
      WitnessBootOpts, WitnessCtrlCmd, WitnessRelayMesh,
      boot_node_witness_with_relay_and_cluster_identity, witness_ctrl_channel,
    },
    run_generic_topology_until_unpinned,
  },
};
use hio::Runtime;
use hio_chan::mpmc;

use crate::common::{
  base_cfg, free_peer_block, free_tcp_addr, http_req, send_uds_init, send_witness_uds, unique_dir,
};

fn parse_json_u64_field(body: &str, key: &str) -> Option<u64> {
  let start = body.find(&format!("\"{key}\":"))? + key.len() + 3;
  body[start..]
    .chars()
    .take_while(char::is_ascii_digit)
    .collect::<String>()
    .parse()
    .ok()
}

fn witness_uds_member_eq(sock: &Path, expect: &str) -> bool {
  if !sock.exists() {
    return false;
  }
  let resp = send_witness_uds(sock, &AdminUdsRequest::WitnessStatus);
  resp.ok && resp.message.contains(expect)
}

#[test]
fn if51_abc_to_abd_candidate_learner_and_try_set_peer_addr() {
  {
    let (dir_a, dir_b, dir_c, dir_d, dir_e) = (
      unique_dir("if51_a"),
      unique_dir("if51_b"),
      unique_dir("if51_c"),
      unique_dir("if51_d"),
      unique_dir("if51_ctrl"),
    );
    let (p1, p2, p3, p4, pe) = (
      free_peer_block(),
      free_peer_block(),
      free_peer_block(),
      free_peer_block(),
      free_peer_block(),
    );
    let w_addr = |p: SocketAddr| SocketAddr::new(p.ip(), p.port() + 2);
    let (w1, w2, w3, w4) = (w_addr(p1), w_addr(p2), w_addr(p3), w_addr(p4));
    let peers_abc = vec![(1, w1), (2, w2), (3, w3)];

    let mk = |id: u32,
              dir: &Path,
              peer_base: SocketAddr,
              peers: Vec<(u32, SocketAddr)>,
              learner: bool,
              admin: Option<SocketAddr>,
              with_kv: bool| {
      let mut c = base_cfg(dir);
      c.engine.shared.node_id = Some(id);
      c.admin_listen = admin.unwrap_or_else(free_tcp_addr);
      c.admin_uds = Some(dir.join("admin.sock"));
      c.node.enabled_role_li = if with_kv {
        vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]
      } else {
        vec![NodeRole::Consensus]
      };
      c.node.cluster_id = Some(1);
      if with_kv {
        c.node.shard_count = Some(1);
        c.node.init_shard_li = Some(vec![0]);
      }
      c.node.peer_listen = Some(peer_base);
      c.node.consensus_peer_li = peers;
      c.node.consensus_learner = learner;
      c
    };

    let admin_a = free_tcp_addr();
    let ca = mk(1, &dir_a, p1, peers_abc.clone(), false, Some(admin_a), true);
    let cb = mk(2, &dir_b, p2, peers_abc.clone(), false, None, false);
    let cc = mk(3, &dir_c, p3, peers_abc.clone(), false, None, false);
    let cd = mk(4, &dir_d, p4, peers_abc.clone(), true, None, false);
    let cd_restart = cd.clone();

    let ((sa_tx, sa_rx), (sb_tx, sb_rx), (sc_tx, sc_rx), (sd_tx, sd_rx)) = (
      mpmc::null_async(),
      mpmc::null_async(),
      mpmc::null_async(),
      mpmc::null_async(),
    );
    let ha = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(ca, sa_rx))
      .unwrap();
    let hb = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cb, sb_rx))
      .unwrap();
    let hc = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cc, sc_rx))
      .unwrap();
    let hd = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cd, sd_rx))
      .unwrap();

    let tok_a = send_uds_init(&dir_a.join("admin.sock"));
    let status_req = |a: SocketAddr, tok: &str| {
      format!(
        "GET /api/v1/witness/status HTTP/1.1\r\nHost: {a}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
      )
    };
    let mut up = false;
    for _ in 0..200 {
      if http_req(admin_a, &status_req(admin_a, &tok_a))
        .is_ok_and(|r| r.starts_with("HTTP/1.1 200") && r.contains("\"member_li\":[1,2,3]"))
        && witness_uds_member_eq(&dir_b.join("admin.sock"), "\"member_li\":[1,2,3]")
        && witness_uds_member_eq(&dir_c.join("admin.sock"), "\"member_li\":[1,2,3]")
        && witness_uds_member_eq(&dir_d.join("admin.sock"), "\"member_li\":[1,2,3]")
      {
        up = true;
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
    assert!(
      up,
      "witness status HTTP did not become ready on all 4 nodes"
    );

    // (a) Before catch-up D has 0 effective votes (member_li=[1,2,3]), and A/B stay running without restart.
    let st_before = http_req(admin_a, &status_req(admin_a, &tok_a)).expect("status a before");
    assert!(
      st_before.contains("\"member_li\":[1,2,3]"),
      "D must have 0 votes before catchup: {st_before}"
    );
    let add_body = format!("{{\"node_id\":4,\"addr\":\"{w4}\"}}");
    let add_resp = http_req(admin_a, &format!("POST /api/v1/witness/add-candidate HTTP/1.1\r\nHost: {admin_a}\r\nAuthorization: Bearer {tok_a}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{add_body}", add_body.len())).expect("add candidate");
    assert!(add_resp.starts_with("HTTP/1.1 200"), "{add_resp}");
    assert!(
      http_req(admin_a, &status_req(admin_a, &tok_a))
        .expect("st")
        .contains("\"member_li\":[1,2,3]")
    );

    let reconf_body =
      format!("{{\"voters\":[1,2,4],\"candidates\":[{{\"node_id\":4,\"addr\":\"{w4}\"}}]}}");
    let reconf_resp = http_req(admin_a, &format!("POST /api/v1/witness/begin-reconfig HTTP/1.1\r\nHost: {admin_a}\r\nAuthorization: Bearer {tok_a}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reconf_body}", reconf_body.len())).expect("begin reconfig");
    assert!(reconf_resp.starts_with("HTTP/1.1 200"), "{reconf_resp}");

    let mut status_after = String::new();
    for _ in 0..300 {
      if let Ok(s) = http_req(admin_a, &status_req(admin_a, &tok_a)) {
        status_after = s;
        if status_after.contains("\"member_li\":[1,2,4]") {
          break;
        }
      }
      std_sleep(Duration::from_millis(50));
    }
    assert!(
      status_after.contains("\"member_li\":[1,2,4]"),
      "{status_after}"
    );
    assert!(
      !ha.is_finished() && !hb.is_finished(),
      "A and B must never restart across handoff"
    );
    let slot_handoff = parse_json_u64_field(&status_after, "committed_slot").unwrap_or(0);

    // (b) Stop C completely; commits on [1,2,4] must continue without C.
    drop(sc_tx);
    hc.join().unwrap().unwrap();
    let mut slot_no_c = slot_handoff;
    for _ in 0..80 {
      if let Ok(s) = http_req(admin_a, &status_req(admin_a, &tok_a))
        && let Some(slot) = parse_json_u64_field(&s, "committed_slot")
        && slot > slot_handoff
      {
        slot_no_c = slot;
        break;
      }
      std_sleep(Duration::from_millis(100));
    }
    assert!(
      slot_no_c > slot_handoff,
      "commits must advance after stopping C ({slot_no_c} vs {slot_handoff})"
    );
    assert!(
      !ha.is_finished() && !hb.is_finished(),
      "A and B must still remain up without restart"
    );

    // (c) Restart D with static ABC seed config while C is down; D must recover ABD [1,2,4].
    drop(sd_tx);
    hd.join().unwrap().unwrap();
    let (sd2_tx, sd2_rx) = mpmc::null_async();
    let hd2 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cd_restart, sd2_rx))
      .unwrap();
    let mut st_d_restarted = String::new();
    for _ in 0..300 {
      let sock = dir_d.join("admin.sock");
      if sock.exists() {
        let resp = send_witness_uds(&sock, &AdminUdsRequest::WitnessStatus);
        if resp.ok && resp.message.contains("\"member_li\":[1,2,4]") {
          st_d_restarted = resp.message;
          break;
        }
      }
      std_sleep(Duration::from_millis(50));
    }
    assert!(
      st_d_restarted.contains("\"member_li\":[1,2,4]"),
      "restarted D must recover ABD config: {st_d_restarted}"
    );

    // (d) witness_ctrl_channel + TrySetPeerAddr on unknown node returns an explicit error.
    let ce = mk(1, &dir_e, pe, vec![(1, w_addr(pe))], false, None, false);
    let re = validate_node_roles(&ce, CompiledRoleMask::current(), &[]).expect("roles ctrl");
    Runtime::new().expect("rt ctrl").block_on(Box::pin(async {
      let (_tx, rx) = witness_ctrl_channel();
      drop(rx);
      let stop = Shutdown::new();
      let relay = WitnessRelayMesh::new(1);
      let h = boot_node_witness_with_relay_and_cluster_identity(
        &ce,
        re,
        WitnessBootOpts {
          node_id: 1,
          core_idx: 0,
          relay: Some(relay.clone()),
          cluster_identity: None,
        },
        &stop,
      )
      .await
      .expect("boot")
      .expect("h");
      let (reply_tx, reply_rx) = mpmc::one_async();
      relay
        .ctrl_tx()
        .send(WitnessCtrlCmd::TrySetPeerAddr {
          peer_id: 999,
          addr: w4,
          reply: reply_tx,
        })
        .await
        .expect("send");
      let reply_err = reply_rx
        .recv()
        .await
        .expect("ctrl reply")
        .expect_err("TrySetPeerAddr on unknown peer 999 must fail explicitly");
      assert!(
        matches!(
          &reply_err,
          SrvError::Server(msg) if msg.contains("999")
        ),
        "{reply_err}"
      );
      stop.trigger();
      let _ = h.await;
    }));

    drop((sa_tx, sb_tx, sd2_tx));
    ha.join().unwrap().unwrap();
    hb.join().unwrap().unwrap();
    hd2.join().unwrap().unwrap();
    for d in [dir_a, dir_b, dir_c, dir_d, dir_e] {
      let _ = fs::remove_dir_all(&d);
    }
  }
}

//! Regression tests for `GV1_48` cleanup across `node_topo`, `config/dir`, and `node_obj`.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicU64, Ordering},
};

use anydb_srv::{
  config::{build_cfg_from_dir_with_mask, configure_cmd},
  error::Error,
  role::{CompiledRoleMask, NodeRole},
};
use clap_args::clap::Command;

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("gv1_48_{tag}_{}_{seq}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn full_mask() -> CompiledRoleMask {
  CompiledRoleMask {
    sql: true,
    kv: true,
    obj: true,
    s3: true,
    consensus: true,
    worker: true,
    cron: true,
    compact: true,
    dns: true,
    mail: true,
  }
}

#[test]
fn gv1_48_dir_cfg_validates_dns_and_mail_nt_cleanly() {
  let tmp = TempDir::new("dir_cfg");
  let dir = tmp.path();
  let matches = configure_cmd(Command::new("anydbd")).get_matches_from(["anydbd"]);
  fs::write(dir.join("node.nt"), "node_id: 9\n").expect("write node.nt");

  // Unknown fields and malformed ports must fail schema validation.
  fs::write(dir.join("dns.nt"), "listen_port: 5353\nextra_unknown: 1\n").expect("write bad dns");
  let dns_err = build_cfg_from_dir_with_mask(&matches, dir, full_mask())
    .expect_err("unknown dns.nt key must be rejected");
  assert!(
    matches!(dns_err, Error::Invalid(ref msg) if msg.contains("dns.nt")),
    "unexpected dns.nt error: {dns_err:?}"
  );
  fs::remove_file(dir.join("dns.nt")).expect("remove bad dns.nt");

  fs::write(dir.join("mail.nt"), "ports: bad_port\n").expect("write bad mail");
  let mail_err = build_cfg_from_dir_with_mask(&matches, dir, full_mask())
    .expect_err("invalid mail.nt port must be rejected");
  assert!(
    matches!(mail_err, Error::Invalid(ref msg) if msg.contains("mail.nt")),
    "unexpected mail.nt error: {mail_err:?}"
  );

  // Disabled files remain valid and keep the respective roles off.
  fs::write(dir.join("dns.nt"), "enabled: false\nlisten_port: 5353\n")
    .expect("write disabled dns.nt");
  fs::write(
    dir.join("mail.nt"),
    "enabled: false\nhostname: mx.test\nports:\n  - 2525\n",
  )
  .expect("write disabled mail.nt");
  let off =
    build_cfg_from_dir_with_mask(&matches, dir, full_mask()).expect("load disabled dir cfg");
  assert!(!off.node.enabled_role_li.contains(&NodeRole::Dns));
  assert!(!off.node.enabled_role_li.contains(&NodeRole::Mail));
  assert_eq!(off.node.dns_enabled, Some(false));
  assert_eq!(off.node.mail_enabled, Some(false));

  // Valid enabled configs activate both roles.
  fs::write(dir.join("dns.nt"), "listen_addr: 127.0.0.1:5353\n").expect("write active dns.nt");
  fs::write(
    dir.join("mail.nt"),
    "enabled: true\nhostname: mx.test\nport_li: 2525\nbucket_resource_id: 3\n",
  )
  .expect("write active mail.nt");
  let on = build_cfg_from_dir_with_mask(&matches, dir, full_mask()).expect("load enabled dir cfg");
  assert!(on.node.enabled_role_li.contains(&NodeRole::Dns));
  assert!(on.node.enabled_role_li.contains(&NodeRole::Mail));
  assert_eq!(on.node.dns_enabled, Some(true));
  assert_eq!(on.node.mail_enabled, Some(true));
  assert_eq!(
    on.dir_services.dns_nt.as_deref(),
    Some("listen_addr: 127.0.0.1:5353\n")
  );
  assert_eq!(
    on.dir_services.mail_nt.as_deref(),
    Some("enabled: true\nhostname: mx.test\nport_li: 2525\nbucket_resource_id: 3\n")
  );
}

#[cfg(any(feature = "role-consensus", feature = "role-kv"))]
mod topo_cleanup {
  use core::time::Duration;
  use std::net::{IpAddr, Ipv4Addr, SocketAddr};

  use anydb_net::Shutdown;
  use anydb_spi_cluster::NodeRoleMask;
  use anydb_spi_type::{Epoch, Locality, NetClass, NodeEndpointSet, NodeId, PlaneMask, ShardId};
  use anydb_srv::server::node_topo::{MemberUpdate, NodeTopoCoord};
  use hio::{Runtime, spawn_local, yield_now};

  fn ep(port: u16) -> NodeEndpointSet {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    NodeEndpointSet::from_addr(addr, NetClass::Private, PlaneMask::ALL).expect("endpoint")
  }

  #[test]
  fn gv1_48_topo_waiters_wake_and_mark_down_clears_member_overrides() {
    let rt = Runtime::new().expect("rt");
    rt.block_on(Box::pin(async {
      let stop = Shutdown::new();
      let coord = NodeTopoCoord::new(64);
      let _actor = coord.spawn_actor(&stop).expect("spawn topo actor");

      let ep1 = ep(19_401);
      let ep2 = ep(19_402);
      let inc1 = coord
        .allocate_incarnation(
          NodeId(1),
          (Locality::default(), ep1.clone()),
          NodeRoleMask::DATA,
          NodeRoleMask::DATA,
          true,
        )
        .await
        .expect("alloc node 1");
      assert_eq!(inc1, 1);
      let inc2 = coord
        .allocate_incarnation(
          NodeId(2),
          (Locality::default(), ep2.clone()),
          NodeRoleMask::DATA,
          NodeRoleMask::DATA,
          true,
        )
        .await
        .expect("alloc node 2");
      assert_eq!(inc2, 1);

      coord
        .authoritative_announce(
          MemberUpdate {
            id: NodeId(1),
            incarnation: inc1,
            locality: Locality::default(),
            endpoint_li: ep1,
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            active: true,
          },
          Vec::new(),
          64,
        )
        .await
        .expect("announce node 1");
      coord
        .authoritative_announce(
          MemberUpdate {
            id: NodeId(2),
            incarnation: inc2,
            locality: Locality::default(),
            endpoint_li: ep2,
            roles: NodeRoleMask::DATA,
            ready_roles: NodeRoleMask::DATA,
            active: true,
          },
          Vec::new(),
          64,
        )
        .await
        .expect("announce node 2");

      coord
        .upsert_shard_grant(ShardId(0), NodeId(1), Epoch(2))
        .await;
      coord
        .upsert_shard_grant(ShardId(3), NodeId(1), Epoch(2))
        .await;
      coord
        .upsert_shard_grant(ShardId(5), NodeId(2), Epoch(4))
        .await;

      assert_eq!(
        coord.shard_owner(ShardId(0)).await.expect("owner s0"),
        Some((NodeId(1), Some(Epoch(2))))
      );
      assert_eq!(
        coord.shard_owner(ShardId(3)).await.expect("owner s3"),
        Some((NodeId(1), Some(Epoch(2))))
      );
      assert_eq!(
        coord.shard_owner(ShardId(5)).await.expect("owner s5"),
        Some((NodeId(2), Some(Epoch(4))))
      );

      let (ver_before, sc, _) = coord.build_snapshot().await.expect("snap before");
      assert_eq!(sc, 64);

      // Register two waiters at identical `ver_before` to exercise deduplicated wakeup encoding.
      let c_w1 = coord.clone();
      let c_w2 = coord.clone();
      let w1 = spawn_local(async move {
        c_w1
          .wait_for_update(ver_before, Duration::from_secs(2))
          .await;
      });
      let w2 = spawn_local(async move {
        c_w2
          .wait_for_update(ver_before, Duration::from_secs(2))
          .await;
      });
      yield_now().await;
      yield_now().await;
      assert_eq!(coord.pending_waiter_count().await.expect("waiters"), 2);

      coord
        .mark_down_member(NodeId(1), inc1)
        .await
        .expect("mark down node 1");
      let _ = w1.await;
      let _ = w2.await;

      let (ver_after, _, snap_after) = coord.build_snapshot().await.expect("snap after");
      assert!(
        ver_after > ver_before,
        "mark_down should advance topology version"
      );
      assert_eq!(
        snap_after.shard_override_li.len(),
        1,
        "only node 2 override on shard 5 should remain"
      );
      assert_eq!(snap_after.shard_override_li[0].0, ShardId(5));
      assert_eq!(snap_after.shard_override_li[0].1.owner, NodeId(2));
      assert_eq!(
        coord.shard_owner(ShardId(5)).await.expect("owner s5 after"),
        Some((NodeId(2), Some(Epoch(4))))
      );
      assert_eq!(
        coord.shard_owner(ShardId(0)).await.expect("owner s0 after"),
        Some((NodeId(2), None))
      );
      assert_eq!(
        coord.shard_owner(ShardId(3)).await.expect("owner s3 after"),
        Some((NodeId(2), None))
      );
      assert_eq!(coord.pending_waiter_count().await.expect("waiters"), 0);
      stop.trigger();
    }));
  }
}

#[cfg(feature = "role-obj")]
mod obj_cleanup {
  use anydb_srv::server::node_obj::{EcPoolLayout, decode_ec_pool_layout};

  #[test]
  fn gv1_48_decode_ec_pool_layout_validates_frame_and_rejects_corruption() {
    let layout = EcPoolLayout {
      ec_k: 2,
      ec_m: 1,
      slots: vec![[0x11; 16], [0x22; 16], [0x33; 16]],
    };
    let payload = icode::encode(&layout.slots);
    let mut frame = Vec::with_capacity(8 + payload.len() + 4);
    frame.extend_from_slice(b"PECL");
    frame.push(1);
    frame.push(layout.ec_k);
    frame.push(layout.ec_m);
    frame.push(0);
    frame.extend_from_slice(&payload);
    let crc = crc32c_simd::crc32c(&frame);
    frame.extend_from_slice(&crc.to_le_bytes());

    let decoded = decode_ec_pool_layout(&frame).expect("valid EC pool layout frame");
    assert_eq!(decoded, layout);

    let mut corrupt = frame;
    corrupt[5] ^= 1;
    let err = decode_ec_pool_layout(&corrupt).expect_err("bit flip must fail CRC verification");
    assert!(
      err.to_string().contains("crc32c mismatch"),
      "unexpected layout error: {err}"
    );
  }
}

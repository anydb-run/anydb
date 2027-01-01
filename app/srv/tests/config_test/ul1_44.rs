//! Cross-check generated role directories without starting services or opening devices.

use std::{net::SocketAddr, path::Path};

use anydb_spi_type::{EngineId, NetClass, NodeEndpoint, PlaneMask};
use anydb_srv::{
  DaemonCfg,
  config::{build_cfg_from_dir_with_mask, load_conf_dir},
  error::Error,
  role::{CompiledRoleMask, NodeRole},
};

use super::matches;

fn addr(raw: &str) -> SocketAddr {
  raw.parse().expect("fixture socket address")
}

fn load(name: &str, roles: &[NodeRole]) -> DaemonCfg {
  let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
    .join("tests/fixtures/ul1_44")
    .join(name);
  let cli = matches(&["anydbd", "--conf-dir", dir.to_str().expect("fixture path")]);
  let result = load_conf_dir(&cli);
  let compiled = CompiledRoleMask::current();
  assert_eq!(
    compiled.worker,
    cfg!(all(feature = "role-worker", feature = "worker_workerd"))
  );
  let cfg = if let Some(role) = roles.iter().find(|&&role| !compiled.contains(role)) {
    // A trimmed binary must reject the exact omitted role. Still exercise the
    // entire directory conversion with the supported deployment role set.
    let err = result.expect_err("missing compiled role must block startup");
    assert!(
      matches!(&err, Error::Invalid(msg) if msg.contains(&format!("role `{role}`")) && msg.contains("not compiled")),
      "{err}"
    );
    let deployment = CompiledRoleMask {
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
    };
    build_cfg_from_dir_with_mask(&cli, &dir, deployment).expect("generated deployment directory")
  } else {
    result.expect("compiled deployment must load the original generated directory")
  };
  assert_eq!(cfg.conf_dir, dir);
  assert_eq!(cfg.node.enabled_role_li, roles);
  assert_eq!(cfg.node.dns_enabled, Some(false));
  assert_eq!(cfg.node.mail_enabled, Some(false));
  assert_eq!(
    cfg.engine.shared.data_dir.as_deref(),
    Some(Path::new("/var/lib/anydb/srv"))
  );
  assert_eq!(cfg.uds_dir.as_deref(), Some(Path::new("/run/anydb")));
  assert_eq!(
    cfg.admin_uds.as_deref(),
    Some(Path::new("/run/anydb/admin.sock"))
  );
  assert_eq!(cfg.engine.shared.worker_core_cnt, 6);
  assert_eq!(cfg.engine.shared.pin_cpu_li, [1, 2, 3, 4, 5, 6, 7]);
  assert!(cfg.engine_cfg(EngineId::PG).expect("pg").enabled);
  assert!(cfg.engine_cfg(EngineId::VALKEY).expect("valkey").enabled);
  assert!(cfg.node.s3_enabled);
  assert!(cfg.dir_services.s3.is_some());
  assert!(cfg.dir_services.worker.is_none());
  assert!(cfg.dir_services.cron.is_some());
  assert!(cfg.dir_services.dns_nt.is_none());
  assert!(cfg.dir_services.mail_nt.is_none());
  cfg
}

#[test]
fn generated_witness_preserves_unsorted_ids_storage_and_local_compaction() {
  let cfg = load(
    "witness",
    &[
      NodeRole::Sql,
      NodeRole::Kv,
      NodeRole::Obj,
      NodeRole::S3,
      NodeRole::Consensus,
      NodeRole::Cron,
      NodeRole::Compact,
    ],
  );
  assert_eq!(cfg.admin_listen, addr("127.0.0.1:9100"));
  assert!(cfg.dir_services.peer_mtls.is_some());
  assert!(cfg.dir_services.advertise_endpoint_li.is_none());
  assert_eq!(
    cfg
      .dir_services
      .effective_peer_listen_li(cfg.node.peer_listen),
    [addr("192.0.2.1:9000")]
  );
  assert_eq!(cfg.engine.shared.node_id, Some(2));
  assert_eq!(cfg.node.cluster_id, Some(1));
  assert!(cfg.node.shard_count.is_none());
  assert!(cfg.dir_services.lease_ttl_ms.is_none());
  assert!(cfg.dir_services.heartbeat_ms.is_none());
  assert!(cfg.dir_services.compact.is_some());
  assert_eq!(
    cfg.engine_cfg(EngineId::PG).expect("pg").plain_listen,
    addr("0.0.0.0:5432")
  );
  assert_eq!(
    cfg
      .engine_cfg(EngineId::VALKEY)
      .expect("valkey")
      .plain_listen,
    addr("127.0.0.1:6379")
  );
  assert_eq!(cfg.node.s3_listen, Some(addr("0.0.0.0:9010")));
  assert_eq!(cfg.node.peer_listen, Some(addr("192.0.2.1:9000")));
  assert_eq!(
    cfg.node.kv_peer_li,
    ["192.0.2.1:9000", "192.0.2.2:9000", "192.0.2.3:9000"].map(addr)
  );
  assert_eq!(
    cfg.node.obj_peer_li,
    ["192.0.2.1:9001", "192.0.2.2:9001", "192.0.2.3:9001"].map(addr)
  );
  assert_eq!(
    cfg.node.consensus_peer_li,
    [
      (2, addr("192.0.2.1:9002")),
      (3, addr("192.0.2.2:9002")),
      (1, addr("192.0.2.3:9002")),
    ]
  );
  assert_eq!(cfg.node.nvme_li.len(), 2);
  for (disk, path) in cfg
    .node
    .nvme_li
    .iter()
    .zip(["/dev/anydb/raw0", "/dev/anydb/raw1"])
  {
    assert_eq!(disk.path, Path::new(path));
    assert_eq!((disk.ec_k, disk.ec_m), (4, 2));
  }
}

#[test]
fn generated_non_voter_keeps_ipv6_peers_and_lease_without_local_compaction() {
  let cfg = load(
    "non_voter",
    &[
      NodeRole::Sql,
      NodeRole::Kv,
      NodeRole::Obj,
      NodeRole::S3,
      NodeRole::Cron,
    ],
  );
  assert_eq!(cfg.admin_listen, addr("[::1]:9100"));
  assert!(cfg.dir_services.peer_mtls.is_some());
  assert!(cfg.dir_services.advertise_endpoint_li.is_none());
  assert_eq!(
    cfg
      .dir_services
      .effective_peer_listen_li(cfg.node.peer_listen),
    [addr("[2001:db8::4]:9200")]
  );
  assert_eq!(cfg.engine.shared.node_id, Some(4));
  assert!(cfg.node.cluster_id.is_none());
  assert!(cfg.dir_services.compact.is_none());
  assert_eq!(
    cfg.node_key.as_deref(),
    Some(Path::new("/etc/anydb/keys/node.key"))
  );
  assert_eq!(cfg.node.shard_count, Some(1024));
  assert_eq!(cfg.dir_services.lease_ttl_ms, Some(6500));
  assert_eq!(cfg.dir_services.heartbeat_ms, Some(750));
  assert_eq!(
    cfg.engine_cfg(EngineId::PG).expect("pg").plain_listen,
    addr("[::1]:5544")
  );
  assert_eq!(
    cfg
      .engine_cfg(EngineId::VALKEY)
      .expect("valkey")
      .plain_listen,
    addr("[::1]:6379")
  );
  assert_eq!(cfg.node.s3_listen, Some(addr("[::1]:9110")));
  assert_eq!(cfg.node.peer_listen, Some(addr("[2001:db8::4]:9200")));
  assert_eq!(cfg.node.kv_peer_li.len(), 4);
  assert_eq!(cfg.node.obj_peer_li.len(), 4);
  assert_eq!(
    cfg.node.kv_peer_li.last(),
    Some(&addr("[2001:db8::4]:9200"))
  );
  assert_eq!(
    cfg.node.obj_peer_li.last(),
    Some(&addr("[2001:db8::4]:9201"))
  );
  assert_eq!(
    cfg.node.consensus_peer_li,
    [
      (2, addr("[2001:db8::1]:9202")),
      (3, addr("[2001:db8::2]:9202")),
      (1, addr("[2001:db8::3]:9202")),
    ]
  );
  assert_eq!(cfg.node.nvme_li.len(), 1);
  assert_eq!(cfg.node.nvme_li[0].path, Path::new("/dev/anydb/raw"));
  assert_eq!((cfg.node.nvme_li[0].ec_k, cfg.node.nvme_li[0].ec_m), (1, 0));
}

#[test]
fn generated_multi_channel_dual_preserves_endpoints_planes_and_mtls() {
  let cfg = load(
    "multi_channel_dual",
    &[
      NodeRole::Sql,
      NodeRole::Kv,
      NodeRole::Obj,
      NodeRole::S3,
      NodeRole::Consensus,
      NodeRole::Cron,
      NodeRole::Compact,
    ],
  );
  assert_eq!(cfg.engine.shared.node_id, Some(2));
  assert_eq!(cfg.node.cluster_id, Some(1));
  assert_eq!(cfg.admin_listen, addr("[::1]:9100"));
  assert!(cfg.dir_services.compact.is_some());
  let mtls = cfg
    .dir_services
    .peer_mtls
    .as_ref()
    .expect("mixed public/private dual-stack requires peer mTLS");
  assert_eq!(mtls.peer_ca_cert, Path::new("/etc/anydb/tls/peer-ca.pem"));
  assert_eq!(mtls.peer_cert, Path::new("/etc/anydb/tls/peer.pem"));
  assert_eq!(mtls.peer_key, Path::new("/etc/anydb/tls/peer.key"));
  assert_eq!(
    cfg.engine_cfg(EngineId::PG).expect("pg").plain_listen,
    addr("[::]:5432")
  );
  assert_eq!(
    cfg
      .engine_cfg(EngineId::VALKEY)
      .expect("valkey")
      .plain_listen,
    addr("[::1]:6379")
  );
  assert_eq!(cfg.node.s3_listen, Some(addr("[::]:9010")));
  assert_eq!(cfg.node.peer_listen, Some(addr("192.0.2.1:9300")));

  let expected_listen_li = [
    "192.0.2.1:9300",
    "[2001:db8::1]:9300",
    "10.10.0.1:9300",
    "[fd00:10::1]:9300",
  ]
  .map(addr);
  assert_eq!(cfg.dir_services.peer_listen_li, expected_listen_li);
  assert_eq!(
    cfg
      .dir_services
      .effective_peer_listen_li(cfg.node.peer_listen),
    expected_listen_li
  );

  let endpoints = cfg
    .dir_services
    .advertise_endpoint_li
    .as_ref()
    .expect("multi_channel advertise_endpoint_li");
  assert_eq!(
    cfg
      .dir_services
      .effective_advertise_endpoints(cfg.node.peer_listen)
      .expect("effective endpoints")
      .as_ref(),
    Some(endpoints)
  );
  assert_eq!(
    endpoints.as_slice(),
    &[
      NodeEndpoint::new(
        addr("10.10.0.1:9300"),
        NetClass::Private,
        PlaneMask::DATA.union(PlaneMask::BULK),
        1,
        200,
      )
      .expect("private data/bulk endpoint"),
      NodeEndpoint::new(
        addr("192.0.2.1:9300"),
        NetClass::Public,
        PlaneMask::ALL,
        0,
        100,
      )
      .expect("public v4 endpoint"),
      NodeEndpoint::new(
        addr("[2001:db8::1]:9300"),
        NetClass::Public,
        PlaneMask::ALL,
        0,
        100,
      )
      .expect("public v6 endpoint"),
      NodeEndpoint::new(
        addr("[fd00:10::1]:9300"),
        NetClass::Private,
        PlaneMask::CONTROL,
        2,
        150,
      )
      .expect("private control endpoint"),
    ]
  );
  assert_eq!(
    endpoints
      .primary_for_plane(PlaneMask::CONTROL)
      .map(|ep| ep.addr),
    Some(addr("[fd00:10::1]:9300"))
  );
  assert_eq!(
    endpoints
      .primary_for_plane(PlaneMask::DATA)
      .map(|ep| ep.addr),
    Some(addr("10.10.0.1:9300"))
  );
  assert_eq!(
    endpoints
      .primary_for_plane(PlaneMask::BULK)
      .map(|ep| ep.addr),
    Some(addr("10.10.0.1:9300"))
  );
  assert_eq!(endpoints.for_plane(PlaneMask::CONTROL).count(), 3);
  assert_eq!(endpoints.for_plane(PlaneMask::DATA).count(), 3);
  assert_eq!(endpoints.for_plane(PlaneMask::BULK).count(), 3);

  assert_eq!(
    cfg.node.kv_peer_li,
    [
      "192.0.2.1:9300",
      "[2001:db8::1]:9300",
      "10.10.0.1:9300",
      "192.0.2.2:9300",
      "[2001:db8::2]:9300",
      "192.0.2.3:9300",
      "[2001:db8::3]:9300",
      "[fd00:10::3]:9300",
    ]
    .map(addr)
  );
  assert_eq!(
    cfg.node.obj_peer_li,
    [
      "192.0.2.1:9301",
      "[2001:db8::1]:9301",
      "10.10.0.1:9301",
      "192.0.2.2:9301",
      "[2001:db8::2]:9301",
      "10.10.0.2:9301",
      "192.0.2.3:9301",
      "[2001:db8::3]:9301",
    ]
    .map(addr)
  );
  assert_eq!(
    cfg.node.consensus_peer_li,
    [
      (2, addr("192.0.2.1:9302")),
      (2, addr("[2001:db8::1]:9302")),
      (2, addr("[fd00:10::1]:9302")),
      (3, addr("192.0.2.2:9302")),
      (3, addr("[2001:db8::2]:9302")),
      (1, addr("192.0.2.3:9302")),
      (1, addr("[2001:db8::3]:9302")),
      (1, addr("[fd00:10::3]:9302")),
    ]
  );
  assert_eq!(cfg.node.nvme_li.len(), 2);
  for (disk, path) in cfg
    .node
    .nvme_li
    .iter()
    .zip(["/dev/anydb/raw0", "/dev/anydb/raw1"])
  {
    assert_eq!(disk.path, Path::new(path));
    assert_eq!((disk.ec_k, disk.ec_m), (4, 2));
  }
}

#[test]
fn generated_multi_channel_private_dual_omits_mtls_and_binds_both_families() {
  let cfg = load(
    "multi_channel_private_dual",
    &[
      NodeRole::Sql,
      NodeRole::Kv,
      NodeRole::Obj,
      NodeRole::S3,
      NodeRole::Consensus,
      NodeRole::Cron,
      NodeRole::Compact,
    ],
  );
  assert_eq!(cfg.engine.shared.node_id, Some(1));
  assert_eq!(cfg.node.cluster_id, Some(1));
  assert_eq!(cfg.admin_listen, addr("[::1]:9100"));
  assert!(cfg.dir_services.peer_mtls.is_none());
  assert_eq!(
    cfg.engine_cfg(EngineId::PG).expect("pg").plain_listen,
    addr("[::]:5432")
  );
  assert_eq!(
    cfg
      .engine_cfg(EngineId::VALKEY)
      .expect("valkey")
      .plain_listen,
    addr("[::1]:6379")
  );
  assert_eq!(cfg.node.s3_listen, Some(addr("[::]:9010")));
  assert_eq!(cfg.node.peer_listen, Some(addr("10.20.0.1:9400")));

  let expected_listen_li = ["10.20.0.1:9400", "[fd00:20::1]:9400"].map(addr);
  assert_eq!(cfg.dir_services.peer_listen_li, expected_listen_li);
  assert_eq!(
    cfg
      .dir_services
      .effective_peer_listen_li(cfg.node.peer_listen),
    expected_listen_li
  );

  let endpoints = cfg
    .dir_services
    .advertise_endpoint_li
    .as_ref()
    .expect("private dual-stack advertise_endpoint_li");
  assert_eq!(
    endpoints.as_slice(),
    &[
      NodeEndpoint::new(
        addr("10.20.0.1:9400"),
        NetClass::Private,
        PlaneMask::ALL,
        0,
        100,
      )
      .expect("private v4 endpoint"),
      NodeEndpoint::new(
        addr("[fd00:20::1]:9400"),
        NetClass::Private,
        PlaneMask::ALL,
        0,
        100,
      )
      .expect("private v6 endpoint"),
    ]
  );

  assert_eq!(
    cfg.node.kv_peer_li,
    [
      "10.20.0.1:9400",
      "[fd00:20::1]:9400",
      "10.20.0.2:9400",
      "[fd00:20::2]:9400",
      "10.20.0.3:9400",
      "[fd00:20::3]:9400",
    ]
    .map(addr)
  );
  assert_eq!(
    cfg.node.obj_peer_li,
    [
      "10.20.0.1:9401",
      "[fd00:20::1]:9401",
      "10.20.0.2:9401",
      "[fd00:20::2]:9401",
      "10.20.0.3:9401",
      "[fd00:20::3]:9401",
    ]
    .map(addr)
  );
  assert_eq!(
    cfg.node.consensus_peer_li,
    [
      (1, addr("10.20.0.1:9402")),
      (1, addr("[fd00:20::1]:9402")),
      (2, addr("10.20.0.2:9402")),
      (2, addr("[fd00:20::2]:9402")),
      (3, addr("10.20.0.3:9402")),
      (3, addr("[fd00:20::3]:9402")),
    ]
  );
}

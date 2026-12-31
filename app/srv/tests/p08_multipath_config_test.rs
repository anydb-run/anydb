//! `P08` multi-path configuration contracts.

use std::{
  fs,
  net::SocketAddr,
  path::{Path, PathBuf},
};

use anydb_runtime_meta::{ResolvedPeerMtlsCfg, error::Error as MetaError};
use anydb_spi_type::{NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask};
#[cfg(feature = "quic-mtls")]
use anydb_srv::server::peer_mtls::{DEFAULT_PEER_ALPN, PeerTransportCfg, resolve_peer_net_class};
use anydb_srv::{
  config::{self, ConfDirServicesCfg, build_cfg_from_dir_with_mask, load_dir_cfg},
  error::Error,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
};
use clap_args::clap::{ArgMatches, Command};

#[path = "support/socket_dir.rs"]
mod socket_dir;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Self {
    Self(socket_dir::unique_dir(tag))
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

fn empty_matches() -> ArgMatches {
  config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("empty cli args must parse")
}

fn write_nt(dir: &Path, name: &str, body: &str) {
  fs::write(dir.join(name), body).expect("write .nt test fixture");
}

/// Builds a configuration directory and returns the first rejection message.
fn build_err(dir: &Path) -> String {
  match build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask()) {
    Ok(_) => panic!("expected the configuration directory to be rejected"),
    Err(Error::Invalid(msg)) => msg,
    Err(other) => panic!("expected Error::Invalid, got {other:?}"),
  }
}

/// Looks one endpoint up by its socket address inside a canonical set.
fn ep_at<'a>(set: &'a NodeEndpointSet, addr: &str) -> &'a NodeEndpoint {
  let target: SocketAddr = addr.parse().expect("parse lookup address");
  set
    .as_slice()
    .iter()
    .find(|ep| ep.addr == target)
    .expect("endpoint address must be present in the set")
}

#[test]
fn node_nt_dual_stack_peer_listen_li_and_ipv6_witness() {
  let tmp = TempDir::new("p08-dual");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    &format!(
      concat!(
        "node_id: 5\n",
        "data_dir: {}\n",
        "admin_listen: 127.0.0.1:19410\n",
        "peer_listen: 127.0.0.1:19420\n",
        "peer_listen_li:\n",
        "  - 127.0.0.1:19420\n",
        "  - [::1]:19420\n",
        "consensus:\n",
        "  cluster_id: 7\n",
        "  witness_li:\n",
        "    - 1@127.0.0.1:19420\n",
        "    - 2@[::1]:19420\n",
      ),
      dir.join("data").display(),
    ),
  );
  let cfg = build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask()).expect("dual stack");
  let peer_li: Vec<SocketAddr> = vec![
    "127.0.0.1:19420".parse().expect("v4 peer"),
    "[::1]:19420".parse().expect("v6 peer"),
  ];
  assert_eq!(cfg.dir_services.peer_listen_li, peer_li);
  assert_eq!(cfg.node.peer_listen, Some(peer_li[0]));
  assert_eq!(
    cfg.node.consensus_peer_li,
    vec![
      (1, "127.0.0.1:19420".parse().expect("v4 witness")),
      (2, "[::1]:19420".parse().expect("v6 witness")),
    ]
  );
  // Dual-stack listeners sharing one port are accepted as a single endpoint set.
  let set = match cfg.dir_services.advertise_endpoint_li.clone() {
    Some(set) => set,
    None => cfg
      .dir_services
      .effective_advertise_endpoints(cfg.node.peer_listen)
      .expect("synthesised endpoints")
      .expect("non-empty endpoint set"),
  };
  assert_eq!(set.len(), 2);
  assert_eq!(ep_at(&set, "127.0.0.1:19420").nic_group, 0);
  assert_eq!(ep_at(&set, "[::1]:19420").nic_group, 1);
  assert_eq!(ep_at(&set, "[::1]:19420").net_class, NetClass::Private);
}

#[test]
fn node_nt_peer_listen_only_keeps_legacy_behaviour() {
  let tmp = TempDir::new("p08-legacy");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    "node_id: 6\nadmin_listen: 127.0.0.1:19430\npeer_listen: 127.0.0.1:19431\n",
  );
  let cfg =
    build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask()).expect("legacy peer_listen");
  let peer: SocketAddr = "127.0.0.1:19431".parse().expect("peer addr");
  assert_eq!(cfg.node.peer_listen, Some(peer));
  assert_eq!(cfg.dir_services.peer_listen_li, vec![peer]);
  assert!(cfg.dir_services.advertise_endpoint_li.is_none());
  let set = cfg
    .dir_services
    .effective_advertise_endpoints(cfg.node.peer_listen)
    .expect("synthesised set")
    .expect("non-empty set");
  assert_eq!(set.len(), 1);
  assert_eq!(ep_at(&set, "127.0.0.1:19431").plane, PlaneMask::ALL);
}

#[test]
fn node_nt_peer_listen_li_accepts_ipv6_without_primary_listener() {
  let tmp = TempDir::new("p08-v6only");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    "node_id: 8\nadmin_listen: 127.0.0.1:19440\npeer_listen_li:\n  - [::1]:19441\n  - 127.0.0.1:19441\n",
  );
  let cfg = build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask()).expect("v6 primary");
  let first: SocketAddr = "[::1]:19441".parse().expect("v6 peer");
  assert_eq!(cfg.node.peer_listen, Some(first));
  assert_eq!(cfg.dir_services.peer_listen_li.len(), 2);
  assert_eq!(cfg.dir_services.peer_listen_li[0], first);
  let mut cons = cfg.clone();
  cons.node.enabled_role_li = vec![NodeRole::Consensus];
  cons.node.cluster_id = Some(7);
  cons.engine.shared.data_dir = Some(dir.join("data"));
  cons.node.peer_listen = None;
  assert!(validate_node_roles(&cons, full_mask(), &[]).is_ok());
  cons.dir_services.peer_listen_li.clear();
  assert!(matches!(
    validate_node_roles(&cons, full_mask(), &[]),
    Err(Error::Invalid(msg)) if msg == "role-consensus requires data_dir and peer_listen"
  ));
}

#[test]
fn witness_li_rejects_malformed_ipv6_and_zero_node_id() {
  let cases = [
    "3@::1:9002",
    "0@127.0.0.1:9002",
    "abc@127.0.0.1:9002",
    "127.0.0.1:9002",
  ];
  for (idx, entry) in cases.iter().enumerate() {
    let tmp = TempDir::new(&format!("p08-witness-{idx}"));
    let dir = tmp.path();
    write_nt(
      dir,
      "node.nt",
      &format!("node_id: 1\nconsensus:\n  cluster_id: 2\n  witness_li:\n    - {entry}\n"),
    );
    let msg = build_err(dir);
    assert!(
      msg.contains("witness_li"),
      "entry `{entry}` must be reported through witness_li, got `{msg}`"
    );
  }
}

#[test]
fn advertise_endpoint_li_parses_and_legacy_alias_is_rejected() {
  let block = concat!(
    "  - addr: 10.2.0.1:9000\n",
    "    net_class: private\n",
    "    planes:\n",
    "      - control\n",
    "      - data\n",
    "    nic_group: 1\n",
    "    weight: 200\n",
    "  - addr: 10.3.0.1:9000\n",
    "    net_class: public\n",
  );
  let tmp = TempDir::new("p08-endpoints");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    &format!("node_id: 9\nadvertise_endpoint_li:\n{block}"),
  );
  let raw = load_dir_cfg(dir).expect("load directory");
  let (_, _, set) = raw
    .node
    .resolve_peer_endpoints()
    .expect("resolve endpoints");
  let set = set.expect("endpoint set");
  assert_eq!(set.len(), 2);
  let ctrl = ep_at(&set, "10.2.0.1:9000");
  assert_eq!(ctrl.plane, PlaneMask::CONTROL.union(PlaneMask::DATA));
  assert_eq!(ctrl.nic_group, 1);
  assert_eq!(ctrl.weight, 200);
  assert_eq!(ctrl.net_class, NetClass::Private);
  // An explicit net_class overrides inference for a private range address.
  assert_eq!(ep_at(&set, "10.3.0.1:9000").net_class, NetClass::Public);

  let tmp = TempDir::new("p08-alias");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    &format!("node_id: 9\nendpoint_li:\n{block}"),
  );
  let err = load_dir_cfg(dir).expect_err("legacy alias must be rejected");
  assert!(
    err.to_string().contains("endpoint_li"),
    "unexpected legacy alias error `{err}`"
  );
}

#[test]
fn endpoint_net_class_inference_and_plane_parsing() {
  let tmp = TempDir::new("p08-infer");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    concat!(
      "node_id: 10\n",
      "advertise_endpoint_li:\n",
      "  - addr: 10.0.0.5:9000\n",
      "  - addr: 100.64.3.4:9000\n",
      "  - addr: 127.0.0.1:9000\n",
      "  - addr: [fd12:3456::1]:9000\n",
      "  - addr: [fe80::1]:9000\n",
      "  - addr: 8.8.8.8:9000\n",
      "  - addr: [2001:4860::1]:9000\n",
      "  - addr: 10.1.0.1:9001\n",
      "    planes:\n",
      "      - control\n",
      "      - bulk\n",
      "    nic_group: 2\n",
      "    weight: 250\n",
    ),
  );
  let raw = load_dir_cfg(dir).expect("load inference directory");
  let (_, _, set) = raw
    .node
    .resolve_peer_endpoints()
    .expect("resolve endpoints");
  let set = set.expect("endpoint set");
  for addr in [
    "10.0.0.5:9000",
    "100.64.3.4:9000",
    "127.0.0.1:9000",
    "[fd12:3456::1]:9000",
    "[fe80::1]:9000",
    "10.1.0.1:9001",
  ] {
    assert_eq!(
      ep_at(&set, addr).net_class,
      NetClass::Private,
      "{addr} must infer Private"
    );
  }
  for addr in ["8.8.8.8:9000", "[2001:4860::1]:9000"] {
    assert_eq!(
      ep_at(&set, addr).net_class,
      NetClass::Public,
      "{addr} must infer Public"
    );
  }
  let tuned = ep_at(&set, "10.1.0.1:9001");
  assert_eq!(tuned.plane, PlaneMask::CONTROL.union(PlaneMask::BULK));
  assert_eq!(tuned.nic_group, 2);
  assert_eq!(tuned.weight, 250);
  assert_eq!(ep_at(&set, "10.0.0.5:9000").plane, PlaneMask::ALL);
  assert_eq!(ep_at(&set, "10.0.0.5:9000").weight, 100);
}

#[test]
fn advertise_endpoint_li_rejects_invalid_entries() {
  let bad_blocks = [
    (
      "weight: 0",
      "  - addr: 10.4.0.1:9000\n    weight: 0\n",
      "endpoint weight must be positive",
    ),
    (
      "unknown plane",
      "  - addr: 10.4.0.1:9000\n    planes:\n      - audit\n",
      "unknown endpoint plane",
    ),
    (
      "unknown net_class",
      "  - addr: 10.4.0.1:9000\n    net_class: wan\n",
      "unknown endpoint net_class",
    ),
    ("bad addr", "  - addr: 10.4.0.1\n", "invalid socket address"),
    (
      "duplicate addr",
      "  - addr: 10.4.0.1:9000\n  - addr: 10.4.0.1:9000\n    weight: 50\n",
      "conflicting endpoints for the same socket address",
    ),
  ];
  for (label, block, expected) in bad_blocks {
    let tmp = TempDir::new("p08-bad-ep");
    let dir = tmp.path();
    write_nt(
      dir,
      "node.nt",
      &format!("node_id: 11\nadvertise_endpoint_li:\n{block}"),
    );
    let raw = load_dir_cfg(dir).expect("load bad endpoint directory");
    match raw.node.resolve_peer_endpoints() {
      Err(err @ MetaError::PeerEndpoint(_)) => assert!(
        err.to_string().contains(expected),
        "{label}: expected `{expected}`, got `{err}`"
      ),
      other => panic!("{label}: expected MetaError::PeerEndpoint, got {other:?}"),
    }
  }
  // Nine endpoints exceed the supported per-node ceiling.
  let mut over = String::from("node_id: 11\nadvertise_endpoint_li:\n");
  for idx in 0..9_u8 {
    over.push_str(&format!("  - addr: 10.9.0.{idx}:9000\n"));
  }
  let tmp = TempDir::new("p08-over8");
  let dir = tmp.path();
  write_nt(dir, "node.nt", &over);
  let raw = load_dir_cfg(dir).expect("load over-capacity directory");
  match raw.node.resolve_peer_endpoints() {
    Err(MetaError::PeerEndpoint(err)) => assert!(
      err.to_string().contains("advertise_endpoint_li is invalid")
        && err.to_string().contains("invalid length: 9"),
      "unexpected over-capacity error: {err}"
    ),
    other => panic!("expected MetaError::PeerEndpoint, got {other:?}"),
  }

  // Empty plane lists and empty advertised lists are rejected.
  let tmp = TempDir::new("p08-empty-planes");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    "node_id: 11\nadvertise_endpoint_li:\n  - addr: 10.4.0.1:9000\n",
  );
  let mut raw = load_dir_cfg(dir).expect("load single endpoint directory");
  let mut ep = raw
    .node
    .advertise_endpoint_li
    .as_ref()
    .and_then(|li| li.first())
    .cloned()
    .expect("advertised endpoint");
  ep.planes = Some(Vec::new());
  match ep.resolve() {
    Err(MetaError::PeerEndpoint(err)) => {
      assert_eq!(err.to_string(), "endpoint planes must not be empty");
    }
    other => panic!("expected MetaError::PeerEndpoint for empty planes, got {other:?}"),
  }
  raw.node.advertise_endpoint_li = Some(Vec::new());
  match raw.node.resolve_peer_endpoints() {
    Err(MetaError::PeerEndpoint(err)) => {
      assert_eq!(
        err.to_string(),
        "node.nt advertise_endpoint_li must not be empty"
      )
    }
    other => {
      panic!("expected MetaError::PeerEndpoint for empty advertise_endpoint_li, got {other:?}")
    }
  }
  raw.node.advertise_endpoint_li = None;
  raw.node.peer_listen_li = Some(Vec::new());
  match raw.node.resolve_peer_endpoints() {
    Err(MetaError::PeerEndpoint(err)) => {
      assert_eq!(err.to_string(), "node.nt peer_listen_li must not be empty")
    }
    other => panic!("expected MetaError::PeerEndpoint for empty peer_listen_li, got {other:?}"),
  }
}

#[test]
fn peer_listen_li_rejects_duplicate_addresses() {
  let tmp = TempDir::new("p08-dup-peer");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    concat!(
      "node_id: 12\n",
      "admin_listen: 127.0.0.1:19450\n",
      "peer_listen_li:\n",
      "  - [::1]:19451\n",
      "  - [::1]:19451\n",
    ),
  );
  let msg = build_err(dir);
  assert!(
    msg.contains("peer_listen_li"),
    "duplicate peer listener must mention peer_listen_li, got `{msg}`"
  );
}

#[test]
fn listener_allows_dual_stack_port_and_rejects_service_conflicts() {
  // Same port on two distinct addresses stays legal.
  let tmp = TempDir::new("p08-port-ok");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    concat!(
      "node_id: 13\n",
      "admin_listen: 127.0.0.1:19460\n",
      "peer_listen_li:\n",
      "  - 127.0.0.1:19461\n",
      "  - [::1]:19461\n",
    ),
  );
  build_cfg_from_dir_with_mask(&empty_matches(), dir, full_mask())
    .expect("dual-stack port sharing");

  // Admin port collision.
  let tmp = TempDir::new("p08-port-admin");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    concat!(
      "node_id: 13\n",
      "admin_listen: 127.0.0.1:19470\n",
      "peer_listen_li:\n",
      "  - [::1]:19470\n",
    ),
  );
  let msg = build_err(dir);
  assert!(
    msg.contains("peer listener port 19470"),
    "admin conflict must mention the peer port, got `{msg}`"
  );

  // PG listener collision.
  let tmp = TempDir::new("p08-port-pg");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    concat!(
      "node_id: 13\n",
      "admin_listen: 127.0.0.1:19480\n",
      "peer_listen_li:\n",
      "  - [::1]:19482\n",
    ),
  );
  write_nt(dir, "pg.nt", "plain_listen: 127.0.0.1:19482\n");
  let msg = build_err(dir);
  assert!(
    msg.contains("19482"),
    "pg conflict must mention the shared port, got `{msg}`"
  );

  // S3 listener collision.
  let tmp = TempDir::new("p08-port-s3");
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    concat!(
      "node_id: 13\n",
      "admin_listen: 127.0.0.1:19490\n",
      "peer_listen_li:\n",
      "  - [::1]:19492\n",
    ),
  );
  write_nt(dir, "s3.nt", "listen: 127.0.0.1:19492\n");
  let msg = build_err(dir);
  assert!(
    msg.contains("19492"),
    "s3 conflict must mention the shared port, got `{msg}`"
  );
}

#[test]
fn dir_services_effective_peer_and_advertise_helpers() {
  let v4: SocketAddr = "10.5.0.1:9000".parse().expect("v4 addr");
  let v6: SocketAddr = "[fd00::5]:9000".parse().expect("v6 addr");
  let public: SocketAddr = "203.0.113.7:9000".parse().expect("public addr");

  let mut svc = ConfDirServicesCfg::default();
  assert!(svc.effective_peer_listen_li(None).is_empty());
  assert_eq!(svc.effective_peer_listen_li(Some(v4)), vec![v4]);
  assert!(
    svc
      .effective_advertise_endpoints(None)
      .expect("empty fallback")
      .is_none()
  );

  let fallback_set = svc
    .effective_advertise_endpoints(Some(v4))
    .expect("fallback set")
    .expect("non-empty fallback set");
  assert_eq!(fallback_set.len(), 1);
  assert_eq!(
    ep_at(&fallback_set, "10.5.0.1:9000").net_class,
    NetClass::Private
  );
  assert_eq!(ep_at(&fallback_set, "10.5.0.1:9000").plane, PlaneMask::ALL);
  assert_eq!(ep_at(&fallback_set, "10.5.0.1:9000").nic_group, 0);

  svc.peer_listen_li = vec![v4, v6, public];
  assert_eq!(
    svc.effective_peer_listen_li(Some(public)),
    vec![v4, v6, public]
  );
  let built = svc
    .effective_advertise_endpoints(None)
    .expect("synthesised set")
    .expect("non-empty synthesised set");
  assert_eq!(built.len(), 3);
  assert_eq!(ep_at(&built, "10.5.0.1:9000").nic_group, 0);
  assert_eq!(ep_at(&built, "[fd00::5]:9000").nic_group, 1);
  assert_eq!(ep_at(&built, "[fd00::5]:9000").net_class, NetClass::Private);
  assert_eq!(ep_at(&built, "203.0.113.7:9000").nic_group, 2);
  assert_eq!(
    ep_at(&built, "203.0.113.7:9000").net_class,
    NetClass::Public
  );

  // Nine effective listeners exceed the endpoint ceiling.
  let mut many = Vec::new();
  for idx in 0..9_u8 {
    many.push(
      format!("10.6.0.{idx}:9000")
        .parse::<SocketAddr>()
        .expect("many addr"),
    );
  }
  svc.peer_listen_li = many;
  assert!(svc.effective_advertise_endpoints(None).is_err());

  // An explicit endpoint set wins over synthesis.
  let explicit = NodeEndpointSet::new([NodeEndpoint::new(
    "10.7.0.1:9100".parse().expect("explicit addr"),
    NetClass::Private,
    PlaneMask::DATA,
    3,
    120,
  )
  .expect("explicit endpoint")])
  .expect("explicit set");
  svc.advertise_endpoint_li = Some(explicit.clone());
  let resolved = svc
    .effective_advertise_endpoints(Some(v4))
    .expect("explicit set")
    .expect("non-empty explicit set");
  assert_eq!(resolved, explicit);
}

#[test]
fn single_file_node_endpoints_wire_into_dir_services() {
  let sock = |raw: &str| raw.parse::<SocketAddr>().expect("socket addr");
  let cli = |args: &[&str]| {
    config::configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(args)
      .expect("cli args must parse")
  };
  let nt = concat!(
    "node_id: 12\n",
    "node:\n",
    "  peer_listen: 127.0.0.1:19610\n",
    "  peer_listen_li:\n",
    "    - 127.0.0.1:19614\n",
    "    - [::1]:19614\n",
    "  advertise_endpoint_li:\n",
    "    - addr: 10.8.0.1:19612\n",
  );
  let file: config::FileCfg = serde_nt::from_str(nt).expect("parse single-file config");
  let cfg = config::build_cfg(&cli(&["anydbd"]), file).expect("build single-file cfg");
  assert_eq!(cfg.node.peer_listen, Some(sock("127.0.0.1:19610")));
  assert_eq!(cfg.dir_services.peer_listen_li[0], sock("127.0.0.1:19610"));
  assert_eq!(cfg.dir_services.peer_listen_li.len(), 3);
  let set = cfg
    .dir_services
    .advertise_endpoint_li
    .as_ref()
    .expect("endpoint set");
  assert_eq!(set.len(), 1);
  assert_eq!(ep_at(set, "10.8.0.1:19612").plane, PlaneMask::ALL);
  let file: config::FileCfg = serde_nt::from_str(nt).expect("parse again");
  let cfg = config::build_cfg(&cli(&["anydbd", "--peer-listen", "127.0.0.1:19620"]), file)
    .expect("cli override");
  assert_eq!(cfg.node.peer_listen, Some(sock("127.0.0.1:19620")));
  assert_eq!(cfg.dir_services.peer_listen_li[0], sock("127.0.0.1:19620"));
  let alias = "node_id: 12\nnode:\n  endpoint_li:\n    - addr: 10.8.0.1:19613\n";
  let err = serde_nt::from_str::<config::FileCfg>(alias).expect_err("legacy alias must fail");
  assert!(
    err.to_string().contains("endpoint_li"),
    "unexpected legacy alias error `{err}`"
  );
  let port = "node_id: 12\npg:\n  enabled: true\n  plain_listen: 127.0.0.1:19630\nnode:\n  peer_listen: 127.0.0.1:19630\n";
  let file: config::FileCfg = serde_nt::from_str(port).expect("parse port conflict");
  let err = config::build_cfg(&cli(&["anydbd"]), file).expect_err("port conflict");
  assert!(
    err
      .to_string()
      .contains("peer listener port 19630 conflicts")
  );
}

#[test]
fn peer_mtls_propagation_and_fail_closed_validation() {
  for (tag, tls_block, want) in [
    (
      "partial",
      "tls:\n  peer_ca_cert: /tmp/ca.pem\n  peer_cert: /tmp/cert.pem\n",
      "all three",
    ),
    (
      "blank",
      "tls:\n  peer_ca_cert: /tmp/ca.pem\n  peer_cert: /tmp/cert.pem\n  peer_key:\n    >  \n",
      "must not be empty",
    ),
  ] {
    let tmp = TempDir::new(&format!("p08-mtls-{tag}"));
    write_nt(
      tmp.path(),
      "node.nt",
      &format!("node_id: 21\npeer_listen: 127.0.0.1:19510\n{tls_block}"),
    );
    assert!(build_err(tmp.path()).contains(want));
  }

  let tmp_wild = TempDir::new("p08-mtls-wild");
  write_nt(
    tmp_wild.path(),
    "node.nt",
    "node_id: 22\npeer_listen: 0.0.0.0:19511\n",
  );
  assert!(build_err(tmp_wild.path()).contains("advertise_endpoint_li"));

  let tmp_pub = TempDir::new("p08-mtls-pub-nocreds");
  write_nt(
    tmp_pub.path(),
    "node.nt",
    "node_id: 23\npeer_listen: 127.0.0.1:19512\nadvertise_endpoint_li:\n  - addr: 127.0.0.1:19512\n    net_class: public\n",
  );
  let pub_err = build_err(tmp_pub.path());
  #[cfg(feature = "quic-mtls")]
  assert!(pub_err.contains("peer_ca_cert"), "got `{pub_err}`");
  #[cfg(not(feature = "quic-mtls"))]
  assert!(pub_err.contains("quic-mtls"), "got `{pub_err}`");

  #[cfg(feature = "quic-mtls")]
  {
    let tmp_ok = TempDir::new("p08-mtls-ok");
    write_nt(
      tmp_ok.path(),
      "node.nt",
      concat!(
        "node_id: 24\npeer_listen_li:\n  - 127.0.0.1:19520\n  - 127.0.0.1:19530\n",
        "advertise_endpoint_li:\n  - addr: 127.0.0.1:19520\n    net_class: private\n",
        "  - addr: 127.0.0.1:19530\n    net_class: public\n",
        "tls:\n  peer_ca_cert: /etc/anydb/peer-ca.pem\n  peer_cert: /etc/anydb/peer.pem\n  peer_key: /etc/anydb/peer.key\n",
      ),
    );
    let cfg =
      build_cfg_from_dir_with_mask(&empty_matches(), tmp_ok.path(), full_mask()).expect("mtls ok");
    assert_eq!(
      cfg.dir_services.peer_mtls,
      Some(ResolvedPeerMtlsCfg {
        peer_ca_cert: PathBuf::from("/etc/anydb/peer-ca.pem"),
        peer_cert: PathBuf::from("/etc/anydb/peer.pem"),
        peer_key: PathBuf::from("/etc/anydb/peer.key"),
      })
    );
    let set = cfg.dir_services.advertise_endpoint_li.as_ref();
    let priv_obj: SocketAddr = "127.0.0.1:19521".parse().expect("priv+1");
    let pub_obj: SocketAddr = "127.0.0.1:19531".parse().expect("pub+1");
    let pub_wit: SocketAddr = "127.0.0.1:19532".parse().expect("pub+2");
    assert_eq!(resolve_peer_net_class(priv_obj, set, 1), NetClass::Private);
    assert_eq!(resolve_peer_net_class(pub_obj, set, 1), NetClass::Public);
    assert_eq!(resolve_peer_net_class(pub_wit, set, 2), NetClass::Public);
    assert_eq!(
      resolve_peer_net_class("8.8.8.8:9000".parse().expect("pub ip"), set, 1),
      NetClass::Public
    );
    let transport = PeerTransportCfg::from_pem_bytes(
      0,
      hio_fixture::LOCALHOST_CERT_PEM.as_bytes(),
      hio_fixture::LOCALHOST_CERT_PEM.as_bytes(),
      hio_fixture::KEY_PEM.as_bytes(),
      DEFAULT_PEER_ALPN,
    )
    .expect("load fixture pem");
    let split = transport
      .split_service_listen_addrs(&[priv_obj, pub_obj], set, 1, true)
      .expect("split");
    assert_eq!(split.plain_addrs, vec![priv_obj]);
    assert_eq!(split.mtls_addrs, vec![pub_obj]);
  }

  #[cfg(not(feature = "quic-mtls"))]
  {
    let tmp_creds = TempDir::new("p08-no-mtls-creds");
    write_nt(
      tmp_creds.path(),
      "node.nt",
      "node_id: 25\npeer_listen: 127.0.0.1:19530\ntls:\n  peer_ca_cert: /etc/anydb/peer-ca.pem\n  peer_cert: /etc/anydb/peer.pem\n  peer_key: /etc/anydb/peer.key\n",
    );
    assert!(build_err(tmp_creds.path()).contains("quic-mtls"));
    let mut base_cfg =
      config::build_cfg(&empty_matches(), config::FileCfg::default()).expect("base");
    base_cfg.dir_services.peer_mtls = Some(ResolvedPeerMtlsCfg {
      peer_ca_cert: PathBuf::from("/tmp/ca.pem"),
      peer_cert: PathBuf::from("/tmp/cert.pem"),
      peer_key: PathBuf::from("/tmp/key.pem"),
    });
    assert!(matches!(base_cfg.validate(), Err(Error::Invalid(msg)) if msg.contains("quic-mtls")));
    base_cfg.dir_services.peer_mtls = None;
    let pub_ep = NodeEndpoint::new(
      "127.0.0.1:19531".parse().expect("pub ep"),
      NetClass::Public,
      PlaneMask::ALL,
      0,
      100,
    )
    .expect("ep");
    base_cfg.dir_services.advertise_endpoint_li =
      Some(NodeEndpointSet::single(pub_ep).expect("set"));
    assert!(matches!(base_cfg.validate(), Err(Error::Invalid(msg)) if msg.contains("quic-mtls")));
  }
}

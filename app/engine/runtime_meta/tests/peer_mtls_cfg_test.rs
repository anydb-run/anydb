//! Unit tests for inter-node mTLS fields in `TlsSectionCfg` and `NodeDirCfg`.

use std::path::PathBuf;

use anydb_runtime_meta::{Error, NodeDirCfg, ResolvedPeerMtlsCfg, ResolvedTlsCfg, TlsSectionCfg};

#[test]
fn default_node_and_tls_cfg_remain_backward_compatible() {
  let node: NodeDirCfg = serde_nt::from_str(concat!(
    "node_id: 1\n",
    "peer_listen: 10.0.0.1:9000\n",
    "tls:\n",
    "  mode: require\n",
    "  cert: /etc/anydb/srv.pem\n",
    "  key: /etc/anydb/srv.key\n",
  ))
  .expect("parse legacy node.nt");

  let tls = node.tls.as_ref().expect("tls section");
  assert_eq!(tls.peer_ca_cert, None);
  assert_eq!(tls.peer_cert, None);
  assert_eq!(tls.peer_key, None);
  assert_eq!(
    node.resolve_peer_mtls(false).expect("optional peer mtls"),
    None
  );

  let resolved = ResolvedTlsCfg::resolve_with(&ResolvedTlsCfg::default(), Some(tls), true, "pg")
    .expect("legacy ResolvedTlsCfg::resolve_with succeeds");
  assert_eq!(resolved.cert, Some(PathBuf::from("/etc/anydb/srv.pem")));
  assert_eq!(resolved.key, Some(PathBuf::from("/etc/anydb/srv.key")));
}

#[test]
fn complete_peer_mtls_triplet_parses_and_resolves() {
  let node: NodeDirCfg = serde_nt::from_str(concat!(
    "node_id: 2\n",
    "advertise_endpoint_li:\n",
    "  - addr: 10.0.0.2:9000\n",
    "    net_class: private\n",
    "  - addr: 198.51.100.2:9443\n",
    "    net_class: public\n",
    "tls:\n",
    "  mode: allow\n",
    "  cert: /etc/anydb/srv.pem\n",
    "  key: /etc/anydb/srv.key\n",
    "  peer_ca_cert: /etc/anydb/peer-ca.pem\n",
    "  peer_cert: /etc/anydb/peer-node.pem\n",
    "  peer_key: /etc/anydb/peer-node.key\n",
  ))
  .expect("parse node.nt with peer mTLS triplet");

  let resolved = node
    .resolve_peer_mtls(true)
    .expect("complete triplet passes strict public check")
    .expect("resolved peer mTLS");
  assert_eq!(
    resolved,
    ResolvedPeerMtlsCfg {
      peer_ca_cert: PathBuf::from("/etc/anydb/peer-ca.pem"),
      peer_cert: PathBuf::from("/etc/anydb/peer-node.pem"),
      peer_key: PathBuf::from("/etc/anydb/peer-node.key"),
    }
  );
}

#[test]
fn partial_or_blank_peer_mtls_triplet_is_rejected() {
  let cases = [
    (
      "only peer_ca_cert",
      "peer_ca_cert: /etc/anydb/ca.pem\n",
      "requires all three",
    ),
    (
      "missing peer_key",
      "peer_ca_cert: /etc/anydb/ca.pem\npeer_cert: /etc/anydb/node.pem\n",
      "requires all three",
    ),
    (
      "missing peer_ca_cert",
      "peer_cert: /etc/anydb/node.pem\npeer_key: /etc/anydb/node.key\n",
      "requires all three",
    ),
    (
      "blank peer_cert",
      "peer_ca_cert: /etc/anydb/ca.pem\npeer_cert:\n  >\n  >\npeer_key: /etc/anydb/node.key\n",
      "must not be empty",
    ),
  ];

  for (label, raw, expected) in cases {
    let section: TlsSectionCfg = serde_nt::from_str(raw).expect("parse TlsSectionCfg");
    match section.resolve_peer_mtls("node.nt tls") {
      Err(Error::PeerMtls(err)) => assert!(
        err.to_string().contains(expected),
        "{label}: expected `{expected}`, got `{err}`"
      ),
      other => panic!("{label}: expected Error::PeerMtls, got {other:?}"),
    }

    let base = ResolvedTlsCfg {
      cert: Some(PathBuf::from("/etc/anydb/srv.pem")),
      key: Some(PathBuf::from("/etc/anydb/srv.key")),
      ..Default::default()
    };
    match ResolvedTlsCfg::resolve_with(&base, Some(&section), false, "kv") {
      Err(Error::PeerMtls(err)) => assert!(
        err.to_string().contains(expected),
        "{label} via resolve_with: expected `{expected}`, got `{err}`"
      ),
      other => panic!("{label} via resolve_with: expected Error::PeerMtls, got {other:?}"),
    }
  }
}

#[test]
fn public_endpoint_requires_peer_mtls_when_enforced() {
  let node: NodeDirCfg = serde_nt::from_str(concat!(
    "node_id: 3\n",
    "advertise_endpoint_li:\n",
    "  - addr: 203.0.113.10:9443\n",
    "    net_class: public\n",
  ))
  .expect("parse public node without peer mTLS");

  // Default backward-compatible mode keeps None allowed.
  assert_eq!(node.resolve_peer_mtls(false).expect("compat mode"), None);

  // Strict cross-DC mode rejects missing triplet on NetClass::Public.
  match node.resolve_peer_mtls(true) {
    Err(Error::PeerMtls(err)) => assert!(err.to_string().contains("NetClass::Public")),
    other => panic!("expected Error::PeerMtls for public endpoint without mTLS, got {other:?}"),
  }
}

//! Client TLS connector construction tests.

use anydb_net::{TlsClientMode, tls_connector};

#[test]
fn non_verifying_connector_builds() {
  let connector = tls_connector(TlsClientMode::NoVerify).expect("non-verifying connector");
  drop(connector);
}

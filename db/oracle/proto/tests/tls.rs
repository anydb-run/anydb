use anydb_net::{TlsMode, TlsSource};
use anydb_oracle_proto::{TCPS_PROTOCOL, TcpsCfg, tenant_of_sni};

#[test]
fn sni_extracts_the_tenant_label() {
  assert_eq!(
    tenant_of_sni("acme.example.com", "example.com"),
    Some("acme")
  );
  assert_eq!(
    tenant_of_sni("ACME.Example.COM", "example.com"),
    Some("ACME")
  );
  assert_eq!(
    tenant_of_sni("acme.example.com.", "example.com"),
    Some("acme")
  );
  assert_eq!(
    tenant_of_sni("acme.example.com", "example.com."),
    Some("acme")
  );
  assert_eq!(tenant_of_sni("example.com", "example.com"), None);
  assert_eq!(tenant_of_sni("acme.other.com", "example.com"), None);
  assert_eq!(tenant_of_sni("a.b.example.com", "example.com"), None);
  assert_eq!(tenant_of_sni("acme.", ""), None);
  assert_eq!(tenant_of_sni(".example.com", "example.com"), None);
  assert_eq!(tenant_of_sni("", "example.com"), None);
}

#[test]
fn tcps_policy_tracks_the_certificate_source() {
  let cfg = TcpsCfg::tcps(TlsSource::der(vec![1, 2], vec![3, 4]));
  assert_eq!(cfg.mode, TlsMode::Require);
  assert_eq!(cfg.effective_mode(), TlsMode::Require);
  assert!(cfg.accepts_tls());
  assert!(cfg.require_sni);
  assert!(cfg.source.is_some());

  let permissive = TcpsCfg::permissive(TlsSource::der(vec![1], vec![2]));
  assert_eq!(permissive.effective_mode(), TlsMode::Allow);
  assert!(!permissive.require_sni);

  let plain = TcpsCfg::plain();
  assert_eq!(plain.effective_mode(), TlsMode::Disabled);
  assert!(!plain.accepts_tls());
  assert!(plain.source.is_none());
  assert_eq!(TcpsCfg::default().effective_mode(), TlsMode::Disabled);

  let mut disabled = TcpsCfg::tcps(TlsSource::der(vec![1], vec![2]));
  disabled.mode = TlsMode::Disabled;
  assert_eq!(disabled.effective_mode(), TlsMode::Disabled);
  assert!(!disabled.accepts_tls());
  assert_eq!(TCPS_PROTOCOL, "TCPS");
}

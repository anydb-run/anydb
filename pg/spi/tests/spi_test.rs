//! Boundary logic of the login router and replication command detector.

use anydb_pg_spi::{LoginReq, LoginRoute, is_repl_cmd};

fn login<'a>(
  role_name: &'a str,
  tenant_hint: Option<&'a str>,
  sni_host: Option<&'a str>,
  is_tls: bool,
  default_tenant: Option<&'a str>,
) -> LoginReq<'a> {
  LoginReq {
    role_name,
    database_name: "postgres",
    tenant_hint,
    sni_host,
    is_tls,
    default_tenant,
  }
}

#[test]
fn login_precedence() {
  let sni = login(
    "alice@app",
    Some("hint"),
    Some("sni.example.com"),
    true,
    Some("fallback"),
  )
  .resolve();
  assert_eq!(sni.tenant_name, Some("sni"));
  assert_eq!(sni.role_name, "alice");
  assert_eq!(sni.route, LoginRoute::Sni);

  // A plain connection must ignore the SNI value.
  let plain = login(
    "alice@app",
    Some("hint"),
    Some("sni.example.com"),
    false,
    Some("fallback"),
  )
  .resolve();
  assert_eq!(plain.tenant_name, Some("hint"));
  assert_eq!(plain.route, LoginRoute::TenantHint);

  let compound = login("alice@app", None, None, false, Some("fallback")).resolve();
  assert_eq!(compound.tenant_name, Some("app"));
  assert_eq!(compound.role_name, "alice");
  assert_eq!(compound.route, LoginRoute::Compound);

  // An empty hint counts as absent, so the default tenant wins.
  let fallback = login("alice", Some(""), None, false, Some("fallback")).resolve();
  assert_eq!(fallback.tenant_name, Some("fallback"));
  assert_eq!(fallback.route, LoginRoute::Default);

  let none = login("alice", None, None, false, None).resolve();
  assert_eq!(none.tenant_name, None);
  assert_eq!(none.route, LoginRoute::Unresolved);
}

#[test]
fn login_rejects_ip_sni() {
  let resolved = login("alice", Some("hint"), Some("10.0.0.1"), true, None).resolve();
  assert_eq!(resolved.tenant_name, Some("hint"));
  assert_eq!(resolved.route, LoginRoute::TenantHint);
}

#[test]
fn repl_command_detection() {
  const CMD_LI: [&str; 6] = [
    "IDENTIFY_SYSTEM",
    "TIMELINE_HISTORY",
    "CREATE_REPLICATION_SLOT slot LOGICAL pgoutput",
    "DROP_REPLICATION_SLOT slot",
    "START_REPLICATION SLOT slot LOGICAL 0/0",
    "READ_REPLICATION_SLOT slot",
  ];
  for cmd in CMD_LI {
    assert!(is_repl_cmd(cmd), "expected replication command: {cmd}");
  }
  assert!(is_repl_cmd("  identify_system"));
  assert!(!is_repl_cmd("SELECT 1"));
  assert!(!is_repl_cmd("IDENTIFY_SYSTEM_X"));
  assert!(!is_repl_cmd("START_REPLICATIONX"));
  assert!(!is_repl_cmd("BASE_BACKUP"));
}

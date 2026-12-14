//! Shared host matching, the host-aware login entry and role adjacency.

pub mod support;

use anydb_base::{AuthCredential, EngineKind, Error as BaseError, RoleId, TenantId, TimeoutBudget};
use anydb_tenant::{AclRecord, EnabledEngineSet, HostMatcher, RoleMemberIndex, host_match};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::{local_plane, req, snapshot};

type TestResult = Result<(), BaseError>;

#[test]
fn host_matcher_normalizes_ipv4_mapped_ipv6() {
  assert!(host_match("10.0.0.0/8", "10.1.2.3"));
  assert!(host_match("10.0.0.0/8", "::ffff:10.1.2.3"));
  assert!(!host_match("10.0.0.0/8", "::ffff:192.168.0.1"));
  assert!(HostMatcher::new("app%").matches("AppServer"));
}

#[test]
fn role_member_index_builds_a_sorted_adjacency() {
  let member = RoleId::new(1);
  let index = RoleMemberIndex::from_pair_li([
    (RoleId::new(3), member),
    (RoleId::new(2), member),
    (RoleId::new(3), member),
    (RoleId::new(4), RoleId::new(5)),
  ]);
  assert_eq!(index.member_cnt(), 2);
  assert_eq!(index.edge_cnt(), 3);
  assert_eq!(
    index.member_role_li(member),
    [RoleId::new(2), RoleId::new(3)]
  );
  assert_eq!(index.member_role_li(RoleId::new(5)), [RoleId::new(4)]);
  assert!(index.member_role_li(RoleId::new(9)).is_empty());
}

#[test]
fn resolve_with_host_selects_and_rejects_host_credentials() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let plane = local_plane(4)?;
    let mut snap = snapshot(EnabledEngineSet::ALL, false, 0, 0, -1);
    snap.acl_li.push(AclRecord {
      tenant_id: TenantId::new(7),
      engine: EngineKind::MariaDb,
      role_id: RoleId::new(11),
      pattern: "10.0.0.0/8".into(),
      flag: 0,
      credential: AuthCredential::ScramSha256(b"host-key".to_vec()),
    });
    plane.install_snapshot(snap);

    let request = req(EngineKind::MariaDb, "app@acme", "1", false);
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = plane
      .resolve_with_host(
        &request,
        Some("::ffff:10.1.2.3"),
        TimeoutBudget::empty(),
        &token,
      )
      .await?;
    assert_eq!(
      lookup.credential,
      AuthCredential::ScramSha256(b"host-key".to_vec())
    );

    assert!(
      plane
        .resolve_with_host(
          &request,
          Some("192.168.0.1"),
          TimeoutBudget::empty(),
          &token
        )
        .await
        .is_err(),
      "a restricted role must not fall back to the base verifier"
    );
    Ok::<(), BaseError>(())
  })?;
  Ok(())
}

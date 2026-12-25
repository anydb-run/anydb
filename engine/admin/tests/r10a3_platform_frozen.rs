//! Platform capability checks and R03 tenant-scoped frozen pagination.

mod support;
#[path = "support/trace.rs"]
mod trace;

use anydb_admin_core::{
  AdminIdentity, CAP_PLATFORM_ADMIN, CAP_TENANT_ADMIN, CAP_VIEW, Error, FrozenAdminSpi,
  KvAdminPlane, OrgAdminSpi, UserAdminSpi,
};
use anydb_base::{OrgId, TimeoutBudget};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_rel_sys::PRINCIPAL_SCHEMA;
use anydb_spi_rel::{RelRow, RelStaticTable};
use anydb_spi_tenant::CapMask;
use support::block_on;
use trace::TraceKvStore;

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity::new(
    OrgId::new(org_id),
    1,
    true,
    CAP_PLATFORM_ADMIN.union(CAP_TENANT_ADMIN).union(CAP_VIEW),
    true,
  )
}

fn tenant_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity::new(
    OrgId::new(org_id),
    10,
    false,
    CAP_TENANT_ADMIN.union(CAP_VIEW),
    false,
  )
}

#[test]
fn platform_member_flag_cannot_bypass_scope() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane
      .org_ensure(&plat, 20, 1, budget())
      .await
      .expect("org a");
    let org_b = plane
      .org_ensure(&plat, 20, 2, budget())
      .await
      .expect("org b");
    let member = AdminIdentity::new(org_a, 11, false, CapMask::EMPTY, true);

    assert!(matches!(
      member.require_platform(),
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(member.require_viewer(), Err(Error::Forbidden(_))));
    assert!(matches!(
      member.resolve_org(Some(org_b)),
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.org_list_page(&member, None, 10, budget()).await,
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.org_view(&member, org_b, budget()).await,
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane
        .user_list_page(&member, None, None, 10, budget())
        .await,
      Err(Error::Forbidden(_))
    ));
    assert!(matches!(
      plane.list_frozen_page(&member, None, 10, budget()).await,
      Err(Error::Forbidden(_))
    ));
  });
}

#[test]
fn tenant_frozen_page_scans_only_own_org_prefix_once() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let trace = TraceKvStore::new(cluster.scoped_by_name("anydb").expect("scoped store"));
    let plane = KvAdminPlane::new(trace.clone(), OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane
      .org_ensure(&plat, 20, 1, budget())
      .await
      .expect("org a");
    let org_b = plane
      .org_ensure(&plat, 20, 2, budget())
      .await
      .expect("org b");
    let tenant_a = tenant_identity(org_a.get());
    let tenant_b = tenant_identity(org_b.get());

    for idx in 0..3 {
      plane
        .freeze_account(&plat, &format!("f{idx}_a"), org_a, budget())
        .await
        .expect("freeze a");
      plane
        .freeze_account(&plat, &format!("f{idx}_b"), org_b, budget())
        .await
        .expect("freeze b");
    }

    let scan_before = trace.scan_call_cnt();
    let page = plane
      .list_frozen_page(&tenant_a, None, 2, budget())
      .await
      .expect("tenant page");
    assert_eq!(page.item_li.len(), 2);
    assert!(page.item_li.iter().all(|row| row.org_id == org_a.get()));
    assert_eq!(
      trace.scan_call_cnt() - scan_before,
      1,
      "tenant page must scan only its own shard once"
    );

    let page_b = plane
      .list_frozen_page(&tenant_b, None, 10, budget())
      .await
      .expect("tenant b page");
    assert_eq!(page_b.item_li.len(), 3);
    assert!(page_b.item_li.iter().all(|row| row.org_id == org_b.get()));
  });
}

#[test]
fn frozen_schema_remains_tenant_sharded() {
  let tenant_col = PRINCIPAL_SCHEMA
    .col_li
    .iter()
    .find(|col| col.name == "tenant_id")
    .expect("tenant_id column");
  assert_eq!(PRINCIPAL_SCHEMA.shard_by, &[tenant_col.col_id]);
  assert!(
    PRINCIPAL_SCHEMA
      .col_li
      .iter()
      .any(|col| col.name == "frozen")
  );
  let _ = anydb_rel_sys::PrincipalRow::TABLE;
  fn _assert_static_rel<R: RelStaticTable>() {}
  _assert_static_rel::<anydb_rel_sys::PrincipalRow>();
}

#[test]
fn platform_frozen_page_paginates_across_orgs_and_logins() {
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb").expect("scoped store");
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys");
    let plat = platform_identity(1);
    let org_a = plane
      .org_ensure(&plat, 20, 1, budget())
      .await
      .expect("org a");
    let org_b = plane
      .org_ensure(&plat, 20, 2, budget())
      .await
      .expect("org b");
    for idx in 0..2 {
      plane
        .freeze_account(&plat, &format!("f{idx}_a"), org_a, budget())
        .await
        .expect("freeze a");
      plane
        .freeze_account(&plat, &format!("f{idx}_b"), org_b, budget())
        .await
        .expect("freeze b");
    }

    let mut seen = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
      let page = plane
        .list_frozen_page(&plat, after.as_deref(), 1, budget())
        .await
        .expect("platform page");
      seen.extend(page.item_li.into_iter().map(|row| (row.org_id, row.login)));
      match page.next {
        Some(next) => after = Some(next),
        None => break,
      }
    }
    assert_eq!(seen.len(), 4);
    assert_eq!(
      seen.iter().filter(|(org, _)| *org == org_a.get()).count(),
      2
    );
    assert_eq!(
      seen.iter().filter(|(org, _)| *org == org_b.get()).count(),
      2
    );
  });
}

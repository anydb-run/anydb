//! Organization-scoped frozen lookups use constant-time point reads.

mod support;

use std::error::Error as StdError;

use anydb_admin_core::{
  AdminIdentity, Error, FrozenAdminSpi, KvAdminPlane, key::frozen_key,
};
use anydb_base::{OrgId, RoleId, RoleScope, TimeoutBudget};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvResult, KvStore, KvTxn};
use hio::MockRuntime;
use support::TraceKvStore;

type SeedPair = (Vec<u8>, Vec<u8>);

async fn seed_row_li(store: &ScopedMemKvStore, pair_li: Vec<SeedPair>) -> KvResult<()> {
  let mut txn = store.begin(None).await?;
  for (key, value) in pair_li {
    txn.put(key, value)?;
  }
  txn.commit(None).await?;
  Ok(())
}

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
    org_name: "sys".to_owned(),
    role_id: RoleId::new(1),
    role_name: "root".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: true,
  }
}

fn tenant_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
    org_name: format!("org_{org_id}"),
    role_id: RoleId::new(10),
    role_name: "admin".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: false,
  }
}

#[test]
fn frozen_lookup_and_unfreeze_address_one_key_only() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let trace = TraceKvStore::new(store.clone());
    let mut pair_li = Vec::with_capacity(4096);
    for org_id in 1..=64_u64 {
      for idx in 0..64_u64 {
        let login = if idx == 0 {
          String::from("shared")
        } else {
          format!("login_{idx}")
        };
        pair_li.push((frozen_key(org_id, &login), vec![1]));
      }
    }
    seed_row_li(&store, pair_li).await?;

    let plane = KvAdminPlane::new(trace.clone(), OrgId::new(1000), "sys");
    let plat = platform_identity(1000);
    let tenant = tenant_identity(7);
    let org_a = OrgId::new(7);
    let org_b = OrgId::new(8);

    assert!(matches!(
      plane
        .get_frozen_org(&tenant, "shared", org_b, budget())
        .await,
      Err(Error::Forbidden("cross-organization access denied"))
    ));

    let scan_before = trace.scan_call_cnt();
    assert_eq!(
      plane
        .get_frozen_org(&plat, "shared", org_a, budget())
        .await?,
      Some(org_a.get())
    );
    assert_eq!(
      plane
        .get_frozen_org(&tenant, "shared", org_a, budget())
        .await?,
      Some(org_a.get())
    );
    assert!(
      plane
        .unfreeze_account(&plat, "shared", org_a, budget())
        .await?
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, "shared", org_a, budget())
        .await?,
      None
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, "shared", org_b, budget())
        .await?,
      Some(org_b.get())
    );
    assert_eq!(
      trace.scan_call_cnt() - scan_before,
      0,
      "org-scoped freeze lookup must not scan the frozen table"
    );
    assert!(
      !plane
        .unfreeze_account(&plat, "shared", org_a, budget())
        .await?
    );
    assert_eq!(
      plane
        .get_frozen_org(&plat, "shared", org_b, budget())
        .await?,
      Some(org_b.get())
    );
    Ok::<(), Box<dyn StdError>>(())
  })
}

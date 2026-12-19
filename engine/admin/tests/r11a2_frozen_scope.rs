//! Organization-scoped frozen lookups use constant-time point reads.

use std::error::Error as StdError;

use anydb_admin_core::{
  AdminIdentity, Error, FrozenAdminSpi, TiKvAdminPlane, key::frozen_key,
};
use anydb_base::{OrgId, RoleId, RoleScope, TimeoutBudget};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type KeyValuePair = (Vec<u8>, Vec<u8>);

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

fn seed_row_li(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  pair_li: Vec<KeyValuePair>,
) {
  let write_li = pair_li
    .into_iter()
    .map(|(key, value)| (codec.pack_key(&key), Some(value)))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
}

#[test]
fn frozen_lookup_and_unfreeze_address_one_key_only() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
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
    seed_row_li(&cluster, &codec, pair_li);

    let client = MockTiKvClient::new(cluster.clone(), codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(1000), "sys");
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

    let scan_before = cluster.scan_call_cnt();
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
      cluster.scan_call_cnt() - scan_before,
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

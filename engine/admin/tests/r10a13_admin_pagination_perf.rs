//! Cursor pagination scan-count guards for r10a13.

use std::error::Error as StdError;

use anydb_admin_core::{AdminIdentity, OrgAdminSpi, TiKvAdminPlane, UserAdminSpi};
use anydb_base::{
  AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling, Tso, UserId,
};
use anydb_catalog::table_prefix_with;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  EnabledEngineSet, OrgMeta, OrgMetaRow, OrgRole, UserRecord, org_key, org_role_key, user_key,
};
use anydb_tuple::ID_LEN;
use hio::MockRuntime;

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

fn org_meta(org_id: u64) -> OrgMeta {
  OrgMeta {
    org_id: OrgId::new(org_id),
    name: format!("org-{org_id}").into(),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    require_tls: false,
    suspended: false,
    enabled_engine_set: EnabledEngineSet::ALL,
  }
}

type SeedPair = (Vec<u8>, Vec<u8>);

fn role_user_index_key(
  org_id: OrgId,
  user_id: UserId,
  engine: EngineKind,
  role_id: RoleId,
) -> Vec<u8> {
  let mut out = table_prefix_with(15, ID_LEN * 2);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&user_id.get().to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

fn seed_row_li(cluster: &MockCluster, codec: &KeyspaceCodec, pair_li: Vec<SeedPair>) {
  let write_li = pair_li
    .into_iter()
    .map(|(key, value)| (codec.pack_key(&key), Some(value)))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
}

#[test]
fn org_and_user_pages_scan_bounded_keys_only() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut org_pair_li = Vec::with_capacity(500);
    for org_id in 1..=500_u64 {
      let meta = org_meta(org_id);
      let row = OrgMetaRow {
        meta,
        commit_ts: Tso::ZERO,
      };
      org_pair_li.push((org_key(OrgId::new(org_id)), row.encode()?));
    }
    seed_row_li(&cluster, &codec, org_pair_li);

    let target_org = OrgId::new(42);
    let mut user_pair_li = Vec::with_capacity(500 * 50);
    let mut role_pair_li = Vec::with_capacity(50);
    for org_id in 1..=500_u64 {
      let org = OrgId::new(org_id);
      for idx in 1..=50_u64 {
        let user_id = UserId::new(idx);
        let user = UserRecord {
          org_id: org,
          user_id,
          name: format!("u{org_id}-{idx}").into(),
          disabled: false,
          dedicated_db_id: None,
        };
        user_pair_li.push((user_key(org, user_id), user.encode()?));
        if org == target_org {
          let role = OrgRole {
            org_id: target_org,
            role_id: RoleId::new(1_000 + idx),
            user_id: Some(user_id),
            engine: EngineKind::Pg,
            pg_oid: 0,
            name: format!("role-{idx}").into(),
            credential: AuthCredential::None,
            scope: RoleScope::DatabaseScoped,
            allowed_db_id: None,
            can_login: true,
            can_create_db: false,
            can_create_role: false,
            bypass_rls: false,
            can_replicate: false,
            conn_limit: -1,
            valid_until_us: None,
            timeout_ceiling: TimeoutCeiling::default(),
          };
          role_pair_li.push((
            org_role_key(target_org, EngineKind::Pg, role.role_id),
            role.encode()?,
          ));
          role_pair_li.push((
            role_user_index_key(target_org, user_id, EngineKind::Pg, role.role_id),
            Vec::new(),
          ));
        }
      }
    }
    seed_row_li(&cluster, &codec, user_pair_li);
    seed_row_li(&cluster, &codec, role_pair_li);

    let client = MockTiKvClient::new(cluster.clone(), codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(9_999), "sys");
    let plat = platform_identity(9_999);
    let page_len = 25_usize;

    let scan_before = cluster.scan_call_cnt();
    let page = plane.org_list_page(&plat, None, page_len, budget()).await?;
    assert_eq!(page.item_li.len(), page_len);
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
      2,
      "org page must use one org scan plus one batched binding scan"
    );
    let limit_li = cluster.scan_limit_li();
    let new_limit_li = &limit_li[limit_li.len() - 2..];
    assert!(
      new_limit_li
        .iter()
        .all(|&limit| limit as usize <= page_len + 1),
      "org page scans must stay bounded by page_size + 1: {new_limit_li:?}"
    );

    let cursor = page
      .item_li
      .last()
      .map(|org| org.org_id)
      .expect("non-empty org page");
    let scan_before = cluster.scan_call_cnt();
    let next_page = plane
      .org_list_page(&plat, Some(cursor), page_len, budget())
      .await?;
    assert_eq!(next_page.item_li.len(), page_len);
    assert!(
      next_page
        .item_li
        .iter()
        .all(|org| org.org_id > cursor),
      "org cursor must advance past the previous page"
    );
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
      2,
      "subsequent org page must not rescan the whole directory"
    );

    let scan_before = cluster.scan_call_cnt();
    let user_page = plane
      .user_list_page(&plat, Some(target_org), None, 10, budget())
      .await?;
    let user_scan_cnt = cluster.scan_call_cnt() - scan_before;
    assert_eq!(user_page.item_li.len(), 10);
    assert_eq!(
      user_scan_cnt,
      1 + 10,
      "user page must scan one user page plus one reverse role scan per user"
    );
    assert!(user_page.item_li.iter().all(|user| user.enabled));
    let limit_li = cluster.scan_limit_li();
    let user_scan_limit = limit_li[limit_li.len() - user_scan_cnt as usize];
    assert!(
      user_scan_limit <= 11,
      "user page scan limit must stay near page_size: {user_scan_limit}"
    );
    assert!(user_page.item_li.iter().all(|user| user.effective));
    Ok(())
  })
}

#[test]
fn org_page_returns_batched_source_bindings() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let plane = TiKvAdminPlane::new(client, OrgId::new(9_999), "sys");
    let plat = platform_identity(9_999);
    let mut expect_li = Vec::new();
    for binding in [101_u64, 202, 303] {
      let org_id = plane.org_ensure(&plat, 10, binding, budget()).await?;
      expect_li.push((org_id.get(), binding));
    }
    let check_binding = |org_id: u64, binding: Option<u64>| {
      let expected = expect_li
        .iter()
        .find_map(|&(id, value)| (id == org_id).then_some(value));
      assert_eq!(binding, expected, "unexpected binding for org {org_id}");
    };

    let scan_before = cluster.scan_call_cnt();
    let page1 = plane.org_list_page(&plat, None, 2, budget()).await?;
    assert_eq!(page1.item_li.len(), 2);
    assert_eq!(
      cluster.scan_call_cnt() - scan_before,
      2,
      "one org page and one batched binding scan"
    );
    for org in &page1.item_li {
      assert_eq!(org.source, Some(10));
      check_binding(org.org_id, org.binding);
    }

    let cursor = page1.item_li.last().map(|org| org.org_id);
    let scan_before = cluster.scan_call_cnt();
    let page2 = plane
      .org_list_page(&plat, cursor, 2, budget())
      .await?;
    assert_eq!(page2.item_li.len(), 1);
    assert!(page2.next.is_none());
    assert_eq!(cluster.scan_call_cnt() - scan_before, 2);
    let org = &page2.item_li[0];
    assert_eq!(org.source, Some(10));
    check_binding(org.org_id, org.binding);
    Ok(())
  })
}

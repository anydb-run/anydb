//! CDC projection of org-plane rows onto compact worker invalidations.

use core::slice::from_ref;

use anydb_base::{DatabaseId, EngineKind, OrgId, Tso, UserId};
use anydb_cdc::{CdcChange, InvalidationKey};
use anydb_org::{grant_key, grant_rev_key, org_key, user_key, user_name_key};
use anydb_runtime::runtime::coalesce_batch_invalidation_li;

#[test]
fn user_index_rows_project_to_org_not_org_revoked() {
  let org = OrgId::new(7);
  let ts = Tso::new(55);
  let user_id = 42_u64.to_be_bytes().to_vec();
  let change_li = [
    CdcChange::put(
      user_key(org, UserId::new(42)),
      user_id.clone(),
      Tso::ZERO,
      ts,
    ),
    CdcChange::put(user_name_key(org, "alice"), user_id.clone(), Tso::ZERO, ts),
    CdcChange::delete(user_name_key(org, "bob"), Tso::ZERO, ts),
    CdcChange::put(
      grant_key(org, DatabaseId::new(5), UserId::new(42)),
      Vec::new(),
      Tso::ZERO,
      ts,
    ),
    CdcChange::put(
      grant_rev_key(org, UserId::new(42), DatabaseId::new(5)),
      Vec::new(),
      Tso::ZERO,
      ts,
    ),
  ];
  for change in change_li {
    let mut out = Vec::new();
    coalesce_batch_invalidation_li(from_ref(&change), &mut out);
    assert_eq!(out.len(), 1, "one row projects one invalidation");
    assert!(
      matches!(out[0].0, InvalidationKey::Org { org_id } if org_id == org),
      "user index rows must not project OrgRevoked: {:?}",
      out[0].0
    );
    assert_eq!(out[0].1, ts);
  }
}

#[test]
fn missing_org_meta_row_projects_org_revoked() {
  let org = OrgId::new(7);
  let ts = Tso::new(56);
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(
    from_ref(&CdcChange::delete(org_key(org), Tso::ZERO, ts)),
    &mut out,
  );
  let expected_li: Vec<(InvalidationKey, Tso)> = EngineKind::ALL
    .into_iter()
    .map(|engine| (InvalidationKey::OrgRevoked { org_id: org, engine }, ts))
    .collect();
  assert_eq!(
    out, expected_li,
    "a deleted primary org row must revoke every engine"
  );
}

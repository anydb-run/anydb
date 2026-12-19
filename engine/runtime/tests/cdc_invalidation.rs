//! CDC projection of org-plane rows onto compact worker invalidations.

use core::slice::from_ref;

use anydb_base::{DatabaseId, EngineKind, OrgId, SchemaId, Tso, UserId};
use anydb_cdc::{CdcChange, InvalidationKey};
use anydb_catalog::view_key;
use anydb_org::{
  EnabledEngineSet, OrgMeta, OrgMetaRow, grant_key, grant_rev_key, org_key, user_key, user_name_key,
};
use anydb_runtime::runtime::coalesce_batch_invalidation_li;

#[test]
fn sys_meta_view_change_reaches_meta_stream() {
  let ts = Tso::new(77);
  let key = view_key(1, 2, 3, 4);
  assert!(
    anydb_org::OrgStream::invalidation(&key, ts).is_none(),
    "SYS_META_VIEW must not be hijacked by the org stream"
  );
  let change = CdcChange::put(key, Vec::new(), Tso::ZERO, ts);
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(from_ref(&change), &mut out);
  assert_eq!(
    out,
    vec![(
      InvalidationKey::Schema {
        org_id: OrgId::new(1),
        db_id: DatabaseId::new(2),
        schema_id: SchemaId::new(3),
      },
      ts,
    )]
  );
}

fn org_meta_row(org: OrgId, enabled_engine_set: EnabledEngineSet) -> Vec<u8> {
  OrgMetaRow {
    meta: OrgMeta {
      org_id: org,
      name: "acme".into(),
      enabled_engine_set,
      ..OrgMeta::default()
    },
    commit_ts: Tso::ZERO,
  }
  .encode()
  .expect("encode org meta row")
}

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
fn missing_org_meta_row_revokes_every_engine() {
  let org = OrgId::new(7);
  let ts = Tso::new(56);
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(
    from_ref(&CdcChange::delete(org_key(org), Tso::ZERO, ts)),
    &mut out,
  );
  let expected_li: Vec<(InvalidationKey, Tso)> = EngineKind::ALL
    .into_iter()
    .map(|engine| {
      (
        InvalidationKey::OrgRevoked {
          org_id: org,
          engine,
        },
        ts,
      )
    })
    .collect();
  assert_eq!(
    out, expected_li,
    "a deleted primary org row must revoke every engine"
  );
}

#[test]
fn disabling_non_pg_engine_revokes_only_that_engine() {
  let org = OrgId::new(7);
  let ts = Tso::new(57);
  let mut enabled = EnabledEngineSet::NONE;
  for engine in EngineKind::ALL {
    if engine != EngineKind::Valkey {
      enabled.insert(engine);
    }
  }
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(
    from_ref(&CdcChange::put(
      org_key(org),
      org_meta_row(org, enabled),
      Tso::ZERO,
      ts,
    )),
    &mut out,
  );
  assert_eq!(out.len(), 1);
  assert!(
    matches!(
      out[0].0,
      InvalidationKey::OrgRevoked { org_id, engine: EngineKind::Valkey } if org_id == org
    ),
    "disabling Valkey must revoke only Valkey: {:?}",
    out[0].0
  );
  assert_eq!(out[0].1, ts);
}

#[test]
fn later_org_event_does_not_coalesce_over_revocation() {
  let org = OrgId::new(7);
  let revoke_ts = Tso::new(58);
  let org_ts = Tso::new(59);
  let mut enabled = EnabledEngineSet::NONE;
  for engine in EngineKind::ALL {
    if engine != EngineKind::Valkey {
      enabled.insert(engine);
    }
  }
  let change_li = [
    CdcChange::put(
      org_key(org),
      org_meta_row(org, enabled),
      Tso::ZERO,
      revoke_ts,
    ),
    CdcChange::put(
      user_key(org, UserId::new(42)),
      42_u64.to_be_bytes().to_vec(),
      Tso::ZERO,
      org_ts,
    ),
  ];
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(&change_li, &mut out);
  assert_eq!(out.len(), 2);
  assert!(
    matches!(
      out[0],
      (
        InvalidationKey::OrgRevoked { org_id, engine: EngineKind::Valkey },
        ts
      ) if org_id == org && ts == revoke_ts
    ),
    "the revocation must keep its own timestamp: {out:?}"
  );
  assert_eq!(out[1], (InvalidationKey::Org { org_id: org }, org_ts));
}

//! Per-engine revocation projection of org metadata rows.

use core::slice::from_ref;

use anydb_base::{EngineKind, OrgId, Tso};
use anydb_cdc::{CdcChange, InvalidationKey};
use anydb_org::{EnabledEngineSet, OrgMeta, OrgMetaRow, org_key};
use anydb_runtime::runtime::coalesce_batch_invalidation_li;

fn engine_set_without(disabled_li: &[EngineKind]) -> EnabledEngineSet {
  let mut raw = EnabledEngineSet::ALL.raw();
  for engine in disabled_li {
    raw &= !(1 << *engine as u8);
  }
  EnabledEngineSet::try_from_raw(raw).expect("mask names only known engines")
}

fn org_row_change(org: OrgId, enabled: EnabledEngineSet, suspended: bool, ts: Tso) -> CdcChange {
  let row = OrgMetaRow {
    meta: OrgMeta {
      org_id: org,
      name: "acme".into(),
      suspended,
      enabled_engine_set: enabled,
      ..OrgMeta::default()
    },
    commit_ts: ts,
  };
  CdcChange::put(
    org_key(org),
    row.encode().expect("org row encodes"),
    Tso::ZERO,
    ts,
  )
}

fn project(change: &CdcChange) -> Vec<(InvalidationKey, Tso)> {
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(from_ref(change), &mut out);
  out
}

#[test]
fn disabling_only_a_non_pg_engine_revokes_that_engine() {
  let org = OrgId::new(7);
  let ts = Tso::new(70);
  let change = org_row_change(org, engine_set_without(&[EngineKind::Valkey]), false, ts);
  assert_eq!(
    project(&change),
    vec![(
      InvalidationKey::OrgRevoked {
        org_id: org,
        engine: EngineKind::Valkey,
      },
      ts,
    )]
  );
}

#[test]
fn disabling_a_subset_revokes_only_the_disabled_engines() {
  let org = OrgId::new(8);
  let ts = Tso::new(71);
  let disabled_li = [EngineKind::MariaDb, EngineKind::Oracle];
  let change = org_row_change(org, engine_set_without(&disabled_li), false, ts);
  let expected_li: Vec<(InvalidationKey, Tso)> = disabled_li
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
  assert_eq!(project(&change), expected_li);
}

#[test]
fn suspension_revokes_every_engine() {
  let org = OrgId::new(9);
  let ts = Tso::new(72);
  let change = org_row_change(org, EnabledEngineSet::ALL, true, ts);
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
  assert_eq!(project(&change), expected_li);
}

#[test]
fn enabled_row_projects_plain_org_invalidation() {
  let org = OrgId::new(10);
  let ts = Tso::new(73);
  let change = org_row_change(org, EnabledEngineSet::ALL, false, ts);
  assert_eq!(
    project(&change),
    vec![(InvalidationKey::Org { org_id: org }, ts)]
  );
}

#[test]
fn resume_in_the_same_batch_keeps_an_earlier_revocation() {
  let org = OrgId::new(11);
  let revoke_ts = Tso::new(74);
  let resume_ts = Tso::new(75);
  let change_li = [
    org_row_change(
      org,
      engine_set_without(&[EngineKind::Valkey]),
      false,
      revoke_ts,
    ),
    org_row_change(org, EnabledEngineSet::ALL, false, resume_ts),
  ];
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(&change_li, &mut out);
  assert_eq!(
    out,
    vec![
      (
        InvalidationKey::OrgRevoked {
          org_id: org,
          engine: EngineKind::Valkey,
        },
        revoke_ts,
      ),
      (InvalidationKey::Org { org_id: org }, resume_ts),
    ]
  );
}

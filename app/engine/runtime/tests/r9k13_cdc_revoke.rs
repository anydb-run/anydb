//! Per-engine revocation projection of tenant metadata rows.

use core::slice::from_ref;

use anydb_base::{OrgId, Tso};
use anydb_cdc::{CdcChange, InvalidationKey};
use anydb_rel_sys::TenantRow;
use anydb_runtime::runtime::coalesce_batch_invalidation_li;
use anydb_spi_rel::{RelRow, RowBuilder, RowKeyAad};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, KeyspaceId};

fn all_core_mask() -> u64 {
  let mut mask = 0_u64;
  for engine in EngineId::CORE {
    mask |= 1_u64 << engine.get();
  }
  mask
}

fn engine_mask_without(disabled_li: &[EngineId]) -> u64 {
  let mut raw = all_core_mask();
  for engine in disabled_li {
    raw &= !(1_u64 << engine.get());
  }
  raw
}

fn tenant_key(org: OrgId) -> Vec<u8> {
  let mut out = Vec::with_capacity(2 + 8 + 8 + 1 + 8);
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&sys_table_id::TENANT.get().to_be_bytes());
  out.push(b'r');
  out.extend_from_slice(&org.get().to_be_bytes());
  out
}

fn tenant_row_change(org: OrgId, engine_mask: u64, suspended: bool, ts: Tso) -> CdcChange {
  let row = TenantRow {
    tenant_id: org.get(),
    parent_id: 1,
    depth: 1,
    ancestor_path: vec![1, org.get()],
    name: String::from("acme"),
    route_slug: Some(String::from("acme")),
    suspended,
    require_tls: false,
    quota_exceeded: false,
    engine_mask,
    timeout_ceiling: 0,
    child_limit: 0,
    resource_limit: 0,
    epoch: 1,
    has_local_rule_mask: 0,
    has_subtree_sys_rule: false,
    created_ms: 0,
    updated_ms: 0,
    home_region: 0,
    jurisdiction_tag: 0,
    jurisdiction_custom: 0,
    default_kek_id: 0,
  };
  let key = tenant_key(org);
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let mut builder = RowBuilder::new_with_aad(&mut val, aad);
  let _ = row.encode(&mut builder);
  CdcChange::put(key, val, Tso::ZERO, ts)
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
  let change = tenant_row_change(org, engine_mask_without(&[EngineId::VALKEY]), false, ts);
  assert_eq!(
    project(&change),
    vec![(
      InvalidationKey::OrgRevoked {
        org_id: org,
        engine: EngineId::VALKEY,
      },
      ts,
    )]
  );
}

#[test]
fn disabling_a_subset_revokes_only_the_disabled_engines() {
  let org = OrgId::new(8);
  let ts = Tso::new(71);
  let disabled_li = [EngineId::MARIADB, EngineId::ORACLE];
  let change = tenant_row_change(org, engine_mask_without(&disabled_li), false, ts);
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
  let change = tenant_row_change(org, all_core_mask(), true, ts);
  let expected_li: Vec<(InvalidationKey, Tso)> = EngineId::CORE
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
  let change = tenant_row_change(org, all_core_mask(), false, ts);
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
    tenant_row_change(
      org,
      engine_mask_without(&[EngineId::VALKEY]),
      false,
      revoke_ts,
    ),
    tenant_row_change(org, all_core_mask(), false, resume_ts),
  ];
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(&change_li, &mut out);
  assert_eq!(
    out,
    vec![
      (
        InvalidationKey::OrgRevoked {
          org_id: org,
          engine: EngineId::VALKEY,
        },
        revoke_ts,
      ),
      (InvalidationKey::Org { org_id: org }, resume_ts),
    ]
  );
}

#[test]
fn corrupt_tenant_row_payload_fails_closed_across_all_engines() {
  let org = OrgId::new(12);
  let ts = Tso::new(76);
  let change = CdcChange::put(
    tenant_key(org),
    b"corrupt_r03_row_bytes".to_vec(),
    Tso::ZERO,
    ts,
  );
  let expected_li: Vec<(InvalidationKey, Tso)> = EngineId::CORE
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
fn batch_coalesce_1000_tenant_rows_preserves_distinct_orgs() {
  let ts = Tso::new(77);
  let mask = all_core_mask();
  let change_li: Vec<CdcChange> = (1..=1000_u64)
    .map(|id| tenant_row_change(OrgId::new(id), mask, false, ts))
    .collect();
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(&change_li, &mut out);
  assert_eq!(out.len(), 1000);
  assert_eq!(
    out[0],
    (
      InvalidationKey::Org {
        org_id: OrgId::new(1)
      },
      ts
    )
  );
  assert_eq!(
    out[999],
    (
      InvalidationKey::Org {
        org_id: OrgId::new(1000)
      },
      ts
    )
  );
}

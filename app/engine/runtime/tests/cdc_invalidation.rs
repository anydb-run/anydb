//! CDC projection of tenant-plane static table rows onto compact worker invalidations.

use core::slice::from_ref;

use anydb_base::{DatabaseId, OrgId, SchemaId, Tso};
use anydb_catalog::view_key;
use anydb_cdc::{CdcChange, InvalidationKey};
use anydb_rel_sys::TenantRow;
use anydb_runtime::runtime::coalesce_batch_invalidation_li;
use anydb_spi_rel::{RelRow, RowBuilder, RowKeyAad};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, KeyspaceId, TableId};

fn colocated_row_key(tenant: u64, table: TableId, handle: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(2 + 8 + 8 + 1 + handle.len());
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&tenant.to_be_bytes());
  out.extend_from_slice(&table.get().to_be_bytes());
  out.push(b'r');
  out.extend_from_slice(handle);
  out
}

fn tenant_key(org: OrgId) -> Vec<u8> {
  colocated_row_key(org.get(), sys_table_id::TENANT, &org.get().to_be_bytes())
}

fn tenant_row_bytes(org: OrgId, engine_mask: u64, suspended: bool) -> Vec<u8> {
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
  let mut out = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let mut builder = RowBuilder::new_with_aad(&mut out, aad);
  let _ = row.encode(&mut builder);
  out
}

#[test]
fn sys_meta_view_change_reaches_meta_stream() {
  let ts = Tso::new(77);
  let key = view_key(1, 2, 3, 4);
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

#[test]
fn principal_rows_project_to_org_not_org_revoked() {
  let org = OrgId::new(7);
  let ts = Tso::new(55);
  let handle = 42_u64.to_be_bytes();
  let change_li = [
    CdcChange::put(
      colocated_row_key(org.get(), sys_table_id::PRINCIPAL, &handle),
      vec![1],
      Tso::ZERO,
      ts,
    ),
    CdcChange::put(
      colocated_row_key(org.get(), sys_table_id::CREDENTIAL, &handle),
      vec![1],
      Tso::ZERO,
      ts,
    ),
    CdcChange::delete(
      colocated_row_key(org.get(), sys_table_id::CREDENTIAL, &handle),
      Tso::ZERO,
      ts,
    ),
    CdcChange::put(
      colocated_row_key(org.get(), sys_table_id::GRANT, &handle),
      Vec::new(),
      Tso::ZERO,
      ts,
    ),
    CdcChange::put(
      colocated_row_key(org.get(), sys_table_id::PRINCIPAL_MEMBER, &handle),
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
      "principal rows must not project OrgRevoked: {:?}",
      out[0].0
    );
    assert_eq!(out[0].1, ts);
  }
}

#[test]
fn deleted_tenant_row_revokes_every_engine() {
  let org = OrgId::new(7);
  let ts = Tso::new(56);
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(
    from_ref(&CdcChange::delete(tenant_key(org), Tso::ZERO, ts)),
    &mut out,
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
  assert_eq!(
    out, expected_li,
    "a deleted primary tenant row must revoke every engine"
  );
}

#[test]
fn disabling_non_pg_engine_revokes_only_that_engine() {
  let org = OrgId::new(7);
  let ts = Tso::new(57);
  let mut mask = 0_u64;
  for engine in EngineId::CORE {
    if engine != EngineId::VALKEY {
      mask |= 1_u64 << engine.get();
    }
  }
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(
    from_ref(&CdcChange::put(
      tenant_key(org),
      tenant_row_bytes(org, mask, false),
      Tso::ZERO,
      ts,
    )),
    &mut out,
  );
  assert_eq!(out.len(), 1);
  assert!(
    matches!(
      out[0].0,
      InvalidationKey::OrgRevoked { org_id, engine: EngineId::VALKEY } if org_id == org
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
  let mut mask = 0_u64;
  for engine in EngineId::CORE {
    if engine != EngineId::VALKEY {
      mask |= 1_u64 << engine.get();
    }
  }
  let change_li = [
    CdcChange::put(
      tenant_key(org),
      tenant_row_bytes(org, mask, false),
      Tso::ZERO,
      revoke_ts,
    ),
    CdcChange::put(
      colocated_row_key(org.get(), sys_table_id::PRINCIPAL, &42_u64.to_be_bytes()),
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
        InvalidationKey::OrgRevoked { org_id, engine: EngineId::VALKEY },
        ts
      ) if org_id == org && ts == revoke_ts
    ),
    "the revocation must keep its own timestamp: {out:?}"
  );
  assert_eq!(out[1], (InvalidationKey::Org { org_id: org }, org_ts));
}

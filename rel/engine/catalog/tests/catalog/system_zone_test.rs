//! Frozen four-zone layout of the reserved system tables.

use std::hint::black_box;

use anydb_catalog::{
  SYS_ADVISORY_LOCK, SYS_AUTOID, SYS_CANCEL_SIGNAL, SYS_COLD_MANIFEST, SYS_DDL_JOB, SYS_DDL_LEASE,
  SYS_GC_LEASE, SYS_GC_TASK, SYS_IVM_LEASE, SYS_META_DB, SYS_META_ENUM, SYS_META_EXT,
  SYS_META_NAME, SYS_META_OBJ, SYS_META_OID, SYS_META_POLICY, SYS_META_PUB, SYS_META_SCHEMA,
  SYS_META_SEQ, SYS_META_SUB, SYS_META_TRIGGER, SYS_META_VIEW, SYS_NODE_LEASE, SYS_NOTIFY_LOG,
  SYS_REPL_SLOT, SYS_REPL_SNAPSHOT, SYS_SCHEMA_DIFF, SYS_SCHEMA_VER, SYS_STATS, SYS_SUB_LEASE,
  SystemZone, ZONE_COORD_END, ZONE_META_BEGIN, ZONE_META_END, ZONE_RUNTIME_BEGIN, ZONE_RUNTIME_END,
  ZONE_USAGE_END, in_zone, system_zone,
};

const META_TABLE_LI: &[i64] = &[
  SYS_META_DB,
  SYS_META_SCHEMA,
  SYS_META_OBJ,
  SYS_META_OID,
  SYS_META_NAME,
  SYS_META_VIEW,
  SYS_META_SEQ,
  SYS_META_ENUM,
  SYS_META_POLICY,
  SYS_META_TRIGGER,
  SYS_META_PUB,
  SYS_META_SUB,
  SYS_META_EXT,
];

const COORD_TABLE_LI: &[i64] = &[
  SYS_SCHEMA_VER,
  SYS_SCHEMA_DIFF,
  SYS_NODE_LEASE,
  SYS_DDL_LEASE,
  SYS_ADVISORY_LOCK,
  SYS_SUB_LEASE,
  SYS_CANCEL_SIGNAL,
  SYS_GC_LEASE,
  SYS_DDL_JOB,
  SYS_COLD_MANIFEST,
  SYS_NOTIFY_LOG,
  SYS_IVM_LEASE,
  SYS_REPL_SLOT,
  SYS_REPL_SNAPSHOT,
];

const RUNTIME_TABLE_LI: &[i64] = &[SYS_STATS, SYS_AUTOID, SYS_GC_TASK];

/// Classifies `table_id` through an opaque value so the assertion exercises
/// runtime code instead of triggering a constant-value lint.
fn zone_of(table_id: i64) -> Option<SystemZone> {
  system_zone(black_box(table_id))
}

#[test]
fn zones_are_disjoint_and_ordered() {
  assert_eq!(zone_of(ZONE_META_BEGIN), Some(SystemZone::Meta));
  assert_eq!(
    zone_of(ZONE_META_END),
    Some(SystemZone::Coordination),
    "the meta end is the coordination start"
  );
  assert_eq!(zone_of(ZONE_COORD_END), None);
  assert_eq!(zone_of(ZONE_RUNTIME_BEGIN), Some(SystemZone::Runtime));
  assert_eq!(
    zone_of(ZONE_RUNTIME_END),
    Some(SystemZone::Usage),
    "the runtime end is the usage start"
  );
  assert_eq!(zone_of(ZONE_USAGE_END), None);
  assert_eq!(zone_of(0), None);
  assert_eq!(zone_of(ZONE_RUNTIME_BEGIN - 1), None);
}

#[test]
fn every_reserved_table_sits_in_its_frozen_zone() {
  for &table_id in META_TABLE_LI {
    assert_eq!(system_zone(table_id), Some(SystemZone::Meta));
    assert!(in_zone(table_id, SystemZone::Meta));
    assert!(!in_zone(table_id, SystemZone::Coordination));
  }
  for &table_id in COORD_TABLE_LI {
    assert_eq!(system_zone(table_id), Some(SystemZone::Coordination));
    assert!(in_zone(table_id, SystemZone::Coordination));
  }
  for &table_id in RUNTIME_TABLE_LI {
    assert_eq!(system_zone(table_id), Some(SystemZone::Runtime));
    assert!(in_zone(table_id, SystemZone::Runtime));
  }
}

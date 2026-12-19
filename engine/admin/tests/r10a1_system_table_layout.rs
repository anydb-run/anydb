//! System table id partitioning and admin scan endpoint fidelity.

use anydb_admin_core::{
  TiKvAdminPlane,
  key::{
    SYS_ADMIN_ACCOUNT_FROZEN, SYS_ADMIN_BILL, SYS_ADMIN_GROUP, SYS_ADMIN_GROUP_ORG,
    SYS_ADMIN_GROUP_USER, SYS_ADMIN_ORG_WEIGHT, SYS_ADMIN_PAYMENT, SYS_ADMIN_USAGE_PUB,
  },
};
use anydb_base::{KeyBound, KeyRange, OrgId, TimeoutBudget};
use anydb_catalog::{
  SYS_ADVISORY_LOCK, SYS_AUTOID, SYS_CANCEL_SIGNAL, SYS_COLD_MANIFEST, SYS_DDL_JOB, SYS_DDL_LEASE,
  SYS_GC_LEASE, SYS_GC_TASK, SYS_HNSW_INTENT, SYS_IVM_LEASE, SYS_META_DB, SYS_META_ENUM,
  SYS_META_EXT, SYS_META_NAME, SYS_META_OBJ, SYS_META_OID, SYS_META_POLICY, SYS_META_PUB,
  SYS_META_SCHEMA, SYS_META_SEQ, SYS_META_SUB, SYS_META_TRIGGER, SYS_META_VIEW, SYS_NODE_LEASE,
  SYS_NOTIFY_LOG, SYS_REPL_SLOT, SYS_REPL_SNAPSHOT, SYS_SCHEMA_DIFF, SYS_SCHEMA_VER, SYS_STATS,
  SYS_SUB_LEASE, SystemZone, commit_mutation_li_at, system_zone,
};
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  ORG_TABLE_END, SYS_CONN_LEASE, SYS_ORG, SYS_ORG_ACL, SYS_ORG_ACL_DOC, SYS_ORG_ALLOC,
  SYS_ORG_BINDING, SYS_ORG_DB, SYS_ORG_DB_RETIRE, SYS_ORG_DESTROY, SYS_ORG_ROLE,
};
use anydb_usage::{
  SYS_USAGE_ACTIVE_BUCKET, SYS_USAGE_CPU_HOURLY, SYS_USAGE_ENGINE_DAILY,
  SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_FLUSH_SEQ, SYS_USAGE_ORG_DAILY, SYS_USAGE_ORG_HOURLY,
  SYS_USAGE_STORAGE_CHECKPOINT, SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY,
  SYS_USAGE_TABLE_END,
};
use hio::MockRuntime;

const ALL_TABLE_ID_LI: &[i64] = &[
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
  SYS_STATS,
  SYS_AUTOID,
  SYS_GC_TASK,
  SYS_HNSW_INTENT,
  SYS_ORG,
  SYS_ORG_ALLOC,
  SYS_ORG_ROLE,
  SYS_ORG_ACL,
  SYS_ORG_BINDING,
  SYS_ORG_ACL_DOC,
  SYS_ORG_DESTROY,
  SYS_ORG_DB,
  SYS_ORG_DB_RETIRE,
  SYS_CONN_LEASE,
  SYS_USAGE_ENGINE_HOURLY,
  SYS_USAGE_ENGINE_DAILY,
  SYS_USAGE_ORG_HOURLY,
  SYS_USAGE_ORG_DAILY,
  SYS_USAGE_FLUSH_SEQ,
  SYS_USAGE_ACTIVE_BUCKET,
  SYS_USAGE_STORAGE_HOURLY,
  SYS_USAGE_CPU_HOURLY,
  SYS_USAGE_STORAGE_GAP,
  SYS_USAGE_STORAGE_CHECKPOINT,
  SYS_ADMIN_GROUP,
  SYS_ADMIN_GROUP_ORG,
  SYS_ADMIN_GROUP_USER,
  SYS_ADMIN_ACCOUNT_FROZEN,
  SYS_ADMIN_USAGE_PUB,
  SYS_ADMIN_BILL,
  SYS_ADMIN_PAYMENT,
  SYS_ADMIN_ORG_WEIGHT,
];

const _: () = {
  let mut left = 0;
  while left < ALL_TABLE_ID_LI.len() {
    let mut right = left + 1;
    while right < ALL_TABLE_ID_LI.len() {
      assert!(ALL_TABLE_ID_LI[left] != ALL_TABLE_ID_LI[right]);
      right += 1;
    }
    left += 1;
  }
};

const ZONED_TABLE_LI: &[(i64, SystemZone)] = &[
  (SYS_META_DB, SystemZone::Meta),
  (SYS_META_SCHEMA, SystemZone::Meta),
  (SYS_META_OBJ, SystemZone::Meta),
  (SYS_META_OID, SystemZone::Meta),
  (SYS_META_NAME, SystemZone::Meta),
  (SYS_ORG, SystemZone::Meta),
  (SYS_ORG_ALLOC, SystemZone::Meta),
  (SYS_ORG_ROLE, SystemZone::Meta),
  (SYS_ORG_ACL, SystemZone::Meta),
  (SYS_ORG_BINDING, SystemZone::Meta),
  (SYS_ORG_ACL_DOC, SystemZone::Meta),
  (SYS_ORG_DESTROY, SystemZone::Meta),
  (SYS_ORG_DB, SystemZone::Meta),
  (SYS_META_VIEW, SystemZone::Meta),
  (SYS_META_SEQ, SystemZone::Meta),
  (SYS_META_ENUM, SystemZone::Meta),
  (SYS_META_POLICY, SystemZone::Meta),
  (SYS_META_TRIGGER, SystemZone::Meta),
  (SYS_META_PUB, SystemZone::Meta),
  (SYS_META_SUB, SystemZone::Meta),
  (SYS_META_EXT, SystemZone::Meta),
  (SYS_SCHEMA_VER, SystemZone::Coordination),
  (SYS_SCHEMA_DIFF, SystemZone::Coordination),
  (SYS_NODE_LEASE, SystemZone::Coordination),
  (SYS_DDL_LEASE, SystemZone::Coordination),
  (SYS_ADVISORY_LOCK, SystemZone::Coordination),
  (SYS_SUB_LEASE, SystemZone::Coordination),
  (SYS_CANCEL_SIGNAL, SystemZone::Coordination),
  (SYS_GC_LEASE, SystemZone::Coordination),
  (SYS_CONN_LEASE, SystemZone::Coordination),
  (SYS_ORG_DB_RETIRE, SystemZone::Coordination),
  (SYS_DDL_JOB, SystemZone::Coordination),
  (SYS_COLD_MANIFEST, SystemZone::Coordination),
  (SYS_NOTIFY_LOG, SystemZone::Coordination),
  (SYS_IVM_LEASE, SystemZone::Coordination),
  (SYS_REPL_SLOT, SystemZone::Coordination),
  (SYS_REPL_SNAPSHOT, SystemZone::Coordination),
  (SYS_STATS, SystemZone::Runtime),
  (SYS_AUTOID, SystemZone::Runtime),
  (SYS_GC_TASK, SystemZone::Runtime),
  (SYS_HNSW_INTENT, SystemZone::Runtime),
  (SYS_USAGE_ENGINE_HOURLY, SystemZone::Usage),
  (SYS_USAGE_ENGINE_DAILY, SystemZone::Usage),
  (SYS_USAGE_ORG_HOURLY, SystemZone::Usage),
  (SYS_USAGE_ORG_DAILY, SystemZone::Usage),
  (SYS_USAGE_FLUSH_SEQ, SystemZone::Usage),
  (SYS_USAGE_ACTIVE_BUCKET, SystemZone::Usage),
  (SYS_USAGE_STORAGE_HOURLY, SystemZone::Usage),
  (SYS_USAGE_CPU_HOURLY, SystemZone::Usage),
  (SYS_USAGE_STORAGE_GAP, SystemZone::Usage),
  (SYS_USAGE_STORAGE_CHECKPOINT, SystemZone::Usage),
  (SYS_ADMIN_GROUP, SystemZone::Usage),
  (SYS_ADMIN_GROUP_ORG, SystemZone::Usage),
  (SYS_ADMIN_GROUP_USER, SystemZone::Usage),
  (SYS_ADMIN_ACCOUNT_FROZEN, SystemZone::Usage),
  (SYS_ADMIN_USAGE_PUB, SystemZone::Usage),
  (SYS_ADMIN_BILL, SystemZone::Usage),
  (SYS_ADMIN_PAYMENT, SystemZone::Usage),
  (SYS_ADMIN_ORG_WEIGHT, SystemZone::Usage),
];

#[test]
fn system_table_ids_are_unique_and_zoned() {
  for &(table_id, zone) in ZONED_TABLE_LI {
    assert_eq!(system_zone(table_id), Some(zone), "table id {table_id}");
  }
  const {
    assert!(ORG_TABLE_END <= SYS_META_VIEW);
    assert!(SYS_ADMIN_GROUP >= SYS_USAGE_TABLE_END);
  }
}

#[test]
fn admin_scan_range_preserves_endpoints_and_skips_empty_ranges() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace codec");
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let plane = TiKvAdminPlane::new(client.clone(), OrgId::new(1), "sys");
    let budget = TimeoutBudget::empty();
    let key_li: [&[u8]; 3] = [b"a", b"b", b"c"];
    for key in key_li {
      let ts = client.tso().await.expect("tso");
      commit_mutation_li_at(
        &client,
        ts,
        vec![MutationEntry::put(key, key)],
        key,
        budget,
        "test",
      )
      .await
      .expect("seed row");
    }
    let ts = client.tso().await.expect("tso");

    let closed = plane
      .scan_range_at(
        KeyRange::with_bound(
          KeyBound::Included(b"b".to_vec()),
          KeyBound::Included(b"b".to_vec()),
        ),
        10,
        ts,
        budget,
      )
      .await
      .expect("closed scan");
    assert_eq!(closed, vec![(b"b".to_vec(), b"b".to_vec())]);

    let excluded = plane
      .scan_range_at(
        KeyRange::with_bound(
          KeyBound::Excluded(b"a".to_vec()),
          KeyBound::Included(b"c".to_vec()),
        ),
        10,
        ts,
        budget,
      )
      .await
      .expect("excluded scan");
    assert_eq!(
      excluded.into_iter().map(|(key, _)| key).collect::<Vec<_>>(),
      vec![b"b".to_vec(), b"c".to_vec()]
    );

    let empty = KeyRange::with_bound(
      KeyBound::Included(b"a".to_vec()),
      KeyBound::Excluded(Vec::new()),
    );
    let before = cluster.scan_call_cnt();
    let rows = plane
      .scan_range_at(empty, 10, ts, budget)
      .await
      .expect("empty scan");
    assert!(rows.is_empty());
    assert_eq!(
      cluster.scan_call_cnt(),
      before,
      "empty range must not issue a backing scan"
    );
  });
}

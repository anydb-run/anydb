use anydb_base::{
  DatabaseId, TenantId, VALKEY_DB_HEAD_LEN, VALKEY_GEN_PREFIX_LEN, VALKEY_SUB_PREFIX_LEN,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  GC_TASK_LEN, GcTask, PhysDb, SetCfg, SubTag, ValkeyKeyspace, ValkeyStore, gc_commit_stamp_key,
  gc_key, gc_queue_end, gc_queue_prefix, meta_key, parse_gc_commit_stamp_key, parse_gc_key,
  parse_meta_key, parse_version_key, sub_key, tenant_gen_end, tenant_gen_prefix,
};
use hio::MockRuntime;

#[test]
fn r5v4_fixed_overhead_per_key_matches_design() {
  let tid = TenantId::new(7);
  let phys = PhysDb::identity(3).with_gen(11);
  assert_eq!(tenant_gen_prefix(tid, 11).len(), VALKEY_GEN_PREFIX_LEN);
  assert_eq!(VALKEY_GEN_PREFIX_LEN, 17);
  assert_eq!(VALKEY_DB_HEAD_LEN, 26);
  // Meta key: 26B head + 1B 'M' + 8B hash8 = 35B fixed overhead (+8B vs 27B).
  assert_eq!(meta_key(tid, phys, b"").len(), 35);
  // Versioned sub-key: 26B head + 1B 'V' + 8B biject64(ver) + 1B sub_tag = 36B fixed overhead (+8B vs 28B).
  assert_eq!(sub_key(tid, phys, 1, SubTag::Data, b"").len(), VALKEY_SUB_PREFIX_LEN);
  assert_eq!(VALKEY_SUB_PREFIX_LEN, 36);
  // Control-plane GC queue / stamp overhead with tenant_gen (+8B).
  assert_eq!(gc_queue_prefix(tid, phys).len(), 13 + 25);
  assert_eq!(gc_key(tid, phys, 100, 1).len(), 13 + 41);
  assert_eq!(gc_commit_stamp_key(tid, phys, 1).len(), 18 + 33);
  assert_eq!(GC_TASK_LEN, 41);
}

#[test]
fn gc_queue_and_stamp_preserve_tenant_gen_at_0xff_and_max_bounds() {
  let max_tid = TenantId::new(u64::MAX);
  let max_phys = PhysDb::rotation(u64::MAX).with_gen(u64::MAX);
  let prefix = gc_queue_prefix(max_tid, max_phys);
  let end = gc_queue_end(max_tid, max_phys);
  assert!(prefix < end);

  let row_key = gc_key(max_tid, max_phys, u64::MAX, u64::MAX);
  assert!(row_key >= prefix && row_key < end);
  assert_eq!(parse_gc_key(&row_key), Some((max_tid, max_phys, u64::MAX)));

  let stamp_key = gc_commit_stamp_key(max_tid, max_phys, u64::MAX);
  assert_eq!(
    parse_gc_commit_stamp_key(&stamp_key),
    Some((max_tid, max_phys, u64::MAX))
  );

  let task = GcTask::new(max_tid, max_phys, u64::MAX, 123);
  let decoded = GcTask::decode(&task.encode()).expect("gc task decodes");
  assert_eq!(decoded.phys_db().expect("phys_db"), max_phys);
}

#[test]
fn store_operations_isolate_generations_and_binary_keys() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let tid = TenantId::new(10);
    let db = DatabaseId::new(0);

    let store_g0 = ValkeyStore::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      keyspace.clone(),
      tid,
      db,
    )
    .expect("store g0")
    .with_tenant_gen(0);
    let store_g1 = ValkeyStore::new(
      MockTiKvClient::new(cluster, codec),
      keyspace.clone(),
      tid,
      db,
    )
    .expect("store g1")
    .with_tenant_gen(1);

    let binary_li: Vec<&[u8]> = vec![b"", b"\xFF\xFF", b"k\x00\xFFv", b"SYS_VALKEY_FAKE"];
    for (idx, user_key) in binary_li.iter().enumerate() {
      let val0 = format!("g0-{idx}");
      let val1 = format!("g1-{idx}");
      store_g0
        .set(user_key, val0.as_bytes(), SetCfg::default())
        .await
        .expect("set g0");
      store_g1
        .set(user_key, val1.as_bytes(), SetCfg::default())
        .await
        .expect("set g1");
    }

    for (idx, user_key) in binary_li.iter().enumerate() {
      assert_eq!(
        store_g0.get(user_key).await.expect("get g0").as_deref(),
        Some(format!("g0-{idx}").as_bytes())
      );
      assert_eq!(
        store_g1.get(user_key).await.expect("get g1").as_deref(),
        Some(format!("g1-{idx}").as_bytes())
      );

      let mk0 = meta_key(tid, PhysDb::identity(0).with_gen(0), user_key);
      let mk1 = meta_key(tid, PhysDb::identity(0).with_gen(1), user_key);
      assert_eq!(parse_meta_key(&mk0).expect("mk0").phys_db.tenant_gen(), 0);
      assert_eq!(parse_meta_key(&mk1).expect("mk1").phys_db.tenant_gen(), 1);
      assert!(mk0 >= tenant_gen_prefix(tid, 0) && mk0 < tenant_gen_end(tid, 0));
      assert!(mk1 >= tenant_gen_prefix(tid, 1) && mk1 < tenant_gen_end(tid, 1));
      assert!(parse_version_key(&mk0).is_none());
    }
  });
}

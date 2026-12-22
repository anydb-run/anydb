use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{CdcEvent, CdcOp};
use anydb_sys_table::{
  CdcInvalidation, IndexDef, IndexEntry, PutReq, SysRecordTable, WritePolicy, decode_tenant_key,
  global_entry_key, project_cdc_batch, tenant_index_key, tenant_main_prefix, tenant_row_key,
  tenant_shard_prefix,
};
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{SysScanReq, sys_table_id};
use ordkey::KeyEncoder;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero")
}

fn pk(raw: u64) -> Vec<u8> {
  KeyEncoder::new().u64(raw).finish()
}

fn idx(text: &str) -> Vec<u8> {
  KeyEncoder::new().bytes(text.as_bytes()).finish()
}

fn entry(id: u8, text: &str) -> IndexEntry {
  IndexEntry { id, key: idx(text) }
}

fn table() -> SysRecordTable {
  SysRecordTable::new(
    sys_table_id::MAIL_DOMAIN,
    vec![
      IndexDef {
        id: 1,
        unique: true,
      },
      IndexDef {
        id: 2,
        unique: false,
      },
    ],
  )
  .expect("table")
}

#[test]
fn primary_and_multi_index_atomic_conflict_rollback() {
  let store = MemKvStore::new().with_shard_prefix_len(9);
  let table = table();
  let t1 = tenant(10);
  let t2 = tenant(11);
  block_on(async {
    let ts = table
      .put(
        &store,
        PutReq {
          tenant_id: t1,
          primary_key: pk(1),
          payload: b"one".to_vec(),
          index_li: vec![entry(1, "alice"), entry(2, "group")],
          policy: WritePolicy::CreateOnly,
        },
      )
      .await
      .expect("insert one");
    assert!(ts > 0);
    assert_eq!(
      table.get(&store, t1, &pk(1)).await.expect("get"),
      Some(b"one".to_vec())
    );
    assert_eq!(
      table
        .get_by_index(&store, t1, 1, &idx("alice"))
        .await
        .expect("by unique")
        .map(|(key, _)| key),
      Some(pk(1))
    );
    assert_eq!(
      table
        .get_by_index(&store, t1, 2, &idx("group"))
        .await
        .expect("by normal")
        .map(|(key, _)| key),
      Some(pk(1))
    );

    let conflict = table
      .put(
        &store,
        PutReq {
          tenant_id: t1,
          primary_key: pk(2),
          payload: b"two".to_vec(),
          index_li: vec![entry(1, "alice")],
          policy: WritePolicy::CreateOnly,
        },
      )
      .await;
    assert!(matches!(conflict, Err(anydb_sys_table::Error::Conflict)));
    assert_eq!(table.get(&store, t1, &pk(2)).await.expect("absent"), None);

    // Update moves the unique index and keeps payload replacement atomic.
    table
      .put(
        &store,
        PutReq {
          tenant_id: t1,
          primary_key: pk(1),
          payload: b"one-v2".to_vec(),
          index_li: vec![entry(1, "bob"), entry(2, "group")],
          policy: WritePolicy::Upsert,
        },
      )
      .await
      .expect("update");
    assert!(
      table
        .get_by_index(&store, t1, 1, &idx("alice"))
        .await
        .expect("old unique")
        .is_none()
    );
    assert_eq!(
      table
        .get_by_index(&store, t1, 1, &idx("bob"))
        .await
        .expect("new unique")
        .map(|(_, payload)| payload),
      Some(b"one-v2".to_vec())
    );
    // Two tenants can reuse the same unique index value.
    table
      .put(
        &store,
        PutReq {
          tenant_id: t2,
          primary_key: pk(1),
          payload: b"other tenant".to_vec(),
          index_li: vec![entry(1, "bob")],
          policy: WritePolicy::CreateOnly,
        },
      )
      .await
      .expect("tenant isolation");
    assert!(table.delete(&store, t1, &pk(1)).await.expect("delete"));
    assert!(
      table
        .get_by_index(&store, t1, 2, &idx("group"))
        .await
        .expect("index removed")
        .is_none()
    );
  });
}

#[test]
fn streaming_cursor_pages_with_bounded_scan_windows() {
  let store = MemKvStore::new();
  let table = SysRecordTable::new(sys_table_id::MAIL_MESSAGE, Vec::new()).expect("table");
  let t1 = tenant(20);
  block_on(async {
    for id in 1..=200_u64 {
      let mut payload = b"row-".to_vec();
      payload.extend_from_slice(&id.to_be_bytes());
      table
        .put(
          &store,
          PutReq {
            tenant_id: t1,
            primary_key: pk(id),
            payload,
            index_li: Vec::new(),
            policy: WritePolicy::CreateOnly,
          },
        )
        .await
        .expect("seed");
    }
    let mut req = SysScanReq::new(sys_table_id::MAIL_MESSAGE, t1);
    req.limit = 150;
    let mut cursor = table.scan(store.clone(), req).await.expect("cursor");
    let mut seen = Vec::new();
    while let Some(row) = cursor.next_row().await.expect("next") {
      let mut cur =
        ordkey::KeyCursor::new(&row.key[tenant_main_prefix(t1, sys_table_id::MAIL_MESSAGE).len()..]);
      seen.push(cur.u64().expect("decoded pk"));
    }
    assert_eq!(seen.len(), 150);
    assert_eq!(seen.first().copied(), Some(1));
    assert_eq!(seen.last().copied(), Some(150));
    let limits = store.scan_limit_li();
    assert!(!limits.is_empty());
    assert!(limits.iter().all(|limit| *limit <= 64));
  });
}

#[test]
fn tenant_keys_colocate_and_decode_for_cdc() {
  let t1 = tenant(30);
  let t2 = tenant(31);
  let prefix = tenant_shard_prefix(t1);
  assert!(tenant_main_prefix(t1, sys_table_id::TENANT).starts_with(&prefix));
  assert!(tenant_row_key(t1, sys_table_id::MAIL_ACCOUNT, &pk(1)).starts_with(&prefix));
  assert!(
    tenant_index_key(t1, sys_table_id::MAIL_ACCOUNT, 1, &idx("a"), &pk(1), true).starts_with(&prefix)
  );
  assert!(!tenant_row_key(t2, sys_table_id::MAIL_ACCOUNT, &pk(1)).starts_with(&prefix));
  let decoded =
    decode_tenant_key(&tenant_row_key(t1, sys_table_id::MAIL_ACCOUNT, &pk(9))).expect("decoded");
  assert_eq!(decoded.tenant_id, t1);
  assert_eq!(decoded.table, sys_table_id::MAIL_ACCOUNT);
  assert!(!decoded.is_index);
  assert_eq!(decoded.row_key, pk(9));
  let global = global_entry_key(sys_table_id::TENANT, b"acme", &pk(1));
  assert_eq!(global.first().copied(), Some(b'g'));

  let gate_event = CdcEvent {
    commit_ts: Default::default(),
    op: CdcOp::Put,
    key: tenant_row_key(t1, sys_table_id::TENANT, &pk(1)),
    val: None,
  };
  let data_event = CdcEvent {
    commit_ts: Default::default(),
    op: CdcOp::Put,
    key: tenant_row_key(t1, sys_table_id::MAIL_ACCOUNT, &pk(1)),
    val: None,
  };
  let other_event = CdcEvent {
    commit_ts: Default::default(),
    op: CdcOp::Put,
    key: tenant_row_key(t2, sys_table_id::MAIL_ACCOUNT, &pk(1)),
    val: None,
  };
  let projected = project_cdc_batch(&[data_event, gate_event, other_event], sys_table_id::TENANT)
    .expect("projection");
  assert_eq!(projected.len(), 2);
  assert_eq!(projected[0], CdcInvalidation::GateChanged(t1));
  assert_eq!(projected[1], CdcInvalidation::DataChanged(t2));
}

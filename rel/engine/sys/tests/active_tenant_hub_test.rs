//! Shared active-tenant hub state machine and colocated shard seek tests.

use std::error::Error;

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{ActiveTenantHub, ColocatedTenantHit, scan_colocated_tenant};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_rel::row_key;
use anydb_spi_type::{TableId, TenantId};
use hio::MockRuntime;

type TestError = Box<dyn Error>;

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("tenant id")
}

#[test]
fn active_tenant_hub_tracks_commits_refreshes_and_epoch_changes() {
  let hub = ActiveTenantHub::new();
  assert!(hub.needs_discovery(1));
  assert!(hub.active_tenant_li().is_empty());

  hub.begin_discovery(1);
  hub.finish_discovery(1, &[tenant(9), tenant(4)]);
  assert!(!hub.needs_discovery(1));
  assert_eq!(hub.discovered_epoch(), 1);
  assert_eq!(hub.active_tenant_li(), [tenant(4), tenant(9)]);

  // Commit notifications register the tenant and drop its cached due hint.
  hub.due_hints().put(tenant(12), Some(500));
  hub.notify_tenant_committed(tenant(12));
  assert!(hub.is_tenant_cached(tenant(12)));
  assert!(hub.due_hints().get(&tenant(12)).is_none());

  hub.notify_tenants_committed(&[tenant(3), tenant(4)]);
  assert_eq!(
    hub.active_tenant_li(),
    [tenant(3), tenant(4), tenant(9), tenant(12)]
  );

  hub.remove_tenant(tenant(9));
  assert!(!hub.is_tenant_cached(tenant(9)));

  // A fresh epoch drops the previous active set before recording the new one.
  assert!(hub.needs_discovery(2));
  hub.begin_discovery(2);
  assert!(hub.active_tenant_li().is_empty());
  hub.finish_discovery(2, &[tenant(7)]);
  assert_eq!(hub.active_tenant_li(), [tenant(7)]);
  assert!(!hub.needs_discovery(2));

  // Refresh clears cached state and forces one full rescan at the same epoch.
  hub.due_hints().put(tenant(7), Some(900));
  hub.refresh();
  assert!(hub.needs_discovery(2));
  assert!(hub.active_tenant_li().is_empty());
  assert!(hub.due_hints().is_empty());
  hub.begin_discovery(2);
  hub.finish_discovery(2, &[tenant(7)]);
  assert!(!hub.needs_discovery(2));
}

async fn put_row(kv: &MemKvStore, shard: &[u8], table: TableId, handle: &[u8]) {
  let key = row_key(true, shard, table, handle)
    .expect("row key")
    .into_vec();
  let fence = kv.shard_fence(&key).expect("fence");
  let mut txn = kv.begin(None).await.expect("begin");
  txn.put(key, vec![1]).expect("put");
  txn.commit(&[fence], None).await.expect("commit");
}

#[test]
fn scan_colocated_tenant_skips_tables_and_walks_one_hit_per_shard() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let table_lo = TableId::new(10);
    let table_hi = TableId::new(11);

    // Tenant 2 owns an out-of-range lower table plus an in-range row.
    put_row(&kv, &2_u64.to_be_bytes(), TableId::new(3), b"a").await;
    put_row(&kv, &2_u64.to_be_bytes(), table_lo, b"a").await;
    // Tenant 5 only holds the upper bound table.
    put_row(&kv, &5_u64.to_be_bytes(), table_hi, b"a").await;
    // Tenant 7 only holds a table above the requested range.
    put_row(&kv, &7_u64.to_be_bytes(), TableId::new(12), b"a").await;
    // Tenant 9 holds two in-range tables but must be reported once by the lowest.
    put_row(&kv, &9_u64.to_be_bytes(), table_lo, b"b").await;
    put_row(&kv, &9_u64.to_be_bytes(), table_hi, b"a").await;

    let hit_li = scan_colocated_tenant(&kv, table_lo, table_hi)
      .await
      .expect("scan");
    assert_eq!(
      hit_li,
      [
        ColocatedTenantHit {
          tenant_id: tenant(2),
          table: table_lo,
        },
        ColocatedTenantHit {
          tenant_id: tenant(5),
          table: table_hi,
        },
        ColocatedTenantHit {
          tenant_id: tenant(9),
          table: table_lo,
        },
      ]
    );

    let empty = MemKvStore::new();
    assert!(
      scan_colocated_tenant(&empty, table_lo, table_hi)
        .await
        .expect("empty scan")
        .is_empty()
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

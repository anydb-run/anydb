//! GV6_56: explicit `is_root_admin` scope enforcement in `insert_grant_scoped`.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_rel::MemRelEngine;
use anydb_rel_sys::{CONTROL_PLANE_SCHEMA_LI, GrantRow, insert_grant_scoped};
use anydb_spi_rel::{RelErr, RelRow, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("unexpected Pending"),
  }
}

#[test]
fn gv6_56_insert_grant_scoped_enforces_root_admin_privilege() {
  let engine = MemRelEngine::new();
  for schema in CONTROL_PLANE_SCHEMA_LI {
    engine.register_static_table(schema);
    engine.register_table(schema.to_table_meta());
  }
  block_on(Box::pin(async {
    let mut txn = engine
      .begin(
        TenantId::ROOT,
        DatabaseId::new(0),
        SchemaId::new(0),
        GrantRow::TABLE,
      )
      .await
      .expect("begin");
    let non_root_cluster_admin = GrantRow {
      grant_id: 1,
      tenant_id: 7,
      resource_id: None,
      principal_id: 10,
      cap_mask: 1u64 << 62,
      grantor_id: None,
      created_ms: 100,
      expires_ms: None,
    };
    assert!(matches!(
      insert_grant_scoped(&mut txn, &non_root_cluster_admin, false).await,
      Err(RelErr::TypeMismatch(_))
    ));

    let normal_grant = GrantRow {
      cap_mask: 3,
      ..non_root_cluster_admin.clone()
    };
    insert_grant_scoped(&mut txn, &normal_grant, false)
      .await
      .expect("non-root normal grant");
    assert!(matches!(
      insert_grant_scoped(&mut txn, &normal_grant, false).await,
      Err(RelErr::AlreadyExists(_))
    ));

    let root_cluster_admin = GrantRow {
      grant_id: 2,
      tenant_id: TenantId::ROOT.get(),
      ..non_root_cluster_admin
    };
    insert_grant_scoped(&mut txn, &root_cluster_admin, true)
      .await
      .expect("root cluster admin grant");
    txn.commit().await.expect("commit");
  }));
}

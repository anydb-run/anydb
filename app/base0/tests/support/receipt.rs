use anydb_admin::{Admin, usage::Reader};
use anydb_base0::{AnyDbSource, Detail, Item, Manifest, error::Error, receipt::Receipt};
use site_db::bill::error::SyncError;

use super::*;

#[hio::test]
#[ignore = "requires disposable Valkey 9.1+ instances from ./test.sh"]
async fn receipt_binds_project_and_survives_rotation() {
  const R: u64 = 43;
  let admin = Admin::connect(admin_conf("usage.sock"), "platform", b"fixture")
    .await
    .unwrap();
  admin.set_reader_password(R, b"read").await.unwrap();
  let reader = Reader::connect(admin_conf("usage.sock"), R, b"read")
    .await
    .unwrap();
  let source = AnyDbSource {
    origin: PG.origin,
    instance: INSTANCE,
    reader: &reader,
  };
  let (route, uid, month, project) = open_site(5, 100).await;
  assert_ne!(month.org_id, R);
  let project2 = route
    .db
    .project()
    .create(uid, month.org_id, "second")
    .await
    .unwrap();
  let other_org = route
    .db
    .project()
    .open(uid, "app", "other", "Other")
    .await
    .unwrap();
  let receipt = receipt(&route, R, "pg", 1, None);
  source
    .bind(&route, uid, month.org_id, project, &receipt)
    .await
    .unwrap();
  source
    .bind(&route, uid, month.org_id, project, &receipt)
    .await
    .unwrap();
  assert!(matches!(
    source
      .bind(&route, uid, month.org_id, project2, &receipt)
      .await,
    Err(SyncError::Store(_))
  ));
  assert!(matches!(
    source
      .bind(
        &route,
        uid,
        other_org.id,
        other_org.default_project,
        &receipt
      )
      .await,
    Err(SyncError::Store(_))
  ));
  let (shop, shop_owner, shop_month, shop_project) = open_site(6, 100).await;
  assert!(matches!(
    source
      .bind(&shop, shop_owner, shop_month.org_id, shop_project, &receipt)
      .await,
    Err(SyncError::Source(Error::Receipt))
  ));
  for bad in [
    Receipt {
      site_id: route.site_id + 1,
      ..receipt
    },
    Receipt {
      origin: PG.origin + 1,
      ..receipt
    },
    Receipt {
      instance: INSTANCE + 1,
      ..receipt
    },
    Receipt {
      upstream_org: month.org_id,
      ..receipt
    },
    Receipt {
      upstream_org: 0,
      ..receipt
    },
    Receipt {
      engine: "",
      ..receipt
    },
    Receipt {
      engine: "pg:x",
      ..receipt
    },
    Receipt {
      db_id: 0,
      ..receipt
    },
  ] {
    assert!(matches!(
      source.bind(&route, uid, month.org_id, project, &bad).await,
      Err(SyncError::Source(Error::Receipt))
    ));
  }
  assert!(matches!(
    source
      .bind(
        &route,
        uid,
        month.org_id,
        project,
        &Receipt {
          ref_id: Some(7),
          ..receipt
        }
      )
      .await,
    Err(SyncError::Store(_))
  ));
  assert!(
    source
      .bind(&route, 999, month.org_id, project, &receipt)
      .await
      .is_err()
  );

  let p = Publisher::connect(admin_conf("usage.sock"), "publisher", b"feed")
    .await
    .unwrap();
  publish_u(&p, R, PG, None, Some(1), END).await;
  admin.set_reader_password(R, b"rotated").await.unwrap();
  let reader = Reader::connect(admin_conf("usage.sock"), R, b"rotated")
    .await
    .unwrap();
  let source = AnyDbSource {
    origin: PG.origin,
    instance: INSTANCE,
    reader: &reader,
  };
  source
    .bind(&route, uid, month.org_id, project, &receipt)
    .await
    .unwrap();
  let item_li = [Item {
    resource: PG,
    detail: Detail::Database,
  }];
  let manifest = Manifest {
    site_id: route.site_id,
    upstream_org: R,
    month,
    db_li: &item_li,
  };
  assert_eq!(source.sync(&route, &manifest).await.unwrap().cpu_ns, HOUR);
}

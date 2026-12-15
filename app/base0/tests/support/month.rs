use anydb_admin::{Admin, usage::Reader};
use anydb_base0::{AnyDbSource, Detail, Item, error::Error, month::MonthManifest};
use hivk::Exec;
use site_db::bill::error::SyncError;

use super::*;

#[hio::test]
#[ignore = "requires disposable Valkey 9.1+ instances from ./test.sh"]
async fn month_fills_catalog_and_reconciles_history() {
  const M: u64 = 44;
  let admin = Admin::connect(admin_conf("usage.sock"), "platform", b"fixture")
    .await
    .unwrap();
  admin.set_reader_password(M, b"read").await.unwrap();
  let reader = Reader::connect(admin_conf("usage.sock"), M, b"read")
    .await
    .unwrap();
  let p = Publisher::connect(admin_conf("usage.sock"), "publisher", b"feed")
    .await
    .unwrap();
  let source = AnyDbSource {
    origin: PG.origin,
    instance: INSTANCE,
    reader: &reader,
  };
  let (route, uid, month, project) = open_site(7, 100).await;
  let project2 = route
    .db
    .project()
    .create(uid, month.org_id, "second")
    .await
    .unwrap();
  let db2 = Resource { db_id: 2, ..PG };
  let db3 = Resource { db_id: 3, ..PG };
  for r in [PG, db2, CACHE] {
    let rcp = receipt(&route, M, r.engine, r.db_id, None);
    source
      .bind(&route, uid, month.org_id, project, &rcp)
      .await
      .unwrap();
  }
  publish_u(&p, M, PG, None, Some(3), END).await;
  publish_u(&p, M, PG, Some(7), Some(2), END).await;
  publish_u(&p, M, PG, Some(0), Some(1), END).await;
  publish_usage_u(&p, M, CACHE, None, "orders", Some(amount(0, END))).await;
  publish_usage_u(&p, M, db2, None, "archive", None).await;
  let detail_li = [Item {
    resource: PG,
    detail: Detail::User(&[7, 0]),
  }];
  let spec = MonthManifest {
    site_id: route.site_id,
    month,
    detail_li: &detail_li,
  };
  assert!(matches!(
    source.sync_month(&route, &spec).await,
    Err(SyncError::Source(Error::Pending))
  ));
  let rows = bill_rows(&route, uid, month).await;
  assert_eq!(rows.len(), 1);
  assert_eq!((rows[0].label.as_str(), rows[0].usage), ("archive", None));
  assert_eq!(rows[0].project_id, project);

  publish_usage_u(&p, M, db2, None, "archive", Some(amount(0, END))).await;
  let usage = source.sync_month(&route, &spec).await.unwrap();
  assert_eq!(usage.cpu_ns, 3 * HOUR);
  let rows = bill_rows(&route, uid, month).await;
  assert_eq!(rows.len(), 3);
  let zero = rows
    .iter()
    .find(|row| row.engine == "pg" && row.db_id == 2)
    .unwrap();
  assert_eq!(zero.label, "archive");
  let zero_usage = zero.usage.unwrap();
  assert_eq!(
    (
      zero_usage.as_of_ms,
      zero_usage.cpu_ns,
      zero_usage.storage_byte,
      zero_usage.storage_byte_sec
    ),
    (END, 0, 0, 0)
  );
  assert_eq!(zero.project_id, project);
  assert_eq!(
    rows
      .iter()
      .filter(|row| row.label == "orders")
      .map(|row| row.engine.as_str())
      .collect::<Vec<_>>(),
    ["pg", "valkey"]
  );
  let view = route.db.bill_view(uid);
  assert_eq!(view.share_li(month, PG).await.unwrap().len(), 2);
  assert_eq!(view.breakdown(month).await.unwrap().cost.amount_minor, 300);

  let platform = conf("usage.sock")
    .user("platform")
    .passwd(b"fixture")
    .connect()
    .await
    .unwrap();
  assert_eq!(
    platform
      .hdel(&format!("usage:{M}:{PERIOD}"), "valkey:1")
      .await
      .unwrap(),
    1
  );
  assert_eq!(source.sync_month(&route, &spec).await.unwrap(), usage);
  let rows = bill_rows(&route, uid, month).await;
  assert_eq!(rows.len(), 3);
  assert!(
    rows
      .iter()
      .any(|row| row.engine == "valkey" && row.label == "orders")
  );

  publish_u(&p, M, db3, None, Some(1), END).await;
  // db3 is bound only after detecting the unattributed catalog row.
  assert!(matches!(
    source.sync_month(&route, &spec).await,
    Err(SyncError::Source(Error::Unattributed))
  ));
  let rows = bill_rows(&route, uid, month).await;
  assert_eq!(rows.len(), 3);
  let rcp = receipt(&route, M, "pg", 3, None);
  source
    .bind(&route, uid, month.org_id, project2, &rcp)
    .await
    .unwrap();
  let usage = source.sync_month(&route, &spec).await.unwrap();
  assert_eq!(usage.cpu_ns, 4 * HOUR);
  let rows = bill_rows(&route, uid, month).await;
  assert_eq!(rows.len(), 4);
  assert_eq!(
    rows.iter().find(|row| row.db_id == 3).unwrap().project_id,
    project2
  );
  assert_eq!(source.sync_month(&route, &spec).await.unwrap(), usage);
}
#[hio::test]
#[ignore = "requires disposable Valkey 9.1+ instances from ./test.sh"]
async fn month_batches_shares_and_recovers_partial_sync() {
  const B: u64 = 45;
  let admin = Admin::connect(admin_conf("usage.sock"), "platform", b"fixture")
    .await
    .unwrap();
  admin.set_reader_password(B, b"read").await.unwrap();
  let reader = Reader::connect(admin_conf("usage.sock"), B, b"read")
    .await
    .unwrap();
  let p = Publisher::connect(admin_conf("usage.sock"), "publisher", b"feed")
    .await
    .unwrap();
  let source = AnyDbSource {
    origin: PG.origin,
    instance: INSTANCE,
    reader: &reader,
  };
  let (route, uid, month, project) = open_site(8, 100).await;
  for r in [PG, CACHE] {
    let rcp = receipt(&route, B, r.engine, r.db_id, None);
    source
      .bind(&route, uid, month.org_id, project, &rcp)
      .await
      .unwrap();
  }
  let user_li = (0..70).collect::<Vec<_>>();
  publish_u(&p, B, PG, None, Some(70), END).await;
  for &user_id in &user_li {
    publish_u(&p, B, PG, Some(user_id), Some(1), END).await;
  }
  publish_u(&p, B, CACHE, None, Some(2), END).await;
  let detail_li = [
    Item {
      resource: PG,
      detail: Detail::User(&user_li),
    },
    Item {
      resource: CACHE,
      detail: Detail::User(&[90]),
    },
  ];
  let spec = MonthManifest {
    site_id: route.site_id,
    month,
    detail_li: &detail_li,
  };
  assert!(matches!(
    source.sync_month(&route, &spec).await,
    Err(SyncError::Source(Error::Missing))
  ));
  let rows = bill_rows(&route, uid, month).await;
  assert_eq!(rows.len(), 1);
  assert_eq!(rows[0].share_cnt, 70);

  publish_u(&p, B, CACHE, Some(90), Some(2), END).await;
  let usage = source.sync_month(&route, &spec).await.unwrap();
  assert_eq!(usage.cpu_ns, 72 * HOUR);
  let shares = route.db.bill_view(uid).share_li(month, PG).await.unwrap();
  assert_eq!(shares.len(), 70);
  assert_eq!(
    shares.iter().map(|share| share.usage.cpu_ns).sum::<u128>(),
    70 * HOUR
  );
  let cache_shares = route
    .db
    .bill_view(uid)
    .share_li(month, CACHE)
    .await
    .unwrap();
  assert_eq!(cache_shares.len(), 1);
  assert_eq!(cache_shares[0].user_id, 90);
  assert_eq!(cache_shares[0].usage.cpu_ns, 2 * HOUR);
  assert_eq!(source.sync_month(&route, &spec).await.unwrap(), usage);
}

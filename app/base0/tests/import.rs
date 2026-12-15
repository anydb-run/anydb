use std::{env, path::PathBuf};

use anydb_admin::{
  Admin, Conf as AdminConf,
  usage::{Database, Publisher, Reader, Scope, Usage},
};
use anydb_base0::{
  AnyDbSource, Detail, Item, Manifest, error::Error, month::MonthManifest, receipt::Receipt,
};
use base0_trait::router::Route;
use hivk::{Conf, Exec};
use site_db::{
  KvSiteDb, SiteDb,
  bill::{
    Database as BillDatabase, Month, Resource, downstream, error::SyncError, price::Rate, report,
    statement::Plan,
  },
  project::{Member, Role},
  raw::{FxRaw, ReportRaw},
};

const PG: Resource<'static> = Resource {
  origin: 8,
  engine: "pg",
  db_id: 1,
};
const CACHE: Resource<'static> = Resource {
  engine: "valkey",
  ..PG
};
const PERIOD: u32 = 202612;
const HOUR: u128 = 3_600_000_000_000;
const UPSTREAM: u64 = 42;
const END: u64 = 1798761600000;
const INSTANCE: u64 = 9;

fn socket(name: &str) -> PathBuf {
  PathBuf::from(env::var_os("BILL_TEST_DIR").unwrap()).join(name)
}

fn conf(name: &str) -> Conf {
  let mut c = Conf::new();
  c.unix(socket(name));
  c
}

fn admin_conf(name: &str) -> AdminConf {
  let mut c = AdminConf::new();
  c.unix(socket(name));
  c
}

async fn db(id: u32, user: &str, pass: &[u8]) -> KvSiteDb {
  SiteDb::kv(
    conf("site.sock")
      .user(user)
      .passwd(pass)
      .db(id)
      .connect()
      .await
      .unwrap(),
  )
}

fn amount(v: u64, as_of_ms: u64) -> Usage {
  Usage {
    as_of_ms,
    cpu_ns: HOUR * u128::from(v),
    storage_byte: v,
    storage_byte_sec: u128::from(v) * 3600,
  }
}

async fn publish_usage_u(
  p: &Publisher,
  upstream: u64,
  r: Resource<'_>,
  user: Option<u64>,
  name: &str,
  usage: Option<Usage>,
) {
  p.publish(
    upstream,
    Scope {
      month: PERIOD,
      user,
    },
    r.engine,
    r.db_id,
    &Database {
      name: name.into(),
      usage,
    },
  )
  .await
  .unwrap();
}

async fn publish_u(
  p: &Publisher,
  upstream: u64,
  r: Resource<'_>,
  user: Option<u64>,
  n: Option<u64>,
  as_of_ms: u64,
) {
  publish_usage_u(
    p,
    upstream,
    r,
    user,
    "orders",
    n.map(|v| amount(v, as_of_ms)),
  )
  .await;
}

async fn publish(p: &Publisher, r: Resource<'_>, user: Option<u64>, n: Option<u64>, as_of_ms: u64) {
  publish_u(p, UPSTREAM, r, user, n, as_of_ms).await;
}

async fn open_site(id: u32, price: u64) -> (Route<KvSiteDb>, u64, Month, u64) {
  let site = db(id, "platform", b"fixture").await;
  site.load().await.unwrap();
  site.raw().fx_currency_seed().await.unwrap();
  let uid = site.uid().add("owner").await.unwrap();
  let org = site
    .project()
    .open(uid, "shop", "customer", "Shop")
    .await
    .unwrap();
  let month = Month {
    org_id: org.id,
    period: PERIOD,
  };
  site
    .bill()
    .open_month(
      month,
      "USD",
      Plan::Paid(Rate {
        cpu_hour_minor: price,
        gib_hour_minor: 0,
      }),
    )
    .await
    .unwrap();
  (
    Route {
      site_id: u64::from(id),
      db: site,
    },
    uid,
    month,
    org.default_project,
  )
}

async fn site(id: u32, price: u64, origin: u64) -> (Route<KvSiteDb>, u64, Month, u64) {
  let (route, uid, month, project) = open_site(id, price).await;
  for r in [PG, CACHE] {
    route
      .db
      .project()
      .bind(
        uid,
        month.org_id,
        project,
        Resource { origin, ..r },
        Some(u64::from(id)),
      )
      .await
      .unwrap();
  }
  (route, uid, month, project)
}

fn receipt<'a>(
  route: &Route<KvSiteDb>,
  upstream: u64,
  engine: &'a str,
  db_id: u64,
  ref_id: Option<u64>,
) -> Receipt<'a> {
  Receipt {
    site_id: route.site_id,
    origin: PG.origin,
    instance: INSTANCE,
    upstream_org: upstream,
    engine,
    db_id,
    ref_id,
  }
}

async fn bill_rows(route: &Route<KvSiteDb>, actor: u64, month: Month) -> Vec<BillDatabase> {
  let view = route.db.bill_view(actor);
  let mut out = Vec::new();
  let mut after = None;
  loop {
    let page = view.page(month, after, 16).await.unwrap();
    out.extend(page.row_li);
    after = page.next;
    if after.is_none() {
      break;
    }
  }
  out
}

#[hio::test]
#[ignore = "requires disposable Valkey 9.1+ instances from ./test.sh"]
async fn seller_isolation() {
  let admin = Admin::connect(admin_conf("usage.sock"), "platform", b"fixture")
    .await
    .unwrap();
  admin.set_reader_password(UPSTREAM, b"read").await.unwrap();
  let reader = Reader::connect(admin_conf("usage.sock"), UPSTREAM, b"read")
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
  let (platform, owner, month, project) = site(1, 100, PG.origin).await;
  let (shop, shop_owner, other, _) = site(2, 300, PG.origin).await;
  assert_eq!(month, other);
  assert_ne!(month.org_id, UPSTREAM);
  let db_li = [
    Item {
      resource: PG,
      detail: Detail::User(&[7, 0]),
    },
    Item {
      resource: CACHE,
      detail: Detail::Database,
    },
  ];
  let manifest = Manifest {
    site_id: platform.site_id,
    upstream_org: UPSTREAM,
    month,
    db_li: &db_li,
  };
  assert!(matches!(
    source.sync(&shop, &manifest).await,
    Err(SyncError::Source(Error::Route))
  ));
  for invalid in [
    Manifest {
      upstream_org: month.org_id,
      ..manifest
    },
    Manifest {
      db_li: &[Item {
        resource: PG,
        detail: Detail::User(&[]),
      }],
      ..manifest
    },
    Manifest {
      db_li: &[Item {
        resource: PG,
        detail: Detail::User(&[7, 7]),
      }],
      ..manifest
    },
  ] {
    assert!(source.sync(&platform, &invalid).await.is_err());
  }
  assert!(matches!(
    source.sync(&platform, &manifest).await,
    Err(SyncError::Source(Error::Missing))
  ));
  publish(&p, PG, None, None, END).await;
  assert!(matches!(
    source.sync(&platform, &manifest).await,
    Err(SyncError::Source(Error::Pending))
  ));
  publish(&p, PG, None, Some(3), END).await;
  publish(&p, CACHE, None, Some(2), END).await;
  publish(&p, PG, Some(0), Some(1), END).await;
  assert!(matches!(
    source.sync(&platform, &manifest).await,
    Err(SyncError::Source(Error::Missing))
  ));
  publish(&p, PG, Some(7), Some(2), END - 1).await;
  assert!(matches!(
    source.sync(&platform, &manifest).await,
    Err(SyncError::Source(Error::Snapshot))
  ));
  publish(&p, PG, Some(7), Some(2), END).await;
  let usage = source.sync(&platform, &manifest).await.unwrap();
  assert_eq!(usage.cpu_ns, 5 * HOUR);
  assert_eq!(usage.storage_byte_sec, 18000);
  assert_eq!(source.sync(&platform, &manifest).await.unwrap(), usage);
  assert!(
    shop
      .db
      .bill_view(shop_owner)
      .page(month, None, 10)
      .await
      .unwrap()
      .row_li
      .is_empty()
  );
  let down = Manifest {
    site_id: shop.site_id,
    ..manifest
  };
  assert_eq!(source.sync(&shop, &down).await.unwrap(), usage);

  // Import through a seller without handing the downstream site an AnyDB reader.
  let (buyer, admin_uid, cycle, local_project) = site(4, 50, 99).await;
  let item_li = [PG, CACHE].map(|resource| downstream::Item {
    upstream: resource,
    local_origin: 99,
    upstream_project: project,
    ref_id: platform.site_id,
    local_project,
  });
  let mut inventory = downstream::Manifest {
    upstream_site: platform.site_id,
    upstream_org: month.org_id,
    local_site: buyer.site_id,
    month: cycle,
    db_li: &item_li,
  };
  let seller = downstream::Base0Source {
    route: &platform,
    actor: owner,
  };
  assert!(seller.sync(&shop, &inventory).await.is_err());
  assert!(
    downstream::Base0Source {
      route: &shop,
      actor: shop_owner
    }
    .sync(&buyer, &inventory)
    .await
    .is_err()
  );
  let invalid = [
    item_li[0],
    downstream::Item {
      ref_id: 0,
      ..item_li[1]
    },
  ];
  inventory.db_li = &invalid;
  assert!(seller.sync(&buyer, &inventory).await.is_err());
  let bad_origin = [
    item_li[0],
    downstream::Item {
      local_origin: PG.origin,
      ..item_li[1]
    },
  ];
  inventory.db_li = &bad_origin;
  assert!(seller.sync(&buyer, &inventory).await.is_err());
  let buyer_view = buyer.db.bill_view(admin_uid);
  assert!(
    buyer_view
      .page(cycle, None, 10)
      .await
      .unwrap()
      .row_li
      .is_empty()
  );
  inventory.db_li = &item_li;
  assert_eq!(seller.sync(&buyer, &inventory).await.unwrap(), usage);
  let buyer_cost = buyer_view.breakdown(cycle).await.unwrap().cost;
  assert_eq!(
    buyer_cost.by_ref().unwrap()[&(local_project, Some(buyer.site_id))].amount_minor,
    250
  );
  assert!(
    buyer_view
      .share_li(cycle, Resource { origin: 99, ..PG })
      .await
      .unwrap()
      .is_empty()
  );

  let project_api = platform.db.project();
  let uid = platform.db.uid().add("member").await.unwrap();
  project_api
    .member(owner, month.org_id, uid, Some(Member::Regular))
    .await
    .unwrap();
  project_api
    .grant(owner, project, uid, Some(Role::Viewer))
    .await
    .unwrap();
  let view = platform.db.bill_view(uid);
  assert!(view.page(month, None, 10).await.is_err());
  assert_eq!(
    view
      .project_page(month, project, None, 10)
      .await
      .unwrap()
      .row_li
      .len(),
    2
  );
  assert_eq!(view.share_li(month, PG).await.unwrap().len(), 2);
  project_api
    .member(owner, month.org_id, uid, None)
    .await
    .unwrap();
  project_api
    .member(owner, month.org_id, uid, Some(Member::Regular))
    .await
    .unwrap();
  assert!(view.project_page(month, project, None, 10).await.is_err());
  assert!(view.share_li(month, PG).await.is_err());
  assert!(
    downstream::Base0Source {
      route: &platform,
      actor: uid
    }
    .sync(&buyer, &inventory)
    .await
    .is_err()
  );
  let target = db(3, "platform", b"fixture").await;
  target
    .raw()
    .report_bind(platform.site_id, month.org_id)
    .await
    .unwrap()
    .unwrap();
  assert!(
    report::publish(&platform, owner, month, &target)
      .await
      .is_err()
  );
  for (route, actor, price) in [(&platform, owner, 500), (&shop, shop_owner, 1500)] {
    route
      .db
      .bill()
      .close(month, &[PG, CACHE], "frozen", END)
      .await
      .unwrap();
    assert_eq!(
      route
        .db
        .bill_view(actor)
        .statement(month)
        .await
        .unwrap()
        .amount_minor,
      price
    );
  }
  assert!(view.statement(month).await.is_err());
  assert!(
    target
      .raw()
      .report_bind(shop.site_id, month.org_id)
      .await
      .unwrap()
      .is_none()
  );
  assert!(
    report::publish(&shop, shop_owner, month, &target)
      .await
      .is_err()
  );
  let id = report::publish(&platform, owner, month, &target)
    .await
    .unwrap();
  assert_eq!(
    report::publish(&platform, owner, month, &target)
      .await
      .unwrap(),
    id
  );
  assert!(
    report::grant(&target, shop.site_id, month.org_id, b"no")
      .await
      .is_err()
  );
  let role = report::grant(&target, platform.site_id, month.org_id, b"readonly")
    .await
    .unwrap();
  let ro = db(3, &role, b"readonly").await;
  let statement = ro.raw().report_get(PERIOD).await.unwrap().unwrap();
  assert_eq!(
    (statement.2, statement.5, statement.6),
    (usage.cpu_ns, 500, "USD".into())
  );
  assert!(
    ro.raw()
      .report_bind(platform.site_id, month.org_id)
      .await
      .is_err()
  );
  assert!(ro.raw().report_owner().await.is_err());
  assert!(
    ro.client()
      .hset("t:report_month", "1", "tamper")
      .await
      .is_err()
  );
  assert!(
    ro.client()
      .hget::<String>("t:bill_statement", "1")
      .await
      .is_err()
  );
  assert!(ro.client().select_db(1).await.is_err());
  assert!(ro.load().await.is_err());
  assert_eq!(ro.raw().report_get(PERIOD).await.unwrap().unwrap().5, 500);
  report::grant(&target, platform.site_id, month.org_id, b"rotated")
    .await
    .unwrap();
  assert!(ro.raw().report_get(PERIOD).await.is_err());
  let fresh = db(3, &role, b"rotated").await;
  assert_eq!(
    fresh.raw().report_get(PERIOD).await.unwrap().unwrap().5,
    500
  );
}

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

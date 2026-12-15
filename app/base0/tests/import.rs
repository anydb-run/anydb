use std::{env, path::PathBuf};

use anydb_admin::{
  Admin,
  usage::{Database, Publisher, Reader, Scope, Usage},
};
use anydb_base0::{AnyDbSource, Detail, Item, Manifest, error::Error};
use base0_trait::router::Route;
use hivk::Conf;
use hivk_site::Exec;
use site_db::{
  KvSiteDb, SiteDb,
  bill::{Month, Resource, downstream, error::SyncError, price::Rate, report, statement::Plan},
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

fn socket(name: &str) -> PathBuf {
  PathBuf::from(env::var_os("BILL_TEST_DIR").unwrap()).join(name)
}

fn reader_conf() -> Conf {
  let mut c = Conf::new();
  c.unix(socket("usage.sock"));
  c
}
async fn db(id: u32, user: &str, pass: &[u8]) -> KvSiteDb {
  SiteDb::kv(
    hivk_site::Conf::new()
      .unix(socket("site.sock"))
      .user(user)
      .passwd(pass)
      .db(id)
      .connect()
      .await
      .unwrap(),
  )
}

async fn publish(p: &Publisher, r: Resource<'_>, user: Option<u64>, n: Option<u64>, as_of_ms: u64) {
  p.publish(
    UPSTREAM,
    Scope {
      month: PERIOD,
      user,
    },
    r.engine,
    r.db_id,
    &Database {
      name: "orders".into(),
      usage: n.map(|v| Usage {
        as_of_ms,
        cpu_ns: HOUR * u128::from(v),
        storage_byte: v,
        storage_byte_sec: u128::from(v) * 3600,
      }),
    },
  )
  .await
  .unwrap();
}

async fn site(id: u32, price: u64, origin: u64) -> (Route<KvSiteDb>, u64, Month, u64) {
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
  for r in [PG, CACHE] {
    site
      .project()
      .bind(
        uid,
        org.id,
        org.default_project,
        Resource { origin, ..r },
        Some(u64::from(id)),
      )
      .await
      .unwrap();
  }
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

#[hio::test]
#[ignore = "requires disposable Valkey 9.1+ instances from ./test.sh"]
async fn seller_isolation() {
  let admin = Admin::connect(reader_conf(), "platform", b"fixture")
    .await
    .unwrap();
  admin.set_reader_password(UPSTREAM, b"read").await.unwrap();
  let reader = Reader::connect(reader_conf(), UPSTREAM, b"read")
    .await
    .unwrap();
  let p = Publisher::connect(reader_conf(), "publisher", b"feed")
    .await
    .unwrap();
  let source = AnyDbSource {
    origin: PG.origin,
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

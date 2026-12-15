use std::{env, path::PathBuf};

use anydb_admin::{
  Conf as AdminConf,
  usage::{Database, Publisher, Scope, Usage},
};
use anydb_base0::receipt::Receipt;
use base0_trait::router::Route;
use hivk::Conf;
use site_db::{
  KvSiteDb, SiteDb,
  bill::{Database as BillDatabase, Month, Resource, price::Rate, statement::Plan},
  raw::FxRaw,
};

mod month;
mod receipt;
mod seller;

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

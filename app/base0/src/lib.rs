//! Import cumulative AnyDB readings into one seller's site, outside the request path.
//! The provisioning service supplies the route and verified inventory. Never deserialize
//! an end-user request into the manifest or give an end user the upstream credential.
pub mod error;

use anydb_admin::usage::{Reader, Scope, Usage as Reading};
use base0_trait::router::Route;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use site_db::{
  SiteDb,
  bill::{
    Month, Resource, Usage,
    error::SyncError,
    sync::{Share, Snapshot, Source},
  },
  raw::{BillRaw, OrgProjectRaw},
};

use crate::error::Error;

/// One payer per database. User detail requires every principal, never a sub-customer subset.
/// User zero is the explicitly unattributed share, never the database total.
#[derive(Clone, Copy)]
pub enum Detail<'a> {
  Database,
  User(&'a [u64]),
}

pub struct Item<'a> {
  pub resource: Resource<'a>,
  pub detail: Detail<'a>,
}

/// All databases of a local payer for this month, including retired databases.
/// The upstream organization can serve many local payers.
pub struct Manifest<'a> {
  pub site_id: u64,
  pub upstream_org: u64,
  pub month: Month,
  pub db_li: &'a [Item<'a>],
}

/// The trusted registry assigns a distinct origin per upstream endpoint and organization.
pub struct AnyDbSource<'a> {
  pub origin: u64,
  pub reader: &'a Reader,
}

// Private so a checked inventory cannot be replayed against a different site via Bill::sync.
struct Batch<'a> {
  reader: &'a Reader,
  month: Month,
  detail: HashMap<Resource<'a>, Detail<'a>>,
}

impl AnyDbSource<'_> {
  /// The authenticated route, not the local organization number, selects the destination.
  pub async fn sync<R: BillRaw + OrgProjectRaw>(
    &self,
    route: &Route<SiteDb<R>>,
    manifest: &Manifest<'_>,
  ) -> Result<Usage, SyncError<R::Err, Error>> {
    if manifest.site_id != route.site_id || manifest.upstream_org != self.reader.org_id() {
      return Err(SyncError::Source(Error::Route));
    }
    let mut detail = HashMap::with_capacity(manifest.db_li.len());
    let mut expected = Vec::with_capacity(manifest.db_li.len());
    for item in manifest.db_li {
      let r = item.resource;
      if r.origin != self.origin {
        return Err(SyncError::Source(Error::Route));
      }
      if r.engine.trim().is_empty()
        || r.engine.contains(':')
        || detail.insert(r, item.detail).is_some()
      {
        return Err(SyncError::Source(Error::Manifest));
      }
      if let Detail::User(user_li) = item.detail {
        let mut seen = HashSet::with_capacity(user_li.len());
        if user_li.is_empty() || !user_li.iter().all(|uid| seen.insert(*uid)) {
          return Err(SyncError::Source(Error::Manifest));
        }
      }
      expected.push(r);
    }
    let batch = Batch {
      reader: self.reader,
      month: manifest.month,
      detail,
    };
    route
      .db
      .bill()
      .sync(manifest.month, &expected, &batch)
      .await
  }
}

fn usage(row: Reading) -> Usage {
  Usage {
    as_of_ms: row.as_of_ms,
    cpu_ns: row.cpu_ns,
    storage_byte: row.storage_byte,
    storage_byte_sec: row.storage_byte_sec,
  }
}

impl Batch<'_> {
  async fn fetch(&self, r: Resource<'_>, user: Option<u64>) -> Result<(String, Usage), Error> {
    let scope = Scope {
      month: self.month.period,
      user,
    };
    let db = self
      .reader
      .usage(scope, r.engine, r.db_id)
      .await?
      .ok_or(Error::Missing)?;
    Ok((db.name, usage(db.usage.ok_or(Error::Pending)?)))
  }
}

impl Source for Batch<'_> {
  type Error = Error;

  async fn read(&self, month: Month, r: Resource<'_>) -> Result<Snapshot, Error> {
    if month != self.month {
      return Err(Error::Route);
    }
    let detail = self.detail.get(&r).ok_or(Error::Manifest)?;
    let (label, total) = self.fetch(r, None).await?;
    let mut share_li = Vec::new();
    if let Detail::User(user_li) = *detail {
      share_li.reserve_exact(user_li.len());
      for &user_id in user_li {
        let (name, part) = self.fetch(r, Some(user_id)).await?;
        if name != label || part.as_of_ms != total.as_of_ms {
          return Err(Error::Snapshot);
        }
        share_li.push(Share {
          user_id,
          usage: part,
        });
      }
    }
    // base0 rechecks sums, timestamps, project ownership and monotonicity before import.
    Ok(Snapshot {
      label,
      usage: total,
      share_li,
    })
  }
}

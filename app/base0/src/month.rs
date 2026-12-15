//! Derive a complete monthly manifest from the authoritative catalog, local bindings and
//! persisted history, then import and reconcile it against the upstream ledger.
use anydb_admin::usage::{Database, Reader, Scope};
use base0_trait::router::Route;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use site_db::{
  SiteDb,
  bill::{
    Month, Resource, Usage,
    error::{StoreError, SyncError},
    sync::{Share, Snapshot, Source},
  },
  raw::{BillRaw, OrgProjectRaw},
};

use crate::{AnyDbSource, Detail, Error, Item, fetch};

const PAGE: u32 = 64;
const SHARE_PAGE: u32 = 128;

/// A complete month request; details may be supplied for databases that need user shares.
pub struct MonthManifest<'a> {
  pub site_id: u64,
  pub month: Month,
  pub detail_li: &'a [Item<'a>],
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
  origin: u64,
  engine: String,
  db_id: u64,
}

impl Key {
  fn from_resource(r: Resource<'_>) -> Self {
    Self {
      origin: r.origin,
      engine: r.engine.to_owned(),
      db_id: r.db_id,
    }
  }

  fn resource(&self) -> Resource<'_> {
    Resource {
      origin: self.origin,
      engine: &self.engine,
      db_id: self.db_id,
    }
  }
}

#[derive(Clone)]
enum OwnedDetail {
  Database,
  User(Vec<u64>),
}

impl OwnedDetail {
  fn as_detail(&self) -> Detail<'_> {
    match self {
      Self::Database => Detail::Database,
      Self::User(user_li) => Detail::User(user_li),
    }
  }
}

struct Stored {
  id: u64,
  label: String,
  usage: Option<Usage>,
  share_cnt: u64,
  share_li: Vec<Share>,
}

struct Retained {
  label: String,
  usage: Usage,
  share_li: Vec<Share>,
}

struct Batch<'a> {
  reader: &'a Reader,
  month: Month,
  detail: HashMap<Key, OwnedDetail>,
  retained: HashMap<Key, Retained>,
}

impl Source for Batch<'_> {
  type Error = Error;

  async fn read(&self, month: Month, r: Resource<'_>) -> Result<Snapshot, Error> {
    if month != self.month {
      return Err(Error::Route);
    }
    let key = Key::from_resource(r);
    if let Some(row) = self.retained.get(&key) {
      return Ok(Snapshot {
        label: row.label.clone(),
        usage: row.usage,
        share_li: row.share_li.clone(),
      });
    }
    let detail = self.detail.get(&key).ok_or(Error::Manifest)?;
    fetch::snapshot(self.reader, month.period, r, detail.as_detail()).await
  }
}

fn store<E>(e: E) -> SyncError<E, Error> {
  SyncError::Store(StoreError::Backend(e))
}

fn parse_field(field: &str) -> Result<(String, u64), Error> {
  let (engine, db) = field.split_once(':').ok_or(Error::Catalog)?;
  if engine.trim().is_empty() || engine.contains(':') {
    return Err(Error::Catalog);
  }
  let db = db.parse::<u64>().map_err(|_| Error::Catalog)?;
  if db == 0 {
    return Err(Error::Catalog);
  }
  Ok((engine.to_owned(), db))
}

impl AnyDbSource<'_> {
  /// Fill a month manifest from the upstream catalog, register pending rows, retain deleted
  /// history and import every confirmed database through the base0 ledger.
  pub async fn sync_month<R: BillRaw + OrgProjectRaw>(
    &self,
    route: &Route<SiteDb<R>>,
    spec: &MonthManifest<'_>,
  ) -> Result<Usage, SyncError<R::Err, Error>> {
    if spec.site_id != route.site_id {
      return Err(SyncError::Source(Error::Route));
    }
    let month = spec.month;
    if month.org_id == 0
      || !(197001..=999911).contains(&month.period)
      || !(1..=12).contains(&(month.period % 100))
    {
      return Err(SyncError::Source(Error::Manifest));
    }
    let mut hint: HashMap<Key, OwnedDetail> = HashMap::with_capacity(spec.detail_li.len());
    for item in spec.detail_li {
      let r = item.resource;
      if r.origin != self.origin {
        return Err(SyncError::Source(Error::Route));
      }
      if r.engine.trim().is_empty() || r.engine.contains(':') || r.db_id == 0 {
        return Err(SyncError::Source(Error::Manifest));
      }
      let key = Key::from_resource(r);
      let detail = match item.detail {
        Detail::Database => OwnedDetail::Database,
        Detail::User(user_li) => {
          let mut seen = HashSet::with_capacity(user_li.len());
          if user_li.is_empty() || !user_li.iter().all(|uid| seen.insert(*uid)) {
            return Err(SyncError::Source(Error::Manifest));
          }
          OwnedDetail::User(user_li.to_vec())
        }
      };
      if hint.insert(key, detail).is_some() {
        return Err(SyncError::Source(Error::Manifest));
      }
    }
    let raw = route.db.raw();

    let mut bound: HashMap<Key, u64> = HashMap::default();
    let mut project_after = None;
    loop {
      let page = raw
        .org_project_li(month.org_id, project_after, PAGE)
        .await
        .map_err(store)?;
      for (project, _) in page.row_li {
        let mut db_after = None;
        loop {
          let page = raw
            .org_project_db_li(project, db_after, PAGE)
            .await
            .map_err(store)?;
          for (_, origin, engine, db_id) in page.row_li {
            if origin != self.origin {
              continue;
            }
            let key = Key {
              origin,
              engine,
              db_id,
            };
            if bound.insert(key, project).is_some() {
              return Err(SyncError::Source(Error::Manifest));
            }
          }
          db_after = page.next;
          if db_after.is_none() {
            break;
          }
        }
      }
      project_after = page.next;
      if project_after.is_none() {
        break;
      }
    }

    let mut catalog: HashMap<Key, Database> = HashMap::default();
    let mut cursor = 0u64;
    loop {
      let (next, row_li) = self
        .reader
        .usage_page(
          Scope {
            month: month.period,
            user: None,
          },
          cursor,
        )
        .await
        .map_err(|e| SyncError::Source(Error::Reader(e)))?;
      for (field, row) in row_li {
        if row.name.is_empty() {
          return Err(SyncError::Source(Error::Catalog));
        }
        let (engine, db_id) = parse_field(&field).map_err(SyncError::Source)?;
        let key = Key {
          origin: self.origin,
          engine,
          db_id,
        };
        if let Some(prev) = catalog.get(&key) {
          if prev != &row {
            return Err(SyncError::Source(Error::Catalog));
          }
        } else {
          catalog.insert(key, row);
        }
      }
      if next == 0 {
        break;
      }
      cursor = next;
    }

    let mut stored: HashMap<Key, Stored> = HashMap::default();
    let mut after = None;
    loop {
      let page = raw
        .bill_by_org(month.period, month.org_id, after, SHARE_PAGE)
        .await
        .map_err(store)?;
      for row in page.row_li {
        let (
          id,
          _project,
          origin,
          engine,
          db_id,
          label,
          as_of_ms,
          cpu_ns,
          storage_byte,
          storage_byte_sec,
          share_cnt,
          _ref_set,
          _ref_id,
        ) = row;
        if origin != self.origin {
          return Err(SyncError::Source(Error::Route));
        }
        let key = Key {
          origin,
          engine,
          db_id,
        };
        let usage = (as_of_ms != 0).then_some(Usage {
          as_of_ms,
          cpu_ns,
          storage_byte,
          storage_byte_sec,
        });
        if stored
          .insert(
            key,
            Stored {
              id,
              label,
              usage,
              share_cnt,
              share_li: Vec::new(),
            },
          )
          .is_some()
        {
          return Err(SyncError::Source(Error::Catalog));
        }
      }
      after = page.next;
      if after.is_none() {
        break;
      }
    }
    for row in stored.values_mut() {
      if row.share_cnt == 0 {
        continue;
      }
      let usage = row.usage.ok_or(SyncError::Source(Error::Pending))?;
      let mut after = None;
      let mut pos = 0u64;
      let mut prev = None;
      loop {
        let page = raw
          .bill_share_page(row.id, usage.as_of_ms, after, SHARE_PAGE)
          .await
          .map_err(store)?;
        for (at, user_id, cpu_ns, storage_byte, storage_byte_sec) in page.row_li {
          if at != pos || prev.is_some_and(|p| p >= user_id) {
            return Err(SyncError::Source(Error::Catalog));
          }
          row.share_li.push(Share {
            user_id,
            usage: Usage {
              as_of_ms: usage.as_of_ms,
              cpu_ns,
              storage_byte,
              storage_byte_sec,
            },
          });
          pos += 1;
          prev = Some(user_id);
        }
        after = page.next;
        if after.is_none() {
          break;
        }
      }
      if pos != row.share_cnt {
        return Err(SyncError::Source(Error::Catalog));
      }
    }

    for key in catalog.keys() {
      if !bound.contains_key(key) {
        return Err(SyncError::Source(Error::Unattributed));
      }
    }

    let mut expected_keys: HashSet<Key> = HashSet::default();
    expected_keys.reserve(catalog.len() + stored.len());
    expected_keys.extend(catalog.keys().cloned());
    expected_keys.extend(stored.keys().cloned());
    for key in hint.keys() {
      if !expected_keys.contains(key) {
        return Err(SyncError::Source(Error::Manifest));
      }
    }
    let mut key_li: Vec<Key> = expected_keys.iter().cloned().collect();
    key_li.sort_unstable_by(|a, b| {
      (a.origin, a.engine.as_str(), a.db_id).cmp(&(b.origin, b.engine.as_str(), b.db_id))
    });

    let mut pending = false;
    for key in &key_li {
      if let Some(row) = catalog.get(key)
        && row.usage.is_none()
      {
        route
          .db
          .bill()
          .record(month, key.resource(), &row.name, None)
          .await
          .map_err(SyncError::Store)?;
        pending = true;
      } else if !catalog.contains_key(key)
        && let Some(row) = stored.get(key)
        && row.usage.is_none()
      {
        pending = true;
      }
    }
    if pending {
      return Err(SyncError::Source(Error::Pending));
    }

    let mut detail: HashMap<Key, OwnedDetail> = HashMap::with_capacity(key_li.len());
    let mut retained: HashMap<Key, Retained> = HashMap::default();
    for key in &key_li {
      let existing = stored.get(key);
      let item = match hint.get(key) {
        Some(detail) => detail.clone(),
        None => match existing {
          Some(row) if row.share_cnt > 0 => OwnedDetail::User(
            row
              .share_li
              .iter()
              .map(|share| share.user_id)
              .collect::<Vec<_>>(),
          ),
          _ => OwnedDetail::Database,
        },
      };
      if let Some(row) = existing
        && row.share_cnt > 0
      {
        match &item {
          OwnedDetail::Database => return Err(SyncError::Source(Error::Manifest)),
          OwnedDetail::User(user_li) => {
            let seen = user_li.iter().copied().collect::<HashSet<_>>();
            if row
              .share_li
              .iter()
              .any(|share| !seen.contains(&share.user_id))
            {
              return Err(SyncError::Source(Error::Manifest));
            }
          }
        }
      }
      if !catalog.contains_key(key)
        && let Some(row) = existing
      {
        let usage = row.usage.ok_or(SyncError::Source(Error::Pending))?;
        retained.insert(
          key.clone(),
          Retained {
            label: row.label.clone(),
            usage,
            share_li: row.share_li.clone(),
          },
        );
      }
      detail.insert(key.clone(), item);
    }

    let expected = key_li
      .iter()
      .map(Key::resource)
      .collect::<Vec<Resource<'_>>>();
    let batch = Batch {
      reader: self.reader,
      month,
      detail,
      retained,
    };
    route.db.bill().sync(month, &expected, &batch).await
  }
}

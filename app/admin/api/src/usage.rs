//! Read models published by the trusted ledger, never additive billing events.
use std::{slice::from_ref, sync::LazyLock};

use hio::buf::LocalBuf;
use hivk::{Client, Conf, Exec, FromVal, Json, JsonVal, Key3, Pipe, ScanOpt, Script, ToArg, Val};
use itoa::Buffer;
use jiff::{
  Timestamp,
  civil::{Date, Time},
  tz::TimeZone,
};
use serde::{Deserialize, Serialize};

use crate::{
  connect,
  error::{Error, Result},
  prefix,
};

// Validate large counters in Rust. Compare the original bytes atomically before replacement.
static PUBLISH: LazyLock<Script> = LazyLock::new(|| {
  Script::new(
    r#"
local old = redis.call('HGET', KEYS[1], ARGV[1])
-- HGET returns false for a missing field. Empty bytes are not a valid snapshot.
local expected = ARGV[2] ~= '' and ARGV[2]
if old ~= expected then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
return 1
"#,
  )
});

/// Maximum number of point reads in one pipeline round trip.
pub const BATCH: usize = 64;

/// UTC billing month (YYYYMM). None selects the database total across users.
#[derive(Clone, Copy, Debug)]
pub struct Scope {
  pub month: u32,
  pub user: Option<u64>,
}

/// One database reading for a scope.
#[derive(Clone, Copy, Debug)]
pub struct Query<'a> {
  scope: Scope,
  engine: &'a str,
  db: u64,
}

impl Scope {
  /// Select a database for publishing or reading a monthly snapshot.
  pub const fn query(self, engine: &str, db: u64) -> Query<'_> {
    Query {
      scope: self,
      engine,
      db,
    }
  }

  fn key(self, id: u64) -> Result<String> {
    if !(100001..=999912).contains(&self.month) || !(1..=12).contains(&(self.month % 100)) {
      return Err(Error::Snapshot);
    }
    let mut org = Buffer::new();
    let mut month = Buffer::new();
    let mut user = Buffer::new();
    let (tag, uid) = match self.user {
      Some(id) => (":user:", user.format(id)),
      None => ("", ""),
    };
    Ok(
      [
        "usage:",
        org.format(id),
        ":",
        month.format(self.month),
        tag,
        uid,
      ]
      .concat(),
    )
  }
}

/// Cumulative CPU and storage integral for the month, plus live logical size.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Usage {
  pub as_of_ms: u64,
  pub cpu_ns: u128,
  pub storage_byte: u64,
  pub storage_byte_sec: u128,
}

/// None means the database exists but the ledger has not supplied a snapshot.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Database {
  pub name: String,
  pub usage: Option<Usage>,
}

impl FromVal for Database {
  fn from_val(val: Val) -> hivk::Result<Self> {
    Json::<Self>::from_val(val).map(Json::into_inner)
  }
}

impl Usage {
  /// A closed month can be stamped at the exclusive boundary of the following month.
  fn check_month(self, month: u32) -> Result<()> {
    if self.as_of_ms == 0 {
      return Err(Error::Snapshot);
    }
    let ms = i64::try_from(self.as_of_ms).map_err(|_| Error::Snapshot)?;
    let watermark = Timestamp::from_millisecond(ms).map_err(|_| Error::Snapshot)?;
    let dt = TimeZone::UTC.to_datetime(watermark);
    let expected = i32::try_from(month).map_err(|_| Error::Snapshot)?;
    let in_month = |date: Date| i32::from(date.year()) * 100 + i32::from(date.month()) == expected;
    if in_month(dt.date())
      || (dt.time() == Time::midnight() && dt.date().yesterday().is_ok_and(in_month))
    {
      return Ok(());
    }
    Err(Error::Snapshot)
  }
}

impl Query<'_> {
  fn address(self, id: u64) -> Result<(String, impl ToArg + Copy)> {
    let Self { scope, engine, db } = self;
    if engine.is_empty() || engine.contains(':') {
      return Err(Error::Snapshot);
    }
    Ok((scope.key(id)?, Key3(engine, ":", db)))
  }
}

pub struct Publisher {
  client: Client,
}

pub struct Reader {
  client: Client,
  id: u64,
}

pub(crate) fn reader_login(id: u64) -> String {
  prefix("reader-", id)
}

impl Publisher {
  pub async fn connect(conf: Conf, user: &str, password: &[u8]) -> Result<Self> {
    Ok(Self {
      client: connect(conf, user, password).await?,
    })
  }

  /// Register a database as pending with None. Never overwrite published data.
  /// Returns false for duplicate or out-of-order snapshots.
  pub async fn publish(&self, id: u64, query: Query<'_>, row: &Database) -> Result<bool> {
    if row.name.is_empty() {
      return Err(Error::Snapshot);
    }
    let (key, field) = query.address(id)?;
    let value = JsonVal::encode(row)?;
    let Some(usage) = row.usage else {
      return Ok(self.client.hset_nx(key, field, value).await?);
    };
    usage.check_month(query.scope.month)?;
    loop {
      let old = self.client.hget::<LocalBuf>(&key, &field).await?;
      if let Some(raw) = &old {
        let prior = Database::from_val(Val::Bulk(raw.clone()))?;
        if let Some(prev) = prior.usage {
          if prev.as_of_ms > usage.as_of_ms || &prior == row {
            return Ok(false);
          }
          if prev.as_of_ms == usage.as_of_ms {
            return Err(Error::Conflict);
          }
          if usage.cpu_ns < prev.cpu_ns || usage.storage_byte_sec < prev.storage_byte_sec {
            return Err(Error::Regression);
          }
        }
      }
      let changed: i64 = PUBLISH
        .exec(
          &self.client,
          from_ref(&key),
          (field, old.unwrap_or_default(), &value),
        )
        .await?;
      if changed == 1 {
        return Ok(true);
      }
    }
  }
}

impl Reader {
  /// The upstream organization bound to this authenticated reader.
  pub const fn org_id(&self) -> u64 {
    self.id
  }

  pub async fn connect(conf: Conf, id: u64, password: &[u8]) -> Result<Self> {
    Ok(Self {
      client: connect(conf, &reader_login(id), password).await?,
      id,
    })
  }

  pub async fn usage(&self, query: Query<'_>) -> Result<Option<Database>> {
    let (key, field) = query.address(self.id)?;
    Ok(self.client.hget(key, field).await?)
  }

  /// Read in order, including missing and repeated keys, with at most BATCH commands in flight.
  pub async fn usage_li<'a>(
    &self,
    query_li: impl IntoIterator<Item = Query<'a>>,
  ) -> Result<Vec<Option<Database>>> {
    let mut iter = query_li.into_iter().fuse();
    let len = iter.size_hint().0;
    let mut out = Vec::with_capacity(len);
    let mut pipe = Pipe::with_cap(len.min(BATCH));
    loop {
      for query in iter.by_ref().take(BATCH) {
        let (key, field) = query.address(self.id)?;
        pipe.hget(key, field);
      }
      if pipe.is_empty() {
        return Ok(out);
      }
      for val in pipe.raw(&self.client).await? {
        out.push(Option::<Database>::from_val(val)?);
      }
      pipe.clear();
    }
  }

  /// Start at zero and stop on a zero reply cursor. Fields are engine:database.
  pub async fn usage_page(
    &self,
    scope: Scope,
    cursor: u64,
  ) -> Result<(u64, Vec<(String, Database)>)> {
    Ok(
      self
        .client
        .hscan(scope.key(self.id)?, cursor, ScanOpt::new().count(BATCH))
        .await?,
    )
  }
}

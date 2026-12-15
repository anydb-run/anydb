//! Read models published by the trusted ledger, never additive billing events.
use std::{slice::from_ref, sync::LazyLock};

use hivk::{Client, Conf, Exec, Pipe, ScanOpt, Script};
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
if (old or '') ~= ARGV[2] then return 0 end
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
  pub scope: Scope,
  pub engine: &'a str,
  pub db: u64,
}

impl Scope {
  fn key(self, id: u64) -> Result<String> {
    if !(100001..=999912).contains(&self.month) || !(1..=12).contains(&(self.month % 100)) {
      return Err(Error::Snapshot);
    }
    let mut key = prefix("usage:", id);
    key.push(':');
    key.push_str(Buffer::new().format(self.month));
    if let Some(user) = self.user {
      key.push_str(":user:");
      key.push_str(Buffer::new().format(user));
    }
    Ok(key)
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

fn field(engine: &str, db: u64) -> Result<String> {
  if engine.is_empty() || engine.contains(':') {
    return Err(Error::Snapshot);
  }
  Ok([engine, ":", Buffer::new().format(db)].concat())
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
  pub async fn publish(
    &self,
    id: u64,
    scope: Scope,
    engine: &str,
    db: u64,
    row: &Database,
  ) -> Result<bool> {
    if row.name.is_empty() {
      return Err(Error::Snapshot);
    }
    let key = scope.key(id)?;
    let field = field(engine, db)?;
    let value = sonic_rs::to_string(row)?;
    let Some(usage) = row.usage else {
      return Ok(self.client.hset_nx(key, field, value).await?);
    };
    usage.check_month(scope.month)?;
    loop {
      let old = self.client.hget::<String>(&key, &field).await?;
      if let Some(raw) = old.as_deref() {
        let prior: Database = sonic_rs::from_str(raw)?;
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
          (&field, old.as_deref().unwrap_or_default(), &value),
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

  pub async fn usage(&self, scope: Scope, engine: &str, db: u64) -> Result<Option<Database>> {
    let value = self
      .client
      .hget::<String>(scope.key(self.id)?, field(engine, db)?)
      .await?;
    Ok(value.as_deref().map(sonic_rs::from_str).transpose()?)
  }

  /// Read many point values with bounded pipelines. Query order is preserved.
  pub async fn usage_li(&self, query_li: &[Query<'_>]) -> Result<Vec<Option<Database>>> {
    let mut out = Vec::with_capacity(query_li.len());
    for chunk in query_li.chunks(BATCH) {
      let mut pair_li = Vec::with_capacity(chunk.len());
      for query in chunk {
        pair_li.push((query.scope.key(self.id)?, field(query.engine, query.db)?));
      }
      let mut pipe = Pipe::with_cap(chunk.len());
      for (key, field) in &pair_li {
        pipe.hget(key.as_str(), field.as_str());
      }
      let raw_li: Vec<Option<String>> = pipe.query(&self.client).await?;
      if raw_li.len() != chunk.len() {
        return Err(Error::Snapshot);
      }
      for raw in raw_li {
        out.push(match raw.as_deref() {
          Some(text) => Some(sonic_rs::from_str(text)?),
          None => None,
        });
      }
    }
    Ok(out)
  }

  /// Start at zero and stop on a zero reply cursor. Fields are engine:database.
  pub async fn usage_page(
    &self,
    scope: Scope,
    cursor: u64,
  ) -> Result<(u64, Vec<(String, Database)>)> {
    let (next, page) = self
      .client
      .hscan::<String, String>(scope.key(self.id)?, cursor, ScanOpt::new().count(BATCH))
      .await?;
    let row_li = page
      .into_iter()
      .map(|(key, value)| Ok((key, sonic_rs::from_str(&value)?)))
      .collect::<Result<_>>()?;
    Ok((next, row_li))
  }
}

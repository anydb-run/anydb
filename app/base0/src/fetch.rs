//! Bounded reads of one database total and its database-user shares.
use anydb_admin::usage::{BATCH, Query, Reader, Scope, Usage as Reading};
use site_db::bill::{
  Resource, Usage,
  sync::{Share, Snapshot},
};

use crate::{Detail, Error};

fn usage(row: Reading) -> Usage {
  Usage {
    as_of_ms: row.as_of_ms,
    cpu_ns: row.cpu_ns,
    storage_byte: row.storage_byte,
    storage_byte_sec: row.storage_byte_sec,
  }
}

pub(crate) async fn snapshot(
  reader: &Reader,
  month: u32,
  r: Resource<'_>,
  detail: Detail<'_>,
) -> Result<Snapshot, Error> {
  let total = reader
    .usage(Scope { month, user: None }, r.engine, r.db_id)
    .await?
    .ok_or(Error::Missing)?;
  let label = total.name;
  let total = usage(total.usage.ok_or(Error::Pending)?);
  let mut share_li = Vec::new();
  if let Detail::User(user_li) = detail {
    if user_li.is_empty() {
      return Err(Error::Manifest);
    }
    share_li.reserve_exact(user_li.len());
    for chunk in user_li.chunks(BATCH) {
      let query_li = chunk
        .iter()
        .map(|&user_id| Query {
          scope: Scope {
            month,
            user: Some(user_id),
          },
          engine: r.engine,
          db: r.db_id,
        })
        .collect::<Vec<_>>();
      let row_li = reader.usage_li(&query_li).await?;
      for (&user_id, row) in chunk.iter().zip(row_li) {
        let row = row.ok_or(Error::Missing)?;
        let part = usage(row.usage.ok_or(Error::Pending)?);
        if row.name != label || part.as_of_ms != total.as_of_ms {
          return Err(Error::Snapshot);
        }
        share_li.push(Share {
          user_id,
          usage: part,
        });
      }
    }
  }
  Ok(Snapshot {
    label,
    usage: total,
    share_li,
  })
}

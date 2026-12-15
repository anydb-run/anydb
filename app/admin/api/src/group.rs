use hivk::{Client, Cmd, Exec, Pipe};
use itoa::Buffer;

use crate::{
  Admin, Org,
  error::{Error, Result},
  prefix,
};

pub(crate) const GROUP: &str = "cpu:group";
pub(crate) const FREE: &str = "free";
const DEFAULT: [(&str, u32); 2] = [(FREE, 100), ("paid", 30_000)];

pub(crate) fn grant_key(id: u64) -> String {
  prefix("cpu:org:", id)
}

pub(crate) fn user_prefix(id: u64) -> String {
  prefix("cpu:user:", id) + ":"
}

fn user_key(id: u64, user: u64) -> String {
  user_prefix(id) + Buffer::new().format(user)
}

// Read grants, selections and limits in one snapshot, even during revocation.
// Return raw strings to enforce the same integer rules as a direct HGET.
const POLICY: &str = r"
local names = redis.call('SINTER', KEYS[2], KEYS[3])
if #names == 0 then names = {ARGV[1]} end
local limits = {}
for i, name in ipairs(names) do
  limits[i] = redis.call('HGET', KEYS[1], name)
end
return limits
";

pub(super) async fn read_policy(client: &Client, owner: Option<(u64, u64)>) -> Result<u32> {
  let Some((org, user)) = owner else {
    return group_cpu_ms(client, FREE).await;
  };
  let cmd = Cmd::new("EVAL_RO")
    .arg(POLICY)
    .arg(3)
    .key(GROUP)
    .key(grant_key(org))
    .key(user_key(org, user))
    .arg(FREE);
  max_limit(client.exec::<Vec<Option<u32>>>(cmd).await?)
}

async fn group_cpu_ms(client: &Client, name: &str) -> Result<u32> {
  max_limit([client.hget::<u32>(GROUP, name).await?])
}

fn max_limit(values: impl IntoIterator<Item = Option<u32>>) -> Result<u32> {
  let mut max = 0;
  for value in values {
    let ms = value.ok_or(Error::Group)?;
    if ms == 0 {
      return Err(Error::Budget);
    }
    max = max.max(ms);
  }
  if max == 0 {
    return Err(Error::Group);
  }
  Ok(max)
}

impl Admin {
  /// Seed missing groups without resetting operator changes.
  pub async fn init(&self) -> Result<()> {
    let mut pipe = Pipe::with_cap(DEFAULT.len());
    for (name, ms) in DEFAULT {
      pipe.cmd(Cmd::new("HSETNX").key(GROUP).arg(name).arg(ms));
    }
    pipe.exec(&self.client).await?;
    Ok(())
  }

  pub async fn set_group(&self, name: &str, cpu_ms: u32) -> Result<()> {
    if name.trim().is_empty() {
      return Err(Error::Group);
    }
    if cpu_ms == 0 {
      return Err(Error::Budget);
    }
    self.client.hset(GROUP, name, cpu_ms).await?;
    Ok(())
  }

  pub async fn grant_group(&self, id: u64, name: &str) -> Result<bool> {
    group_cpu_ms(&self.client, name).await?;
    Ok(self.client.sadd(grant_key(id), name).await? != 0)
  }

  /// Suspend the group for every user without rewriting individual selections.
  pub async fn revoke_group(&self, id: u64, name: &str) -> Result<bool> {
    Ok(self.client.srem(grant_key(id), name).await? != 0)
  }
}

impl Org {
  pub async fn group_cpu_ms(&self, name: &str) -> Result<u32> {
    group_cpu_ms(&self.client, name).await
  }

  pub async fn group_li(&self) -> Result<Vec<String>> {
    Ok(self.client.smember_li(grant_key(self.id)).await?)
  }

  pub async fn add_user_group(&self, user: u64, name: &str) -> Result<bool> {
    if !self.client.sismember(grant_key(self.id), name).await? {
      return Err(Error::NotGranted);
    }
    Ok(self.client.sadd(user_key(self.id, user), name).await? != 0)
  }

  pub async fn remove_user_group(&self, user: u64, name: &str) -> Result<bool> {
    Ok(self.client.srem(user_key(self.id, user), name).await? != 0)
  }

  /// Always intersect with platform grants, even for direct Valkey writers.
  pub async fn user_group_li(&self, user: u64) -> Result<Vec<String>> {
    Ok(
      self
        .client
        .sinter(&[grant_key(self.id), user_key(self.id, user)])
        .await?,
    )
  }

  /// Resolve policy at login or on refresh, outside the query path.
  pub async fn user_cpu_ms(&self, user: u64) -> Result<u32> {
    let group_li = self.user_group_li(user).await?;
    if group_li.is_empty() {
      return self.group_cpu_ms(FREE).await;
    }
    max_limit(self.client.hmget::<u32, _>(GROUP, &group_li).await?)
  }
}

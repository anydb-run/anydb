//! Password-authenticated management of a dedicated AnyDB metadata Valkey.
pub mod error;
mod group;
pub mod usage;

use std::path::Path;

use hivk::{AclExec, AclSelector, AclUserSpec, Client, Conf, Exec};
use itoa::Buffer;
use sha2::{Digest, Sha256};

use crate::{
  error::{Error, Result},
  group::{GROUP, grant_key, user_prefix},
  usage::reader_login,
};

const POLICY_LOGIN: &str = "policy";

/// Read-only account shared by the daemon workers, isolated from billing.
pub struct PolicyReader {
  client: Client,
}

impl PolicyReader {
  pub async fn connect(conf: Conf, password: &[u8]) -> Result<Self> {
    Ok(Self {
      client: connect(conf, POLICY_LOGIN, password).await?,
    })
  }

  pub async fn local(socket: &Path, password: &[u8]) -> Result<Self> {
    let mut conf = Conf::new();
    conf.unix(socket);
    Self::connect(conf, password).await
  }

  /// Unbound logins resolve only the configured default, never a numeric role ID.
  pub async fn cpu_ms(&self, owner: Option<(u64, u64)>) -> Result<u32> {
    let tenant = Tenant {
      client: self.client.clone(),
      id: owner.map_or(0, |(id, _)| id),
    };
    match owner {
      Some((_, user)) => tenant.user_cpu_ms(user).await,
      None => tenant.group_cpu_ms(group::FREE).await,
    }
  }
}

pub struct Admin {
  client: Client,
}

/// A tenant administrator, never an individual database login.
pub struct Tenant {
  client: Client,
  id: u64,
}

fn prefix(kind: &str, id: u64) -> String {
  [kind, Buffer::new().format(id)].concat()
}

fn login(id: u64) -> String {
  prefix("tenant-", id)
}

async fn connect(mut conf: Conf, user: &str, password: &[u8]) -> Result<Client> {
  if user.is_empty() || password.is_empty() {
    return Err(Error::Credential);
  }
  Ok(conf.db(0).user(user).passwd(password).connect().await?)
}

impl Admin {
  pub async fn connect(conf: Conf, user: &str, password: &[u8]) -> Result<Self> {
    Ok(Self {
      client: connect(conf, user, password).await?,
    })
  }

  /// Reuse the platform connection for operations on one tenant.
  pub fn tenant(&self, id: u64) -> Tenant {
    Tenant {
      client: self.client.clone(),
      id,
    }
  }

  /// Rotate the daemon credential without granting access to usage or group writes.
  pub async fn set_policy_password(&self, password: &[u8]) -> Result<()> {
    let mut spec = Self::account(password)?;
    spec
      .key(GROUP)
      .key("cpu:tenant:*")
      .key("cpu:user:*")
      .allow_cmd("hget")
      .allow_cmd("hmget")
      .allow_cmd("sinter");
    self.install(String::from(POLICY_LOGIN), spec).await
  }

  /// Replace this tenant administrator's credentials and disconnect old sessions.
  /// Persist ACL changes separately according to the server deployment.
  pub async fn set_tenant_password(&self, id: u64, password: &[u8]) -> Result<()> {
    let user_key = user_prefix(id) + "*";
    let mut write = AclSelector::new();
    write.key(&user_key).allow_cmd("sadd").allow_cmd("srem");
    let mut spec = Self::account(password)?;
    spec
      .key(GROUP)
      .key(&grant_key(id))
      .key(&user_key)
      .allow_cmd("hget")
      .allow_cmd("hmget")
      .allow_cmd("smembers")
      .allow_cmd("sismember")
      .allow_cmd("sinter")
      .selector(&write);
    self.install(login(id), spec).await
  }

  /// Run on the billing server with its provisioning account, not the publisher.
  pub async fn set_reader_password(&self, id: u64, password: &[u8]) -> Result<()> {
    let mut spec = Self::account(password)?;
    spec
      .key(&(prefix("usage:", id) + ":*"))
      .allow_cmd("hget")
      .allow_cmd("hscan");
    self.install(reader_login(id), spec).await
  }

  fn account(password: &[u8]) -> Result<AclUserSpec> {
    if password.is_empty() {
      return Err(Error::Credential);
    }
    let mut spec = AclUserSpec::new();
    spec
      .reset()
      .on()
      .passwd_hash(&hex::encode(Sha256::digest(password)));
    Ok(spec)
  }

  async fn install(&self, name: String, spec: AclUserSpec) -> Result<()> {
    self.client.acl_set_user(&name, &spec).await?;
    self.client.client_kill_user(&name).await?;
    Ok(())
  }
}

impl Tenant {
  pub async fn connect(conf: Conf, id: u64, password: &[u8]) -> Result<Self> {
    Ok(Self {
      client: connect(conf, &login(id), password).await?,
      id,
    })
  }
}

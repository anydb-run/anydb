//! PostgreSQL provisioning adapter for database seed metadata installation.

use core::str::from_utf8;

use anydb_autoid::{AutoIdCfg, KvAutoIdStore, SysIdAllocator};
use anydb_base::{AuthCredential, DatabaseId, MetaUsageCtx, OrgId, RoleId, TimeoutBudget};
use anydb_catalog::Catalog;
use anydb_pg_proto::{SCRAM_DEFAULT_ITERATION, ServerSecret};
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceId;

use super::database::install_database_seed;
use crate::{Error, Result};

/// Parameters for provisioning one PostgreSQL database descriptor and seed objects.
pub struct PgDbInstall<'a> {
  /// Owning organization identifier.
  pub org_id: OrgId,
  /// Logical database identifier.
  pub db_id: DatabaseId,
  /// Owner role identifier.
  pub role_id: RoleId,
  /// Physical PostgreSQL database name.
  pub physical_name: &'a str,
  /// Whether the seed metadata was already published (`check_database_seed` only).
  pub ready: bool,
}

/// PostgreSQL database catalog provisioning helper.
pub struct PgProvision<B: KvStore + Clone + 'static> {
  client: B,
  keyspace: KeyspaceId,
  meta_usage: MetaUsageCtx,
}

impl<B: KvStore + Clone + 'static> PgProvision<B> {
  /// Creates a new provisioning helper bound to `client` and `keyspace`.
  pub fn new(client: B, keyspace: KeyspaceId) -> Self {
    Self {
      client,
      keyspace,
      meta_usage: MetaUsageCtx::new(),
    }
  }

  /// Routes provisioned catalog deltas into an explicit metadata context.
  #[must_use]
  pub fn with_meta_usage(mut self, meta_usage: MetaUsageCtx) -> Self {
    self.meta_usage = meta_usage;
    self
  }

  /// Keyspace identifier owned by this provisioning adapter.
  #[inline]
  #[must_use]
  pub const fn keyspace_id(&self) -> u32 {
    self.keyspace.get()
  }

  /// Validates a raw SCRAM verifier string.
  pub fn credential(&self, verifier: &[u8]) -> Result<AuthCredential> {
    scram(verifier).map(AuthCredential::ScramSha256)
  }

  /// Whether `credential` represents a valid PostgreSQL login verifier.
  #[inline]
  #[must_use]
  pub fn valid_login(&self, credential: &AuthCredential) -> bool {
    credential.scram_bytes().is_some()
  }

  /// Seeds one PostgreSQL database descriptor, `public` schema, and strict ACL marker.
  pub async fn install_db(&self, req: PgDbInstall<'_>, budget: TimeoutBudget) -> Result<()> {
    let catalog =
      Catalog::with_capacity_and_meta_usage(self.client.clone(), 1, self.meta_usage.clone())?;
    let sys_id = SysIdAllocator::new(
      KvAutoIdStore::new(self.client.clone()),
      AutoIdCfg::default(),
    )
    .map_err(Error::from)?;
    install_database_seed(&catalog, &sys_id, req, budget)
      .await
      .map(|_| ())
  }
}

fn scram(verifier: &[u8]) -> Result<Vec<u8>> {
  let text = from_utf8(verifier)
    .map_err(|_| Error::Config(Box::new(String::from("invalid UTF-8 credential"))))?;
  let secret = ServerSecret::parse(text)
    .map_err(|_| Error::Config(Box::new(String::from("invalid SCRAM verifier"))))?;
  if secret.iteration_count() < SCRAM_DEFAULT_ITERATION {
    return Err(Error::Config(Box::new(String::from(
      "SCRAM iteration count below minimum",
    ))));
  }
  Ok(secret.encode().into_bytes())
}

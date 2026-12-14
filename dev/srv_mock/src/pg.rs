//! Deterministic PostgreSQL defaults of the mock daemon.

use std::env::var;

use anydb::{
  EngineCtx,
  instance::{DEFAULT_ROLE, DEFAULT_TENANT},
};
use anydb_base::{EngineKind, TimeoutBudget};
use anydb_kv::KvClient;
use anydb_pg_proto::ServerSecret;
use anydb_srv::error::{Error, Result};

/// Seeds the password of the default role when the cluster stores none yet.
///
/// The local daemon reads `ANYDB_POSTGRESQL_PASSWORD` and falls back to the shared
/// compatibility default, so `psql` and every compat runner authenticate
/// without a manual provisioning step.
pub async fn seed_default_password(engine: &EngineCtx<impl KvClient>) -> Result<()> {
  let Some(tenant_id) = engine.probe().dir.borrow().tenant(DEFAULT_TENANT) else {
    return Ok(());
  };
  let Some(mut role) = engine
    .tenant_store()
    .map_err(|err| Error::Server(err.to_string()))?
    .get_role_by_name(
      tenant_id,
      EngineKind::Pg,
      DEFAULT_ROLE,
      TimeoutBudget::empty(),
    )
    .await
    .map_err(|err| Error::Server(err.to_string()))?
  else {
    return Ok(());
  };
  if role.scram_verifier().is_some() {
    return Ok(());
  }
  let pass = var("ANYDB_POSTGRESQL_PASSWORD").unwrap_or_else(|_| String::from("secret"));
  let secret = ServerSecret::from_password(pass.as_bytes(), b"anydb-salt", 4096)
    .map_err(|err| Error::Server(err.to_string()))?;
  role.set_scram_verifier(Some(secret.encode().into_bytes()));
  engine
    .alter_role(&role)
    .await
    .map_err(|err| Error::Server(err.to_string()))?;
  Ok(())
}

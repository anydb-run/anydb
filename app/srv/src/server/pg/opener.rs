//! Session and replication opener of one PostgreSQL worker core.

use core::time::Duration;
use std::{env::var, rc::Rc};

use anydb::{
  EmbedReplBackend, EmbedSqlSession, EngineCtx,
  instance::{DEFAULT_ROLE, DEFAULT_TENANT},
};
use anydb_base::{EngineKind, TimeoutBudget};
use anydb_engine_spi::SessionIdentity;
use anydb_pg_proto::{PgResult, ServerSecret};
use anydb_pg_repl::{PgReplService, ReplConfig};
use anydb_pg_server::SessionOpenSpi;

use crate::error::{Error, Result};

/// Seeds the mock cluster password of the default role.
pub(super) async fn seed_mock_password(engine: &EngineCtx) -> Result<()> {
  let Some(tenant_id) = engine.dir.borrow().tenant(DEFAULT_TENANT) else {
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
  let pass = var("ANYDB_PASSWORD").unwrap_or_else(|_| String::from("secret"));
  let secret = ServerSecret::from_password(pass.as_bytes(), b"anydb-salt", 4096)
    .map_err(|err| Error::Server(err.to_string()))?;
  role.set_scram_verifier(Some(secret.encode().into_bytes()));
  engine
    .alter_role(&role)
    .await
    .map_err(|err| Error::Server(err.to_string()))?;
  Ok(())
}

/// Opens the engine-side session and replication handles of accepted logins.
pub struct TikvOpener {
  engine: Rc<EngineCtx>,
}

impl TikvOpener {
  /// Binds the opener to one core's engine.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx>) -> Self {
    Self { engine }
  }
}

impl SessionOpenSpi for TikvOpener {
  type Session = EmbedSqlSession;
  type Repl = PgReplService<EmbedReplBackend>;

  async fn open_session(
    &mut self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    self
      .engine
      .validate_session_access(auth, false, TimeoutBudget::empty())
      .await?;
    Ok(EmbedSqlSession::new(Rc::clone(&self.engine), auth.clone()).with_bypass_rls(bypass_rls))
  }

  async fn open_repl(&mut self, auth: &SessionIdentity) -> PgResult<Self::Repl> {
    self
      .engine
      .validate_session_access(auth, true, TimeoutBudget::empty())
      .await?;
    let backend = self
      .engine
      .repl_backend(auth.tenant_id.get(), auth.db_id.get())
      .with_idle_poll(Duration::from_millis(10));
    let cfg = ReplConfig::new(auth.tenant_id, auth.db_id, auth.db_name.as_str());
    Ok(PgReplService::new(backend, cfg))
  }
}

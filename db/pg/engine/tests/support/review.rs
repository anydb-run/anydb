use std::rc::Rc;

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};

use crate::{
  auth::login,
  pl_sql::cell_str,
  support::{self, MockSession},
};

pub(super) async fn cell(session: &mut MockSession, query: &str) -> Result<String, String> {
  Ok(cell_str(session, query).await?.unwrap_or_default())
}

pub(super) async fn build(org: &str, db: &str) -> Result<MockSession, String> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
  engine
    .seed(org, db, "admin", TimeoutCeiling::default())
    .await
    .map_err(|e| e.to_string())?;
  let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org));
  let id = login(&auth, org, "admin", db).await?;
  Ok(EmbedSqlSession::new(engine, id))
}

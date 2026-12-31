use anydb_base::{PgDiag, TimeoutBudget};
use anydb_pg_engine::EmbedSqlSession;
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::KvStore;
use hio_sync::AbortSource;

pub(super) async fn run_err<
  B: KvStore + Clone + 'static,
  P: anydb_spi_tenant::TenantPlaneSpi + 'static,
>(
  session: &mut EmbedSqlSession<B, P>,
  sql_text: &str,
) -> Result<Box<PgDiag>, String> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql_text, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected query to fail: {sql_text}")),
    Err(diag) => Ok(diag),
  }
}

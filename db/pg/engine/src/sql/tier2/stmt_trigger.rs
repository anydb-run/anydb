//! Statement-level trigger firing of one embedded session.

use anydb_base::DatabaseId;
use anydb_spi_tenant::TenantPlaneSpi;

use super::*;
#[cfg(feature = "cron")]
use crate::engine::cron::keyed_cron_future;
use crate::engine::{OrgId, mail::keyed_mail_future};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Fires statement triggers of `event` and `timing` against a live session transaction.
  pub(crate) async fn fire_statement(
    &mut self,
    req: SessionStmtTriggerReq<'_>,
  ) -> Result<u64, String> {
    #[cfg(feature = "cron")]
    let cron_key = self.cron_key();
    let mail_key = self.mail_key();
    let fut = async {
      let SessionStmtTriggerReq {
        table_id,
        meta,
        event,
        timing,
        budget,
        abort,
      } = req;
      let explicit = self.txn.state == TransactionStatus::InTransaction;
      if self.txn.shared.is_none() {
        let txn = self
          .begin_txn_with(budget, self.default_isolation_level())
          .await
          .map_err(|err| err.message)?;
        self.txn.shared = Some(SqlTxnOwner::new(txn));
      }
      let Some(txn_handle) = self.txn.shared.as_ref().map(SqlTxnOwner::handle) else {
        return Err(String::from("transaction was not started"));
      };
      let mut host = self
        .build_routine_host(
          txn_handle.clone(),
          self.identity.auth.clone(),
          self.identity.bypass_rls,
          budget,
          abort,
        )
        .await
        .map_err(|err| err.message)?;
      #[cfg(feature = "cron")]
      let _cron_txn = self
        .engine
        .cron
        .bind_txn(self.cron_key(), txn_handle.clone());
      let _mail_txn =
        self
          .engine
          .mail
          .bind_txn(self.mail_key(), txn_handle, self.identity.auth.clone());
      let mut spill = HioSpill::default().with_tenant_id(meta.org_id.get());
      let res = self
        .engine
        .tier2
        .fire_statement_with_host(StmtTriggerReq::<B, P> {
          table_id,
          meta,
          event,
          timing,
          host: &mut host,
          capture: None,
          spill: &mut spill,
          engine: &self.engine,
          budget,
          abort,
        })
        .await;
      let cnt = match res {
        Ok(cnt) => cnt,
        Err(err) => {
          if host.ddl_changed.get() {
            self.engine.bump_catalog_epoch(
              OrgId::new(self.identity.auth.tenant_id.get()),
              DatabaseId::new(self.identity.auth.db_id.get()),
              None,
            );
            self.plan.cached_catalog = None;
          }
          if !explicit && let Err(cleanup_err) = self.reset_txn_after_abort(budget, true).await {
            log::debug!("aborted trigger cleanup reported: {cleanup_err:?}");
          }
          return Err(err.to_string());
        }
      };
      if let Err(err) = self
        .finish_host_effects(&host, budget, abort, explicit)
        .await
      {
        if !explicit && let Err(cleanup_err) = self.reset_txn_after_abort(budget, true).await {
          log::debug!("aborted trigger cleanup reported: {cleanup_err:?}");
        }
        return Err(err.message.to_string());
      }
      if !explicit && self.txn.shared.is_some() {
        self
          .finish_autocommit_txn(txn::control::AutocommitFinishReq {
            budget,
            abort,
            fence_li: &[],
            fence_armed: false,
            fast_committed: false,
            clear_cursors: true,
          })
          .await
          .map_err(|err| err.message.to_string())?;
      }
      Ok(cnt)
    };
    #[cfg(feature = "cron")]
    {
      keyed_mail_future(mail_key, keyed_cron_future(cron_key, fut)).await
    }
    #[cfg(not(feature = "cron"))]
    {
      keyed_mail_future(mail_key, fut).await
    }
  }
}

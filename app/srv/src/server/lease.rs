//! Shared durable connection-lease renewal for every engine auth plane.
//!
//! PostgreSQL, MariaDB and Valkey each own a per-core [`TenantPlane`], but the
//! periodic renewal contract is identical: extend every live quota slice close
//! to expiry, re-fence an expired one, and expire disconnect-grace rows even
//! when no active lease remains. The engine auth types expose that plane
//! through [`LeaseAuth`], so one task drives all of them.

use core::{future::Future, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_net::Shutdown;
use anydb_tenant::{LEASE_RENEW_MARGIN_MS, Result as TenantResult};
use hio::{
  select, spawn_local,
  sync::{AbortSource, AbortToken},
  time::sleep,
};

/// Interval between durable connection lease renewals.
const LEASE_RENEW_STEP: Duration = Duration::from_millis(LEASE_RENEW_MARGIN_MS / 2);

/// Borrowed lease plane of one engine authentication adapter.
pub(crate) trait LeaseAuth {
  /// Number of quota scopes currently holding at least one connection.
  fn lease_cnt(&self) -> usize;

  /// Renews or re-fences every active durable lease slice.
  fn renew_li(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>>;

  /// Releases every idle slice whose disconnect grace has elapsed.
  fn flush_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>>;
}

/// Renews the durable connection slices of one engine core until `stop` latches.
pub(crate) fn spawn_lease_renew_task<A: LeaseAuth + 'static>(
  auth: Rc<A>,
  engine: &'static str,
  stop: &Shutdown,
) {
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let renew_stop = stop.clone();
  spawn_local(async move {
    select(
      async {
        loop {
          sleep(LEASE_RENEW_STEP).await;
          let budget = TimeoutBudget::new(Some(Instant::now() + LEASE_RENEW_STEP), None, None);
          if auth.lease_cnt() > 0
            && let Err(err) = auth.renew_li(budget, &abort_tok).await
          {
            log::debug!("anydbd: {engine} connection lease renewal failed: {err}");
          }
          // Expire slices kept for the disconnect grace even when no active
          // lease remains, so an idle core returns its quota instead of pinning it.
          if let Err(err) = auth.flush_grace(budget, &abort_tok).await {
            log::debug!("anydbd: {engine} disconnect grace flush failed: {err}");
          }
        }
      },
      async {
        renew_stop.wait().await;
        abort_src.abort();
      },
    )
    .await;
  });
}

#[cfg(feature = "pg")]
impl LeaseAuth for anydb::PgTenantAuth {
  #[inline]
  fn lease_cnt(&self) -> usize {
    self.active_lease_cnt()
  }

  #[inline]
  fn renew_li(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>> {
    self.renew_active_lease_li(budget, abort)
  }

  #[inline]
  fn flush_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>> {
    self.flush_disconnect_grace(budget, abort)
  }
}

#[cfg(all(feature = "mariadb", feature = "mock"))]
impl<L, S> LeaseAuth for anydb_mariadb_server::MariaDbAuth<L, S>
where
  L: anydb_tenant::TenantLoader,
  S: anydb_tenant::ConnLeaseStore,
{
  #[inline]
  fn lease_cnt(&self) -> usize {
    self.plane().active_lease_cnt()
  }

  #[inline]
  fn renew_li(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>> {
    self.plane().renew_active_lease_li(budget, abort)
  }

  #[inline]
  fn flush_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>> {
    self.plane().flush_disconnect_grace(budget, abort)
  }
}

#[cfg(feature = "valkey")]
impl<L, S> LeaseAuth for anydb_valkey_server::ValkeyAuth<L, S>
where
  L: anydb_tenant::TenantLoader,
  S: anydb_tenant::ConnLeaseStore,
{
  #[inline]
  fn lease_cnt(&self) -> usize {
    self.plane().active_lease_cnt()
  }

  #[inline]
  fn renew_li(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>> {
    self.plane().renew_active_lease_li(budget, abort)
  }

  #[inline]
  fn flush_grace(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = TenantResult<usize>> {
    self.plane().flush_disconnect_grace(budget, abort)
  }
}

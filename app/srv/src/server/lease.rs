//! Shared durable connection-lease renewal for every engine auth plane.
//!
//! PostgreSQL, MariaDB and Valkey each own a per-core [`TenantPlane`], but the
//! renewal contract is identical: extend every live quota slice close to
//! expiry, re-fence an expired one, and expire disconnect-grace rows even when
//! no active lease remains. The engine auth types expose that plane through
//! [`LeaseAuth`], so one task drives all of them.
//!
//! The loop never polls: while leases are live it sleeps exactly one renewal
//! window (half the lease margin) with no wake tap registered, so a busy core
//! never re-enters the task per network event. Once the core goes idle the tap
//! is registered again, so the next real event on the core — a login that
//! creates a lease — triggers one recheck.

use core::{future::Future, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_net::Shutdown;
use anydb_tenant::{LEASE_RENEW_MARGIN_MS, Result as TenantResult};
use hio::{
  Either, select, spawn_local,
  sync::{AbortSource, AbortToken},
  time::sleep,
};

use super::hook::WakeTap;

/// Renewal window of one durable connection lease.
///
/// A task only arms this window while a lease is live or a disconnect grace
/// might still be pending, so an idle core keeps no lease timer at all.
const LEASE_RENEW_STEP: Duration = Duration::from_millis(LEASE_RENEW_MARGIN_MS / 2);

/// Borrowed lease plane of one engine authentication adapter.
pub trait LeaseAuth {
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
pub fn spawn_lease_renew_task<A: LeaseAuth + 'static>(
  auth: Rc<A>,
  engine: &'static str,
  stop: &Shutdown,
) {
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let renew_stop = stop.clone();
  spawn_local(async move {
    // The tap exists only while the core is idle; the renewal window below is
    // always armed with it dropped.
    let mut tap: Option<WakeTap> = None;
    let mut was_active = false;
    loop {
      let budget = TimeoutBudget::new(Some(Instant::now() + LEASE_RENEW_STEP), None, None);
      let active = auth.lease_cnt() > 0;
      if active && let Err(err) = auth.renew_li(budget, &abort_tok).await {
        log::debug!("anydbd: {engine} connection lease renewal failed: {err}");
      }
      let released = match auth.flush_grace(budget, &abort_tok).await {
        Ok(released) => released,
        Err(err) => {
          log::debug!("anydbd: {engine} disconnect grace flush failed: {err}");
          0
        }
      };
      // Stay armed for one more window after the last live lease so a slice
      // that just entered the disconnect grace gets flushed exactly once more;
      // with no lease and no pending grace the task parks on the next core
      // wake, which a fresh login always produces.
      let keep_timer = active || was_active || released > 0;
      was_active = active;
      let stop_hit = if keep_timer {
        tap = None;
        matches!(
          select(renew_stop.wait(), sleep(LEASE_RENEW_STEP)).await,
          Either::Left(())
        )
      } else {
        let idle_tap = tap.get_or_insert_with(WakeTap::register);
        matches!(
          select(renew_stop.wait(), idle_tap.wait()).await,
          Either::Left(())
        )
      };
      if stop_hit {
        abort_src.abort();
        break;
      }
    }
  });
}

#[cfg(feature = "pg")]
impl<B: anydb_kv::KvClient> LeaseAuth for anydb::PgTenantAuth<B> {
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

#[cfg(feature = "mariadb")]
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

//! One assigned inbound link per tenant on the first SQL worker.
use std::{net::SocketAddr, rc::Rc, time::Duration};

use anydb_base::{OrgId, now_ms};
use anydb_net::Shutdown;
use anydb_spi_kv::KvStore;
use anydb_spi_type::TenantId;
use anydb_tenant::TenantPlane;
use anydb_valkey_engine::{
  ReplicaAuth, ReplicaCfg,
  replica::{
    GenerationTracker, LeaseToken, Receiver, ReclaimCfg, reclaim_generations, release_lease,
    renew_lease, try_acquire_lease,
  },
  replica_connect, replicaof_run,
};
use hio_ctrl::ExpBackoff;
use hio_exec::{Either, cold_pin, select, sleep};

use crate::error::{Error, Result};

const CHECK_INTERVAL: Duration = Duration::from_secs(15);
/// Lifetime of the single-writer replica lease.
///
/// The link's default 60 s progress timeout is longer than this lease: a short
/// stall keeps the lease renewing, while a silent primary ends the link after
/// the budget so the `maintain` branch below is dropped and renewal stops.
const LEASE_TTL_MS: u64 = 15_000;
/// Renewal cadence of the replica lease.
const RENEW_INTERVAL: Duration = Duration::from_millis(LEASE_TTL_MS / 3);
/// Cadence of the bounded background generation reclaim of one tenant.
const RECLAIM_INTERVAL: Duration = Duration::from_secs(5);

/// Inputs of one supervised tenant replica follower.
pub(super) struct FollowArgs<B: KvStore> {
  pub(super) plane: Rc<TenantPlane<B>>,
  pub(super) kv: B,
  pub(super) id: u64,
  pub(super) node_id: u64,
  pub(super) allowed: SocketAddr,
  pub(super) local: SocketAddr,
  pub(super) stop: Shutdown,
}

/// Why a supervised replica connection must end.
enum Wake {
  /// The lease expired or was taken over by another node.
  LeaseLost,
  /// The configured replication source changed or was revoked.
  SourceChanged,
}

async fn release<B: KvStore>(kv: &B, org: OrgId, resource: u64, token: LeaseToken, id: u64) {
  if let Err(err) = release_lease(kv, org, resource, token).await {
    log::warn!("Valkey lease release failed for tenant {id}: {err}");
  }
}

/// Sleeps for `dur` unless shutdown fires first; returns true when stopped.
async fn wait_or_stop(stop: &Shutdown, dur: Duration) -> bool {
  matches!(select(stop.wait(), sleep(dur)).await, Either::Left(()))
}

/// Reclaims retired generations and orphaned staging snapshots of one tenant.
///
/// The loop keeps running while the replication binding is absent, so the last
/// generations of a resource still finish reclaiming after it is unbound.
async fn reclaim_loop<B: KvStore>(kv: B, org: OrgId, tracker: GenerationTracker, stop: Shutdown) {
  loop {
    if stop.hit() {
      return;
    }
    match cold_pin(|| reclaim_generations(&kv, org, &tracker, ReclaimCfg::default())).await {
      Ok(outcome_li) => {
        for outcome in outcome_li {
          if outcome.deleted > 0 {
            log::debug!(
              "Valkey reclaimed generation {} of tenant {}: {} keys",
              outcome.generation,
              org.get(),
              outcome.deleted
            );
          }
        }
      }
      Err(err) => log::warn!(
        "Valkey generation reclaim failed for tenant {}: {err}",
        org.get()
      ),
    }
    if wait_or_stop(&stop, RECLAIM_INTERVAL).await {
      return;
    }
  }
}

pub(super) async fn follow<B: KvStore + Clone + 'static>(args: FollowArgs<B>) -> Result<()> {
  let FollowArgs {
    plane,
    kv,
    id,
    node_id,
    allowed,
    local,
    stop,
  } = args;
  let tenant =
    TenantId::new(id).ok_or_else(|| Error::Invalid(String::from("invalid replica tenant")))?;
  if local.port() == 0
    || local == allowed
    || (local.port() == allowed.port() && local.ip().is_unspecified())
  {
    return Err(Error::Invalid(String::from(
      "invalid Valkey replication endpoint",
    )));
  }
  let backoff = ExpBackoff::from_duration(Duration::from_secs(1), Duration::from_secs(60));
  let mut attempt = 0;
  let abort = stop.abort_token();
  let tracker = GenerationTracker::new();
  let run = async {
    loop {
      if stop.hit() {
        return;
      }
      let (resource, host, port) = match plane.valkey_source(tenant).await {
        Ok(Some(source)) => source,
        Ok(None) => {
          if wait_or_stop(&stop, CHECK_INTERVAL).await {
            return;
          }
          continue;
        }
        Err(err) => {
          log::warn!("Valkey source lookup failed for tenant {id}: {err}");
          if wait_or_stop(&stop, backoff.equal_jitter_delay(attempt)).await {
            return;
          }
          attempt = attempt.saturating_add(1);
          continue;
        }
      };
      if host != allowed.ip().to_string() || port != allowed.port() {
        if wait_or_stop(&stop, CHECK_INTERVAL).await {
          return;
        }
        continue;
      }
      let org = OrgId::new(id);
      let resource_id = resource.get();
      let token =
        match try_acquire_lease(&kv, org, resource_id, node_id, LEASE_TTL_MS, now_ms()).await {
          Ok(Some(token)) => token,
          Ok(None) => {
            if wait_or_stop(&stop, backoff.equal_jitter_delay(attempt)).await {
              return;
            }
            attempt = attempt.saturating_add(1);
            continue;
          }
          Err(err) => {
            log::warn!("Valkey lease acquire failed for tenant {id}: {err}");
            if wait_or_stop(&stop, backoff.equal_jitter_delay(attempt)).await {
              return;
            }
            attempt = attempt.saturating_add(1);
            continue;
          }
        };
      // Resolve the credential reference only after the allowed endpoint check
      // and lease acquisition; a revoked or rotated credential fails closed.
      let (source, auth) = match plane.valkey_source_auth(tenant).await {
        Ok(Some((r, h, p, auth))) if r == resource && h == host && p == port => {
          (format!("{h}:{p}"), auth)
        }
        Ok(_) => {
          release(&kv, org, resource_id, token, id).await;
          if wait_or_stop(&stop, CHECK_INTERVAL).await {
            return;
          }
          continue;
        }
        Err(err) => {
          log::warn!("Valkey replica credential rejected for tenant {id}: {err}");
          release(&kv, org, resource_id, token, id).await;
          if wait_or_stop(&stop, backoff.equal_jitter_delay(attempt)).await {
            return;
          }
          attempt = attempt.saturating_add(1);
          continue;
        }
      };
      // Keep only the rotation-detection tag; the cleartext password never
      // leaves the connection handshake.
      let auth_tag: Option<(u64, Option<String>, [u8; 32])> = auth
        .as_ref()
        .map(|a| (a.credential_id, a.user.clone(), a.fingerprint));
      let conn = abort.child();
      let conn_abort = conn.token();
      let connected = cold_pin(|| async {
        let rx = Receiver::open_for_tracked(&kv, org, resource_id, &source, tracker.clone())
          .await?
          .with_lease(token);
        let mut cfg = ReplicaCfg::new(&host, port, local.port());
        if let Some(auth) = auth {
          cfg = cfg.with_auth(ReplicaAuth {
            user: auth.user,
            password: auth.password,
          });
        }
        cfg.checkpoint = rx.checkpoint().map(|c| c.pos);
        let stream = replica_connect(&cfg, &conn_abort).await?;
        cold_pin(|| replicaof_run(cfg, stream, rx, &conn_abort)).await
      });
      let changed = async {
        loop {
          sleep(CHECK_INTERVAL).await;
          match plane.valkey_source_auth(tenant).await {
            Ok(Some((r, h, p, auth))) => {
              let tag = auth.map(|a| (a.credential_id, a.user, a.fingerprint));
              if r != resource || h != host || p != port || tag != auth_tag {
                break;
              }
            }
            Ok(None) => break,
            Err(err) => {
              log::warn!("Valkey source auth watch failed for tenant {id}: {err}");
              break;
            }
          }
        }
        Wake::SourceChanged
      };
      let maintain = async {
        loop {
          sleep(RENEW_INTERVAL).await;
          match renew_lease(&kv, org, resource_id, token, LEASE_TTL_MS, now_ms()).await {
            Ok(true) => {}
            Ok(false) => return Wake::LeaseLost,
            Err(err) => {
              log::warn!("Valkey lease renewal failed for tenant {id}: {err}");
              return Wake::LeaseLost;
            }
          }
        }
      };
      let watch = async {
        match select(maintain, changed).await {
          Either::Left(wake) | Either::Right(wake) => wake,
        }
      };
      match select(connected, select(watch, stop.wait())).await {
        Either::Left(Ok(())) => {
          release(&kv, org, resource_id, token, id).await;
          attempt = 0;
        }
        Either::Left(Err(err)) => {
          log::warn!("Valkey replication stopped for tenant {id}: {err}");
          release(&kv, org, resource_id, token, id).await;
          if wait_or_stop(&stop, backoff.equal_jitter_delay(attempt)).await {
            return;
          }
          attempt = attempt.saturating_add(1);
        }
        Either::Right(Either::Left(Wake::SourceChanged)) => {
          conn.abort();
          release(&kv, org, resource_id, token, id).await;
          attempt = 0;
        }
        Either::Right(Either::Left(Wake::LeaseLost)) => {
          conn.abort();
          attempt = 0;
        }
        Either::Right(Either::Right(())) => {
          // The connection and receiver were dropped with the losing branch.
          conn.abort();
          release(&kv, org, resource_id, token, id).await;
          return;
        }
      }
    }
  };
  let reclaim_kv = kv.clone();
  let reclaim_tracker = tracker.clone();
  let reclaim_stop = stop.clone();
  let reclaim =
    cold_pin(move || reclaim_loop(reclaim_kv, OrgId::new(id), reclaim_tracker, reclaim_stop));
  let _ = select(run, reclaim).await;
  Ok(())
}

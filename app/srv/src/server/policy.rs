//! Read active users' group policies directly from `<prefix>_sys` outside the
//! measured database operation.
use core::{
  cell::{Cell, RefCell},
  num::NonZeroU32,
};
use std::{collections::BTreeMap, rc::Rc, time::{Duration, Instant}};

use anydb_admin_core::TiKvAdminPlane;
use anydb_base::{
  OrgId, TimeoutBudget, UserId,
  cpu::{GroupCache, GroupLookup, GroupPolicy},
};
use anydb_kv::KvClient;
use hio::{
  Either, select, spawn_local,
  sync::mpsc,
  time::timeout,
};

use super::ModuleScope;
use crate::error::Result;

const CACHE_TTL: Duration = Duration::from_secs(5);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);
/// Maximum concurrent cold policy loads per worker.
const MAX_INFLIGHT: usize = 8;
/// How long a retained last-good snapshot may be served after a failed reload.
const STALE_BACKOFF: Duration = Duration::from_millis(250);
/// Maximum age of a last-good snapshot eligible for stale service.
const STALE_MAX_GRACE: Duration = Duration::from_secs(30);
/// Upper bound of retained last-good snapshots per worker.
const STALE_CAP: usize = 4096;

thread_local! {
  static POLICY_ERROR_CNT: Cell<u64> = const { Cell::new(0) };
}

/// Total failed policy loads observed on this worker core.
#[inline]
fn policy_error_cnt() -> u64 {
  POLICY_ERROR_CNT.with(Cell::get)
}

#[inline]
fn record_policy_error() {
  POLICY_ERROR_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
}

#[derive(Clone, Copy)]
struct StalePolicy {
  at: Instant,
  limit: NonZeroU32,
  weight: NonZeroU32,
}

type PolicyKey = (OrgId, Option<UserId>);
type StaleMap = BTreeMap<PolicyKey, StalePolicy>;

impl ModuleScope {
  /// Enables CPU limits and attaches a metadata reader backed directly by `plane`.
  /// Call inside the worker runtime before accepting client requests.
  pub fn attach_policy<B: KvClient + Clone + 'static>(
    &self,
    policy: &GroupPolicy,
    plane: TiKvAdminPlane<B>,
  ) -> Result<()> {
    self.attach_policy_with_ttl(policy, plane, CACHE_TTL)
  }

  /// Attaches a metadata reader with an explicit cache TTL.
  pub fn attach_policy_with_ttl<B: KvClient + Clone + 'static>(
    &self,
    policy: &GroupPolicy,
    plane: TiKvAdminPlane<B>,
    cache_ttl: Duration,
  ) -> Result<()> {
    policy.enable();
    if let Some(cache) = self.group_cache.borrow().as_ref() {
      policy.attach(Rc::clone(cache));
      return Ok(());
    }
    let (cache, rx) = GroupCache::channel(cache_ttl);
    policy.attach(Rc::clone(&cache));
    self.group_cache.replace(Some(cache));
    spawn_policy_loader(plane, cache_ttl, rx);
    Ok(())
  }

  /// Total failed policy loads observed on this worker core.
  #[inline]
  pub fn policy_error_cnt(&self) -> u64 {
    policy_error_cnt()
  }
}

fn spawn_policy_loader<B: KvClient + Clone + 'static>(
  plane: TiKvAdminPlane<B>,
  cache_ttl: Duration,
  mut rx: mpsc::Receiver<GroupLookup>,
) {
  spawn_local(async move {
    let stale_map = Rc::new(RefCell::new(StaleMap::new()));
    let (done_tx, mut done_rx) = mpsc::channel::<()>(MAX_INFLIGHT);
    let mut active = 0_usize;
    loop {
      if active >= MAX_INFLIGHT {
        if done_rx.recv().await.is_none() {
          break;
        }
        active -= 1;
        continue;
      }
      let next = if active == 0 {
        rx.recv().await
      } else {
        match select(rx.recv(), done_rx.recv()).await {
          Either::Left(request) => request,
          Either::Right(done) => {
            if done.is_none() {
              break;
            }
            active -= 1;
            continue;
          }
        }
      };
      let Some(request) = next else {
        break;
      };
      active += 1;
      let plane = plane.clone();
      let done_tx = done_tx.clone();
      let stale_map = Rc::clone(&stale_map);
      spawn_local(async move {
        load_policy(&plane, request, cache_ttl, &stale_map).await;
        let _ = done_tx.try_send(());
      });
    }
  });
}

async fn load_policy<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  mut request: GroupLookup,
  cache_ttl: Duration,
  stale_map: &RefCell<StaleMap>,
) {
  let key = (request.org, request.owner.map(|(_, user)| user));
  let started = request.started;
  let loaded = match LOOKUP_TIMEOUT.checked_sub(started.elapsed()) {
    Some(remaining) => {
      let budget = TimeoutBudget::new(Some(started + LOOKUP_TIMEOUT), None, None);
      match timeout(
        remaining,
        plane.effective_policy(request.owner, request.org, budget),
      )
      .await
      {
        Ok(Ok(policy)) => Ok(policy),
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Err(String::from("policy lookup timed out")),
      }
    }
    None => Err(String::from("policy lookup timed out")),
  };
  match loaded {
    Ok((limit, weight)) => {
      let now = Instant::now();
      update_stale(&mut stale_map.borrow_mut(), key, StalePolicy {
        at: now,
        limit,
        weight,
      });
      request.started = now;
      request.complete_with_weight(Some(limit), weight);
    }
    Err(reason) => {
      record_policy_error();
      log::warn!(
        "anydbd: policy load failed org={} user={} error={reason}",
        request.org.get(),
        key.1.map_or(0, UserId::get),
      );
      let stale = stale_map
        .borrow()
        .get(&key)
        .copied()
        .filter(|stale| stale.at.elapsed() <= STALE_MAX_GRACE);
      match stale {
        Some(stale) => {
          // Backdate the completion so GroupCache only serves the old snapshot
          // for a short backoff instead of a full normal TTL.
          let kept_ttl = cache_ttl.saturating_sub(STALE_BACKOFF);
          request.started = Instant::now()
            .checked_sub(kept_ttl)
            .unwrap_or_else(Instant::now);
          request.complete_with_weight(Some(stale.limit), stale.weight);
        }
        None => request.complete(None),
      }
    }
  }
}

fn update_stale(map: &mut StaleMap, key: PolicyKey, policy: StalePolicy) {
  if map.len() >= STALE_CAP && !map.contains_key(&key) {
    map.retain(|_, entry| entry.at.elapsed() <= STALE_MAX_GRACE);
    while map.len() >= STALE_CAP {
      map.pop_first();
    }
  }
  map.insert(key, policy);
}

//! Read active users' group policies directly from `<prefix>_sys` outside the
//! measured database operation.
use std::{num::NonZeroU32, rc::Rc, time::Duration};

use anydb_admin_core::{GroupAdminSpi as _, TiKvAdminPlane};
use anydb_base::{
  TimeoutBudget,
  cpu::{GroupCache, GroupPolicy, ORG_WEIGHT_DEFAULT},
};
use anydb_kv::KvClient;
use hio::{spawn_local, time::timeout};

use super::ModuleScope;
use crate::error::Result;

const CACHE_TTL: Duration = Duration::from_secs(5);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);

impl ModuleScope {
  /// Enables CPU limits and attaches a metadata reader backed directly by `plane`.
  /// Call inside the worker runtime before accepting client requests.
  pub fn attach_policy<B: KvClient + Clone + 'static>(
    &self,
    policy: &GroupPolicy,
    plane: TiKvAdminPlane<B>,
  ) -> Result<()> {
    policy.enable();
    if let Some(cache) = self.group_cache.borrow().as_ref() {
      policy.attach(Rc::clone(cache));
      return Ok(());
    }
    let (cache, mut rx) = GroupCache::channel(CACHE_TTL);
    policy.attach(Rc::clone(&cache));
    self.group_cache.replace(Some(cache));
    spawn_local(async move {
      while let Some(request) = rx.recv().await {
        let Some(remaining) = LOOKUP_TIMEOUT.checked_sub(request.started.elapsed()) else {
          request.complete(None);
          continue;
        };
        let budget = TimeoutBudget::new(Some(request.started + LOOKUP_TIMEOUT), None, None);
        let limit = timeout(remaining, plane.effective_cpu_ms(request.owner, budget))
          .await
          .ok()
          .and_then(|res| res.ok())
          .and_then(NonZeroU32::new);
        let weight = if limit.is_some()
          && let Some(remaining) = LOOKUP_TIMEOUT.checked_sub(request.started.elapsed())
        {
          timeout(remaining, plane.effective_org_weight(request.org, budget))
            .await
            .ok()
            .and_then(|res| res.ok())
            .unwrap_or(ORG_WEIGHT_DEFAULT)
        } else {
          ORG_WEIGHT_DEFAULT
        };
        request.complete_with_weight(limit, weight);
      }
    });
    Ok(())
  }
}

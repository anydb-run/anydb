//! Read active users' group policies outside the measured database operation.
use std::{env, num::NonZeroU32, path::PathBuf, rc::Rc, time::Duration};

use anydb_admin::PolicyReader;
use anydb_base::cpu::{GroupCache, GroupPolicy};
use hio::{spawn_local, time::timeout};

use super::ModuleScope;
use crate::error::{Error, Result};

const CACHE_TTL: Duration = Duration::from_secs(5);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);

impl ModuleScope {
  /// Enable CPU limits and attach this worker's configured metadata reader.
  /// Call inside the worker runtime, before accepting client requests.
  pub fn attach_policy(&self, policy: &GroupPolicy) -> Result<()> {
    policy.enable();
    if let Some(cache) = self.group_cache.borrow().as_ref() {
      policy.attach(Rc::clone(cache));
      return Ok(());
    }
    let socket = env::var_os("ANYDB_POLICY_SOCKET");
    let password = env::var_os("ANYDB_POLICY_PASSWORD");
    if socket.is_none() && password.is_none() {
      return Ok(());
    }
    let (Some(socket), Some(password)) = (
      socket.filter(|v| !v.is_empty()),
      password.filter(|v| !v.is_empty()),
    ) else {
      return Err(Error::Invalid(String::from(
        "ANYDB_POLICY_SOCKET and ANYDB_POLICY_PASSWORD must both be set",
      )));
    };
    let socket = PathBuf::from(socket);
    let (cache, mut rx) = GroupCache::channel(CACHE_TTL);
    policy.attach(Rc::clone(&cache));
    self.group_cache.replace(Some(cache));
    spawn_local(async move {
      let mut reader = None;
      while let Some(request) = rx.recv().await {
        let Some(remaining) = LOOKUP_TIMEOUT.checked_sub(request.started.elapsed()) else {
          request.complete(None);
          continue;
        };
        let owner = request
          .owner
          .map(|(tenant, user)| (tenant.get(), user.get()));
        let read = async {
          if reader.is_none() {
            reader = Some(
              PolicyReader::local(&socket, password.as_encoded_bytes())
                .await
                .ok()?,
            );
          }
          NonZeroU32::new(reader.as_ref()?.cpu_ms(owner).await.ok()?)
        };
        let limit = timeout(remaining, read).await.ok().flatten();
        if limit.is_none() {
          reader = None;
        }
        request.complete(limit);
      }
    });
    Ok(())
  }
}

//! Worker-local CPU group policy cache and lookup bookkeeping.

use super::*;

type BindingMap = HashMap<(OrgId, RoleId), Rc<Cell<NonZeroU32>>>;

/// Worker-local policy, keyed only by trusted login identities. Role IDs are engine-local.
#[derive(Default)]
pub struct GroupPolicy {
  fallback: Cell<Option<NonZeroU32>>,
  granted: RefCell<BindingMap>,
  source: RefCell<Option<Rc<GroupCache>>>,
}

impl GroupPolicy {
  /// Activate group limits. A refresh must not affect a running statement.
  pub fn set_default(&self, ms: NonZeroU32) {
    self.fallback.set(Some(ms))
  }

  /// The control plane resolves membership and grants before binding the winning group.
  /// A shared handle allows a group-wide update without rewriting user entries.
  pub fn bind(&self, org: OrgId, login: RoleId, group: Option<Rc<Cell<NonZeroU32>>>) {
    let mut granted = self.granted.borrow_mut();
    if let Some(group) = group {
      granted.insert((org, login), group);
    } else {
      granted.remove(&(org, login));
    }
  }

  pub fn limit(&self, org: OrgId, login: RoleId) -> Option<NonZeroU32> {
    self
      .granted
      .borrow()
      .get(&(org, login))
      .map(|group| group.get())
      .or(self.fallback.get())
  }

  /// Attach the shared worker cache. Only the control plane owns the receiver.
  pub fn attach(&self, cache: Rc<GroupCache>) {
    self.enable();
    self.source.replace(Some(cache));
  }

  /// Returns the attached cache counters, or `None` without a metadata source.
  #[inline]
  pub fn cache_stat(&self) -> Option<GroupCacheStat> {
    self.source.borrow().as_ref().map(|cache| cache.stat())
  }

  /// A configured source is authoritative, including for unbound legacy logins.
  pub async fn resolve(
    &self,
    org: OrgId,
    login: RoleId,
    user: Option<UserId>,
  ) -> Result<Option<NonZeroU32>> {
    let cache = self.source.borrow().clone();
    if let Some(cache) = cache {
      let (limit, weight) = cache.resolve(org, user).await?;
      if org_weight(org) != weight {
        org_set_weight(org, weight);
      }
      register_resolved_org(org);
      return Ok(Some(limit));
    }
    let limit = self.limit(org, login);
    register_resolved_org(org);
    Ok(limit)
  }

  /// Enable the default group at service startup without overriding a configured policy.
  pub fn enable(&self) {
    if self.fallback.get().is_none() {
      self.fallback.set(NonZeroU32::new(1_000));
    }
  }
}

type Owner = Option<(OrgId, UserId)>;
type CacheKey = (OrgId, Option<UserId>);

#[derive(Clone, Copy)]
struct CachedPolicy {
  at: Instant,
  limit: NonZeroU32,
  weight: NonZeroU32,
}

#[derive(Clone, Copy)]
enum Response {
  Loading(Option<CachedPolicy>),
  Ready(CachedPolicy),
  Failed(Instant),
}
const CACHE_CAP: usize = 4096;
const MAX_PENDING: usize = 256;

/// One cold lookup resolved by an organization and an optional user.
pub struct GroupLookup {
  /// Authorized organization whose scheduling weight is requested.
  pub org: OrgId,
  pub owner: Owner,
  pub started: Instant,
  reply: WatchTx<Response>,
}

impl GroupLookup {
  /// A failed lookup must never grant a default or reuse a revoked group.
  pub fn complete(self, limit: Option<NonZeroU32>) {
    self.complete_with_weight(limit, ORG_WEIGHT_DEFAULT);
  }

  /// Completes the lookup with both the group CPU limit and the org weight.
  pub fn complete_with_weight(self, limit: Option<NonZeroU32>, weight: NonZeroU32) {
    let response = match limit {
      Some(limit) => Response::Ready(CachedPolicy {
        at: self.started,
        limit,
        weight,
      }),
      None => Response::Failed(Instant::now()),
    };
    let _ = self.reply.send(response);
  }
}

/// Bounded per-worker cache. One in-flight read serves all callers for an owner.
pub struct GroupCache {
  entry: BoundedLru<CacheKey, WatchRx<Response>>,
  tx: mpsc::Sender<GroupLookup>,
  ttl: Duration,
  stat: Cell<GroupCacheStat>,
}

/// Monotonic counters of one worker's group policy cache.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GroupCacheStat {
  /// Settled entries served without waiting.
  pub hit: u64,
  /// Callers coalesced onto an in-flight lookup or refresh.
  pub merge: u64,
  /// Background refreshes scheduled for active entries.
  pub refresh: u64,
  /// Requests rejected because no valid policy could be obtained.
  pub reject: u64,
}

impl GroupCache {
  pub fn channel(ttl: Duration) -> (Rc<Self>, mpsc::Receiver<GroupLookup>) {
    let (tx, rx) = mpsc::channel(MAX_PENDING);
    (
      Rc::new(Self {
        entry: BoundedLru::with_const_cap::<CACHE_CAP>(),
        tx,
        ttl,
        stat: Cell::new(GroupCacheStat::default()),
      }),
      rx,
    )
  }

  /// Returns the counters accumulated on this worker without touching storage.
  #[inline]
  pub fn stat(&self) -> GroupCacheStat {
    self.stat.get()
  }

  #[inline]
  fn record_hit(&self) {
    let mut stat = self.stat.get();
    stat.hit = stat.hit.saturating_add(1);
    self.stat.set(stat);
  }

  #[inline]
  fn record_merge(&self) {
    let mut stat = self.stat.get();
    stat.merge = stat.merge.saturating_add(1);
    self.stat.set(stat);
  }

  #[inline]
  fn record_refresh(&self) {
    let mut stat = self.stat.get();
    stat.refresh = stat.refresh.saturating_add(1);
    self.stat.set(stat);
  }

  #[inline]
  fn record_reject(&self) {
    let mut stat = self.stat.get();
    stat.reject = stat.reject.saturating_add(1);
    self.stat.set(stat);
  }

  async fn resolve(&self, org: OrgId, user: Option<UserId>) -> Result<(NonZeroU32, NonZeroU32)> {
    let key = (org, user);
    let owner = user.map(|id| (org, id));
    let mut rx = match self.entry.get(&key) {
      Some(rx) => {
        let snapshot = *rx.borrow();
        match snapshot {
          Response::Ready(policy) if policy.at.elapsed() < self.ttl => {
            self.record_hit();
            // Active users refresh in the background. An idle user has no timer.
            if policy.at.elapsed() >= self.ttl / 2 && self.request(org, owner, Some(policy)).is_ok()
            {
              self.record_refresh();
            }
            return Ok((policy.limit, policy.weight));
          }
          Response::Loading(Some(policy)) if policy.at.elapsed() < self.ttl => {
            self.record_merge();
            return Ok((policy.limit, policy.weight));
          }
          Response::Loading(_) if rx.has_changed().is_ok() => {
            self.record_merge();
            rx
          }
          Response::Failed(at) if at.elapsed() < self.ttl.min(Duration::from_millis(250)) => {
            self.record_reject();
            return Err(Error::Internal("CPU group policy unavailable"));
          }
          _ => self.request_cold(org, owner)?,
        }
      }
      None => self.request_cold(org, owner)?,
    };
    let _ = rx.changed().await;
    let result = *rx.borrow();
    match result {
      Response::Ready(policy) if policy.at.elapsed() < self.ttl => {
        Ok((policy.limit, policy.weight))
      }
      _ => {
        self.record_reject();
        Err(Error::Internal("CPU group policy unavailable"))
      }
    }
  }

  fn request_cold(&self, org: OrgId, owner: Owner) -> Result<WatchRx<Response>> {
    self
      .request(org, owner, None)
      .inspect_err(|_| self.record_reject())
  }

  fn request(
    &self,
    org: OrgId,
    owner: Owner,
    previous: Option<CachedPolicy>,
  ) -> Result<WatchRx<Response>> {
    let (reply, rx) = watch::channel(Response::Loading(previous));
    self
      .tx
      .try_send(GroupLookup {
        org,
        owner,
        started: Instant::now(),
        reply,
      })
      .map_err(|_| Error::Internal("CPU group policy unavailable"))?;
    self
      .entry
      .insert((org, owner.map(|(_, user)| user)), rx.clone());
    Ok(rx)
  }
}

//! Shared authoritative lease double with multi-client handles and network partition injection.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

struct AuthorityState {
  now_ms: DeadlineMs,
  ttl_ms: u64,
  lease_map: HashMap<ShardId, LeaseGrant>,
  epoch_map: HashMap<ShardId, u64>,
  isolated_set: HashSet<NodeId>,
}

impl AuthorityState {
  fn alloc_epoch(&mut self, shard: ShardId) -> Epoch {
    let slot = self.epoch_map.entry(shard).or_insert(0);
    *slot = slot.saturating_add(1);
    Epoch(*slot)
  }
}

/// Shared quorum lease authority creating independent [`MemLeaseClient`] handles.
#[derive(Clone)]
pub struct MemLeaseAuthority {
  state: Rc<RefCell<AuthorityState>>,
}

impl Default for MemLeaseAuthority {
  fn default() -> Self {
    Self::new(500)
  }
}

impl MemLeaseAuthority {
  /// Creates a shared lease authority issuing grants with `ttl_ms` duration.
  pub fn new(ttl_ms: u64) -> Self {
    Self {
      state: Rc::new(RefCell::new(AuthorityState {
        now_ms: DeadlineMs(100),
        ttl_ms: ttl_ms.max(1),
        lease_map: HashMap::new(),
        epoch_map: HashMap::new(),
        isolated_set: HashSet::new(),
      })),
    }
  }

  /// Creates an independent [`LeaseSpi`] client handle bound to `node`.
  pub fn client(&self, node: NodeId) -> MemLeaseClient {
    MemLeaseClient {
      node,
      state: Rc::clone(&self.state),
    }
  }

  /// Returns the authority's current logical clock timestamp in milliseconds.
  pub fn now_ms(&self) -> DeadlineMs {
    self.state.borrow().now_ms
  }

  /// Advances the authority's logical clock by `delta_ms` milliseconds.
  pub fn advance_ms(&self, delta_ms: u64) {
    let mut st = self.state.borrow_mut();
    st.now_ms = DeadlineMs(st.now_ms.0.saturating_add(delta_ms));
  }

  /// Isolates or heals `node` relative to the authoritative quorum.
  pub fn set_isolated(&self, node: NodeId, isolated: bool) {
    let mut st = self.state.borrow_mut();
    if isolated {
      st.isolated_set.insert(node);
    } else {
      st.isolated_set.remove(&node);
    }
  }

  /// Returns `true` when `node` is currently isolated from quorum.
  pub fn is_isolated(&self, node: NodeId) -> bool {
    self.state.borrow().isolated_set.contains(&node)
  }

  /// Returns the current authoritative lease grant for `shard`, if active.
  pub fn inspect(&self, shard: ShardId) -> Option<LeaseGrant> {
    self.state.borrow().lease_map.get(&shard).copied()
  }

  /// Fault-injection hook forcibly preempting `shard` to `new_owner` under a higher epoch.
  pub fn preempt(&self, shard: ShardId, new_owner: NodeId) -> LeaseGrant {
    let mut st = self.state.borrow_mut();
    let epoch = st.alloc_epoch(shard);
    let grant = LeaseGrant {
      shard,
      owner: new_owner,
      epoch,
      expire_ms: DeadlineMs(st.now_ms.0.saturating_add(st.ttl_ms)),
    };
    st.lease_map.insert(shard, grant);
    grant
  }
}

/// Per-node [`LeaseSpi`] client handle backed by a shared [`MemLeaseAuthority`].
#[derive(Clone)]
pub struct MemLeaseClient {
  node: NodeId,
  state: Rc<RefCell<AuthorityState>>,
}

impl MemLeaseClient {
  /// Returns the node identity bound to this lease client handle.
  pub const fn node(&self) -> NodeId {
    self.node
  }

  fn check_quorum(&self, st: &AuthorityState) -> DriverResult<()> {
    if st.isolated_set.contains(&self.node) {
      return Err(DriverErr::NoQuorum);
    }
    Ok(())
  }

  fn validate_grant(
    st: &mut AuthorityState,
    grant: LeaseGrant,
  ) -> DriverResult<&mut LeaseGrant> {
    let cur = st
      .lease_map
      .get_mut(&grant.shard)
      .ok_or_else(|| DriverErr::NotFound("shard lease not found".into()))?;
    if grant.epoch != cur.epoch {
      return Err(DriverErr::StaleEpoch {
        expected: cur.epoch,
        actual: grant.epoch,
      });
    }
    if grant.owner != cur.owner {
      return Err(DriverErr::NotLeader {
        hint: Some(cur.owner),
      });
    }
    if grant.expire_ms != cur.expire_ms {
      return Err(DriverErr::InvalidInput("superseded lease grant".into()));
    }
    Ok(cur)
  }
}

impl LeaseSpi for MemLeaseClient {
  async fn acquire(&mut self, shard: ShardId) -> DriverResult<LeaseGrant> {
    let owner = self.node;
    let mut st = self.state.borrow_mut();
    self.check_quorum(&st)?;
    if let Some(cur) = st.lease_map.get(&shard)
      && st.now_ms.0 < cur.expire_ms.0
      && cur.owner != owner
    {
      return Err(DriverErr::NotLeader {
        hint: Some(cur.owner),
      });
    }
    let epoch = st.alloc_epoch(shard);
    let grant = LeaseGrant {
      shard,
      owner,
      epoch,
      expire_ms: DeadlineMs(st.now_ms.0.saturating_add(st.ttl_ms)),
    };
    st.lease_map.insert(shard, grant);
    Ok(grant)
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    let mut st = self.state.borrow_mut();
    self.check_quorum(&st)?;
    let now_ms = st.now_ms.0;
    let ttl_ms = st.ttl_ms;
    let cur = Self::validate_grant(&mut st, grant)?;
    if now_ms >= cur.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    // Strictly advance expire_ms so any replay of `grant` is rejected.
    let next_exp = now_ms
      .saturating_add(ttl_ms)
      .max(cur.expire_ms.0.saturating_add(1));
    cur.expire_ms = DeadlineMs(next_exp);
    Ok(*cur)
  }

  async fn revoke(&mut self, grant: LeaseGrant) -> DriverResult<()> {
    let mut st = self.state.borrow_mut();
    self.check_quorum(&st)?;
    let now_ms = st.now_ms.0;
    let cur = Self::validate_grant(&mut st, grant)?;
    if now_ms >= cur.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    st.lease_map.remove(&grant.shard);
    Ok(())
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    let st = self.state.borrow();
    self.check_quorum(&st)?;
    let cur = st
      .lease_map
      .get(&grant.shard)
      .ok_or_else(|| DriverErr::NotFound("shard lease not found".into()))?;
    if grant.epoch != cur.epoch {
      return Err(DriverErr::StaleEpoch {
        expected: cur.epoch,
        actual: grant.epoch,
      });
    }
    if grant.owner != cur.owner {
      return Err(DriverErr::NotLeader {
        hint: Some(cur.owner),
      });
    }
    if grant.expire_ms != cur.expire_ms {
      return Err(DriverErr::InvalidInput("superseded lease grant".into()));
    }
    if st.now_ms.0 >= cur.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    Ok(*cur)
  }
}

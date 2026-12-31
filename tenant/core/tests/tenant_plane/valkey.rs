use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{error::Error, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::{
  ApiTokenIssueReq, ApiTokenVerifyReq, CapMask, TenantErr, TenantPlaneSpi, VALKEY_ALL, VALKEY_READ,
  ValkeyOp, sys_table_id,
};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, PrincipalId, TenantId};
use anydb_tenant::{ResourceArgs, TenantPlane};
use hlc_clock::HlcTs;

use crate::common::{block_on, hub, key_table, session};

type TestResult = Result<(), Box<dyn Error>>;

const ROLE_A: u8 = 0;
const ROLE_B: u8 = 1;

async fn join2<A, B>(f1: impl Future<Output = A>, f2: impl Future<Output = B>) -> (A, B) {
  let mut f1 = pin!(f1);
  let mut f2 = pin!(f2);
  let mut r1: Option<A> = None;
  let mut r2: Option<B> = None;
  poll_fn(|cx| {
    if r1.is_none()
      && let Poll::Ready(v) = f1.as_mut().poll(cx)
    {
      r1 = Some(v);
    }
    if r2.is_none()
      && let Poll::Ready(v) = f2.as_mut().poll(cx)
    {
      r2 = Some(v);
    }
    if r1.is_none() || r2.is_none() {
      return Poll::Pending;
    }
    let (Some(v1), Some(v2)) = (r1.take(), r2.take()) else {
      return Poll::Pending;
    };
    Poll::Ready((v1, v2))
  })
  .await
}

#[derive(Default)]
struct Interleave {
  a_after_tenant: bool,
  b_after_tenant: bool,
  a_after_resource_first: bool,
  b_hold_on_resource_scan: bool,
  fail_a_resource_commit: bool,
  b_wait_a_rollback: bool,
  a_tenant_commits: usize,
  b_tenant_commits: usize,
  a_resource_commits: usize,
  release_a: bool,
  release_b: bool,
  b_scan_seen: bool,
  a_published: bool,
}

#[derive(Clone)]
struct GateKvStore {
  inner: MemKvStore,
  role: u8,
  state: Rc<RefCell<Interleave>>,
}

struct GateKvTxn {
  inner: <MemKvStore as KvStore>::Txn,
  role: u8,
  state: Rc<RefCell<Interleave>>,
  touched_resource: bool,
  touched_tenant: bool,
}

impl GateKvTxn {
  fn note_key(&mut self, key: &[u8]) {
    match key_table(key) {
      Some(tid) if tid == sys_table_id::TENANT.get() => self.touched_tenant = true,
      Some(tid) if tid == sys_table_id::RESOURCE.get() => self.touched_resource = true,
      _ => {}
    }
  }
}

impl KvTxn for GateKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let hold =
      self.role == ROLE_B && key_table(&range.start) == Some(sys_table_id::RESOURCE.get()) && {
        let state = self.state.borrow();
        state.b_hold_on_resource_scan && !state.b_scan_seen
      };
    if hold {
      {
        let mut state = self.state.borrow_mut();
        state.b_scan_seen = true;
        state.release_a = true;
      }
      let state = Rc::clone(&self.state);
      poll_fn(|_| {
        if state.borrow().a_published {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
    }
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.note_key(&key);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.note_key(&key);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.note_key(&key);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.note_key(&key);
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let Self {
      inner,
      role,
      state,
      touched_resource,
      touched_tenant,
    } = self;
    let wait_rollback = touched_resource && role == ROLE_B && {
      let state = state.borrow();
      state.b_wait_a_rollback && state.a_tenant_commits < 2
    };
    if wait_rollback {
      let state = Rc::clone(&state);
      poll_fn(|_| {
        if state.borrow().a_tenant_commits >= 2 {
          Poll::Ready(())
        } else {
          Poll::Pending
        }
      })
      .await;
    }
    let injected = touched_resource && role == ROLE_A && {
      let state = state.borrow();
      state.fail_a_resource_commit
    };
    if injected {
      return Err(KvErr::Internal(Box::from(
        "injected valkey resource commit failure",
      )));
    }
    let res = inner.commit(fence_li, deadline).await?;
    if touched_resource {
      let suspend = {
        let mut state = state.borrow_mut();
        if role == ROLE_A {
          state.a_resource_commits += 1;
          if state.a_resource_commits >= 2 {
            state.a_published = true;
          }
          state.a_after_resource_first && state.a_resource_commits == 1
        } else {
          false
        }
      };
      if suspend {
        let state = Rc::clone(&state);
        poll_fn(|_| {
          if state.borrow().release_a {
            Poll::Ready(())
          } else {
            Poll::Pending
          }
        })
        .await;
      }
    }
    if touched_tenant {
      let suspend = {
        let mut state = state.borrow_mut();
        if role == ROLE_A {
          state.a_tenant_commits += 1;
          match state.a_tenant_commits {
            1 if state.a_after_tenant => Some(ROLE_A),
            2 => {
              state.release_b = true;
              None
            }
            _ => None,
          }
        } else {
          state.b_tenant_commits += 1;
          if state.b_tenant_commits == 1 && state.b_after_tenant {
            state.release_a = true;
            Some(ROLE_B)
          } else {
            None
          }
        }
      };
      if let Some(suspend_role) = suspend {
        let state = Rc::clone(&state);
        poll_fn(|_| {
          let ready = if suspend_role == ROLE_A {
            state.borrow().release_a
          } else {
            state.borrow().release_b
          };
          if ready {
            Poll::Ready(())
          } else {
            Poll::Pending
          }
        })
        .await;
      }
    }
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for GateKvStore {
  type Txn = GateKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if self.role == ROLE_B && key_table(key) == Some(sys_table_id::TENANT.get()) {
      let mut state = self.state.borrow_mut();
      if state.a_after_tenant {
        state.release_a = true;
      }
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(GateKvTxn {
      inner: self.inner.begin(deadline).await?,
      role: self.role,
      state: Rc::clone(&self.state),
      touched_resource: false,
      touched_tenant: false,
    })
  }
}

fn gated_plane(
  store: &MemKvStore,
  role: u8,
  state: &Rc<RefCell<Interleave>>,
) -> Result<TenantPlane<GateKvStore>, Box<dyn Error>> {
  Ok(TenantPlane::new(GateKvStore {
    inner: store.clone(),
    role,
    state: Rc::clone(state),
  })?)
}

#[test]
fn valkey_provision_grant_and_revoke() -> TestResult {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new())?;
    plane
      .bootstrap_root(EngineMask::one(EngineId::PG).ok_or("mask")?)
      .await?;
    let tenant = TenantId::ROOT;
    let admin = PrincipalId::new(1).ok_or("invalid id")?;
    let id = plane
      .valkey_control(tenant, admin, ValkeyOp::Enable)
      .await?;
    assert_eq!(
      plane
        .valkey_control(tenant, admin, ValkeyOp::Enable)
        .await?,
      id
    );
    let token = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: tenant,
        caller_principal_id: admin,
        principal_id: None,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        label: "client",
        engine_mask: EngineMask::one(EngineId::VALKEY).ok_or("mask")?,
        cap_mask: CapMask::from_raw(VALKEY_READ),
        resource_id: Some(id),
        expires_ms: None,
      })
      .await?;
    let auth = plane
      .verify_api_token(ApiTokenVerifyReq {
        token: &token.token,
        engine_id: EngineId::VALKEY,
        required_cap: CapMask::EMPTY,
        require_root_cluster_admin: false,
        resource_id: Some(id),
      })
      .await?;
    assert!(plane.valkey_binding(&auth).await.is_err());
    plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::AclSet {
          principal: admin,
          db: 3,
          prefix: b"one:".to_vec(),
          mask: VALKEY_ALL,
        },
      )
      .await?;
    let binding = plane.valkey_binding(&auth).await?;
    assert_eq!(binding.mask, VALKEY_READ);
    assert_eq!(binding.db, 3);
    assert_eq!(binding.prefix, b"one:");
    plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::ReplicaSet {
          host: "localhost".to_owned(),
          port: 6380,
          credential_id: None,
        },
      )
      .await?;
    assert_eq!(
      plane.valkey_binding(&auth).await?.upstream,
      Some(("localhost".to_owned(), 6380))
    );
    plane
      .valkey_control(tenant, admin, ValkeyOp::ReplicaRm)
      .await?;
    assert_eq!(plane.valkey_binding(&auth).await?.upstream, None);
    plane
      .valkey_control(tenant, admin, ValkeyOp::AclRm(admin))
      .await?;
    assert!(plane.valkey_binding(&auth).await.is_err());
    TestResult::Ok(())
  }))
}

#[test]
fn valkey_enable_quota_failure_restores_mask_and_retry_succeeds() -> TestResult {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let root = TenantId::ROOT;
    let admin = PrincipalId::new(1).ok_or("invalid admin id")?;
    plane
      .mutate_tenant(root, root, |meta| {
        let mut mask = EngineMask::from_raw(meta.engine_mask);
        let _ = mask.remove(EngineId::VALKEY);
        meta.engine_mask = mask.raw();
        meta.resource_limit = 1;
      })
      .await?;
    let filler_session = session(root, 1, EngineId::S3, CapMask::ALL);
    let filler = plane
      .provision_resource(
        &hub(),
        &ResourceArgs {
          caller: &filler_session,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "filler",
          config: b"cfg",
          password: None,
        },
      )
      .await?;
    let failed = match plane.valkey_control(root, admin, ValkeyOp::Enable).await {
      Ok(_) => return Err("quota must reject valkey enable".into()),
      Err(err) => err,
    };
    assert!(matches!(failed, TenantErr::QuotaExceeded));
    let meta = plane.load_tenant(root).await?.ok_or("missing root")?;
    assert!(!EngineMask::from_raw(meta.engine_mask).contains(EngineId::VALKEY));
    assert_eq!(plane.resources_of(root).await?.len(), 1);

    plane
      .mutate_tenant(root, root, |meta| meta.resource_limit = 2)
      .await?;
    let id = plane.valkey_control(root, admin, ValkeyOp::Enable).await?;
    let meta = plane.load_tenant(root).await?.ok_or("missing root")?;
    assert!(EngineMask::from_raw(meta.engine_mask).contains(EngineId::VALKEY));
    let resources = plane.resources_of(root).await?;
    assert_eq!(resources.len(), 2);
    assert_ne!(id.get(), filler.resource_id);
    assert_eq!(
      plane.valkey_control(root, admin, ValkeyOp::Enable).await?,
      id
    );
    assert_eq!(plane.resources_of(root).await?.len(), 2);
    TestResult::Ok(())
  }))
}

#[test]
fn concurrent_valkey_enable_returns_single_resource() -> TestResult {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let seed = TenantPlane::new(store.clone())?;
    seed.bootstrap_root(EngineMask::ALL).await?;
    let state = Rc::new(RefCell::new(Interleave {
      a_after_resource_first: true,
      b_hold_on_resource_scan: true,
      ..Interleave::default()
    }));
    let plane_a = gated_plane(&store, ROLE_A, &state)?;
    let plane_b = gated_plane(&store, ROLE_B, &state)?;
    let root = TenantId::ROOT;
    let admin = PrincipalId::new(1).ok_or("invalid admin id")?;
    let (res_a, res_b) = join2(
      plane_a.valkey_control(root, admin, ValkeyOp::Enable),
      plane_b.valkey_control(root, admin, ValkeyOp::Enable),
    )
    .await;
    let id_a = res_a?;
    let id_b = res_b?;
    assert_eq!(id_a, id_b);
    assert!(state.borrow().a_published);
    assert!(state.borrow().b_scan_seen);
    let valkey_cnt = plane_a
      .resources_of(root)
      .await?
      .iter()
      .filter(|r| r.engine_id == EngineId::VALKEY.get())
      .count();
    assert_eq!(valkey_cnt, 1);
    let meta = plane_a.load_tenant(root).await?.ok_or("missing root")?;
    assert!(EngineMask::from_raw(meta.engine_mask).contains(EngineId::VALKEY));
    TestResult::Ok(())
  }))
}

#[test]
fn concurrent_valkey_enable_failure_keeps_winner_mask() -> TestResult {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let seed = TenantPlane::new(store.clone())?;
    seed
      .bootstrap_root(EngineMask::one(EngineId::PG).ok_or("mask")?)
      .await?;
    let state = Rc::new(RefCell::new(Interleave {
      a_after_tenant: true,
      b_wait_a_rollback: true,
      fail_a_resource_commit: true,
      ..Interleave::default()
    }));
    let plane_a = gated_plane(&store, ROLE_A, &state)?;
    let plane_b = gated_plane(&store, ROLE_B, &state)?;
    let root = TenantId::ROOT;
    let admin = PrincipalId::new(1).ok_or("invalid admin id")?;
    let (res_a, res_b) = join2(
      plane_a.valkey_control(root, admin, ValkeyOp::Enable),
      plane_b.valkey_control(root, admin, ValkeyOp::Enable),
    )
    .await;
    assert!(matches!(res_a, Err(TenantErr::Backend(_))));
    assert_eq!(state.borrow().a_tenant_commits, 2);
    let id = res_b?;
    let meta = plane_b.load_tenant(root).await?.ok_or("missing root")?;
    assert!(EngineMask::from_raw(meta.engine_mask).contains(EngineId::VALKEY));
    let resources = plane_b.resources_of(root).await?;
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0].resource_id, id.get());
    assert_eq!(
      plane_b
        .valkey_control(root, admin, ValkeyOp::Enable)
        .await?,
      id
    );
    TestResult::Ok(())
  }))
}

#[test]
fn valkey_management_rejects_non_admin_and_cross_tenant() -> TestResult {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let tenant_a = TenantId::new(
      plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "valkey-a", None)
        .await?
        .tenant_id,
    )
    .ok_or("missing tenant a")?;
    let tenant_b = TenantId::new(
      plane
        .create_tenant(TenantId::ROOT, TenantId::ROOT, "valkey-b", None)
        .await?
        .tenant_id,
    )
    .ok_or("missing tenant b")?;
    let sys_a = session(tenant_a, 1, EngineId::PG, CapMask::ALL);
    let sys_b = session(tenant_b, 1, EngineId::PG, CapMask::ALL);
    let admin_a = PrincipalId::new(
      plane
        .create_principal(&sys_a, "admin_a", CapMask::TENANT_ADMIN)
        .await?
        .principal_id,
    )
    .ok_or("missing admin a")?;
    let admin_b = PrincipalId::new(
      plane
        .create_principal(&sys_b, "admin_b", CapMask::TENANT_ADMIN)
        .await?
        .principal_id,
    )
    .ok_or("missing admin b")?;
    let plain_a = PrincipalId::new(
      plane
        .create_principal(&sys_a, "plain_a", CapMask::EMPTY)
        .await?
        .principal_id,
    )
    .ok_or("missing plain a")?;

    assert!(matches!(
      plane
        .valkey_control(tenant_a, plain_a, ValkeyOp::Enable)
        .await,
      Err(TenantErr::PermissionDenied)
    ));
    assert!(matches!(
      plane
        .valkey_control(tenant_b, admin_a, ValkeyOp::Enable)
        .await,
      Err(TenantErr::PermissionDenied)
    ));
    let id_a = plane
      .valkey_control(tenant_a, admin_a, ValkeyOp::Enable)
      .await?;
    let id_b = plane
      .valkey_control(tenant_b, admin_b, ValkeyOp::Enable)
      .await?;
    assert_ne!(id_a, id_b);
    assert!(matches!(
      plane
        .valkey_control(tenant_a, admin_a, ValkeyOp::AclSet {
          principal: admin_a,
          db: 0,
          prefix: Vec::new(),
          mask: VALKEY_ALL,
        })
        .await,
      Ok(id) if id == id_a
    ));
    for op in [
      ValkeyOp::AclSet {
        principal: admin_b,
        db: 0,
        prefix: Vec::new(),
        mask: VALKEY_ALL,
      },
      ValkeyOp::AclRm(admin_b),
      ValkeyOp::ReplicaSet {
        host: "localhost".to_owned(),
        port: 6380,
        credential_id: None,
      },
      ValkeyOp::ReplicaRm,
    ] {
      assert!(matches!(
        plane.valkey_control(tenant_b, admin_a, op).await,
        Err(TenantErr::PermissionDenied)
      ));
    }
    assert!(matches!(
      plane
        .valkey_control(tenant_b, admin_b, ValkeyOp::ReplicaRm)
        .await,
      Err(TenantErr::NotFound)
    ));
    assert_eq!(
      plane
        .valkey_control(
          tenant_b,
          admin_b,
          ValkeyOp::ReplicaSet {
            host: "localhost".to_owned(),
            port: 6380,
            credential_id: None,
          },
        )
        .await?,
      id_b
    );
    assert_eq!(
      plane
        .valkey_control(tenant_b, admin_b, ValkeyOp::ReplicaRm)
        .await?,
      id_b
    );
    let resources_a = plane.resources_of(tenant_a).await?;
    assert_eq!(resources_a.len(), 1);
    assert_eq!(resources_a[0].resource_id, id_a.get());
    let resources_b = plane.resources_of(tenant_b).await?;
    assert_eq!(resources_b.len(), 1);
    assert_eq!(resources_b[0].resource_id, id_b.get());
    TestResult::Ok(())
  }))
}

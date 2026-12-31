use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, LeaseAuthority, RemoteLeaseClient, ShardAuthView, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::{buf::io_align, yield_now};
use hio_cache::RegionCfg;

#[derive(Clone)]
struct ScriptedState {
  clock_ms: Rc<Cell<u64>>,
  begin_res: DriverResult<LeaseGrant>,
  publish_res: DriverResult<LeaseGrant>,
  publish_advance_ms: u64,
  renew_res: DriverResult<LeaseGrant>,
  revoke_res: DriverResult<()>,
  sync_view_res: DriverResult<Option<(ShardAuthView, u64)>>,
  revoke_calls: usize,
  defer_revoke_reply: bool,
  sync_view_calls: usize,
}

impl ScriptedState {
  fn new(clock_ms: Rc<Cell<u64>>) -> Self {
    Self {
      clock_ms,
      begin_res: Ok(LeaseGrant {
        shard: ShardId(1),
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: DeadlineMs(0),
      }),
      publish_res: Ok(LeaseGrant {
        shard: ShardId(1),
        owner: NodeId(1),
        epoch: Epoch(1),
        expire_ms: DeadlineMs(1_100),
      }),
      publish_advance_ms: 0,
      renew_res: Err(DriverErr::Internal("unused renew in fault test".into())),
      revoke_res: Ok(()),
      sync_view_res: Ok(None),
      revoke_calls: 0,
      defer_revoke_reply: false,
      sync_view_calls: 0,
    }
  }
}

#[derive(Clone)]
struct ScriptedAuthority {
  state: Rc<RefCell<ScriptedState>>,
}

impl ScriptedAuthority {
  fn new(clock_ms: Rc<Cell<u64>>) -> (Self, Rc<RefCell<ScriptedState>>) {
    let state = Rc::new(RefCell::new(ScriptedState::new(clock_ms)));
    (
      Self {
        state: Rc::clone(&state),
      },
      state,
    )
  }
}

impl LeaseAuthority for ScriptedAuthority {
  async fn begin_handoff(&mut self, _shard: ShardId, _owner: NodeId) -> DriverResult<LeaseGrant> {
    self.state.borrow().begin_res.clone()
  }

  async fn publish(
    &mut self,
    _shard: ShardId,
    _owner: NodeId,
    _epoch: Epoch,
    _ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let st = self.state.borrow();
    if st.publish_advance_ms > 0 {
      let cur = st.clock_ms.get();
      st.clock_ms.set(cur.saturating_add(st.publish_advance_ms));
    }
    st.publish_res.clone()
  }

  async fn renew(
    &mut self,
    _shard: ShardId,
    _owner: NodeId,
    _epoch: Epoch,
    _prev_gen: u64,
    _ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let result = self.state.borrow().renew_res.clone();
    yield_now().await;
    result
  }

  async fn revoke(
    &mut self,
    _shard: ShardId,
    _owner: NodeId,
    _epoch: Epoch,
    _seq: u64,
  ) -> DriverResult<()> {
    let (defer, result) = {
      let mut st = self.state.borrow_mut();
      st.revoke_calls = st.revoke_calls.saturating_add(1);
      (st.defer_revoke_reply, st.revoke_res.clone())
    };
    if defer {
      yield_now().await;
    }
    result
  }

  async fn sync_view(&self, _shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let mut st = self.state.borrow_mut();
    st.sync_view_calls = st.sync_view_calls.saturating_add(1);
    st.sync_view_res.clone()
  }
}

async fn make_test_mgr(
  tag: &str,
  clock_ms: Rc<Cell<u64>>,
) -> (PathBuf, Rc<ShardMgr<MemObjStore, hio::PlatDriver>>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-rv35-remote-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let obj = MemObjStore::new();
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mgr = Rc::new(
    ShardMgr::new(NodeId(1), 1_000, obj, cache, HotCfg::default())
      .unwrap()
      .with_clock_ms(clock_ms),
  );
  (dir, mgr)
}

#[hio::test]
async fn immediate_expiry_revoke_propagates_authority_and_retry_errors() {
  let clock_ms = Rc::new(Cell::new(100));
  let (dir, mgr) = make_test_mgr("revoke", Rc::clone(&clock_ms)).await;
  let (auth, state) = ScriptedAuthority::new(Rc::clone(&clock_ms));
  let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
  let shard = ShardId(1);

  {
    let mut st = state.borrow_mut();
    st.begin_res = Ok(LeaseGrant {
      shard,
      owner: NodeId(1),
      epoch: Epoch(1),
      expire_ms: DeadlineMs(0),
    });
    st.publish_advance_ms = 2_000;
    st.revoke_res = Err(DriverErr::Fenced);
  }
  assert_eq!(client.acquire(shard).await, Err(DriverErr::Fenced));
  assert_eq!(state.borrow().revoke_calls, 1);
  assert!(mgr.lease(shard).is_none());

  clock_ms.set(100);
  {
    let mut st = state.borrow_mut();
    st.begin_res = Ok(LeaseGrant {
      shard,
      owner: NodeId(1),
      epoch: Epoch(2),
      expire_ms: DeadlineMs(0),
    });
    st.revoke_res = Err(DriverErr::NotLeader {
      hint: Some(NodeId(9)),
    });
  }
  assert_eq!(
    client.acquire(shard).await,
    Err(DriverErr::NotLeader {
      hint: Some(NodeId(9)),
    })
  );

  clock_ms.set(100);
  {
    let mut st = state.borrow_mut();
    st.begin_res = Ok(LeaseGrant {
      shard,
      owner: NodeId(1),
      epoch: Epoch(3),
      expire_ms: DeadlineMs(0),
    });
    st.revoke_res = Err(DriverErr::StaleEpoch {
      expected: Epoch(4),
      actual: Epoch(3),
    });
  }
  assert_eq!(
    client.acquire(shard).await,
    Err(DriverErr::StaleEpoch {
      expected: Epoch(4),
      actual: Epoch(3),
    })
  );

  clock_ms.set(100);
  {
    let mut st = state.borrow_mut();
    st.begin_res = Ok(LeaseGrant {
      shard,
      owner: NodeId(1),
      epoch: Epoch(4),
      expire_ms: DeadlineMs(0),
    });
    st.revoke_res = Err(DriverErr::NoQuorum);
  }
  let err = client.acquire(shard).await.unwrap_err();
  match err {
    DriverErr::Io(msg) => {
      assert!(
        msg.contains("lease expired") && msg.contains("quorum unavailable"),
        "expected expiry+revoke context, got: {msg}"
      );
    }
    other => panic!("expected DriverErr::Io with revoke failure context, got {other:?}"),
  }

  clock_ms.set(100);
  {
    let mut st = state.borrow_mut();
    st.begin_res = Ok(LeaseGrant {
      shard,
      owner: NodeId(1),
      epoch: Epoch(5),
      expire_ms: DeadlineMs(0),
    });
    st.revoke_res = Ok(());
  }
  assert_eq!(client.acquire(shard).await, Err(DriverErr::LeaseExpired));

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn publish_failure_sync_view_runs_once_and_propagates_fenced() {
  let clock_ms = Rc::new(Cell::new(100));
  let (dir, mgr) = make_test_mgr("sync-once", Rc::clone(&clock_ms)).await;
  let (auth, state) = ScriptedAuthority::new(Rc::clone(&clock_ms));
  let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
  let shard = ShardId(2);

  {
    let mut st = state.borrow_mut();
    st.begin_res = Ok(LeaseGrant {
      shard,
      owner: NodeId(1),
      epoch: Epoch(1),
      expire_ms: DeadlineMs(0),
    });
    st.publish_res = Err(DriverErr::NoQuorum);
    st.sync_view_res = Err(DriverErr::NoQuorum);
  }
  assert_eq!(client.acquire(shard).await, Err(DriverErr::NoQuorum));
  assert_eq!(
    state.borrow().sync_view_calls,
    1,
    "publish NoQuorum followed by sync_view NoQuorum must probe witness at most once"
  );

  {
    let mut st = state.borrow_mut();
    st.sync_view_calls = 0;
    st.begin_res = Ok(LeaseGrant {
      shard,
      owner: NodeId(1),
      epoch: Epoch(2),
      expire_ms: DeadlineMs(0),
    });
    st.publish_res = Err(DriverErr::NoQuorum);
    st.sync_view_res = Err(DriverErr::Fenced);
  }
  assert_eq!(client.acquire(shard).await, Err(DriverErr::Fenced));
  assert_eq!(state.borrow().sync_view_calls, 1);

  {
    let mut st = state.borrow_mut();
    st.sync_view_calls = 0;
    st.begin_res = Ok(LeaseGrant {
      shard,
      owner: NodeId(1),
      epoch: Epoch(3),
      expire_ms: DeadlineMs(0),
    });
    st.publish_res = Err(DriverErr::InvalidInput("unexpected state".into()));
    st.sync_view_res = Err(DriverErr::Fenced);
  }
  assert_eq!(client.acquire(shard).await, Err(DriverErr::Fenced));
  assert_eq!(state.borrow().sync_view_calls, 1);

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn publish_uncertain_recovery_requires_initial_serviceable_seq_one() {
  let clock_ms = Rc::new(Cell::new(100));
  let (dir, mgr) = make_test_mgr("seq-one", Rc::clone(&clock_ms)).await;
  let (auth, state) = ScriptedAuthority::new(Rc::clone(&clock_ms));
  let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
  let shard = ShardId(3);

  let grant = LeaseGrant {
    shard,
    owner: NodeId(1),
    epoch: Epoch(1),
    expire_ms: DeadlineMs(1_100),
  };
  {
    let mut st = state.borrow_mut();
    st.begin_res = Ok(LeaseGrant {
      expire_ms: DeadlineMs(0),
      ..grant
    });
    st.publish_res = Err(DriverErr::NoQuorum);
    st.sync_view_res = Ok(Some((
      ShardAuthView {
        fenced_epoch: Epoch(1),
        serviceable: Some(grant),
      },
      2,
    )));
  }
  assert_eq!(client.acquire(shard).await, Err(DriverErr::NoQuorum));
  assert_eq!(state.borrow().sync_view_calls, 1);
  assert!(mgr.lease(shard).is_none());

  let grant2 = LeaseGrant {
    epoch: Epoch(2),
    ..grant
  };
  {
    let mut st = state.borrow_mut();
    st.sync_view_calls = 0;
    st.begin_res = Ok(LeaseGrant {
      expire_ms: DeadlineMs(0),
      ..grant2
    });
    st.publish_res = Err(DriverErr::Io("transient rpc timeout".into()));
    st.sync_view_res = Ok(Some((
      ShardAuthView {
        fenced_epoch: Epoch(2),
        serviceable: Some(grant2),
      },
      1,
    )));
  }
  let ok_grant = client.acquire(shard).await.unwrap();
  assert_eq!(ok_grant.epoch, Epoch(2));
  assert_eq!(ok_grant.owner, NodeId(1));
  assert_eq!(state.borrow().sync_view_calls, 1);
  assert_eq!(mgr.lease(shard).map(|l| l.epoch), Some(Epoch(2)));

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn ul1_41_late_revoke_reply_and_old_view_preserve_current_grant() {
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_test_mgr("delayed-revoke", Rc::clone(&clock)).await;
  let (auth, state) = ScriptedAuthority::new(clock);
  let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
  let mut other = client.clone();
  let shard = ShardId(1);
  let old = client.acquire(shard).await.unwrap();
  {
    let mut st = state.borrow_mut();
    st.sync_view_res = Ok(Some((
      ShardAuthView {
        fenced_epoch: old.epoch,
        serviceable: Some(old),
      },
      1,
    )));
    st.defer_revoke_reply = true;
  }
  let mut delayed = pin!(other.revoke(old));
  poll_fn(|cx| {
    assert!(delayed.as_mut().poll(cx).is_pending());
    if state.borrow().revoke_calls == 1 {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  assert!(mgr.lease(shard).is_none());
  let next = LeaseGrant {
    epoch: Epoch(2),
    ..old
  };
  {
    let mut st = state.borrow_mut();
    st.begin_res = Ok(next);
    st.publish_res = Ok(next);
    st.defer_revoke_reply = false;
  }
  let current = client.acquire(shard).await.unwrap();
  delayed.await.unwrap();
  // A stale sync response cannot redirect a duplicate revoke to the new engine.
  assert_eq!(
    client.revoke(old).await,
    Err(DriverErr::StaleEpoch {
      expected: current.epoch,
      actual: old.epoch
    })
  );
  assert_eq!(state.borrow().revoke_calls, 1);
  assert_eq!(mgr.engine_live(shard).unwrap().epoch(), current.epoch);
  // The late reply must not discard replay protection for this newly issued grant.
  state.borrow_mut().sync_view_res = Ok(Some((
    ShardAuthView {
      fenced_epoch: current.epoch,
      serviceable: Some(current),
    },
    1,
  )));
  let stale = LeaseGrant {
    expire_ms: DeadlineMs(current.expire_ms.0 + 1),
    ..current
  };
  assert!(matches!(
    client.verify(stale).await,
    Err(DriverErr::InvalidInput(_))
  ));
  assert_eq!(client.verify(current).await.unwrap(), current);
  let engine = mgr.engine_live(shard).unwrap();
  engine.put(b"key".to_vec(), b"new".to_vec()).await.unwrap();
  assert_eq!(engine.get(b"key").await.unwrap(), Some(b"new".to_vec()));
  assert_eq!(state.borrow().revoke_calls, 1);
  client.revoke(current).await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn ul1_46_late_renew_preserves_new_grant_and_uncertain_renewal() {
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_test_mgr("late-renew", Rc::clone(&clock)).await;
  let (auth, state) = ScriptedAuthority::new(Rc::clone(&clock));
  let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
  let mut other = client.clone();
  let shard = ShardId(1);
  let old = client.acquire(shard).await.unwrap();
  let next = LeaseGrant {
    epoch: Epoch(2),
    ..old
  };
  let stale = DriverErr::StaleEpoch {
    expected: next.epoch,
    actual: old.epoch,
  };
  let view = |grant: LeaseGrant, seq| {
    Ok(Some((
      ShardAuthView {
        fenced_epoch: grant.epoch,
        serviceable: Some(grant),
      },
      seq,
    )))
  };
  state.borrow_mut().renew_res = Err(stale.clone());
  let mut delayed = pin!(other.renew(old));
  poll_fn(|cx| {
    assert!(delayed.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;

  state.borrow_mut().sync_view_res = view(old, 1);
  client.revoke(old).await.unwrap();
  clock.set(200);
  {
    let mut st = state.borrow_mut();
    st.begin_res = Ok(next);
    st.publish_res = Ok(next);
  }
  let current = client.acquire(shard).await.unwrap();
  let invalid = LeaseGrant {
    expire_ms: DeadlineMs(current.expire_ms.0 + 1),
    ..current
  };
  state.borrow_mut().sync_view_res = view(current, 1);
  assert!(matches!(
    client.verify(invalid).await,
    Err(DriverErr::InvalidInput(_))
  ));
  // The new renewal has an uncertain outcome; a later barrier will confirm it.
  clock.set(300);
  state.borrow_mut().renew_res = Err(DriverErr::NoQuorum);
  assert_eq!(client.renew(current).await, Err(DriverErr::NoQuorum));
  assert_eq!(delayed.await, Err(stale.clone()));
  assert_eq!(mgr.engine_live(shard).unwrap().epoch(), current.epoch);
  assert_eq!(client.verify(current).await.unwrap(), current);
  assert!(matches!(
    client.verify(invalid).await,
    Err(DriverErr::InvalidInput(_))
  ));

  // Neither a delayed handoff nor an expired retry may clear the newer entry.
  state.borrow_mut().begin_res = Ok(old);
  assert_eq!(client.acquire(shard).await, Err(stale));
  clock.set(old.expire_ms.0);
  assert_eq!(client.renew(old).await, Err(DriverErr::LeaseExpired));
  assert!(matches!(
    client.verify(invalid).await,
    Err(DriverErr::InvalidInput(_))
  ));
  state.borrow_mut().sync_view_res = view(current, 2);
  let renewed = client.renew(current).await.unwrap();
  assert_eq!(renewed.epoch, current.epoch);
  assert!(renewed.expire_ms.0 > current.expire_ms.0);
  assert_eq!(mgr.lease(shard).unwrap().expire_ms, renewed.expire_ms.0);
  assert!(matches!(
    client.verify(current).await,
    Err(DriverErr::InvalidInput(_))
  ));
  state.borrow_mut().sync_view_res = view(renewed, 2);
  client.revoke(renewed).await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}

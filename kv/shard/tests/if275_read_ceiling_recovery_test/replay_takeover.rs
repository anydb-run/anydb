//! Replay and successor takeover recovery checks for IF275 read guard loss.

use core::{
  error::Error,
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{rc::Rc, time::Duration};

use anydb_kv_shard::{CoverageRoster, READ_RESERVE_MS, ReaderRegReq, ShardErr};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{DriverErr, LeaseSpi};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::{Epoch, HlcTs, NodeId, ShardId};
use hio::time::sleep;

use super::{
  common::{ClusterLeaseHarness, FaultObjStore, GuardFault, wait_until},
  support::{ceiling_of, member, read_protection_reason},
};

#[hio::test]
async fn if275_same_epoch_renew_replay_and_takeover_recovery() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client(
      "if275-n1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(200),
    )
    .await;
  let mut c2 = h
    .make_client(
      "if275-n2",
      1,
      obj.clone(),
      1_000,
      Duration::from_millis(500),
    )
    .await;
  let mgr1 = Rc::clone(c1.shard_mgr());
  let mgr2 = Rc::clone(c2.shard_mgr());
  let reader_member = member(1);

  for (idx, fault) in [GuardFault::LostReply, GuardFault::SilentDropPut]
    .into_iter()
    .enumerate()
  {
    let shard = ShardId(2760 + idx as u64);
    let key = ObjKey::parse(&format!("shard/{}/read.guard", shard.0))?;
    let grant1 = c1.acquire(shard).await?;
    assert_eq!(grant1.owner, NodeId(1));
    assert_eq!(grant1.epoch, Epoch(1));
    let epoch1 = grant1.epoch;
    let t0 = h.clock_ms.get();

    mgr1
      .set_coverage_roster(
        shard,
        epoch1,
        CoverageRoster {
          coverage_ver: 1,
          member_li: vec![reader_member],
        },
      )
      .await?;
    let lease = mgr1
      .register_reader(&ReaderRegReq {
        shard,
        epoch: epoch1,
        reader_id: 1,
        member: reader_member,
        read_ts: HlcTs::new(t0, 5),
        ttl_ms: 10_000,
      })
      .await?;
    let old_guard = mgr1.admit_registered_read(&lease, t0)?;
    let ts1 = HlcTs::new(t0, 5);
    let ceiling1 = HlcTs::new(t0 + READ_RESERVE_MS, 0);
    mgr1.reserve_read(&old_guard).await?;
    assert_eq!(mgr1.served_through(shard, epoch1)?, ts1);
    let durable_after_ts1 = store.get(&key).await?;
    assert_eq!(ceiling_of(&durable_after_ts1.data)?, ceiling1);

    // Isolated renew records uncertain renewal state without extending the deadline.
    let slot_before_iso = h.nodes[0]
      .committed_slot()
      .ok_or("missing committed slot before isolation")?;
    h.set_isolated(NodeId(1), true);
    h.clock_ms.set(t0 + 100);
    assert_eq!(c1.renew(grant1).await, Err(DriverErr::NoQuorum));
    h.set_isolated(NodeId(1), false);
    wait_until(
      Duration::from_secs(2),
      Duration::from_millis(15),
      || h.nodes[0].committed_slot() > Some(slot_before_iso),
      "late renew commit did not replicate",
    )
    .await;
    let late_view = c2
      .authoritative_sync_view(shard)
      .await?
      .ok_or("missing late sync view")?;
    let serviceable = late_view
      .serviceable
      .ok_or("missing serviceable lease in late view")?;
    assert!(
      serviceable.expire_ms > grant1.expire_ms,
      "late renew did not advance authoritative sequence"
    );

    // Losing the ts2 ceiling receipt must keep the first loss and block same-epoch reuse.
    h.clock_ms.set(t0 + READ_RESERVE_MS + 1);
    let ts2 = HlcTs::new(h.clock_ms.get(), 9);
    let ts2_guard = mgr1.admit_read(shard, epoch1, ts2, h.clock_ms.get())?;
    obj.guard_fault.set(Some(fault));
    let loss_err = mgr1
      .reserve_read(&ts2_guard)
      .await
      .err()
      .ok_or("expected ts2 loss error")?;
    assert!(
      matches!(loss_err, ShardErr::ReadProtection { .. }),
      "unexpected loss error: {loss_err:?}"
    );
    assert_eq!(obj.guard_fault.get(), None);
    assert_eq!(mgr1.served_through(shard, epoch1)?, ts1);
    let loss = mgr1
      .unconfirmed_read_guard(shard, epoch1)
      .ok_or("ceiling receipt loss records first loss")?;
    assert!(loss.contains(&format!("shard={}", shard.0)), "{loss}");
    assert!(loss.contains(&format!("epoch={}", epoch1.0)), "{loss}");
    assert!(loss.contains("phase=publish_ceiling"), "{loss}");
    let expected_ceiling = match fault {
      GuardFault::LostReply => {
        assert!(loss.contains("lost guard reply"), "{loss}");
        HlcTs::new(ts2.physical_ms + READ_RESERVE_MS, 0)
      }
      GuardFault::SilentDropPut => {
        assert!(loss.contains("differs from committed receipt"), "{loss}");
        ceiling1
      }
      other => return Err(format!("unexpected fault {other:?}").into()),
    };
    let durable_after_ts2 = store.get(&key).await?;
    assert_eq!(ceiling_of(&durable_after_ts2.data)?, expected_ceiling);
    if fault == GuardFault::SilentDropPut {
      assert_eq!(durable_after_ts2, durable_after_ts1);
    } else {
      assert_ne!(durable_after_ts2.data, durable_after_ts1.data);
    }

    let deadline_before = mgr1.lease(shard).ok_or("missing mgr1 lease")?.expire_ms;
    assert_eq!(deadline_before, grant1.expire_ms.0);
    if fault == GuardFault::LostReply {
      assert_eq!(c1.renew(grant1).await, Err(DriverErr::Fenced));
      assert_eq!(
        mgr1.lease(shard).ok_or("missing mgr1 lease")?.expire_ms,
        deadline_before
      );
      let view = c1
        .authoritative_sync_view(shard)
        .await?
        .ok_or("missing c1 sync view")?;
      assert_eq!(
        view.serviceable.map(|s| (s.owner, s.epoch)),
        Some((NodeId(1), epoch1))
      );
      assert_eq!(
        mgr1.lease(shard).ok_or("missing mgr1 lease")?.expire_ms,
        deadline_before
      );
    } else {
      let view = c1
        .authoritative_sync_view(shard)
        .await?
        .ok_or("missing c1 sync view")?;
      assert_eq!(
        view.serviceable.map(|s| (s.owner, s.epoch)),
        Some((NodeId(1), epoch1))
      );
      assert_eq!(
        mgr1.lease(shard).ok_or("missing mgr1 lease")?.expire_ms,
        deadline_before
      );
      assert_eq!(c1.renew(grant1).await, Err(DriverErr::Fenced));
      assert_eq!(
        mgr1.lease(shard).ok_or("missing mgr1 lease")?.expire_ms,
        deadline_before
      );
    }
    assert_eq!(c1.verify(grant1).await, Err(DriverErr::Fenced));
    assert_eq!(
      mgr1.unconfirmed_read_guard(shard, epoch1).as_deref(),
      Some(loss.as_str())
    );

    // After expiry, the successor epoch inherits the persisted bound and fences old readers.
    h.clock_ms.set(t0 + 5_000);
    let grant2 = c2.acquire(shard).await?;
    assert_eq!(grant2.owner, NodeId(2));
    assert_eq!(grant2.epoch, Epoch(2));
    assert_eq!(mgr2.served_through(shard, grant2.epoch)?, expected_ceiling);
    let fresh_ts = HlcTs::new(h.clock_ms.get(), 1);
    let fresh = mgr2.admit_read(shard, grant2.epoch, fresh_ts, h.clock_ms.get())?;
    mgr2.reserve_read(&fresh).await?;
    mgr2.validate_read(&fresh, h.clock_ms.get())?;
    assert_eq!(mgr2.served_through(shard, grant2.epoch)?, fresh_ts);

    let now2 = h.clock_ms.get();
    assert!(matches!(
      mgr2.validate_read(&old_guard, now2),
      Err(ShardErr::Fenced { .. })
    ));
    assert!(matches!(
      mgr2.admit_registered_read(&lease, now2),
      Err(ShardErr::Fenced { .. })
    ));
    assert!(matches!(
      mgr2.validate_reader(&lease, now2),
      Err(ShardErr::Fenced { .. })
    ));

    let mut synced = c1
      .authoritative_sync_view(shard)
      .await?
      .ok_or("missing synced view")?;
    for _ in 0..100_u32 {
      if synced.serviceable.map(|s| s.owner) == Some(NodeId(2)) {
        break;
      }
      sleep(Duration::from_millis(20)).await;
      synced = c1
        .authoritative_sync_view(shard)
        .await?
        .ok_or("missing synced view")?;
    }
    assert_eq!(synced.fenced_epoch, grant2.epoch);
    assert_eq!(synced.serviceable.map(|s| s.owner), Some(NodeId(2)));
    assert!(mgr1.lease(shard).is_none());
    let now1 = h.clock_ms.get();
    assert!(matches!(
      mgr1.validate_read(&old_guard, now1),
      Err(ShardErr::ShardNotHeld(_))
    ));
    assert!(matches!(
      mgr1.admit_registered_read(&lease, now1),
      Err(ShardErr::ShardNotHeld(_))
    ));
    assert!(matches!(
      mgr1.validate_reader(&lease, now1),
      Err(ShardErr::ShardNotHeld(_))
    ));
  }

  // Drain failure after receipt loss keeps renew fenced.
  let drain_shard = ShardId(2770);
  let drain_grant = c1.acquire(drain_shard).await?;
  let drain_epoch = drain_grant.epoch;
  let now = h.clock_ms.get();
  let drain_read = mgr1.admit_read(drain_shard, drain_epoch, HlcTs::new(now, 1), now)?;
  obj.guard_fault.set(Some(GuardFault::LostReply));
  let drain_loss = mgr1
    .reserve_read(&drain_read)
    .await
    .err()
    .ok_or("expected drain loss error")?;
  assert!(matches!(drain_loss, ShardErr::ReadProtection { .. }));
  assert_eq!(obj.guard_fault.get(), None);
  let drain_details = mgr1
    .unconfirmed_read_guard(drain_shard, drain_epoch)
    .ok_or("drain shard ceiling loss recorded")?;
  assert!(
    drain_details.contains("phase=publish_ceiling"),
    "{drain_details}"
  );
  let drain_eng = mgr1.engine_live(drain_shard)?;
  drain_eng
    .put(b"drain-key".to_vec(), b"drain-value".to_vec())
    .await?;
  obj.arm_put_fail_once();
  assert!(matches!(
    c1.revoke(drain_grant).await,
    Err(DriverErr::Io(_))
  ));
  assert!(mgr1.lease(drain_shard).is_some());
  assert_eq!(c1.renew(drain_grant).await, Err(DriverErr::Fenced));
  assert_eq!(
    mgr1
      .unconfirmed_read_guard(drain_shard, drain_epoch)
      .as_deref(),
    Some(drain_details.as_str())
  );

  h.shutdown().await;
  Ok(())
}

#[hio::test]
async fn if275_read_guard_loss_fences_epoch_and_successor_inherits() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let obj = FaultObjStore::new(store.clone());
  let mut h = ClusterLeaseHarness::start(3).await;
  let mut c1 = h
    .make_client(
      "if275-a1",
      0,
      obj.clone(),
      1_000,
      Duration::from_millis(200),
    )
    .await;
  let mut c2 = h
    .make_client(
      "if275-a2",
      1,
      obj.clone(),
      1_000,
      Duration::from_millis(500),
    )
    .await;
  let (mgr1, mgr2) = (Rc::clone(c1.shard_mgr()), Rc::clone(c2.shard_mgr()));

  let shard = ShardId(2780);
  let key = ObjKey::parse("shard/2780/read.guard")?;
  let grant1 = c1.acquire(shard).await?;
  let epoch1 = grant1.epoch;
  let t0 = h.clock_ms.get();
  // The successor replica must observe the lease before its handoff can time it out.
  assert!(c2.authoritative_sync_view(shard).await?.is_some());
  mgr1
    .set_coverage_roster(
      shard,
      epoch1,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![member(1)],
      },
    )
    .await?;
  let lease = mgr1
    .register_reader(&ReaderRegReq {
      shard,
      epoch: epoch1,
      reader_id: 3,
      member: member(1),
      read_ts: HlcTs::new(t0, 3),
      ttl_ms: 10_000,
    })
    .await?;
  let guard1 = mgr1.admit_registered_read(&lease, t0)?;
  let ceiling1 = HlcTs::new(t0 + READ_RESERVE_MS, 0);
  mgr1.reserve_read(&guard1).await?;
  assert_eq!(ceiling_of(&store.get(&key).await?.data)?, ceiling1);
  assert_eq!(mgr1.served_through(shard, epoch1)?, HlcTs::new(t0, 3));

  // Cancelling a ceiling write fences the epoch and keeps the first loss.
  let guard2 = mgr1.admit_read(shard, epoch1, HlcTs::new(t0 + READ_RESERVE_MS + 1, 1), t0)?;
  obj.arm_put_hang();
  {
    let mut pending = pin!(mgr1.reserve_read(&guard2));
    poll_fn(|cx| {
      assert!(pending.as_mut().poll(cx).is_pending());
      Poll::Ready(())
    })
    .await;
  }
  obj.clear_faults();
  let loss = mgr1
    .unconfirmed_read_guard(shard, epoch1)
    .ok_or("cancelled ceiling write records first loss")?;
  assert!(loss.contains("phase=publish_ceiling"), "{loss}");
  assert!(
    loss.contains("cancelled while awaiting read guard receipt"),
    "{loss}"
  );
  assert_eq!(ceiling_of(&store.get(&key).await?.data)?, ceiling1);
  assert_eq!(c1.renew(grant1).await, Err(DriverErr::Fenced));
  assert_eq!(c1.verify(grant1).await, Err(DriverErr::Fenced));
  assert_eq!(
    mgr1.lease(shard).ok_or("missing mgr1 lease")?.expire_ms,
    grant1.expire_ms.0
  );
  let reason = read_protection_reason(
    mgr1
      .reserve_read(&guard2)
      .await
      .err()
      .ok_or("expected guard2 reserve_read error")?,
  )?;
  assert!(reason.contains("unconfirmed read ceiling"), "{reason}");
  assert!(reason.contains(&loss), "{reason}");
  assert_eq!(
    mgr1.unconfirmed_read_guard(shard, epoch1).as_deref(),
    Some(loss.as_str())
  );

  // The successor epoch inherits the confirmed ceiling and fences old readers.
  h.clock_ms.set(t0 + 5_000);
  let grant2 = c2.acquire(shard).await?;
  assert_eq!((grant2.owner, grant2.epoch), (NodeId(2), Epoch(2)));
  assert_eq!(mgr2.served_through(shard, grant2.epoch)?, ceiling1);
  let now2 = h.clock_ms.get();
  for err in [
    mgr2
      .validate_read(&guard1, now2)
      .err()
      .ok_or("expected guard1 fenced")?,
    mgr2
      .validate_read(&guard2, now2)
      .err()
      .ok_or("expected guard2 fenced")?,
    mgr2
      .validate_reader(&lease, now2)
      .err()
      .ok_or("expected reader fenced")?,
    mgr2
      .admit_registered_read(&lease, now2)
      .err()
      .ok_or("expected registered read fenced")?,
  ] {
    assert!(matches!(err, ShardErr::Fenced { .. }), "{err:?}");
  }
  h.shutdown().await;
  Ok(())
}

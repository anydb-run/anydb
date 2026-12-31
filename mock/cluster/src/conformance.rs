//! Trait-only async conformance checks for `anydb_spi_cluster` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::{future::Future, result::Result as CoreResult};

use anydb_spi_cluster::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, DropReason, LeaseSpi,
  Slot, ValueKey,
};
use anydb_spi_type::{NodeId, ShardId};

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

/// Control hooks for [`verify_lease_spi`] to inject partitions and advance authority clocks.
pub trait LeaseTestCtrl {
  /// Isolates or reconnects `node` relative to the lease authority quorum.
  fn set_isolated(&mut self, node: NodeId, isolated: bool);

  /// Returns the current logical clock reading in milliseconds.
  fn now_ms(&self) -> u64;

  /// Advances logical time by `delta_ms` milliseconds.
  fn advance_ms(&mut self, delta_ms: u64);

  /// Advances authoritative time past active lease TTL so expiration takeover can proceed.
  fn advance_past_ttl(&mut self);
}

/// Control hooks for [`verify_consensus_cluster`] across three consensus nodes.
pub trait ConsensusTestCtrl {
  /// Isolates `group_a` from `group_b`.
  fn isolate(&mut self, group_a: &[NodeId], group_b: &[NodeId]);

  /// Heals all active network partitions.
  fn heal(&mut self);

  /// Drives message delivery and timers until reachable quorums converge.
  fn pump(&mut self) -> impl Future<Output = ()>;

  /// Delivers a malformed or mismatched-sender message to `target`, returning the validation error.
  fn deliver_invalid(&mut self, target: NodeId) -> impl Future<Output = DriverResult<()>>;

  /// Arms a one-shot persistence failure on `node`.
  fn arm_persist_fail(&mut self, node: NodeId);
}

/// Verifies proposal admission separation, uncommitted compact rejection, and fail-stop fencing.
pub async fn verify_consensus_driver<D: ConsensusDriver>(
  driver: &mut D,
  payload: &[u8],
) -> CoreResult<(), Box<str>> {
  check(
    driver.committed_slot().is_none(),
    "fresh consensus driver must start with committed_slot() == None",
  )?;
  let ticket = driver
    .propose(payload)
    .await
    .map_err(|err| format!("propose failed: {err}"))?;
  check(ticket.key.seq > 0, "propose assigned zero sequence number")?;

  let bad_compact = driver.compact_through(Slot(99), b"invalid").await;
  check(
    bad_compact.is_err(),
    "compact_through accepted an uncommitted slot",
  )?;

  driver.fence();
  check(driver.is_fenced(), "fence did not set is_fenced")?;
  check(
    matches!(driver.propose(payload).await, Err(DriverErr::Fenced)),
    "fenced driver did not reject propose",
  )?;
  check(
    matches!(
      driver.compact_through(Slot(0), b"snap").await,
      Err(DriverErr::Fenced)
    ),
    "fenced driver did not reject compact_through",
  )?;
  Ok(())
}

/// Verifies IF09 across 3 consensus handles: partition stall, heal convergence, contention drop,
/// invalid message rejection, snapshot delivery, and persist-failure self-fencing.
pub async fn verify_consensus_cluster<D: ConsensusDriver, C: ConsensusTestCtrl>(
  nodes: &mut [D; 3],
  ids: [NodeId; 3],
  ctrl: &mut C,
) -> CoreResult<(), Box<str>> {
  let [n1, n2, n3] = nodes;
  let [id1, id2, id3] = ids;
  // 1. Partition proposer n1; 2 sequential proposals must not advance committed_slot().
  ctrl.isolate(&[id1], &[id2, id3]);
  let t1 = n1
    .propose(b"iso-a")
    .await
    .map_err(|e| format!("isolated propose 1 failed: {e}"))?;
  let t2 = n1
    .propose(b"iso-b")
    .await
    .map_err(|e| format!("isolated propose 2 failed: {e}"))?;
  ctrl.pump().await;
  check(
    n1.committed_slot().is_none(),
    "isolated proposer advanced committed_slot without quorum",
  )?;

  // 2. Heal partition; both entries commit in exact same order once on every replica.
  ctrl.heal();
  ctrl.pump().await;
  check(
    n1.committed_slot() == Some(Slot(1))
      && n2.committed_slot() == Some(Slot(1))
      && n3.committed_slot() == Some(Slot(1)),
    "healed 3-node cluster did not converge to Slot(1)",
  )?;
  let e1 = drain_commits(n1);
  let e2 = drain_commits(n2);
  let e3 = drain_commits(n3);
  check(
    e1.len() == 2 && e1 == e2 && e1 == e3,
    "committed entries diverged or duplicated after partition heal",
  )?;
  check(
    e1[0].key == t1.key && e1[1].key == t2.key,
    "committed entries did not preserve both healed proposals",
  )?;

  // 3. Invalid message is rejected with zero state mutation.
  let before_slot = n2.committed_slot();
  let inv = ctrl.deliver_invalid(id2).await;
  check(inv.is_err(), "invalid message was not rejected")?;
  check(
    n2.committed_slot() == before_slot && n2.drain_events().is_empty(),
    "invalid message mutated consensus state",
  )?;

  // 4. Concurrent contention on same slot produces explicit Preempted drop for the loser.
  let c1 = n1
    .propose(b"contend-1")
    .await
    .map_err(|e| format!("contend propose 1 failed: {e}"))?;
  let c2 = n2
    .propose(b"contend-2")
    .await
    .map_err(|e| format!("contend propose 2 failed: {e}"))?;
  ctrl.pump().await;
  let ev1 = n1.drain_events();
  let ev2 = n2.drain_events();
  let ev3 = n3.drain_events();
  let commits1 = extract_commits(&ev1);
  let commits2 = extract_commits(&ev2);
  let commits3 = extract_commits(&ev3);
  check(
    !commits1.is_empty() && commits1 == commits2 && commits1 == commits3,
    "concurrent proposals did not converge identically",
  )?;
  let won_key = commits1[0].key;
  let loser_events = if won_key == c1.key {
    &ev2
  } else {
    check(won_key == c2.key, "neither contended proposal won")?;
    &ev1
  };
  let loser_key = if won_key == c1.key { c2.key } else { c1.key };
  check(
    has_preempted(loser_events, loser_key),
    "losing concurrent proposer did not receive DropReason::Preempted",
  )?;

  // 5. Isolate n3, advance & compact majority, then heal n3 and verify snapshot state_byte delivery.
  ctrl.isolate(&[id3], &[id1, id2]);
  let _ = n1
    .propose(b"maj-3")
    .await
    .map_err(|e| format!("maj propose 3 failed: {e}"))?;
  let _ = n1
    .propose(b"maj-4")
    .await
    .map_err(|e| format!("maj propose 4 failed: {e}"))?;
  ctrl.pump().await;
  let compact_slot = n1
    .committed_slot()
    .ok_or_else(|| Box::<str>::from("expected committed slot on majority"))?;
  let snap_bytes = b"authoritative-snapshot-state".to_vec();
  n1.compact_through(compact_slot, &snap_bytes)
    .await
    .map_err(|e| format!("n1 compact_through failed: {e}"))?;
  n2.compact_through(compact_slot, &snap_bytes)
    .await
    .map_err(|e| format!("n2 compact_through failed: {e}"))?;
  let post_snap = n1
    .propose(b"post-snap")
    .await
    .map_err(|e| format!("post-snap propose failed: {e}"))?;
  ctrl.pump().await;

  ctrl.heal();
  ctrl.pump().await;
  let n3_events = n3.drain_events();
  let got_snap = n3_events.iter().any(|ev| match ev {
    ConsensusEvent::Snapshot {
      through,
      state_byte,
    } => *through == compact_slot && state_byte == &snap_bytes,
    _ => false,
  });
  check(
    got_snap,
    "lagging replica did not deliver installed snapshot state_byte to upper state machine",
  )?;
  let got_post = extract_commits(&n3_events)
    .iter()
    .any(|c| c.key == post_snap.key && c.payload == b"post-snap");
  check(
    got_post,
    "lagging replica did not apply incremental commit after snapshot",
  )?;

  // 6. Persist failure triggers permanent self-fencing.
  ctrl.arm_persist_fail(id2);
  let fail_res = n2.propose(b"should-fail").await;
  check(fail_res.is_err(), "armed persist failure did not fail")?;
  check(n2.is_fenced(), "persist failure did not self-fence driver")?;
  check(
    matches!(n2.propose(b"after-fail").await, Err(DriverErr::Fenced)),
    "fenced driver accepted subsequent proposal",
  )?;
  Ok(())
}

fn drain_commits<D: ConsensusDriver>(driver: &mut D) -> Vec<CommittedEntry> {
  extract_commits(&driver.drain_events())
}

fn extract_commits(events: &[ConsensusEvent]) -> Vec<CommittedEntry> {
  events
    .iter()
    .filter_map(|ev| match ev {
      ConsensusEvent::Commit(entry) => Some(entry.clone()),
      _ => None,
    })
    .collect()
}

fn has_preempted(events: &[ConsensusEvent], key: ValueKey) -> bool {
  events.iter().any(|ev| {
    matches!(
      ev,
      ConsensusEvent::ProposalDropped {
        key: k,
        reason: DropReason::Preempted,
        ..
      } if *k == key
    )
  })
}

/// Verifies IF08 across two independent [`LeaseSpi`] handles: contention, renewal, replay
/// rejection, minority isolation (`NoQuorum`), expiry takeover with strictly higher epoch, and revoke.
pub async fn verify_lease_spi<L: LeaseSpi, C: LeaseTestCtrl>(
  client_a: &mut L,
  client_b: &mut L,
  ctrl: &mut C,
  shard: ShardId,
  owner_a: NodeId,
  owner_b: NodeId,
) -> CoreResult<(), Box<str>> {
  let grant_a1 = client_a
    .acquire(shard)
    .await
    .map_err(|err| format!("acquire failed: {err}"))?;
  check(grant_a1.owner == owner_a, "acquire returned wrong owner")?;

  check(
    matches!(client_a.acquire(shard).await, Err(DriverErr::LeaseActive)),
    "same-owner acquire replaced an active lease",
  )?;
  let verified = client_a
    .verify(grant_a1)
    .await
    .map_err(|err| format!("verify failed: {err}"))?;
  check(verified == grant_a1, "verify returned mismatched grant")?;

  let contend = client_b.acquire(shard).await;
  check(
    matches!(contend, Err(DriverErr::NotLeader { hint: Some(id) }) if id == owner_a),
    "competing client acquired active lease before expiry",
  )?;

  let grant_a2 = client_a
    .renew(grant_a1)
    .await
    .map_err(|err| format!("renew failed: {err}"))?;
  check(
    grant_a2.epoch == grant_a1.epoch && grant_a2.expire_ms > grant_a1.expire_ms,
    "renew did not advance grant deadline under same epoch",
  )?;

  // Contending client observes renewed lease and is still blocked before TTL expiry.
  let contend_renewed = client_b.acquire(shard).await;
  check(
    matches!(contend_renewed, Err(DriverErr::NotLeader { .. })),
    "competing client acquired renewed active lease before expiry",
  )?;

  // Replaying superseded LeaseGrant must be rejected by authority.
  check(
    client_a.renew(grant_a1).await.is_err(),
    "replayed old LeaseGrant succeeded in renew",
  )?;
  check(
    client_a.revoke(grant_a1).await.is_err(),
    "replayed old LeaseGrant succeeded in revoke",
  )?;

  // Isolate old owner: minority renew must fail with NoQuorum.
  ctrl.set_isolated(owner_a, true);
  let iso_renew = client_a.renew(grant_a2).await;
  check(
    matches!(iso_renew, Err(DriverErr::NoQuorum)),
    "isolated old owner renew did not return NoQuorum",
  )?;

  // Advance past expiry so client_b can take over with strictly higher epoch.
  ctrl.advance_past_ttl();
  let grant_b = client_b
    .acquire(shard)
    .await
    .map_err(|err| format!("takeover acquire failed: {err}"))?;
  check(grant_b.owner == owner_b, "takeover returned wrong owner")?;
  check(
    grant_b.epoch > grant_a2.epoch,
    "takeover epoch did not strictly exceed previous grant",
  )?;

  // Heal old owner: stale grant renew/verify/revoke must be rejected as StaleEpoch.
  ctrl.set_isolated(owner_a, false);
  check(
    matches!(
      client_a.renew(grant_a2).await,
      Err(DriverErr::StaleEpoch { .. })
    ),
    "stale owner renew was not rejected with StaleEpoch",
  )?;
  check(
    matches!(
      client_a.verify(grant_a2).await,
      Err(DriverErr::StaleEpoch { .. })
    ),
    "stale grant verify was not rejected with StaleEpoch",
  )?;
  check(
    matches!(
      client_a.revoke(grant_a2).await,
      Err(DriverErr::StaleEpoch { .. })
    ),
    "stale grant revoke was not rejected with StaleEpoch",
  )?;

  // Active owner revokes cleanly; subsequent verify/revoke fails.
  client_b
    .revoke(grant_b)
    .await
    .map_err(|err| format!("revoke failed: {err}"))?;
  check(
    client_b.verify(grant_b).await.is_err(),
    "revoked lease still passed verify",
  )?;
  check(
    client_b.revoke(grant_b).await.is_err(),
    "replayed revoke on revoked lease succeeded",
  )?;

  // IF164: verify revoke at -1ms (succeeds), 0ms (LeaseExpired), and +1ms (LeaseExpired) + takeover.
  let grant_exp1 = client_a
    .acquire(shard)
    .await
    .map_err(|err| format!("acquire for pre-expiry revoke failed: {err}"))?;
  let before_exp_delta = grant_exp1
    .expire_ms
    .0
    .saturating_sub(ctrl.now_ms())
    .saturating_sub(1);
  if before_exp_delta > 0 {
    ctrl.advance_ms(before_exp_delta);
  }
  client_a
    .revoke(grant_exp1)
    .await
    .map_err(|err| format!("revoke 1ms before expiry failed: {err}"))?;

  let grant_exp2 = client_b
    .acquire(shard)
    .await
    .map_err(|err| format!("acquire for exact-expiry revoke failed: {err}"))?;
  // The contender must observe the new owner before its local TTL clock can start.
  check(
    matches!(client_a.acquire(shard).await, Err(DriverErr::NotLeader { hint: Some(id) }) if id == owner_b),
    "contender did not observe the new lease owner",
  )?;
  let to_exp_delta = grant_exp2.expire_ms.0.saturating_sub(ctrl.now_ms());
  if to_exp_delta > 0 {
    ctrl.advance_ms(to_exp_delta);
  }
  check(
    matches!(
      client_b.revoke(grant_exp2).await,
      Err(DriverErr::LeaseExpired)
    ),
    "revoke at exact expiry did not return LeaseExpired",
  )?;
  ctrl.advance_ms(1);
  check(
    matches!(
      client_b.revoke(grant_exp2).await,
      Err(DriverErr::LeaseExpired)
    ),
    "revoke 1ms after expiry did not return LeaseExpired",
  )?;
  ctrl.advance_past_ttl();
  let grant_takeover = client_a
    .acquire(shard)
    .await
    .map_err(|err| format!("post-expired-revoke takeover failed: {err}"))?;
  check(
    grant_takeover.owner == owner_a && grant_takeover.epoch > grant_exp2.epoch,
    "takeover after expired revoke did not advance owner and epoch",
  )?;
  client_a
    .revoke(grant_takeover)
    .await
    .map_err(|err| format!("final revoke failed: {err}"))?;
  Ok(())
}

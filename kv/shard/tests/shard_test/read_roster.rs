//! Coverage roster wire validation, inheritance, version fencing, and absence rules.

use anydb_kv_shard::{CoverageMember, CoverageRoster, MemberSafeReport, ReaderLease, ReaderRegReq};
use crypto_base::Sha256Hasher;

use super::*;

pub(super) fn member(node: u64, core_id: u32, keyspace_id: u32) -> CoverageMember {
  CoverageMember {
    node_id: NodeId(node),
    core_id,
    keyspace_id,
  }
}

pub(super) fn roster(coverage_ver: u64, member_li: &[CoverageMember]) -> CoverageRoster {
  CoverageRoster {
    coverage_ver,
    member_li: member_li.to_vec(),
  }
}

pub(super) fn report(
  m: CoverageMember,
  epoch: Epoch,
  coverage_ver: u64,
  safe_ms: u64,
  observed_at_ms: u64,
) -> MemberSafeReport {
  MemberSafeReport {
    member: m,
    owner_epoch: epoch,
    coverage_ver,
    oldest_active_ts: None,
    safe_upper_ts: HlcTs::new(safe_ms, 0),
    observed_at_ms,
    ttl_ms: 500,
  }
}

pub(super) fn reg_req(
  shard: ShardId,
  epoch: Epoch,
  reader_id: u64,
  m: CoverageMember,
  ms: u64,
) -> ReaderRegReq {
  ReaderRegReq {
    shard,
    epoch,
    reader_id,
    member: m,
    read_ts: HlcTs::new(ms, 0),
    ttl_ms: 400,
  }
}

pub(super) fn read_protection_reason(err: ShardErr) -> String {
  match err {
    ShardErr::ReadProtection { reason, .. } => reason.into(),
    other => panic!("expected ReadProtection, got {other:?}"),
  }
}

fn guard_coverage_ver_of(data: &[u8]) -> u64 {
  u64::from_be_bytes(data[12..20].try_into().unwrap())
}

pub(super) fn roster_ver_of(data: &[u8]) -> u64 {
  u64::from_be_bytes(data[20..28].try_into().unwrap())
}

fn roster_bytes(
  shard: ShardId,
  epoch: Epoch,
  coverage_ver: u64,
  member_li: &[CoverageMember],
) -> Vec<u8> {
  let mut sorted = member_li.to_vec();
  sorted.sort_unstable();
  let count = u32::try_from(sorted.len()).unwrap();
  let mut hasher = Sha256Hasher::new();
  hasher.update(b"ANYDB_ROSTER_V1");
  hasher.update(&coverage_ver.to_be_bytes());
  hasher.update(&count.to_be_bytes());
  for m in &sorted {
    hasher.update(&m.node_id.0.to_be_bytes());
    hasher.update(&m.core_id.to_be_bytes());
    hasher.update(&m.keyspace_id.to_be_bytes());
  }
  let mut digest = hasher.finalize();
  if digest == [0_u8; 32] {
    digest[31] = 1;
  }
  let mut out = Vec::with_capacity(64 + sorted.len() * 16);
  out.extend_from_slice(b"ARRS");
  out.extend_from_slice(&shard.0.to_be_bytes());
  out.extend_from_slice(&epoch.0.to_be_bytes());
  out.extend_from_slice(&coverage_ver.to_be_bytes());
  out.extend_from_slice(&count.to_be_bytes());
  out.extend_from_slice(&digest);
  for m in &sorted {
    out.extend_from_slice(&m.node_id.0.to_be_bytes());
    out.extend_from_slice(&m.core_id.to_be_bytes());
    out.extend_from_slice(&m.keyspace_id.to_be_bytes());
  }
  out
}

#[hio::test]
async fn ul1_24_roster_wire_mutations_rejected_on_inherit() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "roster-wire",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock),
    HotCfg::default(),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(2801);
  let scope = "shard:2801";
  let roster_key = ObjKey::parse("shard/2801/read.roster").unwrap();
  let grant = client.acquire(shard).await.unwrap();
  let m1 = member(1, 0, 1);
  let m2 = member(2, 0, 2);
  mgr
    .set_coverage_roster(shard, grant.epoch, roster(1, &[m2, m1]))
    .await
    .unwrap();
  let mut previous = obj.get(&roster_key).await.unwrap();
  assert_eq!(
    previous.data,
    roster_bytes(shard, grant.epoch, 1, &[m1, m2])
  );
  client.revoke(grant).await.unwrap();
  clock.set(grant.expire_ms.0 + 100);

  type RosterMutation = (&'static str, fn(&mut Vec<u8>, Epoch));
  let mutate_li: [RosterMutation; 14] = [
    ("truncated-header", |b, _| {
      b.truncate(63);
    }),
    ("empty-body", |b, _| {
      b.truncate(64);
    }),
    ("truncated-tail", |b, _| {
      b.pop();
    }),
    ("bad-magic", |b, _| b[0] ^= 1),
    ("bad-shard", |b, _| b[4] ^= 1),
    ("epoch-zero", |b, _| b[12..20].fill(0)),
    ("epoch-mismatch", |b, ep| {
      b[12..20].copy_from_slice(&(ep.0 + 1).to_be_bytes());
    }),
    ("coverage-zero", |b, _| b[20..28].fill(0)),
    ("member-zero", |b, _| b[28..32].fill(0)),
    ("member-overflow", |b, _| {
      b[28..32].copy_from_slice(&u32::MAX.to_be_bytes());
    }),
    ("length-mismatch", |b, _| {
      b[28..32].copy_from_slice(&1u32.to_be_bytes());
    }),
    ("digest-zero", |b, _| b[32..64].fill(0)),
    ("digest-mismatch", |b, _| b[32] ^= 1),
    ("unsorted-members", |b, _| {
      let first = b[64..80].to_vec();
      let second = b[80..96].to_vec();
      b[64..80].copy_from_slice(&second);
      b[80..96].copy_from_slice(&first);
    }),
  ];
  for (label, mutate) in mutate_li {
    let cur_ep = client
      .authoritative_view(shard)
      .unwrap()
      .unwrap()
      .fenced_epoch;
    let mut bytes = roster_bytes(shard, cur_ep, 1, &[m1, m2]);
    mutate(&mut bytes, cur_ep);
    previous.meta = obj
      .put(
        &roster_key,
        &bytes,
        PutCond::if_version(previous.meta.version).with_fence(scope, cur_ep),
      )
      .await
      .unwrap();
    previous.data = bytes;
    let result = client.acquire(shard).await;
    assert!(
      matches!(result, Err(DriverErr::Io(_))),
      "{label}: {result:?}"
    );
    assert!(mgr.lease(shard).is_none(), "{label}");
    let view = client.authoritative_view(shard).unwrap().unwrap();
    assert!(view.serviceable.is_none(), "{label}");
    assert_eq!(obj.get(&roster_key).await.unwrap(), previous, "{label}");
  }

  let cur_ep = client
    .authoritative_view(shard)
    .unwrap()
    .unwrap()
    .fenced_epoch;
  let good = roster_bytes(shard, cur_ep, 1, &[m1, m2]);
  let _ = obj
    .put(
      &roster_key,
      &good,
      PutCond::if_version(previous.meta.version).with_fence(scope, cur_ep),
    )
    .await
    .unwrap();
  let next = client.acquire(shard).await.unwrap();
  assert!(next.epoch.0 > cur_ep.0);
  assert!(mgr.active_coverage(shard, next.epoch).unwrap().is_some());
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn ul1_24_inherit_rejects_roster_below_or_mismatched_with_guard() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "roster-guard",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock),
    HotCfg::default(),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(2802);
  let scope = "shard:2802";
  let guard_key = ObjKey::parse("shard/2802/read.guard").unwrap();
  let roster_key = ObjKey::parse("shard/2802/read.roster").unwrap();
  let grant = client.acquire(shard).await.unwrap();
  let epoch = grant.epoch;
  let m1 = member(1, 0, 1);
  let m2 = member(2, 0, 2);
  let now = clock.get();
  mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1, m2]))
    .await
    .unwrap();
  mgr
    .advance_read_floor(
      shard,
      epoch,
      1,
      &[report(m1, epoch, 1, 50, now), report(m2, epoch, 1, 50, now)],
    )
    .await
    .unwrap();
  mgr
    .set_coverage_roster(shard, epoch, roster(2, &[m1, m2]))
    .await
    .unwrap();
  mgr
    .advance_read_floor(
      shard,
      epoch,
      2,
      &[report(m1, epoch, 2, 70, now), report(m2, epoch, 2, 70, now)],
    )
    .await
    .unwrap();
  let guard_before = obj.get(&guard_key).await.unwrap();
  assert_eq!(guard_coverage_ver_of(&guard_before.data), 2);
  let mut stored_roster = obj.get(&roster_key).await.unwrap();
  client.revoke(grant).await.unwrap();
  clock.set(grant.expire_ms.0 + 100);

  // Roster coverage version below the inherited guard version is rejected.
  let cur_ep = client
    .authoritative_view(shard)
    .unwrap()
    .unwrap()
    .fenced_epoch;
  let lower = roster_bytes(shard, cur_ep, 1, &[m1, m2]);
  stored_roster.meta = obj
    .put(
      &roster_key,
      &lower,
      PutCond::if_version(stored_roster.meta.version).with_fence(scope, cur_ep),
    )
    .await
    .unwrap();
  assert!(matches!(client.acquire(shard).await, Err(DriverErr::Io(_))));
  assert!(mgr.lease(shard).is_none());
  assert_eq!(obj.get(&guard_key).await.unwrap(), guard_before);

  // Equal guard version with a different roster digest is rejected.
  let cur_ep = client
    .authoritative_view(shard)
    .unwrap()
    .unwrap()
    .fenced_epoch;
  let mismatch = roster_bytes(shard, cur_ep, 2, &[m1]);
  stored_roster.meta = obj
    .put(
      &roster_key,
      &mismatch,
      PutCond::if_version(stored_roster.meta.version).with_fence(scope, cur_ep),
    )
    .await
    .unwrap();
  assert!(matches!(client.acquire(shard).await, Err(DriverErr::Io(_))));
  assert!(mgr.lease(shard).is_none());
  assert_eq!(obj.get(&guard_key).await.unwrap(), guard_before);

  // A roster matching the inherited guard version and digest recovers inheritance.
  let cur_ep = client
    .authoritative_view(shard)
    .unwrap()
    .unwrap()
    .fenced_epoch;
  let matching = roster_bytes(shard, cur_ep, 2, &[m1, m2]);
  let _ = obj
    .put(
      &roster_key,
      &matching,
      PutCond::if_version(stored_roster.meta.version).with_fence(scope, cur_ep),
    )
    .await
    .unwrap();
  let next = client.acquire(shard).await.unwrap();
  assert!(next.epoch.0 > cur_ep.0);
  assert_eq!(
    mgr.active_coverage(shard, next.epoch).unwrap().unwrap().0,
    2
  );
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn ul1_24_roster_not_found_version_rules_and_reader_admission() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "roster-rules",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock),
    HotCfg::default(),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(2803);
  let roster_key = ObjKey::parse("shard/2803/read.roster").unwrap();
  let grant = client.acquire(shard).await.unwrap();
  let epoch = grant.epoch;
  let m1 = member(1, 0, 1);
  let m2 = member(2, 0, 2);
  let m3 = member(3, 0, 3);

  // Missing roster stays absent and blocks reader registration and renewal.
  assert_eq!(mgr.inherited_coverage(shard, epoch).unwrap(), None);
  assert_eq!(mgr.active_coverage(shard, epoch).unwrap(), None);
  let err = mgr
    .register_reader(&reg_req(shard, epoch, 1, m1, 50))
    .await
    .unwrap_err();
  assert!(
    read_protection_reason(err).contains("missing coverage roster"),
    "register must fail without a roster"
  );
  let fake_lease = ReaderLease {
    shard,
    epoch,
    coverage_ver: 0,
    reader_id: 9,
    token: 1,
    member: m1,
    read_ts: HlcTs::new(50, 0),
    expire_ms: clock.get() + 1_000,
  };
  let err = mgr.renew_reader(&fake_lease, 400).await.unwrap_err();
  assert!(
    read_protection_reason(err).contains("missing coverage roster"),
    "renew must fail without a roster"
  );

  // Unsorted input is canonicalized before persistence.
  mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m2, m1]))
    .await
    .unwrap();
  let digest1 = mgr.active_coverage(shard, epoch).unwrap().unwrap().1;
  assert_eq!(mgr.inherited_coverage(shard, epoch).unwrap(), None);
  assert_eq!(
    obj.get(&roster_key).await.unwrap().data,
    roster_bytes(shard, epoch, 1, &[m1, m2])
  );

  // Re-pushing the same version and digest is idempotent.
  mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1, m2]))
    .await
    .unwrap();
  assert_eq!(
    mgr.active_coverage(shard, epoch).unwrap(),
    Some((1, digest1))
  );

  // Same version with a different digest is rejected without poisoning the fence.
  let err = mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1]))
    .await
    .unwrap_err();
  assert!(
    read_protection_reason(err).contains("changed without advancing version"),
    "same version different digest must be rejected"
  );
  assert_eq!(
    mgr.active_coverage(shard, epoch).unwrap(),
    Some((1, digest1))
  );

  mgr
    .set_coverage_roster(shard, epoch, roster(2, &[m1, m2]))
    .await
    .unwrap();
  let digest2 = mgr.active_coverage(shard, epoch).unwrap().unwrap().1;
  assert_ne!(digest2, digest1);

  // Regressing the version is rejected without poisoning the fence.
  let err = mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1, m2]))
    .await
    .unwrap_err();
  assert!(
    read_protection_reason(err).contains("must advance monotonically"),
    "coverage version regression must be rejected"
  );
  assert_eq!(
    mgr.active_coverage(shard, epoch).unwrap(),
    Some((2, digest2))
  );

  // Reader registration binds to the active roster version and rejects outsiders.
  let lease = mgr
    .register_reader(&reg_req(shard, epoch, 1, m1, 50))
    .await
    .unwrap();
  assert_eq!(lease.coverage_ver, 2);
  let renewed = mgr.renew_reader(&lease, 400).await.unwrap();
  assert_eq!(renewed.coverage_ver, 2);
  let err = mgr
    .register_reader(&reg_req(shard, epoch, 2, m3, 50))
    .await
    .unwrap_err();
  assert!(
    read_protection_reason(err).contains("unregistered coverage member"),
    "member outside the roster must be rejected"
  );
  mgr.release_reader(&renewed).await.unwrap();
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn ul1_24_roster_above_guard_does_not_rewrite_published_state() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "roster-above-guard",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock),
    HotCfg::default(),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(2804);
  let guard_key = ObjKey::parse("shard/2804/read.guard").unwrap();
  let grant = client.acquire(shard).await.unwrap();
  let epoch = grant.epoch;
  let m1 = member(1, 0, 1);
  let m2 = member(2, 0, 2);
  let now = clock.get();
  mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1, m2]))
    .await
    .unwrap();
  let proof1 = mgr
    .advance_read_floor(
      shard,
      epoch,
      1,
      &[report(m1, epoch, 1, 50, now), report(m2, epoch, 1, 50, now)],
    )
    .await
    .unwrap();
  let guard_v1 = obj.get(&guard_key).await.unwrap();
  assert_eq!(guard_coverage_ver_of(&guard_v1.data), 1);
  assert_eq!(mgr.authorized_gc_floor(shard, epoch).unwrap(), Some(proof1));

  // Advancing the roster above the published guard version is allowed.
  mgr
    .set_coverage_roster(shard, epoch, roster(2, &[m1, m2]))
    .await
    .unwrap();
  assert_eq!(mgr.active_coverage(shard, epoch).unwrap().unwrap().0, 2);
  // The roster write never rewrites the published guard coverage fields.
  assert_eq!(obj.get(&guard_key).await.unwrap(), guard_v1);
  assert_eq!(mgr.authorized_gc_floor(shard, epoch).unwrap(), None);
  assert_eq!(mgr.read_floor(shard, epoch).unwrap(), proof1.floor);

  let proof2 = mgr
    .advance_read_floor(
      shard,
      epoch,
      2,
      &[report(m1, epoch, 2, 70, now), report(m2, epoch, 2, 70, now)],
    )
    .await
    .unwrap();
  assert_eq!(proof2.floor, HlcTs::new(70, 0));
  let guard_v2 = obj.get(&guard_key).await.unwrap();
  assert_ne!(guard_v2.data, guard_v1.data);
  assert_eq!(guard_coverage_ver_of(&guard_v2.data), 2);
  assert_eq!(mgr.authorized_gc_floor(shard, epoch).unwrap(), Some(proof2));
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn ul1_24_missing_roster_rejected_for_persisted_guard() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "roster-missing-guard",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock),
    HotCfg::default(),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(2809);
  let scope = "shard:2809";
  let guard_key = ObjKey::parse("shard/2809/read.guard").unwrap();
  let roster_key = ObjKey::parse("shard/2809/read.roster").unwrap();
  let grant = client.acquire(shard).await.unwrap();
  let epoch = grant.epoch;
  let m1 = member(1, 0, 1);
  let now = clock.get();
  mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1]))
    .await
    .unwrap();
  mgr
    .advance_read_floor(shard, epoch, 1, &[report(m1, epoch, 1, 50, now)])
    .await
    .unwrap();
  let guard_before = obj.get(&guard_key).await.unwrap();
  assert_eq!(guard_coverage_ver_of(&guard_before.data), 1);
  let stored_roster = obj.get(&roster_key).await.unwrap();
  client.revoke(grant).await.unwrap();
  clock.set(grant.expire_ms.0 + 100);

  let cur_ep = client
    .authoritative_view(shard)
    .unwrap()
    .unwrap()
    .fenced_epoch;
  assert!(
    obj
      .delete(
        &roster_key,
        DeleteCond::if_version(stored_roster.meta.version).with_fence(scope, cur_ep),
      )
      .await
      .unwrap()
  );
  let err = client.acquire(shard).await.unwrap_err();
  assert!(matches!(err, DriverErr::Io(_)), "{err:?}");
  assert!(
    err
      .to_string()
      .contains("missing read roster for inherited guard"),
    "{err}"
  );
  assert!(mgr.lease(shard).is_none());
  assert_eq!(obj.get(&guard_key).await.unwrap(), guard_before);
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn gv6_08_guard_rejects_roster_member_count_mismatch_on_inherit() {
  let obj = MemObjStore::new();
  let clock = Rc::new(Cell::new(100));
  let (dir, mgr) = make_mgr(
    "gv6-08-cnt",
    NodeId(1),
    obj.clone(),
    Rc::clone(&clock),
    HotCfg::default(),
  )
  .await;
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let mut client = ShardLeaseClient::new(
    Rc::clone(&mgr),
    AutoPumpDriver {
      cluster: cluster.clone(),
      inner: cluster.driver(NodeId(1)).unwrap(),
    },
  );
  let shard = ShardId(2810);
  let scope = "shard:2810";
  let guard_key = ObjKey::parse("shard/2810/read.guard").unwrap();
  let grant = client.acquire(shard).await.unwrap();
  let epoch = grant.epoch;
  let m1 = member(1, 0, 1);
  let m2 = member(2, 0, 2);
  let now = clock.get();
  mgr
    .set_coverage_roster(shard, epoch, roster(1, &[m1, m2]))
    .await
    .unwrap();
  let digest = mgr.active_coverage(shard, epoch).unwrap().unwrap().1;
  assert_ne!(digest, [0_u8; 32]);
  mgr
    .advance_read_floor(
      shard,
      epoch,
      1,
      &[report(m1, epoch, 1, 50, now), report(m2, epoch, 1, 50, now)],
    )
    .await
    .unwrap();

  let guard_rec = obj.get(&guard_key).await.unwrap();
  assert_eq!(guard_rec.data.len(), 84);
  assert_eq!(
    u32::from_be_bytes(guard_rec.data[40..44].try_into().unwrap()),
    2
  );
  assert_eq!(&guard_rec.data[44..76], &digest);

  // Tampering roster_member_cnt on the guard control frame must fail closed on inheritance.
  client.revoke(grant).await.unwrap();
  clock.set(grant.expire_ms.0 + 100);
  let cur_ep = client
    .authoritative_view(shard)
    .unwrap()
    .unwrap()
    .fenced_epoch;
  let mut bad_guard = guard_rec.data.clone();
  bad_guard[40..44].copy_from_slice(&1_u32.to_be_bytes());
  let _ = obj
    .put(
      &guard_key,
      &bad_guard,
      PutCond::if_version(guard_rec.meta.version).with_fence(scope, cur_ep),
    )
    .await
    .unwrap();
  let err = client.acquire(shard).await.unwrap_err();
  assert!(matches!(err, DriverErr::Io(_)), "{err:?}");
  assert!(
    err
      .to_string()
      .contains("read roster digest differs from read guard"),
    "{err}"
  );
  assert!(mgr.lease(shard).is_none());
  let _ = fs::remove_dir_all(dir);
}

//! Key-space orthogonality, compact binary codec, paged cleanup and strict
//! prefix validation coverage for `r18s4`.

use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_admin_core::{
  AdminIdentity, Bill, BillStatus, Decimal, Error, GroupAdminSpi, Money, OrgAdminSpi, Payment,
  SYS_ADMIN_ACCOUNT_FROZEN, SYS_ADMIN_BILL, SYS_ADMIN_GROUP, SYS_ADMIN_GROUP_ORG,
  SYS_ADMIN_GROUP_USER, SYS_ADMIN_ORG_WEIGHT, SYS_ADMIN_PAYMENT, SYS_ADMIN_USAGE_PUB,
  TiKvAdminPlane, UsageAdminSpi, UsageDetail, UsageGapStatus, UsageManifest, UsageReading,
  UsageVersion, UserBill,
  codec::{
    decode_bill, decode_payment, decode_usage_detail, decode_usage_manifest, encode_bill,
    encode_payment, encode_usage_detail, encode_usage_manifest,
  },
  key::{
    bill_key, frozen_key, group_key, group_org_all_prefix, group_org_key, group_org_prefix,
    group_org_reverse_all_prefix, group_org_reverse_key, group_org_reverse_prefix,
    group_user_all_prefix, group_user_key, group_user_org_prefix, group_user_prefix,
    group_user_reverse_all_prefix, group_user_reverse_key, group_user_reverse_org_prefix,
    group_user_reverse_prefix, org_weight_key, parse_bill_key, parse_frozen_key, parse_group_key,
    parse_group_org_key, parse_group_org_reverse_key, parse_group_user_key,
    parse_group_user_reverse_key, parse_org_weight_key, parse_payment_key, parse_usage_detail_key,
    parse_usage_manifest_key, payment_key, prefix_range, usage_detail_key, usage_manifest_key,
  },
  spi::UsageDetailScanReq,
};
use anydb_base::{
  AdaptiveWindow, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, Tso, UserId,
};
use anydb_catalog::table_prefix_with;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  OrgMeta, OrgMetaRow, UserRecord, org_key, user_key,
};
use hio::MockRuntime;
use jiff::{civil::date, tz::TimeZone};

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity() -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(1),
    org_name: "sys".to_owned(),
    role_id: RoleId::new(1),
    role_name: "root".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: true,
  }
}

fn tenant_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
    org_name: format!("org_{org_id:x}"),
    role_id: RoleId::new(10),
    role_name: "admin".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: false,
  }
}

fn plain_plane(cluster: &MockCluster) -> TiKvAdminPlane<MockTiKvClient> {
  let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec"));
  TiKvAdminPlane::new(client, OrgId::new(1), "sys")
}

fn raw_write(cluster: &MockCluster, key: &[u8], value: Option<Vec<u8>>) {
  let codec = cluster.codec("anydb").expect("codec");
  let physical = codec.pack_key(key);
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(vec![(physical, value)], start_ts, commit_ts, 0);
}

fn seed_org_and_user(cluster: &MockCluster, org_id: OrgId, user_id: UserId, name: &str) {
  let meta = OrgMeta {
    org_id,
    name: format!("org_{:x}", org_id.get()).into(),
    ..OrgMeta::default()
  };
  let meta_row = OrgMetaRow {
    meta,
    commit_ts: Tso(1),
  };
  let user = UserRecord {
    org_id,
    user_id,
    name: name.into(),
    disabled: false,
    dedicated_db_id: None,
  };
  raw_write(
    cluster,
    &org_key(org_id),
    Some(meta_row.encode().expect("encode org")),
  );
  raw_write(
    cluster,
    &user_key(org_id, user_id),
    Some(user.encode().expect("encode user")),
  );
}

fn utc_ms(year: i16, month: i8, day: i8) -> u64 {
  let zoned = TimeZone::UTC
    .to_ambiguous_zoned_datetime(date(year, month, day).at(0, 0, 0, 0))
    .unambiguous()
    .expect("valid utc date");
  u64::try_from(zoned.timestamp().as_millisecond()).expect("non-negative epoch ms")
}

fn reading(as_of_ms: u64, cpu_us: u128) -> UsageReading {
  UsageReading::from_cumulative(as_of_ms, cpu_us * 1_000, 2048, 86_400_000)
}

#[test]
fn high_byte_ff_org_and_user_ids_never_collide() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let plane = plain_plane(&cluster);
    let plat = platform_identity();
    plane
      .init_default_groups(&plat, budget())
      .await
      .expect("init defaults");
    plane
      .set_group(&plat, 7, 9_000, budget())
      .await
      .expect("set group 7");

    let high_org = OrgId::new(0xFF00_0000_0000_0001);
    let max_org = OrgId::new(u64::MAX);
    let high_user = UserId::new(0xFFFF_FFFF_FFFF_FFFE);
    let max_user = UserId::new(u64::MAX);
    seed_org_and_user(&cluster, high_org, high_user, "ff_user");
    seed_org_and_user(&cluster, max_org, max_user, "max_user");

    assert!(!prefix_range(group_org_all_prefix()).contains(&group_org_reverse_key(high_org.get(), 7)));
    assert!(!prefix_range(group_org_reverse_all_prefix()).contains(&group_org_key(max_org.get(), 7)));
    assert!(
      !prefix_range(group_user_all_prefix())
        .contains(&group_user_reverse_key(high_org.get(), 7, max_user.get()))
    );
    assert!(
      !prefix_range(group_user_reverse_all_prefix())
        .contains(&group_user_key(max_org.get(), max_user.get(), 7))
    );

    for (org_id, user_id) in [(high_org, high_user), (max_org, max_user)] {
      let tenant = tenant_identity(org_id.get());
      assert!(
        plane
          .grant_org_group(&plat, org_id, 7, budget())
          .await
          .expect("grant")
      );
      assert!(
        plane
          .add_user_group(&tenant, None, user_id, 7, budget())
          .await
          .expect("add user group")
      );
      let org_rows = plane
        .list_org_group(&plat, Some(org_id), budget())
        .await
        .expect("list org group");
      assert_eq!(org_rows.len(), 1);
      assert_eq!(org_rows[0].org_id, org_id.get());
      assert_eq!(org_rows[0].group_id, 7);

      let user_rows = plane
        .list_user_group(&plat, Some(org_id), Some(user_id), budget())
        .await
        .expect("list user group");
      assert_eq!(user_rows.len(), 1);
      assert_eq!(user_rows[0].org_id, org_id.get());
      assert_eq!(user_rows[0].user_id, user_id.get());
      assert_eq!(user_rows[0].group_id, 7);

      assert_eq!(
        plane
          .effective_cpu_ms(Some((org_id, user_id)), budget())
          .await
          .expect("effective"),
        9_000
      );
      assert!(
        plane
          .remove_user_group(&tenant, None, user_id, 7, budget())
          .await
          .expect("remove user group")
      );
      assert!(
        plane
          .revoke_org_group(&plat, org_id, 7, budget())
          .await
          .expect("revoke")
      );
    }

    assert!(
      plane
        .list_org_group(&plat, None, budget())
        .await
        .expect("list all org groups")
        .is_empty()
    );
    assert!(
      plane
        .list_user_group(&plat, None, None, budget())
        .await
        .expect("list all user groups")
        .is_empty()
    );
    assert!(
      plane
        .delete_group(&plat, 7, budget())
        .await
        .expect("delete group 7")
    );
  });
}

#[test]
fn purge_org_admin_rows_leaves_zero_primary_or_reverse_orphans() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let plane = plain_plane(&cluster);
    let plat = platform_identity();
    let target_org = plane.org_ensure(&plat, 50, 1, budget()).await.expect("org 1");
    let keep_org = plane.org_ensure(&plat, 50, 2, budget()).await.expect("org 2");
    for gid in 10..275_u32 {
      raw_write(&cluster, &group_org_key(target_org.get(), gid), Some(vec![1]));
      raw_write(
        &cluster,
        &group_org_reverse_key(target_org.get(), gid),
        Some(vec![1]),
      );
      raw_write(
        &cluster,
        &group_user_key(target_org.get(), 100 + u64::from(gid), gid),
        Some(vec![1]),
      );
      raw_write(
        &cluster,
        &group_user_reverse_key(target_org.get(), gid, 100 + u64::from(gid)),
        Some(vec![1]),
      );
    }
    raw_write(&cluster, &group_org_key(keep_org.get(), 10), Some(vec![1]));
    raw_write(
      &cluster,
      &group_org_reverse_key(keep_org.get(), 10),
      Some(vec![1]),
    );
    raw_write(
      &cluster,
      &group_user_key(keep_org.get(), 999, 10),
      Some(vec![1]),
    );
    raw_write(
      &cluster,
      &group_user_reverse_key(keep_org.get(), 10, 999),
      Some(vec![1]),
    );

    let tso_before = cluster.tso_one();
    plane
      .purge_org_admin_rows(target_org, budget())
      .await
      .expect("purge target");
    let tso_after = cluster.tso_one();
    assert!(
      tso_after - tso_before < 16,
      "purge should reuse snapshots per table prefix instead of churning TSO per batch"
    );

    for prefix in [
      group_org_all_prefix(),
      group_org_reverse_all_prefix(),
      group_user_all_prefix(),
      group_user_reverse_all_prefix(),
    ] {
      let rows = plane
        .scan_range(prefix_range(prefix), u32::MAX, budget())
        .await
        .expect("scan table");
      assert_eq!(rows.len(), 1, "only keep_org row may remain");
    }
    assert!(
      plane
        .scan_range(
          prefix_range(group_org_prefix(target_org.get())),
          u32::MAX,
          budget()
        )
        .await
        .expect("target org primary")
        .is_empty()
    );
    assert!(
      plane
        .scan_range(
          prefix_range(group_user_org_prefix(target_org.get())),
          u32::MAX,
          budget()
        )
        .await
        .expect("target user primary")
        .is_empty()
    );
    assert!(
      plane
        .scan_range(
          prefix_range(group_user_reverse_org_prefix(target_org.get())),
          u32::MAX,
          budget()
        )
        .await
        .expect("target user reverse")
        .is_empty()
    );
  });
}

#[test]
fn revoke_org_group_and_delete_group_paginate_beyond_64_rows() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let plane = plain_plane(&cluster);
    let plat = platform_identity();
    plane
      .set_group(&plat, 9, 4_000, budget())
      .await
      .expect("set group 9");
    let org_id = plane.org_ensure(&plat, 60, 1, budget()).await.expect("org");
    assert!(
      plane
        .grant_org_group(&plat, org_id, 9, budget())
        .await
        .expect("grant 9")
    );
    for uid in 1..=150_u64 {
      raw_write(
        &cluster,
        &group_user_key(org_id.get(), uid, 9),
        Some(vec![1]),
      );
      raw_write(
        &cluster,
        &group_user_reverse_key(org_id.get(), 9, uid),
        Some(vec![1]),
      );
    }
    assert!(matches!(
      plane.delete_group(&plat, 9, budget()).await,
      Err(Error::Conflict(_))
    ));
    assert!(
      plane
        .revoke_org_group(&plat, org_id, 9, budget())
        .await
        .expect("revoke 9")
    );
    assert!(
      plane
        .scan_range(
          prefix_range(group_user_reverse_prefix(org_id.get(), 9)),
          u32::MAX,
          budget()
        )
        .await
        .expect("scan rev after revoke")
        .is_empty()
    );
    assert!(
      plane
        .scan_range(
          prefix_range(group_user_org_prefix(org_id.get())),
          u32::MAX,
          budget()
        )
        .await
        .expect("scan primary after revoke")
        .is_empty()
    );
    assert!(
      plane
        .delete_group(&plat, 9, budget())
        .await
        .expect("delete group 9")
    );
  });
}

#[test]
fn tables_212_213_214_use_numeric_key_order_and_compact_binary_codec() {
  let m2 = usage_manifest_key(7, 202503, EngineKind::Pg, 2);
  let m10 = usage_manifest_key(7, 202503, EngineKind::Pg, 10);
  assert!(m2 < m10, "db_id = 2 must sort strictly before db_id = 10");

  let d2 = usage_detail_key(7, 202503, 99, EngineKind::Pg, 2);
  let d10 = usage_detail_key(7, 202503, 99, EngineKind::Pg, 10);
  assert!(d2 < d10);

  let b2 = bill_key(7, 202503, EngineKind::Pg, 2);
  let b10 = bill_key(7, 202503, EngineKind::Pg, 10);
  assert!(b2 < b10);

  let manifest = UsageManifest {
    name: "analytics".to_owned(),
    usage: Some(reading(utc_ms(2025, 3, 15), 12_345).with_gap(UsageGapStatus::Unconfirmed)),
    user_li: vec![1, 2, 3],
    source: 42,
    revision: 7,
  };
  let m_bytes = encode_usage_manifest(&manifest).expect("encode manifest");
  assert_ne!(m_bytes.first().copied(), Some(b'{'));
  assert_eq!(decode_usage_manifest(&m_bytes).expect("decode manifest"), manifest);
  assert!(decode_usage_manifest(br#"{"name":"analytics"}"#).is_err());

  let detail = UsageDetail {
    usage: reading(utc_ms(2025, 3, 15), 999),
  };
  let d_bytes = encode_usage_detail(&detail).expect("encode detail");
  assert_eq!(d_bytes.len(), 4 + 49);
  assert_eq!(decode_usage_detail(&d_bytes).expect("decode detail"), detail);
  assert!(decode_usage_detail(&d_bytes[..d_bytes.len() - 1]).is_err());

  let bill = Bill {
    status: BillStatus::Priced,
    usage_as_of_ms: utc_ms(2025, 3, 15),
    usage_version: UsageVersion {
      source: 42,
      org: 7,
      month: 202503,
      as_of_ms: utc_ms(2025, 3, 15),
      revision: 7,
    },
    settlement_version: 2,
    currency: Some("USD".to_owned()),
    amount: Some(Decimal::new("12.34").expect("dec")),
    user_detail: vec![UserBill {
      user: 1,
      currency: "USD".to_owned(),
      amount: Decimal::new("12.34").expect("dec"),
    }],
    upstream: Some(Money {
      currency: "USD".to_owned(),
      amount: Decimal::new("10.00").expect("dec"),
    }),
    downstream: Some(Money {
      currency: "USD".to_owned(),
      amount: Decimal::new("12.34").expect("dec"),
    }),
  };
  let b_bytes = encode_bill(&bill).expect("encode bill");
  assert_ne!(b_bytes.first().copied(), Some(b'{'));
  assert_eq!(decode_bill(&b_bytes).expect("decode bill"), bill);

  let payment = Payment {
    transaction: "tx_001".to_owned(),
    currency: "USD".to_owned(),
    amount: Decimal::new("12.34").expect("dec"),
  };
  let p_bytes = encode_payment(&payment).expect("encode payment");
  assert_ne!(p_bytes.first().copied(), Some(b'{'));
  assert_eq!(decode_payment(&p_bytes).expect("decode payment"), payment);
}

#[test]
fn all_key_parsers_reject_wrong_table_sep_and_trailing_bytes() {
  fn with_tail(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0xAA);
    key
  }
  fn with_wrong_table(key: &[u8], table_id: i64) -> Vec<u8> {
    let mut out = table_prefix_with(table_id, key.len());
    out.extend_from_slice(&key[out.len()..]);
    out
  }
  fn with_index_sep(mut key: Vec<u8>) -> Vec<u8> {
    key[10] = b'i';
    key
  }

  let k_grp = group_key(5);
  assert_eq!(parse_group_key(&k_grp), Some(5));
  assert!(parse_group_key(&with_tail(k_grp.clone())).is_none());
  assert!(parse_group_key(&with_wrong_table(&k_grp, SYS_ADMIN_ORG_WEIGHT)).is_none());
  assert!(parse_group_key(&with_index_sep(k_grp)).is_none());

  let k_go = group_org_key(u64::MAX, 5);
  let k_go_rev = group_org_reverse_key(u64::MAX, 5);
  assert_eq!(parse_group_org_key(&k_go), Some((u64::MAX, 5)));
  assert_eq!(parse_group_org_reverse_key(&k_go_rev), Some((5, u64::MAX)));
  assert!(parse_group_org_key(&k_go_rev).is_none());
  assert!(parse_group_org_reverse_key(&k_go).is_none());
  assert!(parse_group_org_key(&with_tail(k_go.clone())).is_none());
  assert!(parse_group_org_key(&with_wrong_table(&k_go, SYS_ADMIN_GROUP)).is_none());
  assert!(parse_group_org_key(&with_index_sep(k_go)).is_none());
  assert!(parse_group_org_reverse_key(&with_tail(k_go_rev.clone())).is_none());
  assert!(parse_group_org_reverse_key(&with_wrong_table(&k_go_rev, SYS_ADMIN_GROUP)).is_none());

  let k_gu = group_user_key(u64::MAX, u64::MAX, 5);
  let k_gu_rev = group_user_reverse_key(u64::MAX, 5, u64::MAX);
  assert_eq!(parse_group_user_key(&k_gu), Some((u64::MAX, u64::MAX, 5)));
  assert_eq!(parse_group_user_reverse_key(&k_gu_rev), Some((u64::MAX, 5, u64::MAX)));
  assert!(parse_group_user_key(&k_gu_rev).is_none());
  assert!(parse_group_user_reverse_key(&k_gu).is_none());
  assert!(parse_group_user_key(&with_tail(k_gu.clone())).is_none());
  assert!(parse_group_user_key(&with_wrong_table(&k_gu, SYS_ADMIN_GROUP_ORG)).is_none());
  assert!(parse_group_user_key(&with_index_sep(k_gu)).is_none());
  assert!(parse_group_user_reverse_key(&with_tail(k_gu_rev.clone())).is_none());
  assert!(parse_group_user_reverse_key(&with_wrong_table(&k_gu_rev, SYS_ADMIN_GROUP_ORG)).is_none());

  let k_wt = org_weight_key(7);
  assert_eq!(parse_org_weight_key(&k_wt), Some(7));
  assert!(parse_org_weight_key(&with_tail(k_wt.clone())).is_none());
  assert!(parse_org_weight_key(&with_wrong_table(&k_wt, SYS_ADMIN_GROUP)).is_none());
  assert!(parse_org_weight_key(&with_index_sep(k_wt)).is_none());

  let k_fr = frozen_key(7, "alice");
  assert!(parse_frozen_key(&k_fr).is_some());
  assert!(parse_frozen_key(&with_wrong_table(&k_fr, SYS_ADMIN_GROUP_USER)).is_none());
  assert!(parse_frozen_key(&with_index_sep(k_fr)).is_none());

  let k_um = usage_manifest_key(7, 202503, EngineKind::Pg, 10);
  let k_ud = usage_detail_key(7, 202503, 9, EngineKind::Oracle, 10);
  assert!(parse_usage_manifest_key(&k_um).is_some());
  assert!(parse_usage_detail_key(&k_ud).is_some());
  assert!(parse_usage_manifest_key(&k_ud).is_none());
  assert!(parse_usage_detail_key(&k_um).is_none());
  assert!(parse_usage_manifest_key(&with_tail(k_um.clone())).is_none());
  assert!(parse_usage_manifest_key(&with_wrong_table(&k_um, SYS_ADMIN_BILL)).is_none());
  assert!(parse_usage_manifest_key(&with_index_sep(k_um.clone())).is_none());
  assert!(parse_usage_manifest_key(&usage_manifest_key(7, 202503, EngineKind::Pg, 0)).is_none());
  let mut bad_eng = k_um;
  bad_eng[11 + 1 + 8 + 4] = 99;
  assert!(parse_usage_manifest_key(&bad_eng).is_none());
  assert!(parse_usage_detail_key(&with_tail(k_ud.clone())).is_none());
  assert!(parse_usage_detail_key(&with_wrong_table(&k_ud, SYS_ADMIN_BILL)).is_none());
  assert!(parse_usage_detail_key(&with_index_sep(k_ud)).is_none());

  let k_bill = bill_key(7, 202503, EngineKind::MariaDb, 10);
  assert!(parse_bill_key(&k_bill).is_some());
  assert!(parse_bill_key(&with_tail(k_bill.clone())).is_none());
  assert!(parse_bill_key(&with_wrong_table(&k_bill, SYS_ADMIN_USAGE_PUB)).is_none());
  assert!(parse_bill_key(&with_index_sep(k_bill)).is_none());
  assert!(parse_bill_key(&bill_key(7, 202503, EngineKind::Pg, 0)).is_none());

  let k_pay = payment_key(7, 202503, "tx_1");
  assert_eq!(parse_payment_key(&k_pay), Some((7, 202503, "tx_1")));
  assert!(parse_payment_key(&with_wrong_table(&k_pay, SYS_ADMIN_ACCOUNT_FROZEN)).is_none());
  assert!(parse_payment_key(&with_index_sep(k_pay)).is_none());
  assert!(parse_payment_key(&payment_key(7, 202503, "")).is_none());
  assert!(
    !prefix_range(group_org_prefix(u64::MAX)).contains(&group_org_reverse_prefix(0))
  );
  assert!(
    !prefix_range(group_user_prefix(u64::MAX, u64::MAX))
      .contains(&group_user_reverse_prefix(u64::MAX, 0))
  );
  let _ = SYS_ADMIN_PAYMENT;
}

#[derive(Clone)]
struct RecordGetClient {
  inner: MockTiKvClient,
  get_key_cnt_li: Rc<RefCell<Vec<usize>>>,
}

impl KvIdentity for RecordGetClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for RecordGetClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }
  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }
  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }
  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }
  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }
  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }
  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }
  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }
  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }
  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }
  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for RecordGetClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }
  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.get_key_cnt_li.borrow_mut().push(req.key_li.len());
    self.inner.get(req).await
  }
  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }
  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }
  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }
  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }
  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }
  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }
  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }
  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }
  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_prefix(start, end, max_region, budget)
      .await
  }
  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }
  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }
  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

#[test]
fn scan_usage_detail_deduplicates_manifest_reads() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let get_key_cnt_li = Rc::new(RefCell::new(Vec::new()));
    let client = RecordGetClient {
      inner: MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("codec")),
      get_key_cnt_li: Rc::clone(&get_key_cnt_li),
    };
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys");
    let org_id = 77_u64;
    let month = 202503_u32;
    let as_of = utc_ms(2025, 3, 15);
    let manifest = UsageManifest {
      name: "shared_db".to_owned(),
      usage: Some(reading(as_of, 400)),
      user_li: vec![1, 2, 3, 4],
      source: 9,
      revision: 1,
    };
    raw_write(
      &cluster,
      &usage_manifest_key(org_id, month, EngineKind::Pg, 5),
      Some(encode_usage_manifest(&manifest).expect("encode manifest")),
    );
    for uid in 1..=4_u64 {
      let detail = UsageDetail {
        usage: reading(as_of, 100),
      };
      raw_write(
        &cluster,
        &usage_detail_key(org_id, month, uid, EngineKind::Pg, 5),
        Some(encode_usage_detail(&detail).expect("encode detail")),
      );
    }

    let page = plane
      .scan_usage_detail(UsageDetailScanReq {
        identity: &tenant_identity(org_id),
        org_id: None,
        month: Some(month),
        user_id: None,
        after: None,
        limit: 10,
        budget: budget(),
      })
      .await
      .expect("scan details");
    assert_eq!(page.item_li.len(), 4);
    assert_eq!(
      *get_key_cnt_li.borrow(),
      vec![1],
      "four details sharing one manifest must issue a single BatchGet with 1 unique key"
    );
  });
}

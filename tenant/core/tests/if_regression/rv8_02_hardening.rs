use std::time::Duration;

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{TenantRow, TenantRowKey};
use anydb_spi_kv::{CdcEvent, CdcOp, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_rel::{RelKey, RelRow, RelTable, RowBuilder, RowKeyAad};
use anydb_spi_tenant::{
  AuthSession, CapMask, EngineAuthSpi, EngineLoginReq, LeaseRenewSpi, TenantErr, TriggerCtx,
  sys_table_id,
};
use anydb_spi_type::{EngineId, EngineMask, KeyspaceId, PrincipalId, TenantId};
use anydb_tenant::{CAP_TENANT_ADMIN, DEFAULT_CACHE_CAP, Error, TenantPlane};
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

use super::helpers::{HookKvStore, auth_lookup, block_on, join2};

async fn seed_synthetic_tenants(plane: &TenantPlane<MemKvStore>, ids: impl Iterator<Item = u64>) {
  let table = plane
    .rel()
    .table_handle(TenantRow::TABLE)
    .expect("tenant table");
  let mut batch = Vec::with_capacity(2048);
  let mut fence_li = Vec::new();
  for id in ids {
    let pk = TenantRowKey { tenant_id: id };
    let key = table
      .row_key(&pk.shard_key(), &pk.to_handle())
      .expect("row key")
      .into_vec();
    let row = TenantRow {
      tenant_id: id,
      parent_id: TenantId::ROOT.get(),
      depth: 1,
      ancestor_path: vec![TenantId::ROOT.get(), id],
      name: format!("synth-{id}"),
      engine_mask: EngineMask::ALL.raw(),
      timeout_ceiling: u64::MAX,
      epoch: 1,
      ..TenantRow::default()
    };
    let mut val = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), &key);
    let mut builder = RowBuilder::new_with_aad(&mut val, aad);
    row.encode(&mut builder).expect("encode tenant");
    if fence_li.is_empty() {
      fence_li.push(plane.store().shard_fence(&key).expect("fence"));
    }
    batch.push(WriteItem {
      key,
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    });
    if batch.len() >= 2048 {
      plane
        .store()
        .write_batch(&fence_li, &batch, None)
        .await
        .expect("seed batch");
      batch.clear();
    }
  }
  if !batch.is_empty() {
    plane
      .store()
      .write_batch(&fence_li, &batch, None)
      .await
      .expect("seed tail");
  }
}

#[test]
fn rv8_02_ten_thousand_retired_tenants_remain_fail_closed_with_zero_bypass() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let hot = TenantPlane::new(kv.clone()).expect("hot");
    hot.bootstrap_root(EngineMask::ALL).await.expect("root");
    hot.set_stale_limit(Duration::from_secs(60));

    let remote = TenantPlane::new(kv.clone()).expect("remote");
    remote.set_stale_limit(Duration::from_secs(60));
    remote
      .prepare_tenant(TenantId::ROOT)
      .await
      .expect("prep root");

    let count = 10_005_u64;
    let first_id = 10_000_u64;
    seed_synthetic_tenants(&hot, first_id..(first_id + count)).await;

    let mut retired_ids = Vec::with_capacity(count as usize);
    let mut cdc_events = Vec::with_capacity(count as usize);
    for raw in first_id..(first_id + count) {
      let tid = TenantId::new(raw).expect("tid");
      remote.prepare_tenant(tid).await.expect("warm remote");
      assert!(!remote.cached_gate(tid).blocks_engine(EngineId::PG));
      assert!(
        hot
          .delete_tenant(TenantId::ROOT, tid, false)
          .await
          .expect("delete")
      );
      let pk = TenantRowKey { tenant_id: raw };
      let rkey = hot
        .rel()
        .table_handle(TenantRow::TABLE)
        .expect("handle")
        .row_key(&pk.shard_key(), &pk.to_handle())
        .expect("rkey")
        .into_vec();
      cdc_events.push(CdcEvent {
        key: rkey,
        op: CdcOp::Delete,
        val: None,
        start_ts: HlcTs::new(raw, 0),
        commit_ts: HlcTs::new(raw, 0),
        seq: 1,
        txn_source: 0,
      });
      retired_ids.push(tid);
    }

    let applied = remote
      .apply_cdc(&cdc_events)
      .await
      .expect("apply retire cdc");
    assert_eq!(applied, count as usize);

    // The very first retired tenant would have been FIFO-evicted under the old 4096 cap.
    let first = retired_ids[0];
    let last = retired_ids[retired_ids.len() - 1];
    for probe in [first, retired_ids[4096], last] {
      let cached = remote.cached_gate(probe);
      assert!(cached.suspended);
      assert!(cached.blocks_engine(EngineId::PG));
      assert!(cached.blocks_engine(EngineId::S3));
      let fresh = remote.check_gate_fresh(probe).expect("fresh gate");
      assert!(fresh.blocks_engine(EngineId::PG));
      let abort = AbortSource::new();
      let tok = abort.token();
      let probe_hint = format!("#{}", probe.get());
      let auth_req = EngineLoginReq {
        engine_id: EngineId::PG,
        tenant_hint: Some(&probe_hint),
        sni_host: None,
        principal_name: "root",
        database_name: "",
        is_tls: true,
        default_tenant: None,
      };
      assert_eq!(
        remote.resolve_auth(&auth_req, None, &tok).await,
        Err(TenantErr::GateBlocked)
      );
    }

    // Never-seen unknown tenant also fails closed on sync gate inspection.
    let unknown = TenantId::new(99_999_999).expect("unknown");
    assert!(remote.cached_gate_if_present(unknown).is_none());
    assert!(remote.cached_gate(unknown).blocks_engine(EngineId::PG));
    assert!(matches!(
      remote.load_gate(unknown).await,
      Err(Error::NotFound)
    ));

    // Every retired tenant fits inside the default cap before shrinking.
    let (_, _, _, retired_before) = remote.cache_counts();
    assert_eq!(retired_before, count as usize);
    assert!(retired_before <= DEFAULT_CACHE_CAP);

    // Shrinking evicts an arbitrary subset under Lhd; retained entries still report
    // Some(retired_gate) while evicted ones report None plus fail-closed cached_gate.
    remote.set_cache_cap(4096);
    let (_, _, _, retired_after) = remote.cache_counts();
    assert!(retired_after <= 4096);
    let mut saw_evicted = false;
    let mut saw_retained = false;
    for tid in &retired_ids {
      match remote.cached_gate_if_present(*tid) {
        Some(gate) => {
          assert!(gate.blocks_engine(EngineId::PG));
          saw_retained = true;
        }
        None => saw_evicted = true,
      }
      assert!(remote.cached_gate(*tid).blocks_engine(EngineId::PG));
    }
    assert!(saw_evicted);
    assert!(saw_retained);
  }));
}

#[test]
fn rv8_02_hundred_thousand_loads_bound_per_core_caches_and_fail_closed_on_eviction() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    plane.set_stale_limit(Duration::from_secs(60));

    let total = 100_000_u64;
    let base = 100_000_u64;
    seed_synthetic_tenants(&plane, base..(base + total)).await;

    // load_tenant populates meta_cache without populating gate_cache:
    // cached_gate_if_present stays None while cached_gate fails closed until load_gate runs.
    let cold_probe = TenantId::new(base).expect("cold_probe");
    assert_eq!(
      plane
        .load_tenant(cold_probe)
        .await
        .expect("load cold")
        .map(|m| m.tenant_id),
      Some(cold_probe.get())
    );
    assert_eq!(
      plane.cached_tenant(cold_probe).map(|m| m.tenant_id),
      Some(cold_probe.get())
    );
    assert!(plane.cached_gate_if_present(cold_probe).is_none());
    assert!(plane.cached_gate(cold_probe).blocks_engine(EngineId::PG));
    assert!(
      !plane
        .load_gate(cold_probe)
        .await
        .expect("load cold gate")
        .blocks_engine(EngineId::PG)
    );
    assert!(
      plane
        .cached_gate_if_present(cold_probe)
        .is_some_and(|g| !g.blocks_engine(EngineId::PG))
    );

    for raw in base..(base + total) {
      let tid = TenantId::new(raw).expect("tid");
      let _ = plane
        .load_tenant(tid)
        .await
        .expect("load tenant")
        .expect("exists");
      let _ = plane.load_rules(tid).await.expect("load rules");
      assert!(
        !plane
          .load_gate(tid)
          .await
          .expect("load gate")
          .blocks_engine(EngineId::PG)
      );
    }

    let (gate_cnt, meta_cnt, rule_cnt, retired_cnt) = plane.cache_counts();
    assert!(gate_cnt <= DEFAULT_CACHE_CAP);
    assert!(meta_cnt <= DEFAULT_CACHE_CAP);
    assert!(rule_cnt <= DEFAULT_CACHE_CAP);
    assert!(retired_cnt <= DEFAULT_CACHE_CAP);
    assert_eq!(gate_cnt, DEFAULT_CACHE_CAP);
    assert_eq!(meta_cnt, DEFAULT_CACHE_CAP);
    assert_eq!(rule_cnt, DEFAULT_CACHE_CAP);

    // Lhd eviction is not strictly FIFO, so pick the first tenant actually evicted
    // from gate_cache and verify fail-closed plus reload recovery.
    let evicted = (base..(base + total))
      .map(|raw| TenantId::new(raw).expect("evicted"))
      .find(|tid| plane.cached_gate_if_present(*tid).is_none())
      .expect("at least one evicted tenant");
    assert!(plane.cached_gate(evicted).blocks_engine(EngineId::PG));
    assert!(
      !plane
        .load_gate(evicted)
        .await
        .expect("reload gate")
        .blocks_engine(EngineId::PG)
    );

    // Tightening cap triggers immediate bounded eviction.
    plane.set_cache_cap(256);
    let (g2, m2, r2, ret2) = plane.cache_counts();
    assert!(g2 <= 256 && m2 <= 256 && r2 <= 256 && ret2 <= 256);
  }));
}

#[test]
fn rv8_02_cdc_8192_dedup_and_100k_lease_retire_o1() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let hot = TenantPlane::new(kv.clone()).expect("hot");
    hot.bootstrap_root(EngineMask::ALL).await.expect("root");
    hot.set_stale_limit(Duration::from_secs(60));

    let remote = TenantPlane::new(kv.clone()).expect("remote");
    remote.set_stale_limit(Duration::from_secs(60));

    let tenant_cnt = 10_000_u64;
    let base = 20_000_u64;
    seed_synthetic_tenants(&hot, base..(base + tenant_cnt)).await;

    // Warm 64 tenants and send 8192 duplicate CDC events (128x per tenant).
    let table = hot
      .rel()
      .table_handle(TenantRow::TABLE)
      .expect("tenant table");
    let mut dup_batch = Vec::with_capacity(8_192);
    for idx in 0..64_u64 {
      let tid = TenantId::new(base + idx).expect("tid");
      remote.prepare_tenant(tid).await.expect("prep remote");
    }
    let victim = TenantId::new(base).expect("victim");
    hot
      .set_suspended(TenantId::ROOT, victim, true)
      .await
      .expect("suspend victim");
    for rep in 0..128_u64 {
      for idx in 0..64_u64 {
        let pk = TenantRowKey {
          tenant_id: base + idx,
        };
        let key = table
          .row_key(&pk.shard_key(), &pk.to_handle())
          .expect("rkey")
          .into_vec();
        dup_batch.push(CdcEvent {
          key,
          op: CdcOp::Put,
          val: None,
          start_ts: HlcTs::new(rep * 64 + idx, 0),
          commit_ts: HlcTs::new(rep * 64 + idx, 0),
          seq: 1,
          txn_source: 0,
        });
      }
    }
    assert_eq!(dup_batch.len(), 8_192);
    let applied = remote.apply_cdc(&dup_batch).await.expect("apply 8192");
    assert_eq!(applied, 64);
    assert!(remote.cached_gate(victim).suspended);

    // Clear suspension and acquire 100,000 active leases across 10,000 tenants (10 each).
    hot
      .set_suspended(TenantId::ROOT, victim, false)
      .await
      .expect("resume victim");
    let pk_victim = TenantRowKey { tenant_id: base };
    let v_key = table
      .row_key(&pk_victim.shard_key(), &pk_victim.to_handle())
      .expect("vk")
      .into_vec();
    remote
      .apply_cdc(&[CdcEvent {
        key: v_key.clone(),
        op: CdcOp::Put,
        val: None,
        start_ts: HlcTs::new(9000, 0),
        commit_ts: HlcTs::new(9000, 0),
        seq: 1,
        txn_source: 0,
      }])
      .await
      .expect("resume cdc");

    remote.set_lease_clock_ms(Some(1_000));
    remote.set_lease_ttl_ms(1_000);
    remote.set_grace_ms(500);
    let abort = AbortSource::new();
    let tok = abort.token();
    let mut victim_leases = Vec::new();
    let mut other_leases = Vec::new();
    for raw in base..(base + tenant_cnt) {
      let tid = TenantId::new(raw).expect("tid");
      let lookup = auth_lookup(tid, 1, EngineId::PG);
      for k in 0..10 {
        let lease = remote
          .acquire_conn_lease(&lookup, None, &tok)
          .await
          .expect("acquire");
        if raw == base {
          victim_leases.push(lease);
        } else if k == 0 && other_leases.len() < 100 {
          other_leases.push(lease);
        }
      }
    }
    assert_eq!(remote.active_lease_cnt(), 100_000);
    assert_eq!(remote.lease_cnt(), 10_000);

    // Move 1 victim lease and 100 sibling leases into grace.
    let v_grace = victim_leases.pop().expect("victim lease");
    remote
      .release_conn_lease(v_grace)
      .await
      .expect("release victim");
    for lease in other_leases {
      remote
        .release_conn_lease(lease)
        .await
        .expect("release sibling");
    }
    assert_eq!(remote.active_lease_cnt(), 99_899);
    assert_eq!(remote.grace_slice_cnt(), 101);

    // Steady-state renew keeps all 99,899 surviving leases alive.
    remote.set_lease_clock_ms(Some(1_200));
    assert_eq!(remote.renew_li(None, &tok).await.expect("renew"), 99_899);

    // Retiring victim removes only victim's 9 active leases + 1 grace slice via tenant index.
    assert!(
      hot
        .delete_tenant(TenantId::ROOT, victim, false)
        .await
        .expect("delete victim")
    );
    remote
      .apply_cdc(&[CdcEvent {
        key: v_key,
        op: CdcOp::Delete,
        val: None,
        start_ts: HlcTs::new(9001, 0),
        commit_ts: HlcTs::new(9001, 0),
        seq: 1,
        txn_source: 0,
      }])
      .await
      .expect("retire victim cdc");
    assert_eq!(remote.active_lease_cnt(), 99_890);
    assert_eq!(remote.grace_slice_cnt(), 100);
    assert_eq!(remote.lease_cnt(), 9_999);

    // Advance past grace and active TTL and verify O(log L) expiration.
    remote.set_lease_clock_ms(Some(1_600));
    assert_eq!(
      remote.flush_grace(None, &tok).await.expect("flush grace"),
      100
    );
    assert_eq!(remote.grace_slice_cnt(), 0);
    remote.set_lease_clock_ms(Some(2_300));
    assert_eq!(remote.renew_li(None, &tok).await.expect("expire all"), 0);
    assert_eq!(remote.active_lease_cnt(), 0);
    assert_eq!(remote.lease_cnt(), 0);
  }));
}

#[test]
fn rv8_02_concurrent_last_admin_disable_leaves_at_least_one_active_admin() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane_a = TenantPlane::new(kv.clone()).expect("plane_a");
    let plane_b = TenantPlane::new(kv.clone()).expect("plane_b");
    plane_a.bootstrap_root(EngineMask::ALL).await.expect("root");

    let t_meta = plane_a
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "two-admins", None)
      .await
      .expect("create tenant");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");
    let bootstrap_admin = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(1).expect("p1"),
      engine_id: EngineId::PG,
      cap_mask: CapMask::from_raw(CAP_TENANT_ADMIN),
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let a1 = plane_a
      .create_principal(
        &bootstrap_admin,
        "admin-a",
        CapMask::from_raw(CAP_TENANT_ADMIN),
      )
      .await
      .expect("admin-a");
    let a2 = plane_a
      .create_principal(
        &bootstrap_admin,
        "admin-b",
        CapMask::from_raw(CAP_TENANT_ADMIN),
      )
      .await
      .expect("admin-b");

    let sess1 = AuthSession {
      principal_id: PrincipalId::new(a1.principal_id).expect("a1"),
      ..bootstrap_admin.clone()
    };
    let sess2 = AuthSession {
      principal_id: PrincipalId::new(a2.principal_id).expect("a2"),
      ..bootstrap_admin.clone()
    };

    // Race concurrent cross-disables of the only two admins inside a shared Snapshot Isolation store.
    kv.state
      .yield_before_commit_table
      .set(Some(sys_table_id::TENANT.get()));
    let (res1, res2) = join2(
      plane_a.disable_principal(&sess1, a2.principal_id),
      plane_b.disable_principal(&sess2, a1.principal_id),
    )
    .await;
    kv.state.yield_before_commit_table.set(None);

    let ok_cnt = usize::from(res1.is_ok()) + usize::from(res2.is_ok());
    assert!(
      ok_cnt <= 1,
      "at most one concurrent last-admin disable may commit: res1={res1:?}, res2={res2:?}"
    );
    if res1.is_err() {
      assert!(matches!(
        res1,
        Err(Error::Conflict | Error::PermissionDenied)
      ));
    }
    if res2.is_err() {
      assert!(matches!(
        res2,
        Err(Error::Conflict | Error::PermissionDenied)
      ));
    }

    let p1_after = plane_a
      .get_principal(tid, a1.principal_id)
      .await
      .expect("get a1")
      .expect("a1 exists");
    let p2_after = plane_a
      .get_principal(tid, a2.principal_id)
      .await
      .expect("get a2")
      .expect("a2 exists");
    let remaining_enabled = usize::from(p1_after.enabled) + usize::from(p2_after.enabled);
    assert!(remaining_enabled >= 1);

    // If one admin was disabled, attempting to disable the sole survivor must fail closed.
    if remaining_enabled == 1 {
      let (survivor_sess, survivor_id) = if p1_after.enabled {
        (&sess1, a1.principal_id)
      } else {
        (&sess2, a2.principal_id)
      };
      let err = plane_a
        .disable_principal(survivor_sess, survivor_id)
        .await
        .expect_err("sole remaining admin cannot be disabled");
      assert!(matches!(err, Error::PermissionDenied));
    }
  }));
}

#![cfg(all(feature = "role-sql", feature = "role-s3"))]

//! U05: multi-level tenant rollup across PG and S3, shared-pool quota gate
//! propagation through `TenantPlane`, and `ANYDB_TENANT_QUOTAS` validation.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{env, error, process, result::Result as StdResult};

use anydb_autoid::AutoIdCfg;
use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_mock_tenant::MockEngineAdapter;
use anydb_pg_engine::AnyDbConfig as PgAnyDbConfig;
use anydb_rel_sys::{TenantRow, TenantRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelKey, RelRow, RowKeyAad, SpiRowCodec};
use anydb_spi_tenant::{
  AuthSession, AuthorizeSyncReq, CapMask, CreateChildReq, EngineChain, EngineHub, TenantPlaneSpi,
  TriggerCtx,
};
use anydb_spi_type::{
  EngineId, EngineMask, KeyspaceId, PrincipalId, ResourceId, RowScratch, SharedEngineCfg, TenantId,
};
use anydb_srv::{
  config::{FileCfg, TenantQuotaCfg, build_cfg, configure_cmd, parse_tenant_quota_li},
  server::s3_usage,
};
use anydb_tenant::{ResourceArgs, TenantPlane};
use anydb_usage::{
  HOUR_MS, KvUsageStore, QuotaGateStatus, SETTLE_GRACE_MS, SUBJECT_DB, TenantQuotaPolicy, UsageCtx,
  UsageRow, UsageStore, UsageTarget, delta_to_usage_row, encode_usage_delta_row,
  encode_usage_meta_delta_row, meta_delta_to_row, usage_delta_key, usage_meta_delta_key,
};
use clap_args::clap::Command;
use hio_conn::TlsMode;
use hio_sync::{AbortSource, AbortToken};

type TestResult = StdResult<(), Box<dyn error::Error>>;

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

fn engine_of(target: UsageTarget) -> EngineId {
  match target {
    UsageTarget::Sys => EngineId::SYS,
    UsageTarget::Engine(id) => id,
  }
}

fn raw_db_row(target: UsageTarget, hour: u64, org: u64, db: u64, delta: RawUsageDelta) -> UsageRow {
  let engine = engine_of(target);
  let row = delta_to_usage_row(org, SUBJECT_DB, db, engine, hour, delta);
  UsageRow {
    target,
    key: usage_delta_key(org, SUBJECT_DB, db, engine.get(), hour),
    value: encode_usage_delta_row(&row).expect("encode delta row"),
  }
}

fn meta_row(
  target: UsageTarget,
  hour: u64,
  org: u64,
  db: u64,
  meta_byte: i64,
  obj_cnt: i64,
) -> UsageRow {
  let row = meta_delta_to_row(
    org,
    db,
    1,
    2,
    hour,
    MetaUsageDelta::new(meta_byte, 0, 0, obj_cnt),
  );
  UsageRow {
    target,
    key: usage_meta_delta_key(org, db, 1, 2, hour),
    value: encode_usage_meta_delta_row(&row).expect("encode meta row"),
  }
}

fn tenant_colocated_key(tenant_id: u64) -> Vec<u8> {
  let handle = TenantRowKey { tenant_id }.to_handle();
  let mut key = Vec::with_capacity(19 + handle.as_slice().len());
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&tenant_id.to_be_bytes());
  key.extend_from_slice(&1_u64.to_be_bytes());
  key.push(b'r');
  key.extend_from_slice(handle.as_slice());
  key
}

async fn read_tenant_row(
  store: &ScopedMemKvStore,
  tenant_id: u64,
) -> StdResult<TenantRow, Box<dyn error::Error>> {
  let raw = store
    .get(&tenant_colocated_key(tenant_id), None, None)
    .await?
    .ok_or("missing tenant row")?;
  let mut scratch = RowScratch::new();
  let key = tenant_colocated_key(tenant_id);
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], &raw, &[], &mut scratch, aad)
    .map_err(|_| "decode tenant row")?;
  let row = TenantRow::decode(&decoded).map_err(|_| "decode tenant row")?;
  Ok(row)
}

fn system_session(tenant_id: TenantId) -> AuthSession {
  AuthSession {
    tenant_id,
    principal_id: PrincipalId::new(1).expect("non-zero principal"),
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: true,
  }
}

async fn create_tree_tenant(
  plane: &TenantPlane<ScopedMemKvStore>,
  parent: TenantId,
  id: u64,
) -> StdResult<TenantId, Box<dyn error::Error>> {
  let name = format!("t{id}");
  let requested = TenantId::new(id).ok_or("zero tenant id")?;
  let meta = plane
    .create_child(CreateChildReq {
      caller: TenantId::ROOT,
      parent_id: parent,
      name: &name,
      route_slug: Some(&name),
      requested: Some(requested),
      timeout: None,
    })
    .await?;
  let tenant_id = TenantId::new(meta.tenant_id).ok_or("zero tenant id")?;
  Ok(tenant_id)
}

async fn provision_tenant_resource<H: EngineChain>(
  plane: &TenantPlane<ScopedMemKvStore>,
  hub: &EngineHub<H>,
  tenant_id: TenantId,
) -> StdResult<ResourceId, Box<dyn error::Error>> {
  let admin = system_session(tenant_id);
  let name = format!("res_{}", tenant_id.get());
  let record = plane
    .provision_resource(
      hub,
      &ResourceArgs {
        caller: &admin,
        namespace: "main",
        engine_id: EngineId::PG,
        name: &name,
        config: b"cfg",
        password: None,
      },
    )
    .await?;
  let resource_id = ResourceId::new(record.resource_id).ok_or("zero resource id")?;
  Ok(resource_id)
}

async fn build_tree<H: EngineChain>(
  store: ScopedMemKvStore,
  hub: &EngineHub<H>,
) -> StdResult<(TenantPlane<ScopedMemKvStore>, Vec<(TenantId, ResourceId)>), Box<dyn error::Error>>
{
  let plane = TenantPlane::new(store)?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let t10 = create_tree_tenant(&plane, TenantId::ROOT, 10).await?;
  let t20 = create_tree_tenant(&plane, t10, 20).await?;
  let t30 = create_tree_tenant(&plane, t20, 30).await?;
  let t40 = create_tree_tenant(&plane, t30, 40).await?;
  let t50 = create_tree_tenant(&plane, TenantId::ROOT, 50).await?;
  let mut resource_li = Vec::new();
  for tenant_id in [t10, t20, t30, t40, t50] {
    resource_li.push((
      tenant_id,
      provision_tenant_resource(&plane, hub, tenant_id).await?,
    ));
  }
  Ok((plane, resource_li))
}

fn resource_of(resource_li: &[(TenantId, ResourceId)], tenant_id: TenantId) -> ResourceId {
  resource_li
    .iter()
    .find_map(|&(tid, resource)| (tid == tenant_id).then_some(resource))
    .expect("resource for tenant")
}

async fn authorize_tenant(
  plane: &TenantPlane<ScopedMemKvStore>,
  session: &AuthSession,
  resource_id: ResourceId,
  abort: &AbortToken,
) -> StdResult<bool, Box<dyn error::Error>> {
  let req = AuthorizeSyncReq {
    session,
    resource_id,
    cap: CapMask::ALL,
    deadline: None,
    abort,
  };
  let allowed = TenantPlaneSpi::authorize_with_sync(plane, req, || true).await?;
  Ok(allowed)
}

fn policy_li_from_cfg(cfg_li: &[TenantQuotaCfg]) -> Vec<TenantQuotaPolicy> {
  cfg_li
    .iter()
    .map(|cfg| TenantQuotaPolicy {
      tenant_id: OrgId::new(cfg.tenant_id),
      hard_byte_limit: cfg.hard_byte_limit,
    })
    .collect()
}

async fn org_space(
  store: &KvUsageStore<ScopedMemKvStore>,
  target: UsageTarget,
  org: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> StdResult<(u64, u64, u64), Box<dyn error::Error>> {
  let space = store
    .read_org_space(target, OrgId::new(org), budget, abort)
    .await?
    .ok_or("missing org space")?;
  Ok((space.data_byte, space.meta_byte, space.obj_cnt))
}

#[test]
fn multi_level_tree_rolls_up_pg_and_s3_without_sibling_bleed() -> TestResult {
  block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let sys = cluster.scoped_by_name("anydb")?;
    let pg_kv = cluster.scoped_by_name("anydb_pg")?;
    let s3_kv = cluster.scoped_by_name("anydb_s3")?;
    let hub = EngineHub::new(MockEngineAdapter::<{ EngineId::PG.get() }>::new());
    let (_plane, _resource_li) = build_tree(sys.clone(), &hub).await?;
    let store = KvUsageStore::new(sys)
      .with_engine(EngineId::PG, pg_kv)
      .with_engine(EngineId::S3, s3_kv);
    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    let budget = TimeoutBudget::empty();
    let pg = UsageTarget::Engine(EngineId::PG);
    let s3 = UsageTarget::Engine(EngineId::S3);
    let hour = 100_u64;
    let rows = vec![
      raw_db_row(
        pg,
        hour,
        40,
        400,
        RawUsageDelta::new(5, 7, 1_000).with_io_byte(300, 400),
      ),
      meta_row(pg, hour, 40, 400, 200, 3),
      raw_db_row(
        pg,
        hour,
        50,
        500,
        RawUsageDelta::new(2, 3, 70).with_io_byte(30, 40),
      ),
      meta_row(pg, hour, 50, 500, 10, 1),
      raw_db_row(
        s3,
        hour,
        20,
        200,
        RawUsageDelta::new(1, 4, 500).with_io_byte(50, 60),
      ),
      meta_row(s3, hour, 20, 200, 120, 2),
    ];
    store.write_target(pg, &rows, budget, &abort).await?;
    store.write_target(s3, &rows, budget, &abort).await?;
    let (removed, status_li) = store
      .fold_sealed_hours_with_quotas([pg, s3], hour + 1, &[], budget, &abort)
      .await?;
    assert_eq!(removed, 6);
    assert!(status_li.is_empty());

    for (org, expected) in [
      (40_u64, (1_000_u64, 200_u64, 3_u64)),
      (30, (1_000, 200, 3)),
      (20, (1_000, 200, 3)),
      (10, (1_000, 200, 3)),
      (1, (1_070, 210, 4)),
      (50, (70, 10, 1)),
    ] {
      assert_eq!(
        org_space(&store, pg, org, budget, &abort).await?,
        expected,
        "pg org {org}"
      );
    }
    for (org, expected) in [
      (20_u64, (500_u64, 120_u64, 2_u64)),
      (10, (500, 120, 2)),
      (1, (500, 120, 2)),
    ] {
      assert_eq!(
        org_space(&store, s3, org, budget, &abort).await?,
        expected,
        "s3 org {org}"
      );
    }
    for org in [30_u64, 40, 50] {
      assert!(
        store
          .read_org_space(s3, OrgId::new(org), budget, &abort)
          .await?
          .is_none(),
        "s3 org {org} must not receive foreign branch usage"
      );
    }

    let tenant10 = store
      .read_tenant_space_all_engines(OrgId::new(10), budget, &abort)
      .await?;
    assert_eq!(
      (
        tenant10.data_byte,
        tenant10.meta_byte,
        tenant10.org_meta_byte,
        tenant10.obj_cnt
      ),
      (1_500, 320, 0, 5)
    );
    assert_eq!(tenant10.total_byte(), 1_820);

    let root = store
      .read_tenant_space_all_engines(OrgId::new(1), budget, &abort)
      .await?;
    assert_eq!(root.data_byte, 1_570);
    assert_eq!(root.total_byte(), 1_900);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn shared_pool_quota_gate_writes_once_propagates_and_clears() -> TestResult {
  block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let sys = cluster.scoped_by_name("anydb")?;
    let hub = EngineHub::new(MockEngineAdapter::<{ EngineId::PG.get() }>::new());
    let (plane, resource_li) = build_tree(sys.clone(), &hub).await?;
    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    let budget = TimeoutBudget::empty();
    let t10 = TenantId::new(10).ok_or("t10")?;
    let t20 = TenantId::new(20).ok_or("t20")?;
    let t30 = TenantId::new(30).ok_or("t30")?;
    let t40 = TenantId::new(40).ok_or("t40")?;
    let t50 = TenantId::new(50).ok_or("t50")?;

    for tenant_id in [t10, t20, t30, t40, t50] {
      let resource_id = resource_of(&resource_li, tenant_id);
      assert!(
        authorize_tenant(&plane, &system_session(tenant_id), resource_id, &abort).await?,
        "tenant {} must be allowed before quota trip",
        tenant_id.get()
      );
    }

    let row10_before = read_tenant_row(&sys, 10).await?;
    let row50_before = read_tenant_row(&sys, 50).await?;
    let row1_before = read_tenant_row(&sys, 1).await?;
    assert!(!row10_before.quota_exceeded);

    let store = s3_usage::build_s3_usage_store(sys.clone());
    let pg = UsageTarget::Engine(EngineId::PG);
    let s3 = UsageTarget::Engine(EngineId::S3);
    let hour = 100_u64;
    let rows = vec![
      raw_db_row(pg, hour, 40, 400, RawUsageDelta::new(0, 0, 1_000)),
      raw_db_row(pg, hour, 50, 500, RawUsageDelta::new(0, 0, 70)),
      raw_db_row(s3, hour, 20, 200, RawUsageDelta::new(0, 0, 500)),
    ];
    store.write_target(pg, &rows, budget, &abort).await?;
    store.write_target(s3, &rows, budget, &abort).await?;

    let cfg_li = parse_tenant_quota_li("10:1000")?;
    let policy_li = policy_li_from_cfg(&cfg_li);
    let now_ms = (hour + 1) * HOUR_MS + SETTLE_GRACE_MS;
    let (removed, status_li) =
      s3_usage::fold_s3_sealed_hours_once(&sys, now_ms, &policy_li, budget, &abort).await?;
    assert_eq!(removed, 3);
    assert_eq!(status_li.len(), 1);
    let status: QuotaGateStatus = status_li[0];
    assert_eq!(status.tenant_id, OrgId::new(10));
    assert_eq!(status.total_bytes, 1_500);
    assert_eq!(status.hard_byte_limit, 1_000);
    assert!(status.exceeded);
    assert!(status.gate_updated);

    let row10 = read_tenant_row(&sys, 10).await?;
    assert!(row10.quota_exceeded);
    assert_eq!(row10.epoch, row10_before.epoch + 1);
    assert_eq!(read_tenant_row(&sys, 50).await?.epoch, row50_before.epoch);
    assert_eq!(read_tenant_row(&sys, 1).await?.epoch, row1_before.epoch);

    let repeat = store
      .evaluate_tenant_quota_batch(&policy_li, &[pg, s3], budget, &abort)
      .await?;
    assert_eq!(repeat.len(), 1);
    assert_eq!(repeat[0].total_bytes, 1_500);
    assert!(repeat[0].exceeded);
    assert!(!repeat[0].gate_updated);
    assert_eq!(
      read_tenant_row(&sys, 10).await?.epoch,
      row10_before.epoch + 1
    );

    // Deliver the committed quota row through the tenant CDC projection so
    // the cached GateSlot chain observes the new ancestor gate.
    let key10 = tenant_colocated_key(10);
    let _ = plane.apply_cdc_keys(&[key10.as_slice()]).await?;
    for tenant_id in [t10, t20, t30, t40] {
      let resource_id = resource_of(&resource_li, tenant_id);
      assert!(
        !authorize_tenant(&plane, &system_session(tenant_id), resource_id, &abort).await?,
        "tenant {} must be blocked behind the tripped shared pool",
        tenant_id.get()
      );
      assert!(plane.cached_gate(tenant_id).quota_exceeded);
    }
    assert!(
      authorize_tenant(
        &plane,
        &system_session(t50),
        resource_of(&resource_li, t50),
        &abort
      )
      .await?
    );
    assert!(!plane.cached_gate(t50).quota_exceeded);

    store
      .retire_db_summary(
        UsageCtx {
          target: pg,
          org_id: OrgId::new(40),
          budget,
          abort: &abort,
        },
        DatabaseId::new(400),
        hour + 2,
      )
      .await?;
    store
      .retire_db_summary(
        UsageCtx {
          target: s3,
          org_id: OrgId::new(20),
          budget,
          abort: &abort,
        },
        DatabaseId::new(200),
        hour + 2,
      )
      .await?;
    let cleared = store
      .evaluate_tenant_quota_batch(&policy_li, &[pg, s3], budget, &abort)
      .await?;
    assert_eq!(cleared.len(), 1);
    assert_eq!(cleared[0].total_bytes, 0);
    assert!(!cleared[0].exceeded);
    assert!(cleared[0].gate_updated);
    let row10 = read_tenant_row(&sys, 10).await?;
    assert!(!row10.quota_exceeded);
    assert_eq!(row10.epoch, row10_before.epoch + 2);

    let _ = plane.apply_cdc_keys(&[key10.as_slice()]).await?;
    for tenant_id in [t10, t20, t30, t40] {
      let resource_id = resource_of(&resource_li, tenant_id);
      assert!(
        authorize_tenant(&plane, &system_session(tenant_id), resource_id, &abort).await?,
        "tenant {} must recover after quota clearing",
        tenant_id.get()
      );
      assert!(!plane.cached_gate(tenant_id).quota_exceeded);
    }
    let final_eval = store
      .evaluate_tenant_quota_batch(&policy_li, &[pg, s3], budget, &abort)
      .await?;
    assert!(!final_eval[0].exceeded);
    assert!(!final_eval[0].gate_updated);
    assert_eq!(
      read_tenant_row(&sys, 10).await?.epoch,
      row10_before.epoch + 2
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn tenant_quota_parser_accepts_valid_and_rejects_invalid() {
  assert_eq!(parse_tenant_quota_li("").expect("empty"), Vec::new());
  assert_eq!(parse_tenant_quota_li(" \t ").expect("blank"), Vec::new());
  assert_eq!(
    parse_tenant_quota_li("10:1000, 20:2500").expect("valid"),
    vec![
      TenantQuotaCfg {
        tenant_id: 10,
        hard_byte_limit: 1_000,
      },
      TenantQuotaCfg {
        tenant_id: 20,
        hard_byte_limit: 2_500,
      },
    ]
  );
  assert_eq!(
    parse_tenant_quota_li("7:0")
      .expect("zero limit disables")
      .len(),
    1
  );
  for raw in [
    "10",
    "10:",
    ":100",
    "10:100:200",
    "0:100",
    "10:x",
    "10:-1",
    "10:+1",
    "10:18446744073709551616",
    "10:1,",
    "10:1,,20:2",
    "10:1,10:2",
    "10:1,20:x",
  ] {
    assert!(parse_tenant_quota_li(raw).is_err(), "must reject `{raw}`");
  }
}

const TENANT_QUOTA_ENV_CHILD: &str = "U05_TENANT_QUOTA_ENV_CHILD";
const TENANT_QUOTA_ENV_TEST: &str =
  "tenant_quota_env_flows_into_engine_config_and_resists_common_apply";

#[test]
fn tenant_quota_env_flows_into_engine_config_and_resists_common_apply() -> TestResult {
  if env::var_os(TENANT_QUOTA_ENV_CHILD).is_some() {
    let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
    let cfg = build_cfg(&matches, FileCfg::default())?;
    let cfg_li = cfg.tenant_quota_li()?;
    assert_eq!(
      cfg_li,
      vec![
        TenantQuotaCfg {
          tenant_id: 10,
          hard_byte_limit: 1_000,
        },
        TenantQuotaCfg {
          tenant_id: 20,
          hard_byte_limit: 2_500,
        },
      ]
    );
    let policy_li = policy_li_from_cfg(&cfg_li);
    block_on(Box::pin(async move {
      let pg_cfg = PgAnyDbConfig::default().with_tenant_quota_li(policy_li.clone());
      assert_eq!(pg_cfg.tenant_quota_li, policy_li);
      let common = PgAnyDbConfig {
        shared: SharedEngineCfg::default(),
        default_org_timeout: TimeoutCeiling::default(),
        autoid: AutoIdCfg::default(),
        tls_mode: TlsMode::Disabled,
        ..pg_cfg.clone()
      };
      assert_eq!(common.tenant_quota_li, policy_li);
      let mut shared_reset = common.clone();
      shared_reset.shared = SharedEngineCfg::default();
      assert_eq!(shared_reset.tenant_quota_li, policy_li);
      let validated = common.validate()?;
      assert_eq!(validated.tenant_quota_li, policy_li);
      Ok::<(), Box<dyn error::Error>>(())
    }))?;
    return Ok(());
  }
  let status = process::Command::new(env::current_exe()?)
    .args(["--exact", TENANT_QUOTA_ENV_TEST])
    .env("ANYDB_TENANT_QUOTAS", "10:1000, 20:2500")
    .env(TENANT_QUOTA_ENV_CHILD, "1")
    .status()?;
  assert!(status.success(), "quota env child test failed: {status}");
  Ok(())
}

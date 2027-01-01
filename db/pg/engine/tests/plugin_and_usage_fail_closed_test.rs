//! Fail-closed regression tests for plugin `.control` discovery and negative
//! org/user usage rollups during `usage_snapshot` preloading.

use core::fmt::Debug;
#[cfg(feature = "pg_abi")]
use std::{
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all, write},
  path::PathBuf,
  process::id as process_id,
  time::{SystemTime, UNIX_EPOCH},
};
use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, now_ms};
#[cfg(feature = "pg_abi")]
use anydb_pg_engine::plugin_host::EmbedPluginHost;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgModule, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
#[cfg(feature = "pg_abi")]
use anydb_plugin_core::PluginRegistry;
use anydb_rel_sys::{PrincipalRow, TenantChildRow, UsageRollupRow};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId as SpiDatabaseId, EngineId, SchemaId as SpiSchemaId, TenantId};
use anydb_usage::{
  GRANULARITY_LIFETIME, HOUR_MS, SUBJECT_TENANT, SUBJECT_USER, UsageRow, UsageStore, UsageTarget,
  encode_usage_rollup_row, usage_rollup_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn to_err<E: Debug>(err: E) -> Box<dyn error::Error> {
  format!("{err:?}").into()
}

#[cfg(feature = "pg_abi")]
struct TempDirGuard(PathBuf);

#[cfg(feature = "pg_abi")]
impl TempDirGuard {
  fn new(prefix: &str) -> Result<Self, Box<dyn error::Error>> {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let dir = temp_dir().join(format!("anydb_{prefix}_{}_{nanos}", process_id()));
    create_dir_all(&dir)?;
    Ok(Self(dir))
  }
}

#[cfg(feature = "pg_abi")]
impl Drop for TempDirGuard {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.0);
  }
}

#[cfg(feature = "pg_abi")]
#[test]
fn available_extension_li_fails_closed_on_corrupt_control_file() -> TestResult {
  let root = TempDirGuard::new("plugin_host_fail_closed")?;
  write(
    root.0.join("valid_ext.control"),
    "default_version = '1.0'\nrelocatable = true\n",
  )?;

  let host = EmbedPluginHost::new();
  host.add_native_dir(root.0.clone());
  let reg = PluginRegistry::new();
  let ok_li = host.available_extension_li(&reg).map_err(to_err)?;
  assert!(ok_li.iter().any(|ext| ext.name == "valid_ext"));

  write(
    root.0.join("broken_ext.control"),
    "malformed line without equals\n",
  )?;
  let err = host
    .available_extension_li(&reg)
    .err()
    .ok_or("corrupt .control file must fail closed")?;
  assert_eq!(err.sqlstate, "XX000");
  assert!(
    !err.message.is_empty(),
    "expected diagnostic message for corrupt .control file"
  );
  Ok(())
}

#[test]
fn usage_snapshot_fails_closed_on_negative_org_and_user_rollups() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);

    let (org, db, alice) = engine
      .seed("root", "fail_usage_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), db, alice)
      .map_err(to_err)?
      .identity;
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth);

    // Seed a child tenant and principal so both org and user views take the
    // multi-subject rollup scan path through `finish_org_summaries` and
    // `finish_user_summaries`.
    let mut txn = engine
      .rel_catalog()
      .begin(
        TenantId::ROOT,
        SpiDatabaseId::new(0),
        SpiSchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await?;
    TenantChildRow::put(
      &mut txn,
      &TenantChildRow {
        parent_id: TenantId::ROOT.get(),
        name: String::from("child_fail"),
        child_id: 6_101,
      },
    )
    .await?;
    PrincipalRow::put(
      &mut txn,
      &PrincipalRow {
        principal_id: 889,
        tenant_id: org.tenant_id,
        name: String::from("bob_fail"),
        kind: 0,
        disabled: false,
        frozen: false,
        created_ms: 1,
        updated_ms: 1,
      },
    )
    .await?;
    txn.commit().await?;

    let store = engine.usage_store()?;
    let target = UsageTarget::Engine(EngineId::PG);
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    let now_hour = now_ms() / HOUR_MS;
    let org_raw = org.tenant_id;

    let neg_org_row = UsageRow::from_parts(
      target,
      &usage_rollup_key(
        org_raw,
        SUBJECT_TENANT,
        org_raw,
        EngineId::PG.get(),
        GRANULARITY_LIFETIME,
        0,
      ),
      &encode_usage_rollup_row(&UsageRollupRow {
        tenant_id: org_raw,
        subject_kind: SUBJECT_TENANT,
        subject_id: org_raw,
        engine_id: EngineId::PG.get(),
        granularity: GRANULARITY_LIFETIME,
        period_ts: 0,
        obj_cnt: 1,
        byte_cnt: -1,
        req_cnt: 1,
        in_byte: now_hour,
        out_byte: 0,
        lua_cpu_ns: 0,
      })?,
    );
    let neg_user_row = UsageRow::from_parts(
      target,
      &usage_rollup_key(
        org_raw,
        SUBJECT_USER,
        889,
        EngineId::PG.get(),
        GRANULARITY_LIFETIME,
        0,
      ),
      &encode_usage_rollup_row(&UsageRollupRow {
        tenant_id: org_raw,
        subject_kind: SUBJECT_USER,
        subject_id: 889,
        engine_id: EngineId::PG.get(),
        granularity: GRANULARITY_LIFETIME,
        period_ts: 0,
        obj_cnt: -3,
        byte_cnt: 64,
        req_cnt: 1,
        in_byte: now_hour,
        out_byte: 0,
        lua_cpu_ns: 0,
      })?,
    );
    store
      .write_target(target, &[neg_org_row, neg_user_row], budget, &token)
      .await?;

    let org_err = sess
      .execute_simple(
        "SELECT count(*) FROM pg_stat_org_usage",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .err()
      .ok_or("negative org space rollup must fail closed via usage_diag")?;
    assert_eq!(org_err.sqlstate, "58000");
    assert!(
      org_err.message.contains("usage summary read failed"),
      "unexpected org error message: {}",
      org_err.message
    );

    let user_err = sess
      .execute_simple(
        "SELECT count(*) FROM pg_stat_user_usage",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .err()
      .ok_or("negative user space rollup must fail closed via usage_diag")?;
    assert_eq!(user_err.sqlstate, "58000");
    assert!(
      user_err.message.contains("usage summary read failed"),
      "unexpected user error message: {}",
      user_err.message
    );

    Ok(())
  }))
}

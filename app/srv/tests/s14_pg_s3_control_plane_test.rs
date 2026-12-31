#![cfg(all(feature = "role-sql", any(feature = "role-kv", feature = "role-s3")))]

//! S14: multi-engine PG-to-S3 control plane, per-tenant resource isolation,
//! self-routed S3 credentials, and Subtree trigger outbox staging.

mod support;

use std::{error::Error as StdError, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use anydb_rel_sys::OutboxEntry;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, RowKeyAad, SpiRowCodec};
use anydb_spi_tenant::{
  AuthSession, CapMask, EngineAuthSpi, EngineLoginReq, EventInput, EventScope, SessionIdentity,
  TriggerCtx, sys_table_id,
};
use anydb_spi_type::{
  EngineId, EngineMask, KeyspaceId, PrincipalId, RowScratch, TenantId,
};
use anydb_srv::server::engine_hub::node_engine_hub;
use anydb_tenant::{AccessKeyId, ResourceArgs, RuleArgs, TenantPlane};
use hio::MockRuntime;
use hio_sync::AbortSource;

async fn pg_login(
  auth: &PgOrgAuth<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>,
  org: &str,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: db,
    tenant_hint: Some(org),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org),
  };
  auth
    .resolve_auth(&req, None, &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

async fn exec_sql(
  session: &mut EmbedSqlSession<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>,
  sql: &str,
) -> Result<(), String> {
  let abort = AbortSource::new();
  let token = abort.token();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &token)
    .await
    .map(|_out| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

fn key_table(key: &[u8]) -> Option<u64> {
  if key.len() < 19 || key[0] != b's' || key[1] != 8 {
    return None;
  }
  let bytes: [u8; 8] = key.get(10..18)?.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

fn decode_rel_row<R: RelRow>(kv_key: &[u8], raw: &[u8]) -> Option<R> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .ok()?;
  R::decode(&decoded).ok()
}

#[derive(Default)]
struct RecordingEventSink {
  put_li: Vec<(Vec<u8>, Vec<u8>)>,
}

impl EventTxnSink for RecordingEventSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.put_li.push((key, value));
    Ok(())
  }
}

async fn run() -> Result<(usize, u64, u64, String), Box<dyn StdError>> {
  let (engine, _cluster) =
    support::engine_parts(AnyDbConfig::default()).map_err(|err| err.to_string())?;
  let engine = Rc::new(engine);
  let plane = Rc::clone(engine.tenant_plane());
  plane
    .bootstrap_root(EngineMask::ALL)
    .await
    .map_err(|err| err.to_string())?;

  let (org_a, _db_a, adm_a) = engine
    .seed("s14_alpha", "db_a", "adm_a", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let (org_b, _db_b, adm_b) = engine
    .seed("s14_beta", "db_b", "adm_b", TimeoutCeiling::default())
    .await
    .map_err(|err| err.to_string())?;
  let tid_a = TenantId::new(org_a.tenant_id).ok_or("missing s14_alpha tenant id")?;
  let tid_b = TenantId::new(org_b.tenant_id).ok_or("missing s14_beta tenant id")?;

  // A PG-created principal must keep its S3 credential after the PG role is dropped.
  let auth = PgOrgAuth::new(Rc::clone(&engine), Some("s14_alpha"));
  let adm_identity = pg_login(&auth, "s14_alpha", "adm_a", "db_a").await?;
  let mut adm_sess = EmbedSqlSession::new(Rc::clone(&engine), adm_identity);
  exec_sql(
    &mut adm_sess,
    "CREATE ROLE pg_asset_u LOGIN PASSWORD 'pg-pass' NOSUPERUSER;",
  )
  .await?;
  let role = engine
    .get_role_by_name(
      OrgId::new(org_a.tenant_id),
      "pg_asset_u",
      TimeoutBudget::empty(),
    )
    .await
    .map_err(|err| err.to_string())?
    .ok_or("missing pg_asset_u role")?;
  let caller_a = AuthSession {
    tenant_id: tid_a,
    principal_id: PrincipalId::new(adm_a.role_id.get()).ok_or("missing adm_a principal")?,
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let access_key = AccessKeyId::encode(
    tid_a,
    u32::try_from(role.role_id.get()).map_err(|_| "principal id exceeds u32")?,
  );
  plane
    .bind_credential(
      &caller_a,
      role.role_id.get(),
      EngineId::S3,
      1,
      access_key.as_bytes(),
    )
    .await
    .map_err(|err| err.to_string())?;
  exec_sql(&mut adm_sess, "DROP ROLE pg_asset_u;").await?;
  plane.confirm_cdc_sync();
  let abort = AbortSource::new();
  let s3_lookup = plane
    .resolve_auth(
      &EngineLoginReq {
        engine_id: EngineId::S3,
        principal_name: "pg_asset_u",
        database_name: "",
        tenant_hint: Some("s14_alpha"),
        sni_host: None,
        is_tls: false,
        default_tenant: None,
      },
      None,
      &abort.token(),
    )
    .await
    .map_err(|err| format!("{err:?}"))?;
  assert_eq!(
    s3_lookup.cred_li.first().map(|cred| cred.secret.as_slice()),
    Some(access_key.as_bytes()),
    "self-routed S3 credential must resolve after the PG role is dropped"
  );
  assert!(
    pg_login(&auth, "s14_alpha", "pg_asset_u", "db_a")
      .await
      .is_err(),
    "the dropped PG role must not authenticate on PG"
  );

  // The node hub registers both PG and S3, and the same bucket name stays isolated per tenant.
  let hub = node_engine_hub();
  assert!(hub.is_registered(EngineId::PG), "hub must register PG");
  assert!(hub.is_registered(EngineId::S3), "hub must register S3");
  let s3_caller_a = AuthSession {
    engine_id: EngineId::S3,
    ..caller_a.clone()
  };
  let s3_caller_b = AuthSession {
    tenant_id: tid_b,
    principal_id: PrincipalId::new(adm_b.role_id.get()).ok_or("missing adm_b principal")?,
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let res_a = plane
    .provision_resource(
      &hub,
      &ResourceArgs {
        caller: &s3_caller_a,
        namespace: "default",
        engine_id: EngineId::S3,
        name: "assets",
        config: b"{}",
        password: None,
      },
    )
    .await
    .map_err(|err| err.to_string())?;
  let res_b = plane
    .provision_resource(
      &hub,
      &ResourceArgs {
        caller: &s3_caller_b,
        namespace: "default",
        engine_id: EngineId::S3,
        name: "assets",
        config: b"{}",
        password: None,
      },
    )
    .await
    .map_err(|err| err.to_string())?;
  assert_ne!(res_a.resource_id, res_b.resource_id);
  assert_eq!(res_a.incarnation, 1);
  assert_eq!(res_b.incarnation, 1);
  assert_eq!(res_a.name, "assets");
  assert_eq!(res_b.name, "assets");
  assert_eq!(res_a.tenant_id, tid_a.get());
  assert_eq!(res_b.tenant_id, tid_b.get());
  assert_eq!(
    plane
      .resources_of(tid_a)
      .await
      .map_err(|err| err.to_string())?
      .iter()
      .map(|res| res.resource_id)
      .collect::<Vec<_>>(),
    vec![res_a.resource_id]
  );
  assert_eq!(
    plane
      .resources_of(tid_b)
      .await
      .map_err(|err| err.to_string())?
      .iter()
      .map(|res| res.resource_id)
      .collect::<Vec<_>>(),
    vec![res_b.resource_id]
  );
  assert!(
    plane
      .get_resource(tid_a, res_b.resource_id)
      .await
      .map_err(|err| err.to_string())?
      .is_none(),
    "another tenant's bucket must be invisible"
  );
  assert!(
    plane
      .get_resource(tid_b, res_a.resource_id)
      .await
      .map_err(|err| err.to_string())?
      .is_none(),
    "another tenant's bucket must be invisible"
  );

  // A non-empty tenant rejects a direct delete; cascade retirement retires the bucket.
  assert!(
    plane
      .delete_tenant(TenantId::ROOT, tid_a, false)
      .await
      .is_err(),
    "tenant with live resources must reject a non-cascade delete"
  );
  assert!(
    !plane
      .delete_tenant(TenantId::ROOT, tid_a, true)
      .await
      .map_err(|err| err.to_string())?,
    "cascade delete must queue retirement"
  );
  let steps = plane
    .drain_retire_with_hub(&hub)
    .await
    .map_err(|err| err.to_string())?;
  assert!(steps >= 1, "retirement queue must retire the S3 bucket");
  assert!(
    plane
      .load_tenant(tid_a)
      .await
      .map_err(|err| err.to_string())?
      .is_none()
  );
  assert!(
    plane
      .load_tenant(tid_b)
      .await
      .map_err(|err| err.to_string())?
      .is_some(),
    "the sibling tenant must survive retirement"
  );
  assert_eq!(
    plane
      .resources_of(tid_b)
      .await
      .map_err(|err| err.to_string())?
      .iter()
      .map(|res| res.resource_id)
      .collect::<Vec<_>>(),
    vec![res_b.resource_id]
  );

  // Subtree rules on the parent stage child creation and quota events into the outbox.
  let parent_meta = plane
    .create_tenant(
      TenantId::ROOT,
      TenantId::ROOT,
      "trig_parent",
      Some("trig-parent"),
    )
    .await
    .map_err(|err| err.to_string())?;
  let parent = TenantId::new(parent_meta.tenant_id).ok_or("missing trig parent id")?;
  let parent_sys = AuthSession {
    tenant_id: parent,
    principal_id: PrincipalId::new(1).ok_or("missing parent principal")?,
    engine_id: EngineId::SYS,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: true,
  };
  for (pattern, target) in [
    ("sys/tenant#create", "worker/on-tenant-create"),
    ("sys/tenant#quota_exceeded", "worker/on-quota-exceeded"),
  ] {
    plane
      .register_rule(&RuleArgs {
        caller: &parent_sys,
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: pattern,
        target_fn_path: target,
        max_attempts: 2,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .map_err(|err| err.to_string())?;
  }
  let child_meta = plane
    .create_tenant(TenantId::ROOT, parent, "trig_child", None)
    .await
    .map_err(|err| err.to_string())?;
  let child = TenantId::new(child_meta.tenant_id).ok_or("missing trig child id")?;
  let pairs = plane
    .store()
    .scan(&KeyRange::forward(vec![b's'], vec![b't'], 1024), None, None)
    .await
    .map_err(|err| err.to_string())?;
  let outbox_li = pairs
    .iter()
    .filter(|pair| key_table(&pair.key) == Some(sys_table_id::OUTBOX.get()))
    .map(|pair| decode_rel_row::<OutboxEntry>(&pair.key, &pair.val).ok_or("decode outbox entry"))
    .collect::<Result<Vec<OutboxEntry>, _>>()?;
  assert_eq!(
    outbox_li.len(),
    1,
    "child creation must stage exactly one outbox row"
  );
  let create_entry = &outbox_li[0];
  let create_env = create_entry
    .decode_envelope()
    .map_err(|err| err.to_string())?;
  assert_eq!(create_entry.tenant_id, child.get());
  assert_eq!(create_env.runner_tenant_id, parent.get());
  assert_eq!(create_env.source_path, "sys/tenant");
  assert_eq!(create_env.event_kind, "create");

  let quota_event = EventInput {
    engine_id: EngineId::SYS,
    source_path: String::from("sys/tenant"),
    event_kind: String::from("quota_exceeded"),
    payload: b"quota".to_vec(),
  };
  let mut sink = RecordingEventSink::default();
  let staged = plane
    .stage_in_txn(
      &mut sink,
      &TriggerCtx::new(1),
      &EventStageReq {
        origin_tenant_id: child,
        occurred_ms: 50,
        occurrence_id: 7,
        input: quota_event.as_ref(),
      },
    )
    .map_err(|err| format!("{err:?}"))?;
  assert_eq!(staged, 1);
  assert_eq!(sink.put_li.len(), 1);
  let quota_entry = decode_rel_row::<OutboxEntry>(&sink.put_li[0].0, &sink.put_li[0].1)
    .ok_or("decode quota outbox entry")?;
  let quota_env = quota_entry
    .decode_envelope()
    .map_err(|err| err.to_string())?;
  assert_eq!(quota_entry.tenant_id, child.get());
  assert_eq!(quota_env.runner_tenant_id, parent.get());
  assert_eq!(quota_env.source_path, "sys/tenant");
  assert_eq!(quota_env.event_kind, "quota_exceeded");
  Ok((
    staged,
    quota_entry.tenant_id,
    quota_env.runner_tenant_id,
    quota_env.event_kind,
  ))
}

#[test]
fn s14_pg_s3_control_plane_resources_credential_and_subtree_triggers()
-> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  let (staged, tenant_id, runner_id, event_kind) = rt.block_on(Box::pin(run()))?;
  assert_eq!(staged, 1);
  assert_ne!(tenant_id, runner_id);
  assert_eq!(event_kind, "quota_exceeded");
  Ok(())
}

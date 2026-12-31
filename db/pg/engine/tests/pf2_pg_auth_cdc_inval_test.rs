//! Multi-node PostgreSQL credential, role, membership, and grant CDC invalidation tests.

use core::{cell::RefCell, error, str::from_utf8, time::Duration};
use std::{collections::VecDeque, rc::Rc};

use anydb_base::{AuthCredential, OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::{CdcChange, CdcChangeBatch, PipelineCfg};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, AnyDbInstance, CreateRoleSpec, EmbedSqlSession, PgOrgAuth,
  PgRoleMember,
  auth::try_auth_lookup,
  cdc_feed::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
use anydb_pg_proto::{
  AuthLookup, ClientExchange, SCRAM_DEFAULT_ITERATION, ScramError, ServerExchange, ServerSecret,
};
use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GrantRow, GrantRowKey, PrincipalMemberRow,
  PrincipalMemberRowKey, PrincipalPgRow, PrincipalPgRowKey, PrincipalRow, PrincipalRowKey,
  insert_grant,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, ShardKey, StaticTable, match_row_key,
  static_row_key,
};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask, EngineAuthSpi, EngineLoginReq, TenantErr};
use anydb_spi_type::{
  DatabaseId as SpiDatabaseId, Datum, EngineId, IndexId, KeyspaceCodec, KeyspaceSlot, SchemaId,
  TenantId,
};
use hio::{MockRuntime, time::sleep};
use hio_sync::AbortSource;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::exec;
use support::{MockEngine, SimEngine, TestPlane};

type TestResult = Result<(), Box<dyn error::Error>>;

thread_local! {
  static BATCH_QUEUE: RefCell<VecDeque<CdcChangeBatch>> = const { RefCell::new(VecDeque::new()) };
}

struct BurstFeed;

impl CdcFeedSpi for BurstFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    Ok(BATCH_QUEUE.with(|queue| queue.borrow_mut().pop_front()))
  }

  fn abort(&mut self) {}
}

impl<B: KvStore + Clone + 'static> CdcOpen<B> for BurstFeed {
  fn open(
    _store: &B,
    _keyspace: &KeyspaceCodec,
    _cfg: PipelineCfg,
  ) -> anydb_pg_engine::Result<RuntimeCdcFeed<Self>> {
    Ok(RuntimeCdcFeed::new(Self))
  }
}

fn push_burst_change(change: CdcChange, commit_ts: Tso) {
  BATCH_QUEUE.with(|queue| {
    queue.borrow_mut().push_back(CdcChangeBatch {
      slot: KeyspaceSlot::Sys,
      resolved_ts: commit_ts,
      change_li: vec![change],
    });
  });
}

fn login_req<'a>(org_name: &'a str, db_name: &'a str, role_name: &'a str) -> EngineLoginReq<'a> {
  EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role_name,
    database_name: db_name,
    tenant_hint: Some(org_name),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org_name),
  }
}

async fn resolve_login(
  auth: &PgOrgAuth<ScopedMemKvStore, TestPlane>,
  org_name: &str,
  db_name: &str,
  role_name: &str,
) -> Result<AuthLookup, TenantErr> {
  let abort = AbortSource::new();
  let token = abort.token();
  let req = login_req(org_name, db_name, role_name);
  auth.resolve_auth(&req, None, &token).await
}

fn verify_scram_password(
  lookup: &AuthLookup,
  user: &str,
  password: &str,
) -> Result<bool, Box<dyn error::Error>> {
  let AuthCredential::ScramSha256(raw) = &lookup.credential else {
    return Err("expected SCRAM-SHA-256 credential".into());
  };
  let verifier = from_utf8(raw)?;
  let secret = ServerSecret::parse(verifier)?;
  let mut server = ServerExchange::with_nonce_text(&secret, "server-nonce")?;
  let mut client = ClientExchange::with_nonce_text(user, password, "client-nonce")?;
  let server_first = server.client_first(&client.first())?;
  let client_final = client.final_message(&server_first)?;
  match server.client_final(&client_final) {
    Ok(_) => Ok(true),
    Err(ScramError::AuthFailed) => Ok(false),
    Err(err) => Err(Box::new(err)),
  }
}

async fn drain_node_cdc(instance: &mut support::MockInstance) -> TestResult {
  for _ in 0..32 {
    let _ = instance.infra_tick().await?;
    sleep(Duration::from_millis(10)).await;
  }
  Ok(())
}

async fn seed_burst_role(
  node_a: &MockEngine,
  org_id: OrgId,
  db_id: anydb_base::DatabaseId,
  name: &str,
  password: &[u8],
) -> Result<(anydb_pg_engine::PgRoleRecord, Vec<u8>), Box<dyn error::Error>> {
  let verifier = ServerSecret::from_password(password, b"pf2-cdc-salt", SCRAM_DEFAULT_ITERATION)?
    .encode()
    .into_bytes();
  let role = node_a
    .create_role(CreateRoleSpec::login(
      org_id,
      db_id,
      name,
      false,
      CapMask::EMPTY,
      Some(verifier),
    ))
    .await?;
  let tenant_id = TenantId::new(org_id.get()).ok_or("missing tenant id")?;
  let txn = node_a
    .rel_catalog()
    .begin(
      tenant_id,
      SpiDatabaseId::new(0),
      SchemaId::new(0),
      CredentialRow::TABLE,
    )
    .await?;
  let handles = RelIndex::lookup(
    &txn,
    CredentialRow::TABLE,
    &ShardKey::from_u64(tenant_id.get()),
    IndexId::new(1),
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Uint8(role.role_id.get()),
      Datum::Uint2(EngineId::PG.get()),
    ],
  )
  .await?;
  let _ = txn.rollback().await;
  let handle = handles
    .into_iter()
    .next()
    .ok_or("missing credential handle")?;
  let mut ckey = CredentialRowKey::decode(handle.as_slice())?;
  ckey.tenant_id = tenant_id.get();
  let old_cred_kv_key = static_row_key::<CredentialRow>(&CredentialRow::SCHEMA, &ckey)?;
  Ok((role, old_cred_kv_key))
}

#[test]
fn multi_node_password_rotation_invalidates_cached_pg_role_snapshot_via_cdc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let mut node_b = support::new_instance(cfg.clone()).await?;
    let node_a = Rc::new(node_b.engine_handle().clone_node(&cfg)?);

    let (org, db, admin_role) = node_a
      .seed("rot_org", "rot_db", "rot_admin", TimeoutCeiling::default())
      .await?;
    let mut admin_a = EmbedSqlSession::new(
      Rc::clone(&node_a),
      try_auth_lookup(org, db, admin_role)?.identity,
    );
    exec(
      &mut admin_a,
      "CREATE ROLE alice LOGIN PASSWORD 'old-secret-pw';
       GRANT CONNECT ON DATABASE rot_db TO alice;",
    )
    .await?;
    drain_node_cdc(&mut node_b).await?;

    let auth_b = PgOrgAuth::new(node_b.engine_handle(), Some("rot_org"));
    let initial_lookup = resolve_login(&auth_b, "rot_org", "rot_db", "alice").await?;
    assert!(verify_scram_password(
      &initial_lookup,
      "alice",
      "old-secret-pw"
    )?);
    assert!(!verify_scram_password(
      &initial_lookup,
      "alice",
      "new-secret-pw"
    )?);

    // Rotate password on node A without forwarding any manual invalidation to node B.
    exec(
      &mut admin_a,
      "ALTER ROLE alice WITH PASSWORD 'new-secret-pw';",
    )
    .await?;

    // Before CDC delivery, node B still serves the cached `PgRoleSnapshot`.
    let pre_cdc = resolve_login(&auth_b, "rot_org", "rot_db", "alice").await?;
    assert!(verify_scram_password(&pre_cdc, "alice", "old-secret-pw")?);

    // Deliver committed CDC changes on node B via `infra_tick` -> `apply_admin_change_li`.
    drain_node_cdc(&mut node_b).await?;

    let post_cdc = resolve_login(&auth_b, "rot_org", "rot_db", "alice").await?;
    assert!(
      !verify_scram_password(&post_cdc, "alice", "old-secret-pw")?,
      "old password must fail immediately after CDC delivery"
    );
    assert!(
      verify_scram_password(&post_cdc, "alice", "new-secret-pw")?,
      "new password must succeed immediately after CDC delivery"
    );

    node_b.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn cdc_batch_invalidates_pg_role_snapshot_for_credential_pg_member_grant_and_principal()
-> TestResult {
  BATCH_QUEUE.with(|queue| queue.borrow_mut().clear());
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine_b, _cluster) = support::engine_parts(&cfg)?;
    let mut node_b: AnyDbInstance<ScopedMemKvStore, TestPlane, BurstFeed> =
      AnyDbBuilder::new(cfg.clone())
        .build_with_engine(engine_b, Tso::ZERO)
        .await?;
    let node_a = Rc::new(node_b.engine_handle().clone_node(&cfg)?);

    let (org, db, _) = node_a
      .seed("cdc_org", "cdc_db", "cdc_admin", TimeoutCeiling::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let tenant_id = TenantId::new(org.tenant_id).ok_or("missing tenant id")?;
    let (bob, old_cred_kv_key) = seed_burst_role(&node_a, org_id, db.db_id, "bob", b"pw1").await?;
    let grp = node_a
      .create_role(CreateRoleSpec::login(
        org_id,
        db.db_id,
        "grp",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    node_a
      .grant_role_member(
        &PgRoleMember {
          org_id,
          role_id: grp.role_id,
          member_id: bob.role_id,
          grantor_id: bob.role_id,
          admin_option: false,
          inherit_option: true,
          set_option: true,
        },
        TimeoutBudget::empty(),
      )
      .await?;

    let auth_b = PgOrgAuth::new(node_b.engine_handle(), Some("cdc_org"));
    let budget = TimeoutBudget::empty();
    let warm = resolve_login(&auth_b, "cdc_org", "cdc_db", "bob").await?;
    assert!(verify_scram_password(&warm, "bob", "pw1")?);
    assert_eq!(
      node_b
        .engine()
        .list_role_member_li(org_id, budget)
        .await?
        .len(),
      1
    );

    // 1. Credential tombstone delete invalidates cached `PgRoleSnapshot`.
    let (_, old_cred_handle) = match_row_key(&old_cred_kv_key, CredentialRow::TABLE)
      .ok_or("missing credential handle suffix")?;
    let old_cred_key = CredentialRowKey::decode(old_cred_handle)?;
    let new_verifier =
      ServerSecret::from_password(b"pw2", b"pf2-cdc-salt", SCRAM_DEFAULT_ITERATION)?
        .encode()
        .into_bytes();
    {
      let mut txn = node_a
        .rel_catalog()
        .begin(
          tenant_id,
          SpiDatabaseId::new(0),
          SchemaId::new(0),
          CredentialRow::TABLE,
        )
        .await?;
      CredentialRow::remove(
        &mut txn,
        &CredentialRowKey {
          tenant_id: tenant_id.get(),
          credential_id: old_cred_key.credential_id,
        },
      )
      .await?;
      CredentialRow::put(
        &mut txn,
        &CredentialRow {
          credential_id: old_cred_key.credential_id.saturating_add(1),
          tenant_id: tenant_id.get(),
          principal_id: bob.role_id.get(),
          engine_id: EngineId::PG.get(),
          kind: 1,
          cred_key: String::from("bob"),
          verifier: new_verifier,
          created_ms: 1,
          expires_ms: None,
          last_used_ms: None,
          disabled: false,
        },
      )
      .await?;
      txn.commit().await?;
    }
    push_burst_change(
      CdcChange::delete(old_cred_kv_key, Tso::new(10), Tso::new(11)),
      Tso::new(11),
    );
    let _ = node_b.infra_tick().await?;
    let after_cred = resolve_login(&auth_b, "cdc_org", "cdc_db", "bob").await?;
    assert!(!verify_scram_password(&after_cred, "bob", "pw1")?);
    assert!(verify_scram_password(&after_cred, "bob", "pw2")?);

    // 2. PrincipalPgRow put invalidates cached `PgRoleSnapshot` (`can_login = false`).
    let pg_key = PrincipalPgRowKey {
      tenant_id: tenant_id.get(),
      principal_id: bob.role_id.get(),
    };
    let pg_kv_key = static_row_key::<PrincipalPgRow>(&PrincipalPgRow::SCHEMA, &pg_key)?;
    {
      let mut txn = node_a
        .rel_catalog()
        .begin(
          tenant_id,
          SpiDatabaseId::new(0),
          SchemaId::new(0),
          PrincipalPgRow::TABLE,
        )
        .await?;
      let mut pg_row = PrincipalPgRow::get(&txn, &pg_key)
        .await?
        .ok_or("missing PrincipalPgRow")?;
      pg_row.can_login = false;
      PrincipalPgRow::put(&mut txn, &pg_row).await?;
      txn.commit().await?;
    }
    let pg_val = node_a
      .kv_backend()
      .get(&pg_kv_key, None, None)
      .await?
      .ok_or("missing committed PrincipalPgRow value")?;
    push_burst_change(
      CdcChange::put(pg_kv_key.clone(), pg_val, Tso::new(12), Tso::new(13)),
      Tso::new(13),
    );
    let _ = node_b.infra_tick().await?;
    let denied = resolve_login(&auth_b, "cdc_org", "cdc_db", "bob")
      .await
      .expect_err("PrincipalPgRow can_login=false must reject login after CDC");
    assert!(matches!(denied, TenantErr::InvalidCredential));

    // Restore `can_login = true` before testing membership and grant CDC.
    {
      let mut txn = node_a
        .rel_catalog()
        .begin(
          tenant_id,
          SpiDatabaseId::new(0),
          SchemaId::new(0),
          PrincipalPgRow::TABLE,
        )
        .await?;
      let mut pg_row = PrincipalPgRow::get(&txn, &pg_key)
        .await?
        .ok_or("missing PrincipalPgRow")?;
      pg_row.can_login = true;
      PrincipalPgRow::put(&mut txn, &pg_row).await?;
      txn.commit().await?;
    }
    let pg_val = node_a
      .kv_backend()
      .get(&pg_kv_key, None, None)
      .await?
      .ok_or("missing restored PrincipalPgRow value")?;
    push_burst_change(
      CdcChange::put(pg_kv_key, pg_val, Tso::new(14), Tso::new(15)),
      Tso::new(15),
    );
    let _ = node_b.infra_tick().await?;
    let _ = resolve_login(&auth_b, "cdc_org", "cdc_db", "bob").await?;

    // 3. PrincipalMemberRow tombstone delete invalidates cached membership.
    let member_key = PrincipalMemberRowKey {
      tenant_id: tenant_id.get(),
      role_id: grp.role_id.get(),
      member_id: bob.role_id.get(),
    };
    let member_kv_key =
      static_row_key::<PrincipalMemberRow>(&PrincipalMemberRow::SCHEMA, &member_key)?;
    {
      let mut txn = node_a
        .rel_catalog()
        .begin(
          tenant_id,
          SpiDatabaseId::new(0),
          SchemaId::new(0),
          PrincipalMemberRow::TABLE,
        )
        .await?;
      PrincipalMemberRow::remove(&mut txn, &member_key).await?;
      txn.commit().await?;
    }
    push_burst_change(
      CdcChange::delete(member_kv_key, Tso::new(16), Tso::new(17)),
      Tso::new(17),
    );
    let _ = node_b.infra_tick().await?;
    assert!(
      node_b
        .engine()
        .list_role_member_li(org_id, budget)
        .await?
        .is_empty(),
      "PrincipalMemberRow tombstone must invalidate cached role memberships"
    );

    // 4. GrantRow put invalidates cached role capabilities.
    let grant_id = 99_001_u64;
    let grant_key = GrantRowKey {
      tenant_id: tenant_id.get(),
      grant_id,
    };
    let grant_kv_key = static_row_key::<GrantRow>(&GrantRow::SCHEMA, &grant_key)?;
    {
      let mut txn = node_a
        .rel_catalog()
        .begin(
          tenant_id,
          SpiDatabaseId::new(0),
          SchemaId::new(0),
          GrantRow::TABLE,
        )
        .await?;
      insert_grant(
        &mut txn,
        &GrantRow {
          grant_id,
          tenant_id: tenant_id.get(),
          resource_id: None,
          principal_id: bob.role_id.get(),
          cap_mask: CAP_TENANT_ADMIN,
          grantor_id: None,
          created_ms: 1,
          expires_ms: None,
        },
      )
      .await?;
      txn.commit().await?;
    }
    let grant_val = node_a
      .kv_backend()
      .get(&grant_kv_key, None, None)
      .await?
      .ok_or("missing GrantRow value")?;
    push_burst_change(
      CdcChange::put(grant_kv_key, grant_val, Tso::new(18), Tso::new(19)),
      Tso::new(19),
    );
    let _ = node_b.infra_tick().await?;
    let granted = node_b
      .engine()
      .get_role(org_id, bob.role_id, budget)
      .await?
      .ok_or("missing bob role after grant CDC")?;
    assert_ne!(granted.cap_mask.raw() & CAP_TENANT_ADMIN, 0);

    // 5. PrincipalRow put (unfreeze) and delete invalidate `PgRoleSnapshot` and `frozen_lru`.
    let principal_key = PrincipalRowKey {
      tenant_id: tenant_id.get(),
      principal_id: bob.role_id.get(),
    };
    let principal_kv_key = static_row_key::<PrincipalRow>(&PrincipalRow::SCHEMA, &principal_key)?;
    {
      let mut txn = node_a
        .rel_catalog()
        .begin(
          tenant_id,
          SpiDatabaseId::new(0),
          SchemaId::new(0),
          PrincipalRow::TABLE,
        )
        .await?;
      let mut p_row = PrincipalRow::get(&txn, &principal_key)
        .await?
        .ok_or("missing PrincipalRow")?;
      p_row.frozen = true;
      PrincipalRow::put(&mut txn, &p_row).await?;
      txn.commit().await?;
    }
    let frozen_val = node_a
      .kv_backend()
      .get(&principal_kv_key, None, None)
      .await?
      .ok_or("missing frozen PrincipalRow value")?;
    push_burst_change(
      CdcChange::put(
        principal_kv_key.clone(),
        frozen_val,
        Tso::new(20),
        Tso::new(21),
      ),
      Tso::new(21),
    );
    let _ = node_b.infra_tick().await?;
    let frozen_err = resolve_login(&auth_b, "cdc_org", "cdc_db", "bob")
      .await
      .expect_err("frozen PrincipalRow must reject login");
    assert!(matches!(frozen_err, TenantErr::InvalidCredential));

    {
      let mut txn = node_a
        .rel_catalog()
        .begin(
          tenant_id,
          SpiDatabaseId::new(0),
          SchemaId::new(0),
          PrincipalRow::TABLE,
        )
        .await?;
      let mut p_row = PrincipalRow::get(&txn, &principal_key)
        .await?
        .ok_or("missing PrincipalRow")?;
      p_row.frozen = false;
      PrincipalRow::put(&mut txn, &p_row).await?;
      txn.commit().await?;
    }
    let unfrozen_val = node_a
      .kv_backend()
      .get(&principal_kv_key, None, None)
      .await?
      .ok_or("missing unfrozen PrincipalRow value")?;
    push_burst_change(
      CdcChange::put(
        principal_kv_key.clone(),
        unfrozen_val,
        Tso::new(22),
        Tso::new(23),
      ),
      Tso::new(23),
    );
    let _ = node_b.infra_tick().await?;
    let _ = resolve_login(&auth_b, "cdc_org", "cdc_db", "bob").await?;

    {
      let mut txn = node_a
        .rel_catalog()
        .begin(
          tenant_id,
          SpiDatabaseId::new(0),
          SchemaId::new(0),
          PrincipalRow::TABLE,
        )
        .await?;
      PrincipalRow::remove(&mut txn, &principal_key).await?;
      txn.commit().await?;
    }
    push_burst_change(
      CdcChange::delete(principal_kv_key, Tso::new(24), Tso::new(25)),
      Tso::new(25),
    );
    let _ = node_b.infra_tick().await?;
    let deleted_err = resolve_login(&auth_b, "cdc_org", "cdc_db", "bob")
      .await
      .expect_err("deleted PrincipalRow tombstone must reject login");
    assert!(matches!(deleted_err, TenantErr::InvalidCredential));

    node_b.shutdown().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))
}

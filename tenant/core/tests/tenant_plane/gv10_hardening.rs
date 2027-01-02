//! Regression tests for GV10_33, GV10_35, and GV6_43 hardening.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::crypto::sha256;
use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GlobalRouteRow, GlobalRouteRowKey, ResourceRow, ResourceRowKey,
};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{
  ApiTokenIssueReq, ApiTokenListReq, ApiTokenRevokeReq, ApiTokenVerifyReq, CapMask, CredentialMode,
  CredentialPayload, EngineAdapterSpi, EngineHub, ProvisionReq, ProvisionRes, RetireReq, TenantErr,
  TenantResult,
};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, PrincipalId, SchemaId, TenantId};
use anydb_tenant::{
  API_TOKEN_VERIFIER_VERSION, ApiTokenVerifierV1, Error, ResourceArgs, TenantPlane,
};

use super::common::{block_on, session};

#[derive(icode::Encode)]
struct ApiTokenVerifierWithTrailingField {
  version: u8,
  secret_sha256: [u8; 32],
  engine_mask: u64,
  cap_mask: u64,
  resource_id: Option<u64>,
  label: String,
  trailing_extra: u64,
}

async fn overwrite_verifier(
  plane: &TenantPlane<MemKvStore>,
  tenant_id: TenantId,
  credential_id: u64,
  raw_verifier: Vec<u8>,
) {
  let mut txn = plane
    .rel()
    .begin(
      tenant_id,
      DatabaseId::new(0),
      SchemaId::new(0),
      CredentialRow::TABLE,
    )
    .await
    .expect("begin credential txn");
  let mut row = CredentialRow::get(
    &txn,
    &CredentialRowKey {
      tenant_id: tenant_id.get(),
      credential_id,
    },
  )
  .await
  .expect("get credential")
  .expect("credential exists");
  row.verifier = raw_verifier;
  CredentialRow::put(&mut txn, &row)
    .await
    .expect("put credential");
  txn.commit().await.expect("commit credential");
}

#[test]
fn gv10_33_token_verifier_strict_decode_and_list_revoke_behavior() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tok-org", None)
      .await
      .expect("child");
    let tenant_id = TenantId::new(child.tenant_id).expect("tenant id");
    let admin_sess = session(tenant_id, 1, EngineId::PG, CapMask::ALL);
    let admin = plane
      .create_principal(&admin_sess, "admin", CapMask::TENANT_ADMIN)
      .await
      .expect("admin");
    let admin_id = PrincipalId::new(admin.principal_id).expect("admin id");
    let alice = plane
      .create_principal(&admin_sess, "alice", CapMask::from_raw(1))
      .await
      .expect("alice");
    let alice_id = PrincipalId::new(alice.principal_id).expect("alice id");

    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id,
        caller_principal_id: alice_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(alice_id),
        label: "normal",
        engine_mask: EngineMask::ALL,
        cap_mask: CapMask::from_raw(1),
        resource_id: None,
        expires_ms: None,
      })
      .await
      .expect("issue");
    let secret = issued.token.rsplit('.').next().expect("secret");
    let digest = sha256(secret.as_bytes());

    let cases = [
      // Unknown trailing struct field must be rejected by decode_exact_with_budget.
      icode::encode(&ApiTokenVerifierWithTrailingField {
        version: API_TOKEN_VERIFIER_VERSION,
        secret_sha256: digest,
        engine_mask: EngineMask::ALL.raw(),
        cap_mask: 1,
        resource_id: None,
        label: String::from("trailing"),
        trailing_extra: 42,
      }),
      // Label > 128 bytes must be rejected on decode.
      icode::encode(&ApiTokenVerifierV1 {
        version: API_TOKEN_VERIFIER_VERSION,
        secret_sha256: digest,
        engine_mask: EngineMask::ALL.raw(),
        cap_mask: 1,
        resource_id: None,
        label: "a".repeat(129),
      }),
      // Control character in label must be rejected on decode.
      icode::encode(&ApiTokenVerifierV1 {
        version: API_TOKEN_VERIFIER_VERSION,
        secret_sha256: digest,
        engine_mask: EngineMask::ALL.raw(),
        cap_mask: 1,
        resource_id: None,
        label: String::from("bad\nlabel"),
      }),
      // Corrupt raw bytes must be rejected.
      vec![0xff, 0x00, 0x01],
    ];

    for bad_bytes in cases {
      overwrite_verifier(&plane, tenant_id, issued.credential_id, bad_bytes).await;

      assert!(matches!(
        plane
          .verify_api_token(ApiTokenVerifyReq {
            token: &issued.token,
            engine_id: EngineId::PG,
            required_cap: CapMask::from_raw(1),
            require_root_cluster_admin: false,
            resource_id: None,
          })
          .await,
        Err(Error::Spi(TenantErr::InvalidCredential))
      ));

      assert!(matches!(
        plane
          .list_api_tokens(ApiTokenListReq {
            tenant_id,
            caller_principal_id: admin_id,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            principal_id: None,
          })
          .await,
        Err(Error::InvalidRow(_))
      ));

      // Non-admin / scoped caller cannot revoke a corrupt verifier row.
      assert!(matches!(
        plane
          .revoke_api_token(ApiTokenRevokeReq {
            tenant_id,
            caller_principal_id: alice_id,
            caller_scope: None,
            caller_engine_mask: None,
            caller_resource_id: None,
            credential_id: issued.credential_id,
          })
          .await,
        Err(Error::InvalidRow(_))
      ));
      assert!(matches!(
        plane
          .revoke_api_token(ApiTokenRevokeReq {
            tenant_id,
            caller_principal_id: admin_id,
            caller_scope: Some(CapMask::TENANT_ADMIN),
            caller_engine_mask: None,
            caller_resource_id: None,
            credential_id: issued.credential_id,
          })
          .await,
        Err(Error::InvalidRow(_))
      ));
    }

    // Unrestricted tenant admin can revoke the corrupt row by primary key.
    assert!(
      plane
        .revoke_api_token(ApiTokenRevokeReq {
          tenant_id,
          caller_principal_id: admin_id,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          credential_id: issued.credential_id,
        })
        .await
        .expect("admin revoke corrupt row")
    );
  }));
}

struct CountingS3Adapter {
  retire_calls: Rc<Cell<usize>>,
}

impl EngineAdapterSpi for CountingS3Adapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(_name: &str) -> TenantResult<()> {
    Ok(())
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    self
      .retire_calls
      .set(self.retire_calls.get().saturating_add(1));
    Ok(())
  }
}

#[test]
fn gv10_35_retire_resource_fails_closed_on_unknown_state_without_calling_hub() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "retire-corrupt", None)
      .await
      .expect("child");
    let tenant_id = TenantId::new(child.tenant_id).expect("tenant id");
    let caller = session(tenant_id, 1, EngineId::S3, CapMask::ALL);

    let retire_calls = Rc::new(Cell::new(0usize));
    let hub = EngineHub::new(CountingS3Adapter {
      retire_calls: Rc::clone(&retire_calls),
    });
    let res = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &caller,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "bucket",
          config: b"{}",
          password: None,
        },
      )
      .await
      .expect("provision");

    // Corrupt ResourceRow.state to an unknown discriminant `9`.
    let mut txn = plane
      .rel()
      .begin(
        tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        ResourceRow::TABLE,
      )
      .await
      .expect("begin resource txn");
    let mut row = ResourceRow::get(
      &txn,
      &ResourceRowKey {
        tenant_id: tenant_id.get(),
        resource_id: res.resource_id,
      },
    )
    .await
    .expect("get resource")
    .expect("resource exists");
    row.state = 9;
    ResourceRow::put(&mut txn, &row)
      .await
      .expect("put corrupt state");
    txn.commit().await.expect("commit");

    let err = plane
      .retire_resource(&hub, &caller, res.resource_id, true)
      .await
      .expect_err("unknown state must fail closed");
    assert!(matches!(err, Error::InvalidRow("unknown resource state")));
    assert_eq!(retire_calls.get(), 0, "hub.retire must not be called");

    let route_txn = plane
      .rel()
      .begin(
        TenantId::ROOT,
        DatabaseId::new(0),
        SchemaId::new(0),
        GlobalRouteRow::TABLE,
      )
      .await
      .expect("begin route txn");
    let route = GlobalRouteRow::get(
      &route_txn,
      &GlobalRouteRowKey {
        route_key: format!("res:{:020}", res.resource_id),
      },
    )
    .await
    .expect("get route");
    route_txn.rollback().await.expect("rollback");
    assert!(route.is_some(), "GlobalRouteRow must remain intact");
  }));
}

#[test]
fn gv6_43_cache_keys_preserve_boundary_and_long_key_isolation() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "cache-org", None)
      .await
      .expect("child");
    let tenant_id = TenantId::new(child.tenant_id).expect("tenant id");
    let caller = session(tenant_id, 1, EngineId::S3, CapMask::ALL);

    // Ambiguous namespace/name boundaries & long (>256B) resource keys must stay strictly isolated.
    let mut expected = Vec::new();
    let permissive_hub = EngineHub::new(CountingS3Adapter {
      retire_calls: Rc::new(Cell::new(0)),
    });
    let long_ns = "ns-".repeat(60);
    let long_name = "nm-".repeat(60);
    let all_pairs = [
      ("a\0b", "c"),
      ("a", "b\0c"),
      ("ab", "cd"),
      ("a", "bcd"),
      (long_ns.as_str(), long_name.as_str()),
      (long_name.as_str(), long_ns.as_str()),
    ];
    for (ns, name) in all_pairs {
      let rec = plane
        .provision_resource(
          &permissive_hub,
          &ResourceArgs {
            caller: &caller,
            namespace: ns,
            engine_id: EngineId::S3,
            name,
            config: b"{}",
            password: None,
          },
        )
        .await
        .expect("provision");
      expected.push((ns.to_owned(), name.to_owned(), rec.resource_id));
    }

    // Populate and hit cache twice per pair.
    for _ in 0..2 {
      for (ns, name, want_id) in &expected {
        let got = plane
          .resource_by_name(tenant_id, ns, EngineId::S3.get(), name)
          .await
          .expect("lookup")
          .expect("exists");
        assert_eq!(got.resource_id, *want_id);
        assert_eq!(got.namespace, *ns);
        assert_eq!(got.name, *name);
      }
    }

    // Long (>256B) and similar credential keys must cache & evict cleanly without collisions.
    let long_cred_a = format!("cred-a-{}", "x".repeat(300));
    let long_cred_b = format!("cred-b-{}", "x".repeat(300));
    let p = plane
      .create_principal(&caller, "p-cache", CapMask::ALL)
      .await
      .expect("principal");
    let rec_a = plane
      .bind_credential(&caller, p.principal_id, EngineId::S3, 1, b"secret-a")
      .await
      .expect("bind");
    let mut custom_a = rec_a.clone();
    custom_a.credential_id = 9001;
    custom_a.secret = b"secret-long-a".to_vec();
    plane
      .save_credential(&custom_a, &long_cred_a)
      .await
      .expect("save long a");
    let mut custom_b = rec_a;
    custom_b.credential_id = 9002;
    custom_b.secret = b"secret-long-b".to_vec();
    plane
      .save_credential(&custom_b, &long_cred_b)
      .await
      .expect("save long b");

    for _ in 0..2 {
      let got_a = plane
        .credential_by_key(tenant_id, EngineId::S3, &long_cred_a)
        .await
        .expect("get a")
        .expect("a exists");
      let got_b = plane
        .credential_by_key(tenant_id, EngineId::S3, &long_cred_b)
        .await
        .expect("get b")
        .expect("b exists");
      assert_eq!(got_a.credential_id, 9001);
      assert_eq!(got_b.credential_id, 9002);
    }

    assert!(
      plane
        .revoke_credential(tenant_id, EngineId::S3, &long_cred_a)
        .await
        .expect("revoke a")
    );
    let rev_a = plane
      .credential_by_key(tenant_id, EngineId::S3, &long_cred_a)
      .await
      .expect("get rev a")
      .expect("still present disabled");
    assert!(!rev_a.enabled);
    let still_b = plane
      .credential_by_key(tenant_id, EngineId::S3, &long_cred_b)
      .await
      .expect("get b")
      .expect("b still enabled");
    assert!(still_b.enabled);
  }));
}

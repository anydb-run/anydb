use core::mem::size_of;

use anydb_spi_tenant::{
  AllocCategory, AncestorPath, CAP_TENANT_ADMIN, CapMask, ConnLeaseReq, CredentialMode,
  CredentialPayload, EngineAdapterSpi, EngineHub, EventInput, EventInputRef, MAX_TENANT_DEPTH,
  PendingRetireResource, ProvisionReq, ProvisionRes, RetireReq, SessionIdentity, TenantErr,
  TenantGate, TenantMeta, TenantResult, is_valid_route_slug, sys_table_id,
};
use anydb_spi_type::{
  DatabaseId, EngineId, EngineMask, Epoch, PrincipalId, ResourceId, TableId, TenantId,
};

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

#[test]
fn ancestor_path_depth_limit_and_containment() {
  let mut path = AncestorPath::root();
  for raw in 2..=(MAX_TENANT_DEPTH as u64) {
    path = path.push(tenant(raw)).expect("depth within hard limit");
  }
  assert_eq!(path.depth(), MAX_TENANT_DEPTH);
  assert!(path.contains(TenantId::ROOT));
  assert!(path.contains(tenant(7)));
  assert_eq!(path.parent_id(), Some(tenant(15)));
  assert_eq!(path.tenant_id(), tenant(16));
  assert_eq!(path.push(tenant(17)), Err(TenantErr::DepthExceeded));
  assert!(
    AncestorPath::from_slice(&[tenant(2)])
      == Err(TenantErr::InvalidArgument(
        "ancestor path must start at root"
      ))
  );
}

#[test]
fn gate_meet_semilattice_properties() {
  let a = TenantGate {
    suspended: false,
    require_tls: true,
    quota_exceeded: false,
    engine_mask: EngineMask::from_raw(0b0111),
    timeout_ceiling: Some(500),
    epoch: Epoch::new(3),
    has_local_rule_mask: EngineMask::from_raw(0b0001),
    has_subtree_sys_rule: false,
  };
  let b = TenantGate {
    suspended: true,
    require_tls: false,
    quota_exceeded: true,
    engine_mask: EngineMask::from_raw(0b0011),
    timeout_ceiling: Some(300),
    epoch: Epoch::new(5),
    has_local_rule_mask: EngineMask::from_raw(0b0010),
    has_subtree_sys_rule: true,
  };
  let c = TenantGate {
    suspended: false,
    require_tls: false,
    quota_exceeded: false,
    engine_mask: EngineMask::from_raw(0b1111),
    timeout_ceiling: None,
    epoch: Epoch::new(1),
    has_local_rule_mask: EngineMask::EMPTY,
    has_subtree_sys_rule: true,
  };
  assert_eq!(a.meet(b), b.meet(a));
  assert_eq!(a.meet(b).meet(c), a.meet(b.meet(c)));
  assert_eq!(a.meet(a), a);
  assert_eq!(TenantGate::default().timeout_ceiling, None);
  assert_eq!(c.meet(a).timeout_ceiling, Some(500));
  let merged = a.meet(b).meet(c);
  assert!(merged.suspended);
  assert!(merged.quota_exceeded);
  assert_eq!(merged.timeout_ceiling, Some(300));
  assert_eq!(merged.epoch, Epoch::new(5));
  assert_eq!(merged.engine_mask, EngineMask::from_raw(0b0011));
  assert!(merged.has_subtree_sys_rule);
  assert!(merged.blocks_engine(EngineId::PG));
}

#[derive(Debug, Clone, Copy)]
struct TestAdapter;

impl EngineAdapterSpi for TestAdapter {
  const ENGINE_ID: EngineId = EngineId::new(40);
  const ENGINE_NAME: &'static str = "test";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    if name.is_empty() {
      Err(TenantErr::InvalidResourceName(name.into()))
    } else {
      Ok(())
    }
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    if bytes.is_empty() {
      Err(TenantErr::InvalidConfig("empty".into()))
    } else {
      Ok(bytes.to_vec())
    }
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: ResourceId::new(req.name.len() as u64).expect("non-zero"),
      incarnation: 1,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}

#[test]
fn engine_hub_static_dispatch_and_unknown_engine_rejected() {
  let hub = EngineHub::new(TestAdapter);
  assert!(hub.is_registered(EngineId::new(40)));
  assert!(!hub.is_registered(EngineId::PG));
  assert!(hub.engine_mask().contains(EngineId::new(40)));
  assert_eq!(
    hub.credential_mode(EngineId::new(40)),
    Ok(CredentialMode::Optional)
  );
  assert_eq!(
    hub.validate_resource_name(EngineId::PG, "x"),
    Err(TenantErr::EngineNotRegistered)
  );
  assert_eq!(
    hub.parse_config(EngineId::new(40), b"cfg"),
    Ok(b"cfg".to_vec())
  );
  let payload = hub
    .encode_credential(EngineId::new(40), 3, b"secret")
    .expect("credential");
  assert_eq!(payload.kind, 3);
  let text = format!("{payload:?}");
  assert!(!text.contains("secret"));
}

#[derive(Debug, Clone, Copy)]
struct ConstEngine<const ID: u16>;

impl<const ID: u16> EngineAdapterSpi for ConstEngine<ID> {
  const ENGINE_ID: EngineId = EngineId::new(ID);
  const ENGINE_NAME: &'static str = "open_test";

  fn credential_mode() -> CredentialMode {
    if ID == 32 {
      CredentialMode::Optional
    } else {
      CredentialMode::Required
    }
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    let expected = if ID == 32 { "e32-" } else { "e63-" };
    if name.starts_with(expected) {
      Ok(())
    } else {
      Err(TenantErr::InvalidResourceName(name.into()))
    }
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    let mut out = vec![u8::try_from(ID).unwrap_or(u8::MAX)];
    out.extend_from_slice(bytes);
    Ok(out)
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: ResourceId::new(req.incarnation.max(1)).expect("non-zero"),
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}

#[test]
fn engine_hub_registration_bound_matches_mask_range() {
  let hub = EngineHub::new(ConstEngine::<32>).with(ConstEngine::<63>);
  let mask = hub.engine_mask();
  assert!(mask.contains(EngineId::new(32)));
  assert!(mask.contains(EngineId::new(63)));
  assert!(!mask.contains(EngineId::new(33)));
  assert!(hub.is_registered(EngineId::new(32)));
  assert!(hub.is_registered(EngineId::new(63)));
  assert!(!hub.is_registered(EngineId::new(64)));

  assert_eq!(
    hub.credential_mode(EngineId::new(32)),
    Ok(CredentialMode::Optional)
  );
  assert_eq!(
    hub.credential_mode(EngineId::new(63)),
    Ok(CredentialMode::Required)
  );
  assert_eq!(
    hub.credential_mode(EngineId::new(33)),
    Err(TenantErr::EngineNotRegistered)
  );

  assert_eq!(
    hub.validate_resource_name(EngineId::new(32), "e32-ok"),
    Ok(())
  );
  assert_eq!(
    hub.validate_resource_name(EngineId::new(32), "e63-ok"),
    Err(TenantErr::InvalidResourceName("e63-ok".into()))
  );
  assert_eq!(
    hub.validate_resource_name(EngineId::new(63), "e63-ok"),
    Ok(())
  );
  assert_eq!(
    hub.validate_resource_name(EngineId::new(63), "e32-ok"),
    Err(TenantErr::InvalidResourceName("e32-ok".into()))
  );
  assert_eq!(
    hub.parse_config(EngineId::new(32), b"a"),
    Ok(vec![32, b'a'])
  );
  assert_eq!(
    hub.parse_config(EngineId::new(63), b"a"),
    Ok(vec![63, b'a'])
  );
}

#[test]
fn tenant_and_cap_mask_basics() {
  assert!(TenantId::ROOT.is_root());
  assert_eq!(TenantId::new(0), None);
  let mask = CapMask::from_raw(0b101);
  assert!(mask.contains(CapMask::from_raw(0b001)));
  assert!(!mask.contains(CapMask::from_raw(0b010)));
  assert!(EngineMask::ALL.contains(EngineId::MAIL));
}

#[test]
fn if117_engine_hub_with_zero_to_63_multi_chain() {
  let hub = EngineHub::new(ConstEngine::<0>)
    .with(ConstEngine::<1>)
    .with(ConstEngine::<31>)
    .with(ConstEngine::<63>);
  let mask = hub.engine_mask();
  assert!(mask.contains(EngineId::new(0)));
  assert!(mask.contains(EngineId::new(1)));
  assert!(mask.contains(EngineId::new(31)));
  assert!(mask.contains(EngineId::new(63)));
  assert!(!mask.contains(EngineId::new(2)));
  assert!(!mask.contains(EngineId::new(62)));
  assert_eq!(
    mask.raw(),
    (1_u64 << 0) | (1_u64 << 1) | (1_u64 << 31) | (1_u64 << 63)
  );
  assert!(hub.is_registered(EngineId::new(0)));
  assert!(hub.is_registered(EngineId::new(31)));
  assert!(hub.is_registered(EngineId::new(63)));
  assert!(!hub.is_registered(EngineId::new(64)));
  assert_eq!(hub.parse_config(EngineId::new(0), b"x"), Ok(vec![0, b'x']));
  assert_eq!(
    hub.parse_config(EngineId::new(31), b"y"),
    Ok(vec![31, b'y'])
  );
  assert_eq!(
    hub.parse_config(EngineId::new(63), b"z"),
    Ok(vec![63, b'z'])
  );
}

#[test]
fn event_input_ref_round_trips_without_allocating_on_borrow() {
  let borrowed = EventInputRef {
    engine_id: EngineId::MAIL,
    source_path: "mail/example.com/inbox",
    event_kind: "receive",
    payload: b"hello",
  };
  assert!(borrowed.matches_pattern("mail/*#RECEIVE"));
  let owned: EventInput = borrowed.into();
  assert_eq!(owned.as_ref(), borrowed);
  assert_eq!(EventInputRef::from(&owned), borrowed);
}

#[test]
fn s13_pure_spi_meta_and_lease_req_contracts() {
  assert_eq!(CAP_TENANT_ADMIN, 1_u64 << 63);
  assert_eq!(CapMask::TENANT_ADMIN.raw(), CAP_TENANT_ADMIN);

  for (cat, code, name) in [
    (AllocCategory::Tenant, 1, b"tenant_id".as_slice()),
    (AllocCategory::Principal, 2, b"principal_id".as_slice()),
    (AllocCategory::Credential, 3, b"credential_id".as_slice()),
    (AllocCategory::Resource, 4, b"resource_id".as_slice()),
    (AllocCategory::Grant, 5, b"grant_id".as_slice()),
    (AllocCategory::TriggerError, 6, b"trigger_error".as_slice()),
    (AllocCategory::Event, 7, b"event_id".as_slice()),
    (AllocCategory::RetireTask, 8, b"retire_task".as_slice()),
    (AllocCategory::S3Blob, 9, b"s3_blob".as_slice()),
    (AllocCategory::S3Upload, 10, b"s3_upload".as_slice()),
  ] {
    assert_eq!(cat.code(), code);
    assert_eq!(AllocCategory::from_code(code), Some(cat));
    assert_eq!(AllocCategory::from_name(name), Some(cat));
  }
  assert_eq!(AllocCategory::from_code(0), None);
  assert_eq!(AllocCategory::from_name(b"unknown"), None);

  assert!(is_valid_route_slug("acme-01"));
  assert!(!is_valid_route_slug(""));
  assert!(!is_valid_route_slug("-acme"));
  assert!(!is_valid_route_slug("acme-"));
  assert!(!is_valid_route_slug("Acme"));

  let meta = TenantMeta {
    tenant_id: 7,
    parent_id: 1,
    ancestor_li: vec![1, 7],
    name: String::from("acme"),
    route_slug: Some(String::from("acme")),
    suspended: false,
    require_tls: true,
    quota_exceeded: false,
    engine_mask: EngineMask::ALL.raw(),
    timeout_ceiling: 5_000,
    child_limit: 4,
    resource_limit: 16,
    epoch: 3,
    has_local_rule_mask: EngineMask::EMPTY.raw(),
    has_subtree_sys_rule: false,
    home_region: 0,
    jurisdiction_tag: 0,
    jurisdiction_custom: 0,
    default_kek_id: 0,
    created_ms: 100,
    updated_ms: 200,
  };
  assert!(meta.managed_by(TenantId::ROOT));
  assert!(meta.managed_by(tenant(7)));
  assert!(!meta.managed_by(tenant(9)));
  let gate = meta.gate();
  assert!(gate.require_tls);
  assert_eq!(gate.timeout_ceiling, Some(5_000));
  assert_eq!(gate.epoch, Epoch::new(3));

  let bad_meta = TenantMeta {
    ancestor_li: vec![1, 0],
    ..meta
  };
  assert!(!bad_meta.managed_by(TenantId::ROOT));
  assert!(matches!(
    bad_meta.ancestor_path(),
    Err(TenantErr::InvalidRow(_))
  ));

  let res = PendingRetireResource {
    resource_id: 11,
    tenant_id: 7,
    engine_id: EngineId::S3.get(),
    state: 1,
    incarnation: 2,
  };
  assert_eq!(res.engine(), EngineId::S3);

  let identity = SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: tenant(7),
    tenant_name: Box::from("acme"),
    db_id: DatabaseId::new(2),
    db_name: Box::from("app"),
    principal_id: PrincipalId::new(9).expect("non-zero principal"),
    principal_name: Box::from("alice"),
    is_superuser: false,
    is_system: false,
    can_replicate: false,
    require_tls: true,
    timeout_ceiling_ms: 5_000,
  };
  let lease_req = ConnLeaseReq::from_identity(&identity);
  assert_eq!(
    lease_req,
    ConnLeaseReq {
      engine_id: EngineId::PG,
      tenant_id: tenant(7),
      principal_id: PrincipalId::new(9).expect("non-zero principal"),
    }
  );

  assert!(size_of::<TenantErr>() <= 24);
  assert_eq!(
    TenantErr::Undetermined.to_string(),
    "tenant storage outcome undetermined"
  );
  let unavail = TenantErr::Unavailable(Box::from("kv unreachable"));
  assert_eq!(
    unavail.to_string(),
    "tenant backend unavailable: kv unreachable"
  );
}

#[test]
fn worker_secret_and_mail_table_ids_are_registered() {
  assert_eq!(sys_table_id::MAIL_DAILY_QUOTA, TableId::new(45));
  assert_eq!(sys_table_id::MAIL_SUPPRESSION, TableId::new(46));
  assert_eq!(sys_table_id::MAIL_VERIFY_TENANT_QUOTA, TableId::new(59));
  assert_eq!(sys_table_id::WORKER_SECRET, TableId::new(60));
  assert!(sys_table_id::WORKER_SECRET.is_static());
  assert!(sys_table_id::ALL.contains(&sys_table_id::MAIL_DAILY_QUOTA));
  assert!(sys_table_id::ALL.contains(&sys_table_id::MAIL_SUPPRESSION));
  assert!(sys_table_id::ALL.contains(&sys_table_id::MAIL_VERIFY_TENANT_QUOTA));
  assert!(sys_table_id::ALL.contains(&sys_table_id::WORKER_SECRET));
}

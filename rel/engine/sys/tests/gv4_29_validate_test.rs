//! GV4_29 static table write-policy and validator guard tests.

use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, CREDENTIAL_COL_VERIFIER, CREDENTIAL_SCHEMA, CRON_JOB_SCHEMA, GrantRow,
  OutboxEntry, PRINCIPAL_KIND_SYSTEM, PrincipalPgRow, PrincipalRow, RESOURCE_SCHEMA, TENANT_SCHEMA,
  TLS_CERT_COL_KEY_ENC, TLS_CERT_STORE_SCHEMA, TlsCertStoreRecord, WORKER_SECRET_COL_CIPHERTEXT,
  WORKER_SECRET_SCHEMA, control_plane_schema, tls_cert_aad, validate_grant_row,
  validate_principal_row, validate_tls_cert_record,
};
use anydb_spi_rel::{CdcMode, StaticHandleLayout, StaticTable, TableKind, WritePolicy};
use anydb_spi_type::{SqlType, TableId, TenantId};
use chunk_aead::{AAD_V2_DOMAIN, AAD_V2_KIND_ENVELOPE, ENVELOPE_AAD_V2_FIXED_LEN};

#[test]
fn all_r03_schemas_are_valid_and_unique() {
  assert_eq!(CONTROL_PLANE_SCHEMA_LI.len(), 25);
  for schema in CONTROL_PLANE_SCHEMA_LI {
    assert!(schema.table_id.get() >= 1 && schema.table_id.is_static());
    assert_eq!(schema.kind, TableKind::Static);
    assert_eq!(control_plane_schema(schema.table_id), Some(schema));
  }
  assert_eq!(TENANT_SCHEMA.cdc_mode, CdcMode::Gate);
  assert_eq!(TENANT_SCHEMA.write_policy, WritePolicy::ControlPlaneOnly);
  assert_eq!(RESOURCE_SCHEMA.write_policy, WritePolicy::ControlPlaneOnly);
  assert_eq!(CRON_JOB_SCHEMA.write_policy, WritePolicy::ControlPlaneOnly);
  assert!(CREDENTIAL_SCHEMA.is_hidden(CREDENTIAL_COL_VERIFIER));
  assert_eq!(TLS_CERT_STORE_SCHEMA.table_id, TableId::new(56));
  assert!(TLS_CERT_STORE_SCHEMA.is_hidden(TLS_CERT_COL_KEY_ENC));
  assert_eq!(TLS_CERT_STORE_SCHEMA.cdc_mode, CdcMode::Row);
  assert_eq!(
    TLS_CERT_STORE_SCHEMA.write_policy,
    WritePolicy::ControlPlaneOnly
  );
  assert_eq!(
    control_plane_schema(TableId::new(56)),
    Some(&TLS_CERT_STORE_SCHEMA)
  );
  assert_eq!(WORKER_SECRET_SCHEMA.table_id, TableId::new(60));
  assert!(WORKER_SECRET_SCHEMA.is_hidden(WORKER_SECRET_COL_CIPHERTEXT));
  assert_eq!(WORKER_SECRET_SCHEMA.cdc_mode, CdcMode::Row);
  assert_eq!(
    WORKER_SECRET_SCHEMA.write_policy,
    WritePolicy::ControlPlaneOnly
  );
  assert_eq!(
    control_plane_schema(TableId::new(60)),
    Some(&WORKER_SECRET_SCHEMA)
  );
  let sample_cert = TlsCertStoreRecord {
    tenant_id: 7,
    host_norm: "mail.example.org".into(),
    cert_pem: "-----BEGIN CERTIFICATE-----\nMII=\n-----END CERTIFICATE-----\n".into(),
    key_enc: vec![1, 2, 3],
    enc_key_ver: 1,
    not_before_ms: 1_000,
    not_after_ms: 2_000,
    version: 1,
    updated_ms: 1_500,
  };
  assert!(validate_tls_cert_record(&sample_cert).is_ok());
  assert_eq!(CRON_JOB_SCHEMA.index_li.len(), 2);
  assert_eq!(
    PrincipalPgRow::SCHEMA
      .col_li
      .iter()
      .find(|c| c.name == "pg_oid")
      .map(|c| c.ty),
    Some(SqlType::Oid)
  );
  assert!(matches!(
    OutboxEntry::SCHEMA.handle,
    StaticHandleLayout::CommonPk(_)
  ));
  assert_eq!(OutboxEntry::SCHEMA.cdc_mode, CdcMode::None);
}

#[test]
fn table_id_range_check_helper() {
  assert!(TableId::new(1).is_static());
  assert!(TableId::new(4095).is_static());
  assert!(!TableId::new(4096).is_static());
}

#[test]
fn gv4_29_resource_and_cron_tables_require_control_plane_writes() {
  assert_eq!(RESOURCE_SCHEMA.write_policy, WritePolicy::ControlPlaneOnly);
  assert_eq!(CRON_JOB_SCHEMA.write_policy, WritePolicy::ControlPlaneOnly);
}

#[test]
fn gv4_29_system_principal_kind_requires_root_administrator() {
  let base = PrincipalRow {
    principal_id: 10,
    tenant_id: 7,
    name: "alice".into(),
    kind: 1,
    disabled: false,
    frozen: false,
    created_ms: 100,
    updated_ms: 100,
  };
  assert!(validate_principal_row(&base, false).is_ok());
  let system = PrincipalRow {
    kind: PRINCIPAL_KIND_SYSTEM,
    ..base
  };
  assert!(validate_principal_row(&system, false).is_err());
  assert!(validate_principal_row(&system, true).is_err());
  let root_system = PrincipalRow {
    tenant_id: TenantId::ROOT.get(),
    ..system
  };
  assert!(validate_principal_row(&root_system, false).is_err());
  assert!(validate_principal_row(&root_system, true).is_ok());
}

#[test]
fn gv4_29_grant_rejects_reserved_and_elevated_capability_bits() {
  let base = GrantRow {
    grant_id: 1,
    tenant_id: 7,
    resource_id: Some(20),
    principal_id: 10,
    cap_mask: 3,
    grantor_id: None,
    created_ms: 100,
    expires_ms: None,
  };
  assert!(validate_grant_row(&base, false).is_ok());
  for cap_mask in [1u64 << 40, 1u64 << 62, u64::MAX] {
    let row = GrantRow {
      cap_mask,
      ..base.clone()
    };
    assert!(
      validate_grant_row(&row, false).is_err(),
      "non-root grant cap_mask {cap_mask} must be rejected"
    );
  }
  let cluster_admin = GrantRow {
    cap_mask: 1u64 << 62,
    ..base.clone()
  };
  assert!(validate_grant_row(&cluster_admin, true).is_err());
  let root_cluster_admin = GrantRow {
    tenant_id: TenantId::ROOT.get(),
    ..cluster_admin
  };
  assert!(validate_grant_row(&root_cluster_admin, true).is_ok());
  let root_all = GrantRow {
    tenant_id: TenantId::ROOT.get(),
    cap_mask: u64::MAX,
    ..base
  };
  assert!(validate_grant_row(&root_all, true).is_ok());
}

#[test]
fn fd2_26_tls_cert_aad_uses_aadv2_and_separates_fields() {
  let aad = tls_cert_aad(7, "mail.example.org", 3, 2).expect("aad");
  assert!(aad.starts_with(AAD_V2_DOMAIN));
  assert_eq!(aad[AAD_V2_DOMAIN.len()], AAD_V2_KIND_ENVELOPE);
  assert_eq!(
    aad.len(),
    ENVELOPE_AAD_V2_FIXED_LEN + "mail.example.org".len()
  );

  // Domain separation across tenant_id, host_norm, version, enc_key_ver, and embedded NULs.
  assert_ne!(
    aad,
    tls_cert_aad(8, "mail.example.org", 3, 2).expect("tenant")
  );
  assert_ne!(
    aad,
    tls_cert_aad(7, "smtp.example.org", 3, 2).expect("host")
  );
  assert_ne!(
    aad,
    tls_cert_aad(7, "mail.example.org", 4, 2).expect("version")
  );
  assert_ne!(
    aad,
    tls_cert_aad(7, "mail.example.org", 3, 3).expect("enc_key_ver")
  );
  assert_ne!(
    tls_cert_aad(7, "a\0b", 3, 2).expect("nul host 1"),
    tls_cert_aad(7, "a", 3, 2).expect("nul host 2")
  );

  let too_long = "a".repeat(usize::from(u16::MAX) + 1);
  assert!(tls_cert_aad(7, &too_long, 3, 2).is_err());
}

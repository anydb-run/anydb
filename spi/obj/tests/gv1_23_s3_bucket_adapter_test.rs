//! Unit tests for the SPI-level `S3BucketAdapter` and retirement key layout (`GV1_23`).

use anydb_spi_obj::{
  S3_CLEANUP_KIND_BUCKET, S3_OBJ_CLEANUP_PENDING, S3_OBJ_PREFIX, S3BucketAdapter,
  is_valid_s3_bucket_name, s3_cleanup_bucket_key,
};
use anydb_spi_tenant::{
  CredentialMode, EngineAdapterSpi, EngineChain, EngineEnd, EngineHub, EngineLink,
};
use anydb_spi_type::{EngineId, ResourceId};

#[test]
fn spi_s3_bucket_adapter_validates_names_and_encodes_retirement_key() {
  assert!(is_valid_s3_bucket_name("assets-backup.01"));
  for bad in [
    "",
    "ab",
    "UPPER",
    "192.168.1.1",
    "-lead",
    "tail-",
    "a..b",
    "a.-b",
  ] {
    assert!(!is_valid_s3_bucket_name(bad), "expected invalid name {bad}");
  }

  let hub = EngineHub::new(S3BucketAdapter);
  assert!(hub.is_registered(EngineId::S3));
  assert_eq!(
    hub.credential_mode(EngineId::S3),
    Ok(CredentialMode::Optional)
  );
  assert_eq!(
    hub.validate_resource_name(EngineId::S3, "valid-bucket"),
    Ok(())
  );
  assert!(hub.validate_resource_name(EngineId::S3, "BAD").is_err());

  let rid = ResourceId::new(0x0102_0304_0506_0708).expect("non-zero resource id");
  let expected_key = vec![
    S3_OBJ_PREFIX,
    S3_OBJ_CLEANUP_PENDING,
    S3_CLEANUP_KIND_BUCKET,
    0x01,
    0x02,
    0x03,
    0x04,
    0x05,
    0x06,
    0x07,
    0x08,
  ];
  assert_eq!(s3_cleanup_bucket_key(rid.get()), expected_key);
  assert_eq!(
    S3BucketAdapter::retirement_key(rid),
    Some(expected_key.clone())
  );
  assert_eq!(
    <EngineLink<S3BucketAdapter, EngineEnd> as EngineChain>::retirement_key(EngineId::S3, rid),
    Ok(Some(expected_key))
  );
}

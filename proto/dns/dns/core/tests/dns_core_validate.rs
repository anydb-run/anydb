//! Pure row validation tests for `dns_zone` and `dns_record`.

use anydb_dns_core::{
  DnsRowOp, Error, MAX_RECORD_TTL, RecordRecord, ZONE_SYSTEM, ZONE_TENANT, ZoneRecord,
  validate_record_row, validate_zone_row,
};

fn tenant_zone() -> ZoneRecord {
  ZoneRecord {
    zone_id: 7,
    tenant_id: 10,
    zone_norm: String::from("example.com"),
    zone_kind: ZONE_TENANT,
    created_ms: 1,
    updated_ms: 1,
  }
}

fn record(zone_id: u64, tenant_id: u64) -> RecordRecord {
  RecordRecord {
    record_id: 9,
    tenant_id,
    zone_id,
    owner_norm: String::from("www.example.com"),
    rtype: 1,
    ttl: 60,
    rdata_wire: vec![198, 51, 100, 7],
    created_ms: 1,
    updated_ms: 1,
  }
}

fn assert_rdata(zone: &ZoneRecord, rtype: u16, valid: &[u8], invalid: &[u8]) {
  let mut ok = record(zone.zone_id, zone.tenant_id);
  ok.rtype = rtype;
  ok.rdata_wire = valid.to_vec();
  assert!(
    validate_record_row(&ok, DnsRowOp::Insert, Some(zone)).is_ok(),
    "rtype {rtype} valid rdata must be accepted"
  );
  let mut bad = ok;
  bad.rdata_wire = invalid.to_vec();
  assert!(
    matches!(
      validate_record_row(&bad, DnsRowOp::Insert, Some(zone)),
      Err(Error::InvalidArgument(_))
    ),
    "rtype {rtype} invalid rdata must be rejected"
  );
}

#[test]
fn zone_row_validates_name_kind_and_delete_guard() {
  let zone = tenant_zone();
  assert!(validate_zone_row(&zone, DnsRowOp::Insert, false).is_ok());
  assert!(validate_zone_row(&zone, DnsRowOp::Update, false).is_ok());
  assert!(validate_zone_row(&zone, DnsRowOp::Delete, false).is_ok());
  assert!(matches!(
    validate_zone_row(&zone, DnsRowOp::Delete, true),
    Err(Error::InvalidRow(_))
  ));

  for bad_name in [
    "",
    ".",
    "Example.com",
    "example.com.",
    "bad..example",
    "bad/example",
  ] {
    let mut bad = zone.clone();
    bad.zone_norm = String::from(bad_name);
    assert!(
      matches!(
        validate_zone_row(&bad, DnsRowOp::Insert, false),
        Err(Error::InvalidRow(_))
      ),
      "name {bad_name:?} must be rejected"
    );
  }

  let mut bad_kind = zone.clone();
  bad_kind.zone_kind = 9;
  assert!(matches!(
    validate_zone_row(&bad_kind, DnsRowOp::Insert, false),
    Err(Error::InvalidRow(_))
  ));

  let mut system = zone.clone();
  system.zone_kind = ZONE_SYSTEM;
  assert!(matches!(
    validate_zone_row(&system, DnsRowOp::Insert, false),
    Err(Error::PermissionDenied)
  ));
  system.tenant_id = 1;
  assert!(validate_zone_row(&system, DnsRowOp::Insert, false).is_ok());
}

#[test]
fn record_row_validates_rtype_ttl_rdata_and_zone_ownership() {
  let zone = tenant_zone();
  let row = record(zone.zone_id, zone.tenant_id);
  assert!(validate_record_row(&row, DnsRowOp::Insert, Some(&zone)).is_ok());

  let mut bad_rtype = row.clone();
  bad_rtype.rtype = 99;
  assert!(matches!(
    validate_record_row(&bad_rtype, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidArgument(_))
  ));

  let mut bad_ttl = row.clone();
  bad_ttl.ttl = MAX_RECORD_TTL.saturating_add(1);
  assert!(matches!(
    validate_record_row(&bad_ttl, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidArgument(_))
  ));

  let mut empty_rdata = row.clone();
  empty_rdata.rdata_wire.clear();
  assert!(matches!(
    validate_record_row(&empty_rdata, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidArgument(_))
  ));

  let mut oversized_rdata = row.clone();
  oversized_rdata.rdata_wire = vec![0; 65_536];
  assert!(matches!(
    validate_record_row(&oversized_rdata, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidArgument(_))
  ));

  let mut bad_a = row.clone();
  bad_a.rdata_wire = vec![198, 51, 100];
  assert!(matches!(
    validate_record_row(&bad_a, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidArgument(_))
  ));

  let mut bad_aaaa = row.clone();
  bad_aaaa.rtype = 28;
  bad_aaaa.rdata_wire = vec![0; 15];
  assert!(matches!(
    validate_record_row(&bad_aaaa, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidArgument(_))
  ));

  let mut txt = row.clone();
  txt.rtype = 16;
  txt.rdata_wire = b"\x02hi".to_vec();
  assert!(validate_record_row(&txt, DnsRowOp::Insert, Some(&zone)).is_ok());
  txt.rdata_wire = b"\x05hi".to_vec();
  assert!(matches!(
    validate_record_row(&txt, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidArgument(_))
  ));

  let mut cname = row.clone();
  cname.rtype = 5;
  cname.rdata_wire = vec![3, b'w', b'w', b'w', 0];
  assert!(validate_record_row(&cname, DnsRowOp::Insert, Some(&zone)).is_ok());
  cname.rdata_wire = vec![0xC0, 0x0C];
  assert!(matches!(
    validate_record_row(&cname, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidArgument(_))
  ));

  let mut uppercase_owner = row.clone();
  uppercase_owner.owner_norm = String::from("WWW.example.com");
  assert!(matches!(
    validate_record_row(&uppercase_owner, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidRow(_))
  ));

  let mut other_tenant = zone.clone();
  other_tenant.tenant_id = 20;
  assert!(matches!(
    validate_record_row(&row, DnsRowOp::Insert, Some(&other_tenant)),
    Err(Error::PermissionDenied)
  ));

  let mut wrong_zone_id = zone.clone();
  wrong_zone_id.zone_id = 8;
  assert!(matches!(
    validate_record_row(&row, DnsRowOp::Insert, Some(&wrong_zone_id)),
    Err(Error::InvalidRow(_))
  ));

  assert!(matches!(
    validate_record_row(&row, DnsRowOp::Insert, None),
    Err(Error::InvalidRow(_))
  ));
  assert!(validate_record_row(&row, DnsRowOp::Delete, None).is_ok());
}

#[test]
fn zone_and_owner_names_enforce_label_rules() {
  let zone = tenant_zone();
  for bad_zone in [
    "*.example.com",
    "_dmarc.example.com",
    "-bad.example.com",
    "bad-.example.com",
    "a*b.example.com",
  ] {
    let mut bad = zone.clone();
    bad.zone_norm = String::from(bad_zone);
    assert!(
      matches!(
        validate_zone_row(&bad, DnsRowOp::Insert, false),
        Err(Error::InvalidRow(_))
      ),
      "zone name {bad_zone:?} must be rejected"
    );
  }
  let mut hyphen_zone = zone.clone();
  hyphen_zone.zone_norm = String::from("my-zone.example.com");
  assert!(validate_zone_row(&hyphen_zone, DnsRowOp::Insert, false).is_ok());

  let row = record(zone.zone_id, zone.tenant_id);
  for good_owner in ["example.com", "*.example.com", "_srv._tcp.example.com"] {
    let mut ok = row.clone();
    ok.owner_norm = String::from(good_owner);
    assert!(
      validate_record_row(&ok, DnsRowOp::Insert, Some(&zone)).is_ok(),
      "owner {good_owner:?} must be accepted"
    );
  }
  for bad_owner in [
    "a*b.example.com",
    "foo.*.example.com",
    "-bad.example.com",
    "bad-.example.com",
  ] {
    let mut bad = row.clone();
    bad.owner_norm = String::from(bad_owner);
    assert!(
      matches!(
        validate_record_row(&bad, DnsRowOp::Insert, Some(&zone)),
        Err(Error::InvalidRow(_))
      ),
      "owner {bad_owner:?} must be rejected"
    );
  }
}

#[test]
fn record_owner_must_stay_inside_zone() {
  let zone = tenant_zone();
  let row = record(zone.zone_id, zone.tenant_id);
  for outside in ["other.com", "wwwexample.com", "example.com.org"] {
    let mut bad = row.clone();
    bad.owner_norm = String::from(outside);
    assert!(
      matches!(
        validate_record_row(&bad, DnsRowOp::Insert, Some(&zone)),
        Err(Error::InvalidRow(_))
      ),
      "owner {outside:?} must be rejected outside zone"
    );
  }
  let mut apex = row;
  apex.owner_norm = String::from("example.com");
  assert!(validate_record_row(&apex, DnsRowOp::Insert, Some(&zone)).is_ok());
}

#[test]
fn record_rdata_validates_supported_record_types() {
  let zone = tenant_zone();
  let mut soa_ok = vec![2, b'n', b's', 0, 5, b'a', b'd', b'm', b'i', b'n', 0];
  soa_ok.extend_from_slice(&[0u8; 20]);
  let mut soa_bad = soa_ok.clone();
  let _ = soa_bad.pop();

  assert_rdata(&zone, 2, &[3, b'n', b's', b'1', 0], &[3, b'n', b's', b'1']);
  assert_rdata(&zone, 12, &[2, b'm', b'x', 0], &[2, b'm', b'x']);
  assert_rdata(
    &zone,
    15,
    &[0, 10, 2, b'm', b'x', 0],
    &[0, 10, 2, b'm', b'x', 0, 0],
  );
  assert_rdata(&zone, 6, &soa_ok, &soa_bad);
  assert_rdata(
    &zone,
    13,
    &[2, b'x', b'8', 5, b'l', b'i', b'n', b'u', b'x'],
    &[2, b'x'],
  );
  assert_rdata(
    &zone,
    33,
    &[0, 1, 0, 2, 0, 80, 3, b's', b'r', b'v', 0],
    &[0, 1, 0, 2, 0, 80, 0xC0, 0x0C],
  );
  assert_rdata(&zone, 52, &[3, 1, 1, 0xaa, 0xbb], &[3, 1]);
  assert_rdata(
    &zone,
    257,
    &[0, 5, b'i', b's', b's', b'u', b'e'],
    &[0, 5, b'i'],
  );
  assert_rdata(
    &zone,
    257,
    &[0, 5, b'i', b's', b's', b'u', b'e'],
    &[0, 3, b'i', b's', b'-'],
  );
}

#[test]
fn wire_name_rejects_bad_utf8_nul_and_prefixes() {
  let zone = tenant_zone();
  for (rdata, needle) in [
    (vec![1, 0xFF, 0], "non-utf8"),
    (vec![1, 0, 0], "nul byte"),
    (vec![0x40, 0], "reserved"),
    (vec![0xC0, 0x0C], "compressed"),
  ] {
    let mut row = record(zone.zone_id, zone.tenant_id);
    row.rtype = 5;
    row.rdata_wire = rdata;
    let err = validate_record_row(&row, DnsRowOp::Insert, Some(&zone))
      .expect_err("wire name must be rejected");
    assert!(
      err.to_string().contains(needle),
      "expected {needle:?} in {err}"
    );
  }
}

#[test]
fn zero_ids_are_rejected() {
  let zone = tenant_zone();
  let mut bad_zone = zone.clone();
  bad_zone.zone_id = 0;
  assert!(matches!(
    validate_zone_row(&bad_zone, DnsRowOp::Insert, false),
    Err(Error::InvalidRow(_))
  ));
  bad_zone = zone.clone();
  bad_zone.tenant_id = 0;
  assert!(matches!(
    validate_zone_row(&bad_zone, DnsRowOp::Insert, false),
    Err(Error::InvalidRow(_))
  ));

  let row = record(zone.zone_id, zone.tenant_id);
  let mut bad_record = row.clone();
  bad_record.record_id = 0;
  assert!(matches!(
    validate_record_row(&bad_record, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidRow(_))
  ));
  bad_record = row.clone();
  bad_record.tenant_id = 0;
  assert!(matches!(
    validate_record_row(&bad_record, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidRow(_))
  ));
  bad_record = row;
  bad_record.zone_id = 0;
  assert!(matches!(
    validate_record_row(&bad_record, DnsRowOp::Insert, Some(&zone)),
    Err(Error::InvalidRow(_))
  ));
}

#[test]
fn system_zone_record_requires_root_tenant() {
  let row = record(7, 10);
  let mut system_zone = tenant_zone();
  system_zone.zone_kind = ZONE_SYSTEM;
  assert!(matches!(
    validate_record_row(&row, DnsRowOp::Insert, Some(&system_zone)),
    Err(Error::PermissionDenied)
  ));

  let root_row = record(7, 1);
  let mut root_zone = tenant_zone();
  root_zone.tenant_id = 1;
  root_zone.zone_kind = ZONE_SYSTEM;
  assert!(validate_record_row(&root_row, DnsRowOp::Insert, Some(&root_zone)).is_ok());
}

#[test]
fn delete_allows_dirty_history_cleanup_but_guards_active_zone() {
  let zone = tenant_zone();
  let row = record(zone.zone_id, zone.tenant_id);

  let mut dirty_zone = zone.clone();
  dirty_zone.zone_norm = String::from("Bad..Zone");
  dirty_zone.zone_kind = 9;
  assert!(validate_zone_row(&dirty_zone, DnsRowOp::Delete, false).is_ok());
  assert!(matches!(
    validate_zone_row(&dirty_zone, DnsRowOp::Delete, true),
    Err(Error::InvalidRow(_))
  ));

  let mut dirty_record = row.clone();
  dirty_record.owner_norm = String::from("BAD..OWNER");
  dirty_record.rtype = 99;
  dirty_record.ttl = MAX_RECORD_TTL.saturating_add(1);
  dirty_record.rdata_wire.clear();
  assert!(validate_record_row(&dirty_record, DnsRowOp::Delete, Some(&zone)).is_ok());
  assert!(validate_record_row(&dirty_record, DnsRowOp::Delete, None).is_ok());

  let mut other_zone = zone.clone();
  other_zone.tenant_id = 20;
  assert!(matches!(
    validate_record_row(&row, DnsRowOp::Delete, Some(&other_zone)),
    Err(Error::PermissionDenied)
  ));

  let mut system_zone = zone;
  system_zone.zone_kind = ZONE_SYSTEM;
  assert!(matches!(
    validate_record_row(&row, DnsRowOp::Delete, Some(&system_zone)),
    Err(Error::PermissionDenied)
  ));
}

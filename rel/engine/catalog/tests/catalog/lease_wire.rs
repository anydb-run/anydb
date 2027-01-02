//! Fixed big-endian lease, object-header and schema-version wire bytes.

use anydb_base::{LeaseOwnerId, NodeId};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLock, CancelAuth, CancelReason, CancelSignal, DdlLease, GcLease,
  LeaseOwnerKind, NodeLease, ObjHeader, SchemaVer, SubLease,
};

const OWNER: LeaseOwnerId = LeaseOwnerId::new([7; 16]);

fn join(part_li: &[&[u8]]) -> Vec<u8> {
  part_li.concat()
}

#[test]
fn gc_lease_matches_the_big_endian_row_layout() {
  let lease = GcLease {
    owner_id: OWNER,
    lease_epoch: 0x0102_0304,
    expire_ts_ms: 0x0102_0304_0506_0708,
  };
  let want = join(&[
    OWNER.as_bytes(),
    &0x0102_0304_u64.to_be_bytes(),
    &0x0102_0304_0506_0708_u64.to_be_bytes(),
  ]);
  assert_eq!(lease.encode().as_slice(), want.as_slice());
  assert_eq!(GcLease::decode(&want).expect("gc lease"), lease);
}

#[test]
fn node_lease_matches_the_big_endian_row_layout() {
  let lease = NodeLease {
    node_id: NodeId::new(9).expect("node id"),
    owner_id: OWNER,
    expire_ts_ms: 0x11,
    applied_control_ts: 0x22,
    oldest_active_start_ts: 0x33,
  };
  let want = join(&[
    &9_u64.to_be_bytes(),
    OWNER.as_bytes(),
    &0x11_u64.to_be_bytes(),
    &0x22_u64.to_be_bytes(),
    &0x33_u64.to_be_bytes(),
  ]);
  assert_eq!(lease.encode().as_slice(), want.as_slice());
  assert_eq!(NodeLease::decode(&want).expect("node lease"), lease);
}

#[test]
fn ddl_lease_matches_the_big_endian_row_layout() {
  let lease = DdlLease {
    owner_id: OWNER,
    lease_epoch: 0x44,
    expire_ts_ms: 0x55,
    job_id: 0x66,
  };
  let want = join(&[
    OWNER.as_bytes(),
    &0x44_u64.to_be_bytes(),
    &0x55_u64.to_be_bytes(),
    &0x66_u64.to_be_bytes(),
  ]);
  assert_eq!(lease.encode().as_slice(), want.as_slice());
  assert_eq!(DdlLease::decode(&want).expect("ddl lease"), lease);
}

#[test]
fn advisory_lock_matches_the_big_endian_row_layout() {
  let lease = AdvisoryLock {
    owner_id: OWNER,
    owner_kind: LeaseOwnerKind::Node,
    expire_ts_ms: 0x77,
    kind: AdvisoryKind::Pair,
    lock_id: 0x88,
  };
  let want = join(&[
    OWNER.as_bytes(),
    &0x77_u64.to_be_bytes(),
    &0x88_u64.to_be_bytes(),
    &[AdvisoryKind::Pair.as_u8(), LeaseOwnerKind::Node.as_u8()],
  ]);
  assert_eq!(lease.encode().as_slice(), want.as_slice());
  assert_eq!(AdvisoryLock::decode(&want).expect("advisory lock"), lease);
}

#[test]
fn sub_lease_matches_the_big_endian_row_layout() {
  let lease = SubLease {
    owner_id: OWNER,
    expire_ts_ms: 0x99,
    slot_id: 0xaa,
  };
  let want = join(&[
    OWNER.as_bytes(),
    &0x99_u64.to_be_bytes(),
    &0xaa_u64.to_be_bytes(),
  ]);
  assert_eq!(lease.encode().as_slice(), want.as_slice());
  assert_eq!(SubLease::decode(&want).expect("sub lease"), lease);
}

#[test]
fn cancel_signal_matches_the_big_endian_row_layout() {
  let lease = CancelSignal {
    origin_id: OWNER,
    expire_ts_ms: 0xbb,
    pid: 0x0102_0304,
    reason: CancelReason::Terminate,
    auth: CancelAuth::wire_secret(b"abcd").expect("wire secret"),
  };
  let mut secret = [0_u8; 32];
  secret[..4].copy_from_slice(b"abcd");
  let want = join(&[
    OWNER.as_bytes(),
    &0xbb_u64.to_be_bytes(),
    &0x0102_0304_u32.to_be_bytes(),
    &[CancelReason::Terminate as u8, 1, 4],
    &secret,
  ]);
  assert_eq!(lease.encode().as_slice(), want.as_slice());
  assert_eq!(CancelSignal::decode(&want).expect("cancel signal"), lease);
}

#[test]
fn object_header_and_schema_version_match_wire_layout() {
  let mut header = ObjHeader::new(0x0102, 0x0304);
  header.payload_len = 128;
  header.payload_crc = 0x1122_3344;
  let encoded = header.encode();
  assert_eq!(ObjHeader::decode(&encoded).expect("object header"), header);

  let mut bad_crc = encoded;
  bad_crc[23] ^= 0x01;
  assert!(ObjHeader::decode(&bad_crc).is_err());

  let ver = SchemaVer {
    version: 0x0506,
    updated_ts_ms: 0x0708,
  };
  let want = join(&[&0x0506_u64.to_be_bytes(), &0x0708_u64.to_be_bytes()]);
  assert_eq!(ver.encode().as_slice(), want.as_slice());
  assert_eq!(SchemaVer::decode(&want).expect("schema version"), ver);
}

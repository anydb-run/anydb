//! Wire error codec coverage across every `KvRpcErr` variant.

use anydb_kv_rpc::{
  ERR_CDC_CURSOR_EXPIRED, ERR_NOT_HELD, ERR_NOT_OWNER, ERR_STALE_EPOCH, KvRpcErr, decode_err,
  encode_err,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};

const CORRUPT_MSG: &str = "corrupt kv rpc error payload";
const BAD_STATIC_PAYLOAD_LI: [&str; 5] = ["1:2:1:3", "deadbeef", "zz", "0", ""];

fn assert_corrupt(code: u16, msg: &str) {
  assert_eq!(
    decode_err(code, msg),
    KvRpcErr::Internal(Box::from(CORRUPT_MSG)),
    "payload {msg:?} must be rejected as corrupt"
  );
}

fn assert_structured_corrupt(code: u16, msg: &str) {
  // Structured wire payloads are icode+hex, so both a cut tail and an extra byte stay corrupt.
  assert_corrupt(code, &msg[..msg.len() - 2]);
  assert_corrupt(code, &format!("{msg}00"));
  for bad_msg in BAD_STATIC_PAYLOAD_LI {
    assert_corrupt(code, bad_msg);
  }
}

#[test]
fn rv15_proto_err_icode_roundtrip_and_corrupt_rejection() {
  // Every `KvRpcErr` variant, with both `StaleEpoch` hint shapes.
  let cases = [
    KvRpcErr::StaleEpoch {
      shard: ShardId(42),
      expected: Epoch(99),
      hint_owner: Some(NodeId(7)),
    },
    KvRpcErr::StaleEpoch {
      shard: ShardId(42),
      expected: Epoch(99),
      hint_owner: None,
    },
    KvRpcErr::NotHeld(ShardId(1234)),
    KvRpcErr::KeyLocked,
    KvRpcErr::Conflict,
    KvRpcErr::AlreadyExists,
    KvRpcErr::KeyNotFound,
    KvRpcErr::VersionMismatch,
    KvRpcErr::Timeout,
    KvRpcErr::InvalidRange,
    KvRpcErr::KeyTooLarge,
    KvRpcErr::NotOwner {
      expected: NodeId(3),
      actual: NodeId(9),
    },
    KvRpcErr::CdcCursorExpired {
      shard: ShardId(5),
      cursor_ms: 1_000_000,
      cursor_log: 17,
      cursor_seq: 33,
    },
    KvRpcErr::SnapshotTooOld,
    KvRpcErr::Undetermined,
    KvRpcErr::Unavailable(Box::from("quorum offline")),
    KvRpcErr::Internal(Box::from("io broken")),
  ];

  for err in cases {
    let (code, msg) = encode_err(&err);
    assert_eq!(decode_err(code, &msg), err, "roundtrip failed for {err:?}");
    let expected_code = match &err {
      KvRpcErr::StaleEpoch { .. } => ERR_STALE_EPOCH,
      KvRpcErr::NotHeld(_) => ERR_NOT_HELD,
      KvRpcErr::NotOwner { .. } => ERR_NOT_OWNER,
      KvRpcErr::CdcCursorExpired { .. } => ERR_CDC_CURSOR_EXPIRED,
      // Static and opaque variants carry free-form text payloads.
      _ => continue,
    };
    assert_eq!(code, expected_code, "wrong status code for {err:?}");
    assert!(
      !msg.contains(':'),
      "structured KvRpcErr must use colon-free icode+hex wire encoding: {msg}"
    );
    assert_eq!(
      decode_err(code, &msg.to_ascii_uppercase()),
      err,
      "hex wire payload must decode case-insensitively"
    );
    assert_structured_corrupt(code, &msg);
  }
}

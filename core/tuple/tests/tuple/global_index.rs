//! Global partition index value frame layout and validation.

use anydb_tuple::{
  GLOBAL_INDEX_VALUE_FRAME_LEN, GLOBAL_INDEX_VALUE_VERSION, GlobalIndexValueError,
  GlobalIndexValueResult, PARTITION_ID_FLAG, decode_global_index_value, encode_global_index_value,
  encode_i64, encode_partition_id, is_global_index_value, rebind_global_index_value,
};

#[test]
fn partition_frame_layout_round_trips() -> GlobalIndexValueResult<()> {
  assert_eq!(GLOBAL_INDEX_VALUE_FRAME_LEN, 10);
  for id in [i64::MIN, -42, -1, 0, 1, 1102, i64::MAX] {
    let frame = encode_partition_id(id);
    assert_eq!(frame.len(), GLOBAL_INDEX_VALUE_FRAME_LEN);
    assert_eq!(
      &frame[..2],
      &[GLOBAL_INDEX_VALUE_VERSION, PARTITION_ID_FLAG]
    );
    assert_eq!(&frame[2..], &encode_i64(id));
    assert!(is_global_index_value(&frame));

    let decoded = decode_global_index_value(&frame)?;
    assert_eq!(decoded.part_phys_table_id, id);
    assert!(decoded.payload.is_empty());
  }

  let zero = encode_partition_id(0);
  assert_eq!(zero, [1, 126, 0x80, 0, 0, 0, 0, 0, 0, 0]);
  let positive = encode_partition_id(1102);
  assert_eq!(positive, [1, 126, 0x80, 0, 0, 0, 0, 0, 0x04, 0x4E]);
  Ok(())
}

#[test]
fn payload_round_trips_and_rebinds_behind_the_frame() -> GlobalIndexValueResult<()> {
  let payload = [0x02, 0x08, 0, 0, 0, 0, 0, 0, 0, 7, 0xFF];
  let encoded = encode_global_index_value(4096, &payload);
  assert!(is_global_index_value(&encoded));
  assert_eq!(encoded.len(), GLOBAL_INDEX_VALUE_FRAME_LEN + payload.len());
  assert_eq!(
    encoded,
    [encode_partition_id(4096).as_slice(), payload.as_slice()].concat()
  );

  let decoded = decode_global_index_value(&encoded)?;
  assert_eq!(decoded.part_phys_table_id, 4096);
  assert_eq!(decoded.payload, payload);

  let rebound = rebind_global_index_value(&encoded, -1)?;
  let frame = decode_global_index_value(&rebound)?;
  assert_eq!(frame.part_phys_table_id, -1);
  assert_eq!(frame.payload, payload);
  assert_eq!(
    rebound,
    [encode_partition_id(-1).as_slice(), payload.as_slice()].concat()
  );
  Ok(())
}

#[test]
fn malformed_frame_is_rejected() {
  let assert_error = |value: &[u8], expected: GlobalIndexValueError| {
    let error = decode_global_index_value(value).expect_err("malformed frame must fail");
    assert_eq!(error, expected);
  };

  assert_error(&[], GlobalIndexValueError::Empty);
  assert_error(&[GLOBAL_INDEX_VALUE_VERSION], GlobalIndexValueError::Flag);
  assert_error(
    &[GLOBAL_INDEX_VALUE_VERSION, PARTITION_ID_FLAG - 1],
    GlobalIndexValueError::Flag,
  );
  assert_error(
    &[GLOBAL_INDEX_VALUE_VERSION + 1, PARTITION_ID_FLAG],
    GlobalIndexValueError::Version,
  );

  let valid = encode_partition_id(7);
  for len in 2..GLOBAL_INDEX_VALUE_FRAME_LEN {
    let truncated = &valid[..len];
    assert!(!is_global_index_value(truncated));
    assert_error(truncated, GlobalIndexValueError::TruncatedId);
  }
  assert_eq!(
    rebind_global_index_value(&valid[..4], 9),
    Err(GlobalIndexValueError::TruncatedId)
  );

  let bare_handle = encode_i64(7);
  assert!(!is_global_index_value(&bare_handle));
  assert_eq!(
    decode_global_index_value(&bare_handle),
    Err(GlobalIndexValueError::Version)
  );
}

//! Regression tests for `r14k6` (common-handle minimum length and borrowed
//! decoding) and `r14k11` (strong key/value datum domain checks).

use std::{borrow::Cow, error};

use anydb_base::{ColId, Datum, HandleKind, IndexId, OrgId, OwnedDatum, TimeoutBudget};
use anydb_index::{
  Error, Handle, IndexEntry, IndexSpec, KvMutation, LOCAL_INCLUDE_TAG, Row, ScalarValue,
  decode_unique_value, encode_unique_value, write_reorg_batch,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_tuple::{
  BYTEA_TAG, CLUSTERED_VALUE_HEAD, KeyDatum, MIN_COMMON_HANDLE_LEN, VectorFloat32Ref, encode_key,
  encode_value, push_record_prefix,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn make_spec(unique: bool, handle_kind: HandleKind, include: Vec<ColId>) -> IndexSpec {
  IndexSpec::new(
    OrgId::new(1),
    4096,
    IndexId::new(19),
    vec![ColId::new(1), ColId::new(2)],
  )
  .with_unique(unique)
  .with_handle_kind(handle_kind)
  .with_include(include)
}

fn enc_key(datum: KeyDatum<'_>) -> Result<Vec<u8>, anydb_tuple::Error> {
  let mut out = Vec::new();
  encode_key(&datum, &mut out)?;
  Ok(out)
}

fn enc_val(datum: KeyDatum<'_>) -> Result<Vec<u8>, anydb_tuple::Error> {
  let mut out = Vec::new();
  encode_value(&datum, &mut out)?;
  Ok(out)
}

fn sample_row() -> Row {
  Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(10))
    .with_field(ColId::new(2), OwnedDatum::Int8(20))
    .with_field(ColId::new(3), OwnedDatum::Text("alpha".into()))
    .with_field(ColId::new(4), OwnedDatum::Int8(99))
}

/// Round-trips one common handle through the strict and covered unique specs.
fn check_unique_common_roundtrip(
  plain: &IndexSpec,
  covered: &IndexSpec,
  row: &Row,
  handle: &Handle,
) -> TestResult {
  let plain_entry = plain.entry(row, handle)?.ok_or("missing strict entry")?;
  let unique_value = encode_unique_value(handle)?;
  assert_eq!(plain_entry.value, unique_value);
  assert!(plain.value_is_strict_unique(&plain_entry.value)?);
  assert_eq!(
    decode_unique_value(&plain_entry.value, HandleKind::CommonHandle)?,
    *handle
  );
  let decoded = plain.decode(&plain_entry)?;
  assert_eq!(decoded.handle, *handle);
  assert_eq!(
    decoded.key_li,
    vec![ScalarValue::Int(10), ScalarValue::Int(20)]
  );
  assert!(decoded.include_li.is_empty());

  let mut key_out = Vec::new();
  let mut include_out = Vec::new();
  plain.decode_covering_bytes_into(
    &plain_entry.key,
    &plain_entry.value,
    (&[0, 1], &[]),
    &mut key_out,
    &mut include_out,
  )?;
  assert_eq!(key_out, vec![ScalarValue::Int(10), ScalarValue::Int(20)]);
  assert!(include_out.is_empty());

  let covered_entry = covered.entry(row, handle)?.ok_or("missing covered entry")?;
  assert!(covered.value_is_strict_unique(&covered_entry.value)?);
  let decoded = covered.decode(&covered_entry)?;
  assert_eq!(decoded.handle, *handle);
  assert_eq!(
    decoded.key_li,
    vec![ScalarValue::Int(10), ScalarValue::Int(20)]
  );
  assert_eq!(
    decoded.include_li,
    vec![ScalarValue::Raw(b"alpha".to_vec()), ScalarValue::Int(99)]
  );
  covered.decode_covering_bytes_into(
    &covered_entry.key,
    &covered_entry.value,
    (&[0, 1], &[0, 1]),
    &mut key_out,
    &mut include_out,
  )?;
  assert_eq!(key_out, vec![ScalarValue::Int(10), ScalarValue::Int(20)]);
  assert_eq!(
    include_out,
    vec![ScalarValue::Raw(b"alpha".to_vec()), ScalarValue::Int(99)]
  );
  Ok(())
}

/// Asserts one malformed unique value is rejected by every decode path.
fn assert_bad_frame_rejected(plain: &IndexSpec, covered: &IndexSpec, key: &[u8], value: &[u8]) {
  let mut key_out = Vec::new();
  let mut include_out = Vec::new();
  let case_li: [(&IndexSpec, &[usize]); 2] = [(plain, &[]), (covered, &[0])];
  for (spec, include_pos_li) in case_li {
    let entry = IndexEntry {
      key: key.to_vec(),
      value: value.to_vec(),
    };
    assert!(
      matches!(
        spec.decode(&entry),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "decode accepted value {value:02x?}"
    );
    assert!(
      matches!(
        spec.value_is_strict_unique(&entry.value),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "unique probe accepted value {value:02x?}"
    );
    assert!(
      matches!(
        spec.decode_covering_bytes_into(
          &entry.key,
          &entry.value,
          (&[0], include_pos_li),
          &mut key_out,
          &mut include_out
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering decode accepted value {value:02x?}"
    );
  }
}

/// Writes one primary-table row record with an `IfAbsent` precondition.
async fn insert_row_record<B: KvStore>(
  kv: &B,
  table_id: i64,
  handle: &Handle,
  payload: &[u8],
) -> Result<(), Error> {
  let mut key: Vec<u8> = Vec::new();
  push_record_prefix(&mut key, table_id);
  key.extend_from_slice(&handle.encode_handle());
  let fence = kv.shard_fence(&key)?;
  kv.write_batch(
    &[fence],
    &[WriteItem {
      key,
      op: WriteOp::Put(payload.to_vec()),
      cond: WriteCond::IfAbsent,
    }],
    None,
  )
  .await?;
  Ok(())
}

/// Reads one primary-table row record addressed by its handle.
async fn read_row_record<B: KvStore>(
  kv: &B,
  table_id: i64,
  handle: &Handle,
) -> Result<Vec<u8>, Error> {
  let mut key: Vec<u8> = Vec::new();
  push_record_prefix(&mut key, table_id);
  key.extend_from_slice(&handle.encode_handle());
  kv.get(&key, None, None)
    .await?
    .ok_or(Error::CorruptEntry("missing primary row record"))
}

/// Resolves one unique key equality probe into the handle stored in its value.
async fn lookup_unique_handle<B: KvStore>(
  kv: &B,
  spec: &IndexSpec,
  probe: &[Datum<'_>],
) -> Result<Handle, Error> {
  let prefix = spec
    .equality_prefix(probe)?
    .ok_or(Error::CorruptEntry("missing equality prefix"))?;
  let value = kv
    .get(&prefix, None, None)
    .await?
    .ok_or(Error::CorruptEntry("missing unique entry"))?;
  decode_unique_value(&value, HandleKind::CommonHandle)
}

#[test]
fn r14k6_short_common_handles_roundtrip_across_all_paths() -> TestResult {
  let plain = make_spec(true, HandleKind::CommonHandle, Vec::new());
  let covered = make_spec(
    true,
    HandleKind::CommonHandle,
    vec![ColId::new(3), ColId::new(4)],
  );
  let row = sample_row();
  let min_raw = vec![0x41_u8];
  assert_eq!(min_raw.len(), MIN_COMMON_HANDLE_LEN);

  // The empty string keeps its three-byte datum, so the unique value is nine
  // bytes and still decodes back to the same handle.
  let empty_raw = enc_key(KeyDatum::Bytea(Cow::Borrowed(&[])))?;
  assert_eq!(empty_raw, vec![BYTEA_TAG, 0x00, 0x00]);
  let empty_handle = Handle::Common(empty_raw);
  let empty_entry = plain
    .entry(&row, &empty_handle)?
    .ok_or("missing empty entry")?;
  assert_eq!(empty_entry.value.len(), 9);
  assert_eq!(
    empty_entry.value.get(..CLUSTERED_VALUE_HEAD.len()),
    Some(CLUSTERED_VALUE_HEAD.as_slice())
  );
  check_unique_common_roundtrip(&plain, &covered, &row, &empty_handle)?;

  // One byte, zero-byte content, the eight-byte head-colliding boundary and a
  // composite handle with an empty string plus an integer all round-trip.
  let mut composite_raw: Vec<u8> = Vec::new();
  encode_key(&KeyDatum::Bytea(Cow::Borrowed(&[])), &mut composite_raw)?;
  encode_key(&KeyDatum::Int(7), &mut composite_raw)?;
  encode_key(
    &KeyDatum::Bytea(Cow::Borrowed(b"tenant")),
    &mut composite_raw,
  )?;
  let handle_li = [
    Handle::Common(min_raw),
    Handle::Common(vec![0x00]),
    Handle::Common(vec![0x00, 0x00, 0x00]),
    Handle::Common(vec![0x00, 0x7d, 0x01, 0x7f, 0x11, 0x22, 0x33, 0x44]),
    Handle::Common(vec![0x11, 0x22, 0x33, 0x44]),
    Handle::Common(composite_raw),
  ];
  for handle in &handle_li {
    check_unique_common_roundtrip(&plain, &covered, &row, handle)?;
  }
  Ok(())
}

#[test]
fn r14k6_zero_handle_and_bad_frames_rejected_across_all_paths() -> TestResult {
  let plain = make_spec(true, HandleKind::CommonHandle, Vec::new());
  let covered = make_spec(
    true,
    HandleKind::CommonHandle,
    vec![ColId::new(3), ColId::new(4)],
  );
  let row = sample_row();
  let empty_handle = Handle::Common(enc_key(KeyDatum::Bytea(Cow::Borrowed(&[])))?);
  let valid_entry = plain.entry(&row, &empty_handle)?.ok_or("missing entry")?;
  assert_eq!(valid_entry.value.len(), 9);
  let key = valid_entry.key.clone();

  // A zero-byte handle is rejected by both spec encoders.
  for spec in [&plain, &covered] {
    assert!(matches!(
      spec.entry(&row, &Handle::Common(Vec::new())),
      Err(Error::CorruptEntry(_) | Error::Tuple(_))
    ));
  }
  // Declared lengths below the one-byte minimum fail on all three paths.
  for len in 0..MIN_COMMON_HANDLE_LEN {
    let mut forged = CLUSTERED_VALUE_HEAD.to_vec();
    forged.extend_from_slice(&(len as u16).to_be_bytes());
    assert_bad_frame_rejected(&plain, &covered, &key, &forged);
  }

  // Legacy integer payloads never pass for a clustered value.
  for legacy in [
    vec![0x80_u8, 0, 0, 0, 0, 0, 0, 1],
    vec![0x80, 0, 0, 0, 0, 0, 0, 1, 0x01],
  ] {
    assert_bad_frame_rejected(&plain, &covered, &key, &legacy);
  }
  // A nine-byte payload opening with the clustered head fails unless its
  // declared body width equals the three trailing bytes.
  for declared in [0_u16, 1, 2, 4] {
    let mut forged = CLUSTERED_VALUE_HEAD.to_vec();
    forged.extend_from_slice(&declared.to_be_bytes());
    forged.extend_from_slice(&[0xAA, 0xBB, 0xCC]);
    assert_eq!(forged.len(), 9);
    assert_bad_frame_rejected(&plain, &covered, &key, &forged);
  }

  // Truncated frames and frames with trailing bytes fail on all three paths.
  let mut trailing = valid_entry.value.clone();
  trailing.push(0x00);
  for bad in [
    valid_entry.value[..CLUSTERED_VALUE_HEAD.len()].to_vec(),
    valid_entry.value[..valid_entry.value.len() - 1].to_vec(),
    trailing,
  ] {
    assert_bad_frame_rejected(&plain, &covered, &key, &bad);
  }
  Ok(())
}

#[test]
fn r14k6_duplicate_unique_value_between_short_handles_asserts_if_absent() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = make_spec(true, HandleKind::CommonHandle, Vec::new());
    let table_id = spec.phys_table_id();
    let first_row = sample_row();
    let second_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(10))
      .with_field(ColId::new(2), OwnedDatum::Int8(20))
      .with_field(ColId::new(3), OwnedDatum::Text("beta".into()))
      .with_field(ColId::new(4), OwnedDatum::Int8(100));
    let empty_handle = Handle::Common(enc_key(KeyDatum::Bytea(Cow::Borrowed(&[])))?);
    let single_handle = Handle::Common(vec![0x41]);

    // Insert the empty string primary key row and its unique index entry.
    insert_row_record(&kv, table_id, &empty_handle, b"empty-row").await?;
    let first_entry = spec
      .entry(&first_row, &empty_handle)?
      .ok_or(Error::CorruptEntry("missing first entry"))?;
    assert_eq!(first_entry.value.len(), 9);
    write_reorg_batch(
      &kv,
      &[KvMutation::put(first_entry.key.clone(), first_entry.value)],
      &spec,
      TimeoutBudget::empty(),
    )
    .await?;

    // A different short primary key writing the same unique value is refused.
    insert_row_record(&kv, table_id, &single_handle, b"single-row").await?;
    let second_entry = spec
      .entry(&second_row, &single_handle)?
      .ok_or(Error::CorruptEntry("missing second entry"))?;
    assert_eq!(second_entry.key, first_entry.key);
    let err = write_reorg_batch(
      &kv,
      &[KvMutation::put(second_entry.key, second_entry.value)],
      &spec,
      TimeoutBudget::empty(),
    )
    .await
    .err()
    .ok_or(Error::CorruptEntry("duplicate unique key was accepted"))?;
    assert!(matches!(err, Error::Kv(_)), "unexpected failure: {err}");
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn r14k6_short_handle_unique_lookup_roundtrips_after_cluster_reopen() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = make_spec(true, HandleKind::CommonHandle, Vec::new());
    let table_id = spec.phys_table_id();

    // Round one inserts one single-byte primary key row and its unique entry.
    let single_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(10))
      .with_field(ColId::new(2), OwnedDatum::Int8(20));
    let single_handle = Handle::Common(vec![0x41]);
    insert_row_record(&kv, table_id, &single_handle, b"single-row").await?;
    let single_entry = spec
      .entry(&single_row, &single_handle)?
      .ok_or(Error::CorruptEntry("missing single entry"))?;
    write_reorg_batch(
      &kv,
      &[KvMutation::put(single_entry.key, single_entry.value)],
      &spec,
      TimeoutBudget::empty(),
    )
    .await?;
    let looked_up = lookup_unique_handle(&kv, &spec, &[Datum::Int8(10), Datum::Int8(20)]).await?;
    assert_eq!(looked_up, single_handle);
    assert_eq!(
      read_row_record(&kv, table_id, &looked_up).await?.as_slice(),
      b"single-row"
    );

    // Round two keeps the same index definition and inserts the empty string
    // primary key whose handle stays three bytes.
    let empty_row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(30))
      .with_field(ColId::new(2), OwnedDatum::Int8(40));
    let empty_raw = enc_key(KeyDatum::Bytea(Cow::Borrowed(&[])))?;
    assert_eq!(empty_raw, vec![BYTEA_TAG, 0x00, 0x00]);
    let empty_handle = Handle::Common(empty_raw);
    insert_row_record(&kv, table_id, &empty_handle, b"empty-row").await?;
    let empty_entry = spec
      .entry(&empty_row, &empty_handle)?
      .ok_or(Error::CorruptEntry("missing empty entry"))?;
    assert_eq!(empty_entry.value.len(), 9);
    write_reorg_batch(
      &kv,
      &[KvMutation::put(empty_entry.key, empty_entry.value)],
      &spec,
      TimeoutBudget::empty(),
    )
    .await?;
    let looked_up = lookup_unique_handle(&kv, &spec, &[Datum::Int8(30), Datum::Int8(40)]).await?;
    assert_eq!(looked_up, empty_handle);
    assert_eq!(
      read_row_record(&kv, table_id, &looked_up).await?.as_slice(),
      b"empty-row"
    );

    // Close every handle, reopen the same physical store and verify both rows
    // twice through unique probe, value decode and primary row lookup.
    let store = cluster.store();
    drop(kv);
    drop(cluster);
    for _ in 0..2 {
      let reopened = MockKvCluster::with_store(store.clone());
      let reopened_kv = reopened.scoped_by_name("anydb")?;
      let expected_li = [
        (
          [Datum::Int8(10), Datum::Int8(20)],
          Handle::Common(vec![0x41]),
          &b"single-row"[..],
        ),
        (
          [Datum::Int8(30), Datum::Int8(40)],
          Handle::Common(vec![BYTEA_TAG, 0x00, 0x00]),
          &b"empty-row"[..],
        ),
      ];
      for (probe, expected_handle, expected_payload) in expected_li {
        let handle = lookup_unique_handle(&reopened_kv, &spec, &probe).await?;
        assert_eq!(handle, expected_handle);
        assert_eq!(
          read_row_record(&reopened_kv, table_id, &handle)
            .await?
            .as_slice(),
          expected_payload
        );
      }
    }
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn r14k11_key_position_rejects_value_tags_and_sentinels() -> TestResult {
  let spec = make_spec(false, HandleKind::IntHandle, Vec::new());
  let prefix = spec.prefix()?;
  let col1 = enc_key(KeyDatum::Int(20))?;
  let handle = Handle::Int(5);
  let mut tail = Vec::new();
  handle.write_index_tail(&mut tail);
  let vector = VectorFloat32Ref::from_f32(&[1.0, 2.0])?;
  let bad_key_li = [
    enc_val(KeyDatum::Int(10))?,
    enc_val(KeyDatum::Uint(10))?,
    enc_val(KeyDatum::Bytea(Cow::Borrowed(b"ab")))?,
    enc_val(KeyDatum::Vector(vector.into()))?,
    vec![0xFA],
    vec![BYTEA_TAG],
  ];
  let mut k = Vec::new();
  let mut v = Vec::new();
  for bad_col in bad_key_li {
    let mut key = prefix.clone();
    key.extend_from_slice(&bad_col);
    key.extend_from_slice(&col1);
    key.extend_from_slice(&tail);
    let entry = IndexEntry {
      key,
      value: vec![0x01],
    };
    assert!(
      matches!(
        spec.decode(&entry),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "decode accepted {bad_col:?}"
    );
    // Rejected both when decoded (pos 0) and when skipped (only pos 1 needed).
    assert!(
      matches!(
        spec.decode_covering_bytes_into(&entry.key, &entry.value, (&[0], &[]), &mut k, &mut v),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering decode accepted {bad_col:?}"
    );
    assert!(
      matches!(
        spec.decode_covering_bytes_into(&entry.key, &entry.value, (&[1], &[]), &mut k, &mut v),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering skip accepted {bad_col:?}"
    );
  }
  // A lone `BYTEA_TAG` as the entire key body is rejected too.
  let mut min_key = prefix;
  min_key.push(BYTEA_TAG);
  let min_entry = IndexEntry {
    key: min_key,
    value: vec![0x01],
  };
  assert!(matches!(
    spec.decode(&min_entry),
    Err(Error::CorruptEntry(_) | Error::Tuple(_))
  ));
  assert!(matches!(
    spec.decode_covering_bytes_into(
      &min_entry.key,
      &min_entry.value,
      (&[0], &[]),
      &mut k,
      &mut v
    ),
    Err(Error::CorruptEntry(_) | Error::Tuple(_))
  ));
  Ok(())
}

#[test]
fn r14k11_value_position_rejects_key_tags_and_sentinels() -> TestResult {
  let plain_spec = make_spec(
    false,
    HandleKind::IntHandle,
    vec![ColId::new(3), ColId::new(4)],
  );
  let unique_spec = make_spec(
    true,
    HandleKind::IntHandle,
    vec![ColId::new(3), ColId::new(4)],
  );
  let row = sample_row();
  let plain_entry = plain_spec
    .entry(&row, &Handle::Int(5))?
    .ok_or("missing plain entry")?;
  let inc1 = enc_val(KeyDatum::Int(99))?;
  let vector = VectorFloat32Ref::from_f32(&[1.0, 2.0])?;
  let bad_val_li = [
    enc_key(KeyDatum::Int(10))?,
    enc_key(KeyDatum::Uint(10))?,
    enc_key(KeyDatum::Bytea(Cow::Borrowed(b"ab")))?,
    enc_key(KeyDatum::Vector(vector.into()))?,
    vec![0xFA],
    vec![BYTEA_TAG],
  ];
  let mut k = Vec::new();
  let mut v = Vec::new();
  for bad_col in bad_val_li {
    let mut plain_val = vec![LOCAL_INCLUDE_TAG];
    plain_val.extend_from_slice(&bad_col);
    plain_val.extend_from_slice(&inc1);
    let bad_entry = IndexEntry {
      key: plain_entry.key.clone(),
      value: plain_val,
    };
    assert!(
      matches!(
        plain_spec.decode(&bad_entry),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "decode accepted {bad_col:?}"
    );
    // Rejected both when decoded (pos 0) and when skipped (only pos 1 needed).
    assert!(
      matches!(
        plain_spec.decode_covering_bytes_into(
          &bad_entry.key,
          &bad_entry.value,
          (&[0], &[0]),
          &mut k,
          &mut v
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering decode accepted {bad_col:?}"
    );
    assert!(
      matches!(
        plain_spec.decode_covering_bytes_into(
          &bad_entry.key,
          &bad_entry.value,
          (&[0], &[1]),
          &mut k,
          &mut v
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering skip accepted {bad_col:?}"
    );

    let mut unique_val = vec![0x04];
    unique_val.extend_from_slice(&5_i64.to_be_bytes());
    unique_val.extend_from_slice(&bad_col);
    unique_val.extend_from_slice(&inc1);
    assert!(
      matches!(
        unique_spec.value_is_strict_unique(&unique_val),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "unique probe accepted {bad_col:?}"
    );
  }
  Ok(())
}

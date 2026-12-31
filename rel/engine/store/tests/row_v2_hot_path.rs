//! Whole-frame CRC32, non-finite float bit coverage and single-pass projections.

use std::error;

use anydb_base::{
  ColId, DatabaseId, Datum, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, SqlInterval, TableId,
  TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{
  DecodedCell, RowDecodeCtx, SqlTxn, SqlTxnCfg, TableStore, decode_canonical_row, decode_row,
  decode_row_projected, decode_row_sparse, decode_v2_col_borrowed, encode_canonical_row,
  encode_row, encode_row_xmin, encode_row_xmin_with_cap, parse_prepared_row,
};
use anydb_tuple::{
  Error as TupleError, RowFieldLen, RowKeyAad, RowV2, decode_v2_i64, encode_row_layout_reserved,
  encode_row_layout_xmin_reserved, row_header_len,
};
use hio::MockRuntime;
use hipstr::LocalHipByt;
use ipnet::IpNet;
use jiff::Timestamp;

type TestResult = Result<(), Box<dyn error::Error>>;

fn test_aad() -> RowKeyAad<'static> {
  RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x00\x00\x00\x00\x00\x00\x10\x00r\x01",
  )
}

fn decode_ctx(meta: &TableMeta) -> RowDecodeCtx<'_> {
  RowDecodeCtx {
    meta,
    col_slot_by_id: &[],
    row_schema: None,
  }
}

fn crc32c_update(mut crc: u32, data: &[u8]) -> u32 {
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      crc = if crc & 1 != 0 {
        (crc >> 1) ^ 0x82F6_3B78
      } else {
        crc >> 1
      };
    }
  }
  crc
}

fn frame_crc32(frame: &[u8], aad: RowKeyAad<'_>) -> u32 {
  let crc_pos = frame.len() - 12;
  let mut crc = !0_u32;
  crc = crc32c_update(crc, &frame[..crc_pos]);
  crc = crc32c_update(crc, &frame[crc_pos + 4..]);
  crc = crc32c_update(crc, &aad.keyspace_id.prefix_bytes());
  crc = crc32c_update(crc, aad.row_key);
  crc = crc32c_update(crc, &(aad.row_key.len() as u32).to_le_bytes());
  !crc
}

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "hot".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "note", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(5)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
    (ColId::new(3), OwnedDatum::Null),
  ]
}

#[test]
fn encode_row_xmin_writes_whole_frame_crc32_and_detects_every_bit_flip() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "text", SqlType::Text)];
  let value_li = vec![(ColId::new(1), OwnedDatum::Text("alpha".into()))];
  let xmin = 0x1234_5678;
  let aad = test_aad();
  let tagged = encode_row_xmin(&value_li, xmin, aad)?;

  // Layout: 2-byte header, one u16 offset, 5 payload bytes,
  // then the 13-byte trailer `header(0x0a) | crc32_le(4) | xmin_le(8)`.
  let trailer_pos = tagged.len() - 13;
  assert_eq!(trailer_pos - 5, 4);
  let trailer = &tagged[trailer_pos..];
  assert_eq!(trailer[0], 0x0a);
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    frame_crc32(&tagged, aad)
  );
  assert_eq!(
    u64::from_le_bytes([
      trailer[5],
      trailer[6],
      trailer[7],
      trailer[8],
      trailer[9],
      trailer[10],
      trailer[11],
      trailer[12],
    ]),
    xmin
  );

  let projection = [ColId::new(1)];
  assert_eq!(decode_row(&tagged, &projection, &meta, aad)?, value_li);
  for position in 0..tagged.len() {
    for bit in 0..8_u8 {
      let mut corrupt = tagged.clone();
      corrupt[position] ^= 1 << bit;
      assert!(
        decode_row(&corrupt, &projection, &meta, aad).is_err(),
        "bit {bit} at byte {position} was not detected"
      );
      assert!(
        decode_row(&corrupt, &[], &meta, aad).is_err(),
        "bit {bit} at byte {position} was not detected on empty projection"
      );
    }
  }
  Ok(())
}

#[test]
fn non_finite_floats_empty_null_and_big_dir_detect_every_bit_flip() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "f", SqlType::Float8),
    ColumnMeta::new(ColId::new(2), "n", SqlType::Text),
    ColumnMeta::new(ColId::new(300), "wide", SqlType::Int8),
  ];
  let float_cases = [f64::INFINITY, f64::NAN, 0.0_f64, -0.0_f64];
  let mut rows: Vec<Vec<(ColId, OwnedDatum)>> = float_cases
    .into_iter()
    .map(|v| {
      vec![
        (ColId::new(1), OwnedDatum::Float8(v)),
        (ColId::new(2), OwnedDatum::Null),
        (ColId::new(300), OwnedDatum::Int8(7)),
      ]
    })
    .collect();
  rows.push(vec![]);
  rows.push(vec![
    (ColId::new(1), OwnedDatum::Null),
    (ColId::new(2), OwnedDatum::Null),
  ]);

  let aad = test_aad();
  let proj = [ColId::new(1), ColId::new(2), ColId::new(300)];
  for value_li in rows {
    let frame = encode_row_xmin(&value_li, 0x0102_0305, aad)?;
    assert_eq!(frame[0] & 0x04, 0x04);
    assert_eq!(frame[frame.len() - 13], 0x0a);
    let prepared = parse_prepared_row(&frame, decode_ctx(&meta), aad)?;
    assert_eq!(prepared.xmin(), 0x0102_0305);

    for byte_idx in 0..frame.len() {
      for bit in 0..8_u8 {
        let mut corrupt = frame.clone();
        corrupt[byte_idx] ^= 1 << bit;
        assert!(
          decode_row(&corrupt, &proj, &meta, aad).is_err(),
          "bit {bit} at byte {byte_idx} escaped detection"
        );
        assert!(
          decode_row(&corrupt, &[], &meta, aad).is_err(),
          "bit {bit} at byte {byte_idx} escaped detection with empty projection"
        );
      }
    }
  }

  // Explicit `+Inf` -> `qNaN` substitution inside the payload must fail.
  let inf_row = encode_row_xmin(
    &[(ColId::new(1), OwnedDatum::Float8(f64::INFINITY))],
    9,
    aad,
  )?;
  let inf_bits = f64::INFINITY.to_le_bytes();
  let qnan_bits = f64::NAN.to_le_bytes();
  let pos = inf_row
    .windows(8)
    .position(|window| window == inf_bits)
    .ok_or("missing +Inf payload")?;
  let mut swapped = inf_row;
  swapped[pos..pos + 8].copy_from_slice(&qnan_bits);
  assert!(matches!(
    decode_row(&swapped, &[], &meta, aad),
    Err(anydb_store::Error::Tuple(
      TupleError::ChecksumMismatch { .. }
    ))
  ));
  Ok(())
}

#[test]
fn persistent_and_canonical_frames_are_strictly_isolated() -> TestResult {
  let meta = table_meta();
  let row = row_a();
  let aad = test_aad();
  let canonical = encode_canonical_row(&row)?;
  assert_eq!(canonical[0] & 0x04, 0);
  assert_eq!(
    decode_canonical_row(
      &canonical,
      &[ColId::new(1), ColId::new(2), ColId::new(3)],
      &meta
    )?,
    row
  );
  assert!(matches!(
    decode_row(&canonical, &[ColId::new(1)], &meta, aad),
    Err(anydb_store::Error::Tuple(TupleError::RowFlag(_)))
  ));

  let persistent = encode_row(&row, aad)?;
  assert_eq!(persistent[0] & 0x04, 0x04);
  assert_eq!(persistent.len(), canonical.len() + 13);
  assert_eq!(RowV2::parse(&persistent, aad)?.extra(), 0);
  assert!(matches!(
    decode_canonical_row(&persistent, &[ColId::new(1)], &meta),
    Err(anydb_store::Error::Tuple(TupleError::RowFlag(_)))
  ));

  let tagged = encode_row_xmin(&row, 0x1234_5678_9ABC_DEF0, aad)?;
  assert_eq!(tagged[0] & 0x04, 0x04);
  assert_eq!(tagged.len(), canonical.len() + 13);
  assert_eq!(RowV2::parse(&tagged, aad)?.extra(), 0x1234_5678_9ABC_DEF0);

  // Unknown trailer versions and 5-byte trailer without xmin are rejected.
  for bad_header in [0x08_u8, 0x09, 0x0b] {
    let mut bad = tagged.clone();
    let trailer_pos = bad.len() - 13;
    bad[trailer_pos] = bad_header;
    assert!(matches!(
      decode_row(&bad, &[], &meta, aad),
      Err(anydb_store::Error::Tuple(TupleError::ChecksumHeader(h))) if h == bad_header
    ));
  }
  let five_byte = tagged[..tagged.len() - 8].to_vec();
  assert!(matches!(
    decode_row(&five_byte, &[], &meta, aad),
    Err(anydb_store::Error::Tuple(TupleError::ChecksumLength(5)))
  ));
  Ok(())
}

#[test]
fn temporal_whole_frame_crc32_round_trips() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "d", SqlType::Date),
    ColumnMeta::new(ColId::new(2), "ts", SqlType::Timestamp),
    ColumnMeta::new(ColId::new(3), "t", SqlType::Time),
  ];
  let day = -1000_i32;
  let micro = 1_700_000_000_123_456_i64;
  let clock = 3_600_000_000_i64;
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Date(day)),
    (
      ColId::new(2),
      OwnedDatum::Timestamp(Timestamp::from_microsecond(micro)?),
    ),
    (ColId::new(3), OwnedDatum::Time(clock)),
  ];
  let aad = test_aad();
  let raw = encode_row(&value_li, aad)?;
  let parsed = RowV2::parse(&raw, aad)?;
  assert_eq!(decode_v2_i64(parsed.get(3)?.ok_or("missing time")?)?, clock);

  let trailer = &raw[raw.len() - 13..];
  assert_eq!(trailer[0], 0x0a);
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    frame_crc32(&raw, aad)
  );

  let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let decoded = decode_row_projected(&raw, &projection, decode_ctx(&meta), aad)?;
  assert_eq!(
    decoded,
    vec![
      value_li[0].1.clone(),
      value_li[1].1.clone(),
      value_li[2].1.clone()
    ]
  );
  Ok(())
}

#[test]
fn unsorted_projection_and_defaults_match_per_column_decode() -> TestResult {
  let mut meta = table_meta();
  let mut extra = ColumnMeta::new(ColId::new(4), "qty", SqlType::Int4);
  extra.missing_val = Some(OwnedDatum::Int4(7));
  meta.column_li.push(extra);
  let aad = test_aad();
  let raw = encode_row(&row_a(), aad)?;

  let projection = [ColId::new(4), ColId::new(2), ColId::new(1), ColId::new(3)];
  let dense = decode_row_projected(&raw, &projection, decode_ctx(&meta), aad)?;
  let paired = decode_row(&raw, &projection, &meta, aad)?;
  for (slot, (col_id, value)) in paired.iter().enumerate() {
    assert_eq!(*col_id, projection[slot]);
    assert_eq!(&dense[slot], value);
  }
  assert_eq!(dense[0], OwnedDatum::Int4(7));
  assert_eq!(dense[1], OwnedDatum::Text("alpha".into()));
  assert_eq!(dense[2], OwnedDatum::Int8(5));
  assert_eq!(dense[3], OwnedDatum::Null);

  // Duplicate projection entries decode independently.
  let duplicate = decode_row_projected(
    &raw,
    &[ColId::new(2), ColId::new(2)],
    decode_ctx(&meta),
    aad,
  )?;
  assert_eq!(duplicate, vec![OwnedDatum::Text("alpha".into()); 2]);

  // Sparse decoding touches only the requested slots.
  let sparse = decode_row_sparse(&raw, &projection, &[0, 2], decode_ctx(&meta), aad)?;
  assert_eq!(sparse[0], OwnedDatum::Int4(7));
  assert_eq!(sparse[1], OwnedDatum::Null);
  assert_eq!(sparse[2], OwnedDatum::Int8(5));
  assert_eq!(sparse[3], OwnedDatum::Null);
  Ok(())
}

#[test]
fn encode_row_xmin_round_trips_numeric_bytea_and_big_col_id() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "price", SqlType::Numeric),
    ColumnMeta::new(ColId::new(2), "blob", SqlType::Bytea),
    ColumnMeta::new(ColId::new(300), "wide_tag", SqlType::Text),
  ];
  let decimal: SqlDecimal = "12345.6789".parse()?;
  let value_li = vec![
    (ColId::new(300), OwnedDatum::Text("big-col".into())),
    (ColId::new(1), OwnedDatum::Numeric(decimal.clone())),
    (
      ColId::new(2),
      OwnedDatum::Bytea(LocalHipByt::from(b"\x00\x01\xffbin".as_slice())),
    ),
  ];
  let xmin = 0xCAFE_BABE;
  let aad = test_aad();
  let encoded = encode_row_xmin(&value_li, xmin, aad)?;
  assert_eq!(RowV2::parse(&encoded, aad)?.extra(), xmin);
  let projection = [ColId::new(1), ColId::new(2), ColId::new(300)];
  let decoded = decode_row(&encoded, &projection, &meta, aad)?;
  assert_eq!(
    decoded,
    vec![
      (ColId::new(1), OwnedDatum::Numeric(decimal)),
      (
        ColId::new(2),
        OwnedDatum::Bytea(LocalHipByt::from(b"\x00\x01\xffbin".as_slice())),
      ),
      (ColId::new(300), OwnedDatum::Text("big-col".into())),
    ]
  );
  Ok(())
}

#[test]
fn reserved_header_encoder_matches_exact_shrink_grow_and_empty_layouts() -> TestResult {
  let aad = test_aad();
  let field_li = [
    RowFieldLen::new(1, Some(5)),
    RowFieldLen::new(2, None),
    RowFieldLen::new(3, Some(4)),
  ];
  let payload = b"alphaxyzw";
  let exact_head = row_header_len(2, 1, false);
  let mut expected = payload.to_vec();
  encode_row_layout_xmin_reserved(&field_li, &mut expected, 0, 77, aad)?;

  for reserved in [0, 3, exact_head, exact_head + 19] {
    let mut buf = vec![0xAA; reserved];
    buf.extend_from_slice(payload);
    encode_row_layout_xmin_reserved(&field_li, &mut buf, reserved, 77, aad)?;
    assert_eq!(buf, expected, "reserved={reserved}");
  }

  // Payload crossing u16::MAX flips the frame to FLAG_BIG even with compact reserved head.
  let big_payload_len = usize::from(u16::MAX) + 16;
  let big_field_li = [RowFieldLen::new(1, Some(big_payload_len))];
  let small_head = row_header_len(1, 0, false);
  let mut big_buf = vec![0; small_head];
  big_buf.resize(small_head + big_payload_len, b'z');
  encode_row_layout_xmin_reserved(&big_field_li, &mut big_buf, small_head, 9, aad)?;
  let parsed_big = RowV2::parse(&big_buf, aad)?;
  assert_eq!(parsed_big.extra(), 9);
  assert_eq!(parsed_big.get(1)?.map(<[u8]>::len), Some(big_payload_len));

  // Empty row and plain reserved layout.
  let mut empty = vec![0; row_header_len(0, 0, false)];
  encode_row_layout_reserved(&[], &mut empty, row_header_len(0, 0, false))?;
  assert_eq!(RowV2::parse_plain(&empty)?.byte_len(), empty.len());
  Ok(())
}

#[test]
fn encode_row_xmin_with_cap_matches_encode_row_xmin_and_borrowed_decode_matches() -> TestResult {
  let aad = test_aad();
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "txt", SqlType::Varchar),
    ColumnMeta::new(ColId::new(3), "bp", SqlType::Bpchar),
    ColumnMeta::new(ColId::new(4), "bin", SqlType::Bytea),
    ColumnMeta::new(ColId::new(5), "flag", SqlType::Bool),
    ColumnMeta::new(ColId::new(6), "f8", SqlType::Float8),
    ColumnMeta::new(ColId::new(7), "d", SqlType::Date),
    ColumnMeta::new(ColId::new(8), "iv", SqlType::Interval),
    ColumnMeta::new(ColId::new(9), "num", SqlType::Numeric),
  ];
  let long_str = "x".repeat(120);
  let ordered_row = vec![
    (ColId::new(1), OwnedDatum::Int8(42)),
    (ColId::new(2), OwnedDatum::Text(long_str.as_str().into())),
    (ColId::new(3), OwnedDatum::Text("padded   ".into())),
    (
      ColId::new(4),
      OwnedDatum::Bytea(LocalHipByt::from(b"\x00\xab\xff".as_slice())),
    ),
    (ColId::new(5), OwnedDatum::Bool(true)),
    (ColId::new(6), OwnedDatum::Float8(3.25)),
    (ColId::new(7), OwnedDatum::Date(19_000)),
    (
      ColId::new(8),
      OwnedDatum::Interval(SqlInterval {
        month: 1,
        day: 2,
        micro: 3,
      }),
    ),
    (ColId::new(9), OwnedDatum::Numeric("12.34".parse()?)),
  ];
  let base = encode_row_xmin(&ordered_row, 55, aad)?;
  let hinted = encode_row_xmin_with_cap(&ordered_row, 55, aad, base.len() + 64)?;
  assert_eq!(base, hinted);

  // Unsorted input must produce the exact same frame as sorted input.
  let mut shuffled = ordered_row.clone();
  shuffled.reverse();
  assert_eq!(encode_row_xmin_with_cap(&shuffled, 55, aad, 0)?, base);

  let parsed = RowV2::parse(&hinted, aad)?;
  for (col_meta, (_, expected)) in meta.column_li.iter().zip(&ordered_row) {
    let raw_col = parsed
      .get(i64::from(col_meta.col_id.get()))?
      .ok_or("missing col")?;
    let cell = decode_v2_col_borrowed(raw_col, col_meta)?;
    let actual = match cell {
      DecodedCell::Borrowed(datum) => {
        assert!(
          !matches!(col_meta.pg_type, SqlType::Numeric),
          "numeric uses Owned fallback"
        );
        if col_meta.pg_type == SqlType::Varchar {
          assert!(matches!(datum, Datum::Text(_)));
        }
        datum.into_owned()
      }
      DecodedCell::Owned(owned) => {
        assert_eq!(col_meta.pg_type, SqlType::Numeric);
        owned
      }
    };
    assert_eq!(&actual, expected, "col {}", col_meta.name.as_str());
  }
  Ok(())
}

async fn begin(
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let store = cluster.scoped_by_name("anydb")?;
  let mut txn = SqlTxn::begin(store, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

#[test]
fn update_with_verified_old_handles_full_and_partial_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta();
    let mut added = ColumnMeta::new(ColId::new(4), "extra", SqlType::Int4);
    added.missing_val = Some(OwnedDatum::Int4(9));
    meta.column_li.push(added);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let handle = Handle::Int(1);
    let key = store.row_key(&handle);

    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let init = vec![
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("a".repeat(80).into())),
      (ColId::new(3), OwnedDatum::Text("b".repeat(80).into())),
      (ColId::new(4), OwnedDatum::Int4(10)),
    ];
    store.insert(&mut txn, &handle, &init)?;
    txn.commit().await?;

    // Full ordered live-column update skips build_row.
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let old_raw = txn.get(&key).await?.ok_or("missing row")?;
    let full_update = vec![
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("c".repeat(90).into())),
      (ColId::new(3), OwnedDatum::Text("d".repeat(90).into())),
      (ColId::new(4), OwnedDatum::Int4(20)),
    ];
    assert!(
      store
        .update_with_verified_old(&mut txn, &handle, &full_update, old_raw.len())
        .await?
    );
    txn.commit().await?;

    // Partial update falls back to build_row and fills missing_val.
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let old_raw = txn.get(&key).await?.ok_or("missing row")?;
    let partial = vec![
      (ColId::new(1), OwnedDatum::Int8(1)),
      (ColId::new(2), OwnedDatum::Text("only-two".into())),
      (ColId::new(3), OwnedDatum::Null),
    ];
    assert!(
      store
        .update_with_verified_old(&mut txn, &handle, &partial, old_raw.len())
        .await?
    );
    txn.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let proj = [ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)];
    let row = store
      .get(&mut reader, &handle, &proj)
      .await?
      .ok_or("missing row")?;
    assert_eq!(row[0].1, OwnedDatum::Int8(1));
    assert_eq!(row[1].1, OwnedDatum::Text("only-two".into()));
    assert_eq!(row[2].1, OwnedDatum::Null);
    assert_eq!(row[3].1, OwnedDatum::Int4(9));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sf15_dense_table_store_32_col_row_header_compact_and_tso_xmin_crosses_32bit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta();
    let mut col_li = Vec::with_capacity(32);
    for idx in 1..=32_u32 {
      let ty = match idx % 6 {
        0 => SqlType::Text,
        1 => SqlType::Int8,
        2 => SqlType::Float4,
        3 => SqlType::Inet,
        4 => SqlType::TimeTz,
        _ => SqlType::Interval,
      };
      col_li.push(ColumnMeta::new(ColId::new(idx), &format!("c{idx}"), ty));
    }
    meta.column_li = col_li;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let handle = Handle::Int(77);
    let key = store.row_key(&handle);

    let scoped = cluster.scoped_by_name("anydb")?;
    let mut txn = SqlTxn::begin(scoped, SqlTxnCfg::new()).await?;
    let large_xmin = u64::from(u32::MAX) + 42;
    txn.set_write_xid(large_xmin)?;

    let mut row_vals = Vec::with_capacity(32);
    for (pos, col) in meta.column_li.iter().enumerate() {
      let datum = if pos > 0 && pos % 8 == 0 {
        OwnedDatum::Null
      } else {
        match col.pg_type {
          SqlType::Text => OwnedDatum::Text(format!("val-{pos}").into()),
          SqlType::Int8 => OwnedDatum::Int8(pos as i64),
          SqlType::Float4 => OwnedDatum::Float4(1.25_f32),
          SqlType::Inet => OwnedDatum::Inet("10.1.2.0/24".parse::<IpNet>()?),
          SqlType::TimeTz => OwnedDatum::TimeTz(9_000_000, -1800),
          _ => OwnedDatum::Interval(SqlInterval {
            month: 2,
            day: 3,
            micro: 4_000,
          }),
        }
      };
      row_vals.push((col.col_id, datum));
    }
    store.insert(&mut txn, &handle, &row_vals)?;
    txn.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let raw = reader.get(&key).await?.ok_or("missing dense row")?;
    // 32 cols with 10 variable columns => 2 (header) + 4 (null bitmap) + 20 (u16 offsets) = 26 <= 40.
    let meta_bytes = anydb_tuple::dense_row_meta_len(
      32,
      true,
      store.row_schema().var_cnt_for(32).unwrap_or(0),
      false,
    );
    assert!(meta_bytes <= 40);
    assert_eq!(
      raw.len() - 13,
      RowV2::parse_dense(
        &raw,
        store.row_schema(),
        RowKeyAad::new(reader.keyspace_id(), &key)
      )?
      .byte_len()
        - 13
    );

    let (decoded, xmin) = store.decode_with_xmin(
      &raw,
      &[
        ColId::new(1),
        ColId::new(2),
        ColId::new(3),
        ColId::new(4),
        ColId::new(5),
        ColId::new(6),
      ],
      RowKeyAad::new(reader.keyspace_id(), &key),
    )?;
    assert_eq!(xmin, large_xmin);
    assert_eq!(decoded[1].1, OwnedDatum::Float4(1.25_f32));
    assert_eq!(
      decoded[2].1,
      OwnedDatum::Inet("10.1.2.0/24".parse::<IpNet>()?)
    );
    assert_eq!(decoded[3].1, OwnedDatum::TimeTz(9_000_000, -1800));
    reader.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

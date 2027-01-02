//! Integration tests for `anydb_spi_type` layout, identifiers, ordering, scratch reuse, and traits.

use core::{cmp::Ordering, mem::size_of};

use anydb_spi_type::{
  ArrayRef, CellSlot, ColId, ColSchema, CommitTs, CompactI128, CompactU128, CredentialId, Datum,
  DecimalRef, DecodedRow, EngineId, EngineMask, InetAddr, JobId, JsonbRef, KeyspaceCodec,
  KeyspaceId, KeyspaceLayout, KeyspaceSlot, MAX_KEYSPACE_ID, PrincipalId, ResourceId, RowCodec,
  RowRef, RowScratch, SqlInterval, SqlType, TableId, TenantId, Tso, TypeErr, TypeResult, UuidBytes,
  colocation_shard_slice, timetz_cmp,
};
use hlc_clock::HlcTs;

fn assert_copy<T: Copy>() {}

#[test]
fn layout_and_copy_contracts() {
  assert_copy::<Datum<'_>>();
  assert_copy::<RowRef<'_>>();
  assert_copy::<DecodedRow<'_>>();
  assert_copy::<CellSlot>();
  assert_copy::<TenantId>();
  assert_copy::<Tso>();
  assert_copy::<CommitTs>();

  assert_eq!(size_of::<Option<TenantId>>(), 8);
  assert_eq!(size_of::<Option<PrincipalId>>(), 8);
  assert_eq!(size_of::<Option<ResourceId>>(), 8);
  assert_eq!(size_of::<Option<CredentialId>>(), 8);
  assert_eq!(size_of::<Option<JobId>>(), 8);
  assert_eq!(align_of::<CompactI128>(), 1);
  assert_eq!(align_of::<CompactU128>(), 1);
}

#[test]
fn identifier_boundaries_and_engine_mask() {
  assert!(TenantId::ROOT.is_root());
  assert_eq!(TenantId::default(), TenantId::ROOT);
  assert_eq!(TenantId::new(0), None);
  assert_eq!(JobId::new(0), None);
  assert_eq!(PrincipalId::new(0), None);
  assert_eq!(ResourceId::new(0), None);
  assert_eq!(CredentialId::new(0), None);

  assert!(TableId::new(0).is_static());
  assert!(TableId::new(TableId::STATIC_MAX).is_static());
  assert!(!TableId::new(TableId::USER_MIN).is_static());

  assert!(EngineId::PG.is_builtin());
  assert!(EngineId::MAIL.is_builtin());
  assert!(!EngineId::new(EngineId::OPEN_MIN).is_builtin());
  assert!(EngineId::new(EngineId::OPEN_MIN).is_open());
  assert!(EngineId::new(EngineId::REGISTER_MAX).is_registerable());
  assert!(!EngineId::new(64).is_registerable());
  assert!(!EngineId::new(u16::MAX).is_registerable());

  let mut mask = EngineMask::EMPTY;
  assert!(mask.is_empty());
  mask.insert(EngineId::PG).expect("pg fits");
  mask.insert(EngineId::S3).expect("s3 fits");
  mask.insert(EngineId::new(63)).expect("63 fits");
  assert_eq!(
    mask.insert(EngineId::new(64)),
    Err(TypeErr::InvalidId("engine"))
  );
  assert_eq!(
    mask.remove(EngineId::new(64)),
    Err(TypeErr::InvalidId("engine"))
  );
  assert!(mask.contains(EngineId::PG));
  assert!(mask.contains(EngineId::S3));
  assert!(mask.contains(EngineId::new(63)));
  assert!(!mask.contains(EngineId::DNS));
  assert!(!mask.contains(EngineId::new(64)));

  let other =
    EngineMask::one(EngineId::S3).expect("fits") | EngineMask::one(EngineId::MAIL).expect("fits");
  assert_eq!(mask.intersect(other).raw(), 1u64 << EngineId::S3.get());
  assert!(mask.union(other).contains(EngineId::MAIL));
  mask.remove(EngineId::PG).expect("pg fits");
  assert!(!mask.contains(EngineId::PG));
  mask ^= other;
  assert!(mask.contains(EngineId::MAIL));
  assert!(!mask.contains(EngineId::S3));
  assert_eq!((!EngineMask::EMPTY).raw(), EngineMask::ALL.raw());

  let tso = Tso::from_part(100, 1);
  let commit = CommitTs::new(HlcTs::new(100, 2));
  assert!(tso.get() < commit.get());
}

#[test]
fn sql_type_and_value_ordering() {
  let mut count = 0u32;
  for ty in SqlType::list() {
    assert_eq!(SqlType::from_type_id(ty.type_id()), Some(ty));
    assert!(!ty.name().is_empty());
    count += 1;
  }
  assert_eq!(count, 181);
  assert_eq!(SqlType::from_type_id(count), None);
  assert_eq!(SqlType::Int4.array_of(), SqlType::Int4Array);
  assert_eq!(SqlType::Int4Array.array_element(), Some(SqlType::Int4));
  assert!(SqlType::Int4.is_integer());
  assert!(SqlType::Numeric.is_numeric());

  assert_eq!(CompactI128::from_i128(-42).get(), -42);
  assert!(CompactI128::from_i128(-1) < CompactI128::from_i128(1));
  assert_eq!(CompactU128::from_u128(u128::MAX).get(), u128::MAX);

  // PostgreSQL inet ordering: family, common network prefix, mask length, full address.
  let v4_a = InetAddr::v4([10, 0, 0, 5], 24).expect("valid v4");
  let v4_b = InetAddr::v4([10, 0, 0, 1], 16).expect("valid v4");
  let v4_c = InetAddr::v4([10, 0, 0, 9], 24).expect("valid v4");
  let v6_a = InetAddr::v6([0; 16], 64).expect("valid v6");
  assert!(matches!(
    InetAddr::v4([10, 0, 0, 1], 33),
    Err(TypeErr::InvalidValue(_))
  ));
  assert!(matches!(
    InetAddr::v6([0; 16], 129),
    Err(TypeErr::InvalidValue(_))
  ));
  // Common prefix of /16 and /24 is /16 (`10.0`), equal; shorter prefix (/16) sorts first.
  assert_eq!(v4_b.cmp_pg(v4_a), Ordering::Less);
  // Equal prefix & mask length compare full address.
  assert_eq!(v4_a.cmp_pg(v4_c), Ordering::Less);
  // IPv4 always sorts before IPv6.
  assert_eq!(v4_c.cmp_pg(v6_a), Ordering::Less);
  assert_eq!(v6_a.cmp_pg(v4_c), Ordering::Greater);

  // Partial-byte prefix comparison: 192.168.128.1/17 vs 192.168.0.255/17.
  let p_lo = InetAddr::v4([192, 168, 0, 255], 17).expect("valid");
  let p_hi = InetAddr::v4([192, 168, 128, 1], 17).expect("valid");
  assert_eq!(p_lo.cmp_pg(p_hi), Ordering::Less);

  // Interval ordering: 1 month == 30 days in PG cmp_micro.
  let one_mon = SqlInterval {
    month: 1,
    day: 0,
    micro: 0,
  };
  let thirty_day = SqlInterval {
    month: 0,
    day: 30,
    micro: 0,
  };
  assert_eq!(one_mon.cmp_micro(), thirty_day.cmp_micro());
  assert!(
    SqlInterval {
      month: 0,
      day: 1,
      micro: 0,
    }
    .cmp_micro()
      > 0
  );

  // Equal UTC instant orders larger east offset first.
  assert_eq!(
    timetz_cmp(8 * 3_600 * 1_000_000, 8 * 3_600, 0, 0),
    Ordering::Less
  );

  let sample_li = [
    Datum::Null,
    Datum::Bool(true),
    Datum::Text("hello"),
    Datum::Bytea(b"xy"),
    Datum::Uuid(UuidBytes::new([1; 16])),
    Datum::Vector(&[1.0, 2.5]),
    Datum::Jsonb(JsonbRef::new(b"{}")),
    Datum::Numeric(DecimalRef::new(b"\x01")),
    Datum::Array(ArrayRef::new(b"\x02")),
  ];
  for d in sample_li {
    let owned = d.to_owned();
    assert_eq!(owned.as_datum(), d);
    assert_eq!(owned.sql_type(), d.sql_type());
  }
}

struct DummyRowCodec;

impl RowCodec for DummyRowCodec {
  fn encode_row(
    &self,
    schema: &[ColSchema],
    row: &RowRef<'_>,
    out: &mut Vec<u8>,
  ) -> TypeResult<()> {
    // Wire format: [id: i64 le][text_len: u32 le][text][vec_len: u32 le][f32 le...]
    let id = match row.get(schema[0].col_id) {
      Some(Datum::Int8(v)) => v,
      _ => return Err(TypeErr::ColumnNotFound(schema[0].col_id.get())),
    };
    let text = match row.get(schema[1].col_id) {
      Some(Datum::Text(s)) => s,
      _ => return Err(TypeErr::ColumnNotFound(schema[1].col_id.get())),
    };
    let vec = match row.get(schema[2].col_id) {
      Some(Datum::Vector(v)) => v,
      _ => &[],
    };
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(&(text.len() as u32).to_le_bytes());
    out.extend_from_slice(text.as_bytes());
    out.extend_from_slice(&(vec.len() as u32).to_le_bytes());
    for elem in vec {
      out.extend_from_slice(&elem.to_le_bytes());
    }
    Ok(())
  }

  fn decode_row<'a>(
    &self,
    schema: &[ColSchema],
    bytes: &'a [u8],
    col_li: &[ColId],
    scratch: &'a mut RowScratch,
  ) -> TypeResult<DecodedRow<'a>> {
    scratch.clear();
    if bytes.len() < 12 {
      return Err(TypeErr::Truncated);
    }
    let id = i64::from_le_bytes([
      bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]);
    let text_len = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    let text_off = 12u32;
    let vec_len_off = (text_off as usize)
      .checked_add(text_len as usize)
      .ok_or(TypeErr::Overflow)?;
    let vec_len_slice = bytes
      .get(vec_len_off..vec_len_off + 4)
      .ok_or(TypeErr::Truncated)?;
    let vec_len = u32::from_le_bytes([
      vec_len_slice[0],
      vec_len_slice[1],
      vec_len_slice[2],
      vec_len_slice[3],
    ]) as usize;
    let vec_off = vec_len_off + 4;
    let vec_end = vec_off + vec_len * 4;
    let vec_raw = bytes.get(vec_off..vec_end).ok_or(TypeErr::Truncated)?;

    for col in col_li {
      if *col == schema[0].col_id {
        scratch.push_scalar(*col, Datum::Int8(id))?;
      } else if *col == schema[1].col_id {
        scratch.push_text_span(*col, text_off, text_len, bytes)?;
      } else if *col == schema[2].col_id {
        scratch.push_vector_le_bytes(*col, vec_raw)?;
      } else {
        return Err(TypeErr::ColumnNotFound(col.get()));
      }
    }
    Ok(scratch.view(bytes))
  }
}

#[test]
fn row_scratch_reuse_across_distinct_buffers() {
  let schema = [
    ColSchema::new(ColId::new(1), "id", SqlType::Int8, true),
    ColSchema::new(ColId::new(2), "label", SqlType::Text, true),
    ColSchema::new(ColId::new(3), "emb", SqlType::Vector, false),
  ];
  let codec = DummyRowCodec;
  let proj = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let col_id_li = [ColId::new(1), ColId::new(2), ColId::new(3)];

  let mut buf_li: Vec<Vec<u8>> = Vec::new();
  for idx in 0..8_i64 {
    let label = format!("row-{idx}");
    let vec = [idx as f32, (idx * 2) as f32];
    let datum_li = [Datum::Int8(idx), Datum::Text(&label), Datum::Vector(&vec)];
    let row = RowRef::new(&col_id_li, &datum_li);
    let mut raw = Vec::new();
    codec.encode_row(&schema, &row, &mut raw).expect("encode");
    buf_li.push(raw);
  }

  let mut scratch = RowScratch::new();
  let mut cap_after_warmup = None;
  for (idx, owned_buf) in buf_li.iter().enumerate() {
    let decoded = codec
      .decode_row(&schema, owned_buf, &proj, &mut scratch)
      .expect("decode");
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded.get(ColId::new(1)), Some(Datum::Int8(idx as i64)));
    assert_eq!(
      decoded.get(ColId::new(2)),
      Some(Datum::Text(&format!("row-{idx}")))
    );
    assert_eq!(
      decoded.get(ColId::new(3)),
      Some(Datum::Vector(&[idx as f32, (idx * 2) as f32]))
    );
    let pair_li: Vec<_> = decoded.iter().collect();
    assert_eq!(pair_li.len(), 3);
    let _ = decoded;

    if idx == 0 {
      cap_after_warmup = Some(scratch.capacity());
    } else {
      assert_eq!(Some(scratch.capacity()), cap_after_warmup);
    }
  }
}

#[test]
fn keyspace_id_layout_and_codec_contracts() {
  assert_eq!(EngineId::from_name("PostgreSQL"), Some(EngineId::PG));
  assert_eq!(EngineId::from_name("mysql"), Some(EngineId::MARIADB));
  assert_eq!(EngineId::from_name("IvorySQL"), Some(EngineId::ORACLE));
  assert_eq!(EngineId::from_name("Redis"), Some(EngineId::VALKEY));
  assert_eq!(EngineId::from_name("unknown"), None);
  assert_eq!(EngineId::PG.default_port(), Some(5432));
  assert_eq!(EngineId::MARIADB.default_port(), Some(3306));
  assert_eq!(EngineId::ORACLE.default_port(), Some(1521));
  assert_eq!(EngineId::VALKEY.default_port(), Some(6379));

  let ks = KeyspaceId::new(0x0012_3456).expect("valid 24-bit id");
  assert_eq!(ks.get(), 0x0012_3456);
  assert_eq!(ks.prefix_bytes(), [b'x', 0x12, 0x34, 0x56]);
  assert_eq!(ks.upper_bound().as_slice(), &[b'x', 0x12, 0x34, 0x57]);

  let last = KeyspaceId::new(MAX_KEYSPACE_ID).expect("max 24-bit id");
  assert_eq!(last.upper_bound().as_slice(), b"y");
  assert!(matches!(
    KeyspaceId::new(MAX_KEYSPACE_ID + 1),
    Err(TypeErr::InvalidId(_))
  ));

  assert!(matches!(
    KeyspaceLayout::new(""),
    Err(TypeErr::InvalidValue(_))
  ));
  assert!(matches!(
    KeyspaceLayout::new("bad/prefix"),
    Err(TypeErr::InvalidValue(_))
  ));
  assert!(matches!(
    KeyspaceLayout::new("abcdefghijklm"),
    Err(TypeErr::InvalidValue(_))
  ));
  let layout = KeyspaceLayout::new("abcdefghijkl").expect("valid prefix");
  assert_eq!(&*layout.sys_name(), "abcdefghijkl_sys");
  assert_eq!(
    &*layout.engine_name(EngineId::MARIADB),
    "abcdefghijkl_mariadb"
  );
  assert_eq!(
    &*layout.name_for(KeyspaceSlot::Engine(EngineId::VALKEY)),
    "abcdefghijkl_valkey"
  );
  assert_eq!(
    &*layout.name_for(KeyspaceSlot::Engine(EngineId::new(40))),
    "abcdefghijkl_e40"
  );

  let id = KeyspaceId::new(42).expect("valid");
  let codec = KeyspaceCodec::new(id, "tenant_a");
  assert_eq!(codec.id(), id);
  assert_eq!(codec.name(), "tenant_a");

  let packed = codec.pack_key(b"tbl_1");
  assert_eq!(packed, [b'x', 0, 0, 42, b't', b'b', b'l', b'_', b'1']);
  assert_eq!(codec.strip_key(&packed).expect("same ks"), b"tbl_1");
  assert_eq!(codec.try_strip_key(&packed), Some(b"tbl_1".as_slice()));

  let other = KeyspaceCodec::from_id(KeyspaceId::new(43).expect("valid")).pack_key(b"tbl_1");
  assert!(matches!(
    codec.strip_key(&other),
    Err(TypeErr::InvalidValue(_))
  ));
  assert_eq!(codec.try_strip_key(&other), None);

  let (s1, e1) = codec.pack_range(b"a", b"");
  assert_eq!(s1, codec.pack_key(b"a"));
  assert_eq!(e1, codec.end_key());
  assert_eq!(codec.validate_physical_range(&s1, &e1), Ok(()));

  assert_eq!(
    colocation_shard_slice(b"plain").expect("non-colocated"),
    b"plain"
  );
  assert_eq!(colocation_shard_slice(b"").expect("empty"), b"");
  assert_eq!(
    colocation_shard_slice(b"s\x04ten1_row_1").expect("colocated"),
    b"ten1"
  );
  assert_eq!(
    colocation_shard_slice(b"s\x04ten1_row_999").expect("colocated same shard"),
    b"ten1"
  );
  assert_eq!(colocation_shard_slice(b"s"), Err(TypeErr::Truncated));
  assert!(matches!(
    colocation_shard_slice(b"s\x00abc"),
    Err(TypeErr::InvalidValue(_))
  ));
  assert_eq!(colocation_shard_slice(b"s\x05abc"), Err(TypeErr::Truncated));

  // Valkey meta, collection subkey, and expiry index keys share the 8-byte hash anchor.
  let hash8 = [0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88];
  let mut db_head = Vec::with_capacity(26);
  db_head.push(b'v');
  db_head.extend_from_slice(&42_u64.to_be_bytes());
  db_head.extend_from_slice(&1_u64.to_be_bytes());
  db_head.push(0);
  db_head.extend_from_slice(&0_u64.to_be_bytes());

  let mut meta_key = db_head.clone();
  meta_key.push(b'M');
  meta_key.extend_from_slice(&hash8);
  meta_key.extend_from_slice(b"user:{1}:k");

  let mut subkey = meta_key.clone();
  subkey.push(b'H');
  subkey.extend_from_slice(&99_u128.to_le_bytes());
  subkey.extend_from_slice(b"field1");

  let ts = 1_700_000_012_345_u64;
  let mut index_key = db_head.clone();
  index_key.push(b'X');
  index_key.extend_from_slice(&ts.to_be_bytes());
  index_key.extend_from_slice(&hash8);
  index_key.extend_from_slice(b"user:{1}:k");

  assert_eq!(colocation_shard_slice(&meta_key).expect("meta"), &hash8);
  assert_eq!(colocation_shard_slice(&subkey).expect("subkey"), &hash8);
  assert_eq!(colocation_shard_slice(&index_key).expect("index"), &hash8);

  // Empty raw_key (`len == 0`) still aligns meta and expiry index keys.
  let mut empty_meta = db_head.clone();
  empty_meta.push(b'M');
  empty_meta.extend_from_slice(&hash8);
  let mut empty_idx = db_head.clone();
  empty_idx.push(b'X');
  empty_idx.extend_from_slice(&ts.to_be_bytes());
  empty_idx.extend_from_slice(&hash8);
  assert_eq!(
    colocation_shard_slice(&empty_meta).expect("empty meta"),
    &hash8
  );
  assert_eq!(
    colocation_shard_slice(&empty_idx).expect("empty idx"),
    &hash8
  );

  // Legacy/non-Valkey keys starting with b'v' fall back to full key slice without error.
  assert_eq!(
    colocation_shard_slice(b"valkey_legacy_short").expect("short"),
    b"valkey_legacy_short"
  );
  let mut version_key = db_head.clone();
  version_key.push(b'V');
  version_key.extend_from_slice(&1_u64.to_be_bytes());
  assert_eq!(
    colocation_shard_slice(&version_key).expect("version"),
    version_key.as_slice()
  );
  let mut zero_ts_idx = index_key.clone();
  zero_ts_idx[27..35].fill(0);
  assert_eq!(
    colocation_shard_slice(&zero_ts_idx).expect("zero ts fallback"),
    zero_ts_idx.as_slice()
  );
  let mut overflow_ts_idx = index_key.clone();
  overflow_ts_idx[27] |= 0x80;
  assert_eq!(
    colocation_shard_slice(&overflow_ts_idx).expect("overflow ts fallback"),
    overflow_ts_idx.as_slice()
  );
}

#[test]
fn fn_module_path_validation_and_normalization() {
  assert_eq!(
    anydb_spi_type::normalize_fn_module_path("worker/handle").expect("valid"),
    "worker/handle"
  );
  assert_eq!(
    anydb_spi_type::normalize_fn_module_path("  /ops/cert/dispatch/  ").expect("trimmed"),
    "ops/cert/dispatch"
  );
  for bad in [
    "",
    "   ",
    "/",
    "///",
    "  ///  ",
    "a//b",
    "./a",
    "a/./b",
    "../a",
    "a/../b",
    "a\\b",
    "a\nb",
    "a\x7fb",
    "invalid path with space",
    "a\u{00a0}b",
  ] {
    assert!(
      matches!(
        anydb_spi_type::normalize_fn_module_path(bad),
        Err(TypeErr::InvalidValue(_))
      ),
      "expected invalid path rejection for `{bad:?}`"
    );
  }
}

#[test]
fn tso_hlc_round_trip_and_logical_boundaries() {
  use anydb_spi_type::{
    HlcTs, TSO_LOGICAL_BIT, TSO_LOGICAL_MASK, TypeErr, hlc_to_tso_u64, tso_physical_ms,
    tso_to_hlc_u64,
  };

  assert_eq!(TSO_LOGICAL_MASK, (1_u64 << TSO_LOGICAL_BIT) - 1);

  for logical in [0_u32, ((1_u32 << 18) - 1)] {
    let hlc = HlcTs::new(1_760_000_000_123, logical);
    let raw = hlc_to_tso_u64(hlc).expect("logical boundary within 18 bits must encode");
    assert_eq!(tso_physical_ms(raw), hlc.physical_ms);
    assert_eq!(tso_to_hlc_u64(raw), hlc);
  }

  let overflow = HlcTs::new(1_760_000_000_123, 1_u32 << 18);
  assert!(matches!(
    hlc_to_tso_u64(overflow),
    Err(TypeErr::InvalidValue(_))
  ));
}

#[test]
fn plan_spans_bounds_and_slice_helpers() {
  use core::cmp::Ordering;

  use anydb_spi_type::{SpanPlan, SpanPlanErr, plan_spans, slice_spans, timetz_cmp, timetz_utc};

  let p2 = plan_spans(0, 10, true, [2, 3]).expect("fits in empty arena");
  assert_eq!(
    p2,
    SpanPlan {
      base_off: 0,
      len_li: [2, 3],
      add_byte: 5,
    }
  );
  let p3 = plan_spans(5, 10, false, [1, 2, 2]).expect("fits remaining budget");
  assert_eq!(
    p3,
    SpanPlan {
      base_off: 5,
      len_li: [1, 2, 2],
      add_byte: 5,
    }
  );

  assert_eq!(
    plan_spans(0, 4, true, [2, 3]),
    Err(SpanPlanErr::RowTooLarge)
  );
  assert_eq!(plan_spans(4, 5, false, [1, 1]), Err(SpanPlanErr::BatchFull));
  assert_eq!(
    plan_spans(0, u32::MAX as usize, true, [(u32::MAX as usize) + 1]),
    Err(SpanPlanErr::RowTooLarge)
  );

  let arena = b"abcdefghij";
  assert_eq!(slice_spans(arena, 0, [2, 3]), [&b"ab"[..], &b"cde"[..]]);
  assert_eq!(
    slice_spans(arena, 5, [1, 2, 2]),
    [&b"f"[..], &b"gh"[..], &b"ij"[..]]
  );

  assert_eq!(
    timetz_utc(3_600_000_000, 3_600),
    0,
    "01:00+01:00 equals UTC midnight"
  );
  assert_eq!(timetz_cmp(3_600_000_000, 3_600, 0, 0), Ordering::Less);
}

#[test]
fn row_checksum_trailer_matches_aad_and_rejects_tampering() {
  use anydb_spi_type::{
    KeyspaceId, ROW_CHECKSUM_TRAILER_LEN, RowChecksumErr, RowKeyAad, verify_row_checksum_trailer,
    write_row_checksum_trailer,
  };

  let mut frame = vec![0x11, 0x22, 0x33, 0x44];
  let trailer_pos = frame.len();
  frame.resize(trailer_pos + ROW_CHECKSUM_TRAILER_LEN, 0);
  let aad = RowKeyAad::new(KeyspaceId::DEFAULT, b"row-key-1");
  write_row_checksum_trailer(&mut frame, trailer_pos, 42, aad).expect("write trailer");
  assert_eq!(
    verify_row_checksum_trailer(&frame, trailer_pos, aad),
    Ok(42)
  );

  let wrong_aad = RowKeyAad::new(KeyspaceId::DEFAULT, b"row-key-2");
  assert!(matches!(
    verify_row_checksum_trailer(&frame, trailer_pos, wrong_aad),
    Err(RowChecksumErr::Mismatch { .. })
  ));
}

//! Integration tests for `anydb_spi_type` layout, identifiers, ordering, scratch reuse, and traits.

use core::{cmp::Ordering, mem::size_of};

use anydb_spi_type::{
  ArrayRef, BinaryOp, CellSlot, ColId, ColSchema, ColumnView, CommitTs, CompactI128, CompactU128,
  CredentialId, DatabaseId, Datum, DeadlineMs, DecimalRef, DecodedRow, EngineId, EngineMask,
  Epoch, ExprEval, ExprId, ExprIr, ExprNode, FuncId, IndexId, InetAddr, JobId, JsonbRef, KeyBuf,
  KeyCodec, KeyspaceCodec, KeyspaceId, KeyspaceLayout, KeyspaceSlot, MAX_KEYSPACE_ID, NodeId,
  OrgId, OwnedDatum, PartitionId, PoolId, PrincipalId, ResourceId, RowCodec, RowRef, RowScratch,
  SchemaId, SchemaVer, SetId, ShardId, SqlInterval, SqlType, TableId, TenantId, Token, Tokenizer,
  Tso, TypeErr, TypeResult, UnaryOp, UserOrgId, UuidBytes, VIEW_WORD_BIT, colocation_shard_slice,
  timetz_cmp,
};
use hlc_clock::HlcTs;

fn assert_copy<T: Copy>() {}

#[test]
fn layout_and_copy_contracts() {
  assert_copy::<Datum<'_>>();
  assert_copy::<RowRef<'_>>();
  assert_copy::<DecodedRow<'_>>();
  assert_copy::<CellSlot>();
  assert_copy::<ExprIr<'_>>();
  assert_copy::<Token<'_>>();
  assert_copy::<TenantId>();
  assert_copy::<Tso>();
  assert_copy::<CommitTs>();

  assert_eq!(size_of::<TypeErr>(), 24, "TypeErr={}", size_of::<TypeErr>());
  assert_eq!(
    size_of::<Datum<'_>>(),
    24,
    "Datum={}",
    size_of::<Datum<'_>>()
  );
  assert_eq!(
    size_of::<OwnedDatum>(),
    24,
    "OwnedDatum={}",
    size_of::<OwnedDatum>()
  );
  assert_eq!(
    size_of::<CellSlot>(),
    24,
    "CellSlot={}",
    size_of::<CellSlot>()
  );
  assert_eq!(size_of::<Option<TenantId>>(), 8);
  assert_eq!(size_of::<Option<PrincipalId>>(), 8);
  assert_eq!(size_of::<Option<ResourceId>>(), 8);
  assert_eq!(size_of::<Option<CredentialId>>(), 8);
  assert_eq!(size_of::<Option<JobId>>(), 8);
  assert_eq!(size_of::<Option<UserOrgId>>(), 8);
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
  assert_eq!(UserOrgId::new(0), None);

  let user_org = UserOrgId::new(7).expect("non-zero");
  assert_eq!(user_org.org_id(), OrgId::new(7));

  assert!(TableId::new(0).is_static());
  assert!(TableId::new(TableId::STATIC_MAX).is_static());
  assert!(!TableId::new(TableId::USER_MIN).is_static());

  // Touch raw id wrappers to verify API parity.
  let _ = (
    DatabaseId::new(1).get(),
    SchemaId::new(2).get(),
    IndexId::new(3).get(),
    PartitionId::new(4).get(),
    ShardId::new(5).get(),
    NodeId::new(6).get(),
    PoolId::new(7).get(),
    SetId::new(8).get(),
    Epoch::new(9).get(),
    SchemaVer::new(10).get(),
    DeadlineMs::new(11).get(),
  );

  assert!(EngineId::PG.is_builtin());
  assert!(EngineId::MAIL.is_builtin());
  assert!(!EngineId::new(EngineId::OPEN_MIN).is_builtin());
  assert!(EngineId::new(EngineId::OPEN_MIN).is_open());

  let mut mask = EngineMask::EMPTY;
  assert!(mask.is_empty());
  mask.insert(EngineId::PG);
  mask.insert(EngineId::S3);
  mask.insert(EngineId::new(64)); // out-of-range id ignored cleanly
  assert!(mask.contains(EngineId::PG));
  assert!(mask.contains(EngineId::S3));
  assert!(!mask.contains(EngineId::DNS));
  assert!(!mask.contains(EngineId::new(64)));

  let other = EngineMask::one(EngineId::S3).expect("fits")
    | EngineMask::one(EngineId::MAIL).expect("fits");
  assert_eq!(mask.intersect(other).raw(), 1u64 << EngineId::S3.get());
  assert!(mask.union(other).contains(EngineId::MAIL));
  mask.remove(EngineId::PG);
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
  assert_eq!(count, 173);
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
  assert!(InetAddr::v4([10, 0, 0, 1], 33).is_err());
  assert!(InetAddr::v6([0; 16], 129).is_err());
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
  assert_eq!(timetz_cmp(8 * 3_600 * 1_000_000, 8 * 3_600, 0, 0), Ordering::Less);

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
    ColSchema {
      col_id: ColId::new(1),
      name: "id",
      ty: SqlType::Int8,
      not_null: true,
    },
    ColSchema {
      col_id: ColId::new(2),
      name: "label",
      ty: SqlType::Text,
      not_null: true,
    },
    ColSchema {
      col_id: ColId::new(3),
      name: "emb",
      ty: SqlType::Vector,
      not_null: false,
    },
  ];
  let codec = DummyRowCodec;
  let proj = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let col_id_li = [ColId::new(1), ColId::new(2), ColId::new(3)];

  let mut buf_li: Vec<Vec<u8>> = Vec::new();
  for idx in 0..8_i64 {
    let label = format!("row-{idx}");
    let vec = [idx as f32, (idx * 2) as f32];
    let datum_li = [
      Datum::Int8(idx),
      Datum::Text(&label),
      Datum::Vector(&vec),
    ];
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

struct DummyKeyCodec;

impl KeyCodec for DummyKeyCodec {
  fn encode_datum(&self, out: &mut Vec<u8>, datum: &Datum<'_>) -> TypeResult<()> {
    match datum {
      Datum::Int8(v) => {
        out.push(1);
        out.extend_from_slice(&((*v as u64) ^ (1u64 << 63)).to_be_bytes());
        Ok(())
      }
      _ => Err(TypeErr::Unsupported("only int8")),
    }
  }

  fn decode_datum<'a>(&self, bytes: &mut &'a [u8]) -> TypeResult<Datum<'a>> {
    if bytes.len() < 9 || bytes[0] != 1 {
      return Err(TypeErr::Truncated);
    }
    let raw = u64::from_be_bytes([
      bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7], bytes[8],
    ]);
    *bytes = &bytes[9..];
    Ok(Datum::Int8((raw ^ (1u64 << 63)) as i64))
  }

  fn prefix_end(&self, prefix: &[u8], out: &mut Vec<u8>) -> bool {
    let Some(pos) = prefix.iter().rposition(|b| *b != u8::MAX) else {
      return false;
    };
    out.extend_from_slice(&prefix[..pos]);
    out.push(prefix[pos] + 1);
    true
  }
}

struct SpaceTokenizer;

impl Tokenizer for SpaceTokenizer {
  fn tokenize<'a>(&self, text: &'a str, out: &mut Vec<Token<'a>>) {
    let base = text.as_ptr() as usize;
    for (pos, part) in text.split_ascii_whitespace().enumerate() {
      out.push(Token {
        text: part,
        offset: (part.as_ptr() as usize - base) as u32,
        pos: pos as u32,
      });
    }
  }
}

struct DummyBatch {
  val_li: [i32; 3],
}

impl ColumnView for DummyBatch {
  fn row_len(&self) -> usize {
    self.val_li.len()
  }

  fn col_len(&self) -> usize {
    1
  }

  fn col_ty(&self, col: usize) -> Option<SqlType> {
    (col == 0).then_some(SqlType::Int4)
  }

  fn is_null(&self, _col: usize, _row: usize) -> bool {
    false
  }

  fn is_dense(&self) -> bool {
    true
  }

  fn i32_lane(&self, col: usize) -> Option<&[i32]> {
    (col == 0).then_some(&self.val_li)
  }
}

struct DummyEval;

impl ExprEval for DummyEval {
  type Ctx<'a> = i32;

  fn eval_row<'a>(
    &self,
    ir: ExprIr<'_>,
    root: ExprId,
    _row: &RowRef<'a>,
    ctx: &Self::Ctx<'a>,
  ) -> TypeResult<OwnedDatum> {
    match ir.node(root) {
      Some(ExprNode::Bool(v)) => Ok(OwnedDatum::Bool(*v)),
      Some(ExprNode::Param(_)) => Ok(OwnedDatum::Int4(*ctx)),
      _ => Err(TypeErr::Unsupported("node")),
    }
  }

  fn eval_filter<'a>(
    &self,
    ir: ExprIr<'_>,
    root: ExprId,
    batch: &impl ColumnView,
    ctx: &Self::Ctx<'a>,
    out: &mut Vec<bool>,
  ) -> TypeResult<()> {
    let Some(ExprNode::Binary { op: BinaryOp::Gt, .. }) = ir.node(root) else {
      return Err(TypeErr::Unsupported("filter"));
    };
    let lane = batch.i32_lane(0).ok_or(TypeErr::ColumnNotFound(0))?;
    out.clear();
    out.extend(lane.iter().map(|v| *v > *ctx));
    Ok(())
  }
}

#[test]
fn codec_tokenizer_and_expr_contracts() {
  let key_codec = DummyKeyCodec;
  let mut buf = KeyBuf::new();
  key_codec
    .encode_datum(buf.as_mut_vec(), &Datum::Int8(-5))
    .expect("encode");
  let mut slice = buf.as_slice();
  assert_eq!(key_codec.decode_datum(&mut slice).expect("decode"), Datum::Int8(-5));
  assert!(slice.is_empty());

  let mut end = Vec::new();
  assert!(key_codec.prefix_end(b"ab\xff", &mut end));
  assert_eq!(end, b"ac");
  end.clear();
  assert!(!key_codec.prefix_end(b"\xff\xff", &mut end));
  assert!(!key_codec.prefix_end(b"", &mut end));

  let mut tok_li = Vec::new();
  SpaceTokenizer.tokenize("alpha  beta", &mut tok_li);
  assert_eq!(
    tok_li,
    vec![
      Token {
        text: "alpha",
        offset: 0,
        pos: 0
      },
      Token {
        text: "beta",
        offset: 7,
        pos: 1
      },
    ]
  );

  let node_li = [
    ExprNode::Column(0),
    ExprNode::Param(0),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(1),
    },
    ExprNode::Unary {
      op: UnaryOp::Not,
      arg: ExprId(2),
    },
    ExprNode::FuncCall {
      id: FuncId::new(1),
      arg_li: 0..0,
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let batch = DummyBatch { val_li: [1, 5, 9] };
  let col_id_li = [];
  let datum_li = [];
  let row = RowRef::new(&col_id_li, &datum_li);
  let eval = DummyEval;
  assert_eq!(
    eval.eval_row(ir, ExprId(1), &row, &4).expect("eval_row"),
    OwnedDatum::Int4(4)
  );
  let mut out = Vec::new();
  eval
    .eval_filter(ir, ExprId(2), &batch, &4, &mut out)
    .expect("eval_filter");
  assert_eq!(out, vec![false, true, true]);
  assert_eq!(VIEW_WORD_BIT, 64);
  assert!(BinaryOp::Gt.is_predicate());
  assert!(!BinaryOp::Add.is_predicate());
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
  assert_eq!(ks.api_v2_prefix(), [b'x', 0x12, 0x34, 0x56]);
  assert_eq!(ks.api_v2_upper_bound().as_slice(), &[b'x', 0x12, 0x34, 0x57]);

  let last = KeyspaceId::new(MAX_KEYSPACE_ID).expect("max 24-bit id");
  assert_eq!(last.api_v2_upper_bound().as_slice(), b"y");
  assert!(KeyspaceId::new(MAX_KEYSPACE_ID + 1).is_err());

  assert!(KeyspaceLayout::new("").is_err());
  assert!(KeyspaceLayout::new("bad/prefix").is_err());
  assert!(KeyspaceLayout::new("abcdefghijklm").is_err());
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
  assert!(codec.assert_keyspace_id(id).is_ok());
  assert!(
    codec
      .assert_keyspace_id(KeyspaceId::new(43).expect("valid"))
      .is_err()
  );

  let packed = codec.pack_key(b"tbl_1");
  assert_eq!(packed, [b'x', 0, 0, 42, b't', b'b', b'l', b'_', b'1']);
  assert_eq!(codec.strip_key(&packed).expect("same ks"), b"tbl_1");
  assert_eq!(codec.try_strip_key(&packed), Some(b"tbl_1".as_slice()));
  assert!(codec.contains_physical_key(&packed));

  let other = KeyspaceCodec::from_id(KeyspaceId::new(43).expect("valid")).pack_key(b"tbl_1");
  assert!(codec.strip_key(&other).is_err());
  assert_eq!(codec.try_strip_key(&other), None);
  assert!(!codec.contains_physical_key(&other));
  assert!(!codec.contains_physical_key(codec.end_key()));

  let (s1, e1) = codec.pack_range(b"a", b"");
  assert_eq!(s1, codec.pack_key(b"a"));
  assert_eq!(e1, codec.end_key());
  assert!(codec.validate_physical_range(&s1, &e1).is_ok());

  let (cs, ce) = codec.clamp_physical_bounds(b"a", b"");
  assert_eq!(cs, codec.prefix());
  assert_eq!(ce, codec.end_key());

  assert_eq!(colocation_shard_slice(b"plain").expect("non-colocated"), b"plain");
  assert_eq!(colocation_shard_slice(b"").expect("empty"), b"");
  assert_eq!(
    colocation_shard_slice(b"s\x04ten1_row_1").expect("colocated"),
    b"ten1"
  );
  assert_eq!(
    colocation_shard_slice(b"s\x04ten1_row_999").expect("colocated same shard"),
    b"ten1"
  );
  assert!(colocation_shard_slice(b"s").is_err());
  assert!(colocation_shard_slice(b"s\x00abc").is_err());
  assert!(colocation_shard_slice(b"s\x05abc").is_err());
}

//! Native `MacAddr`, `MacAddr8`, `Bit`/`VarBit`, `TsVector`, and `TsQuery` expression tests.

use core::cmp::Ordering;

use anydb_base::{
  BitRef, ColumnView, Datum, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, SqlArrayBuilder,
  SqlArrayRef, TsQueryRef, TsVectorRef, bit_cmp, encode_bit_wire,
};
use anydb_expr::{
  BinaryOp, CastContext, ColumnSink, Error, EvalCtx, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId,
  UnaryOp, can_cast, cast_datum, cast_datum_mod, datum_to_text, eval_batch_mask,
  eval_batch_project_into, eval_row,
};
use anydb_spi_type::SqlType;
use fts_kernel::{TsConfig, TsQuery, TsVector, to_tsquery, to_tsvector};

fn eval_single(node_li: &[ExprNode], arg_li: &[ExprId], root: ExprId) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(&[], &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

fn eval_cols(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_li: &[Datum<'_>],
) -> Result<OwnedDatum, Error> {
  let ir = ExprIr::new(node_li, arg_li);
  let ctx = EvalCtx::new(col_li, &[]);
  eval_row(&ir, root, &ctx).map(Datum::into_owned)
}

struct StubColView {
  ty: SqlType,
  rows: usize,
}

impl ColumnView for StubColView {
  fn row_len(&self) -> usize {
    self.rows
  }

  fn col_len(&self) -> usize {
    1
  }

  fn col_ty(&self, col: usize) -> Option<SqlType> {
    (col == 0).then_some(self.ty)
  }

  fn is_null(&self, _col: usize, _row: usize) -> bool {
    false
  }

  fn physical_row(&self, row: usize) -> Option<usize> {
    (row < self.rows).then_some(row)
  }

  fn is_dense(&self) -> bool {
    true
  }
}

#[derive(Default)]
struct DummySink {
  count: usize,
}

impl ColumnSink for DummySink {
  fn push_null(&mut self) -> Result<(), Error> {
    self.count += 1;
    Ok(())
  }

  fn push_i32(&mut self, _value: i32) -> Result<(), Error> {
    self.count += 1;
    Ok(())
  }

  fn push_i64(&mut self, _value: i64) -> Result<(), Error> {
    self.count += 1;
    Ok(())
  }

  fn push_f32(&mut self, _value: f32) -> Result<(), Error> {
    self.count += 1;
    Ok(())
  }

  fn push_f64(&mut self, _value: f64) -> Result<(), Error> {
    self.count += 1;
    Ok(())
  }
}

#[test]
fn macaddr_and_macaddr8_native_casts_ops_and_cmp() -> Result<(), Error> {
  assert!(can_cast(
    SqlType::MacAddr,
    SqlType::MacAddr8,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::MacAddr8,
    SqlType::MacAddr,
    CastContext::Implicit
  ));
  assert!(can_cast(
    SqlType::MacAddr,
    SqlType::Text,
    CastContext::Assignment
  ));
  assert!(!can_cast(
    SqlType::MacAddr,
    SqlType::Int4,
    CastContext::Explicit
  ));

  let ctx = EvalCtx::new(&[], &[]);
  let mac = cast_datum(Datum::Text("08:00:2B:01:02:03"), SqlType::MacAddr, &ctx)?;
  assert_eq!(mac, Datum::MacAddr([0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]));
  assert_eq!(datum_to_text(mac).as_deref(), Some("08:00:2b:01:02:03"));

  let mac8 = cast_datum(mac, SqlType::MacAddr8, &ctx)?;
  assert_eq!(
    mac8,
    Datum::MacAddr8([0x08, 0x00, 0x2b, 0xff, 0xfe, 0x01, 0x02, 0x03])
  );
  let back6 = cast_datum(mac8, SqlType::MacAddr, &ctx)?;
  assert_eq!(back6, mac);

  let non_eui = Datum::MacAddr8([0x08, 0x00, 0x2b, 0x11, 0x22, 0x01, 0x02, 0x03]);
  assert!(matches!(
    cast_datum(non_eui, SqlType::MacAddr, &ctx),
    Err(Error::NumericOutOfRange(_))
  ));

  let a = Datum::MacAddr([0x00, 0x11, 0x22, 0x33, 0x44, 0x55]);
  let b = Datum::MacAddr([0x00, 0x11, 0x22, 0x33, 0x44, 0x66]);
  let lt = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_eq!(
    eval_cols(&lt, &[], ExprId(2), &[a, b])?,
    OwnedDatum::Bool(true)
  );

  let and_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::BitAnd,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let m1 = Datum::MacAddr([0xff, 0x0f, 0xaa, 0x00, 0x12, 0x34]);
  let m2 = Datum::MacAddr([0x0f, 0xff, 0x55, 0xff, 0x10, 0x04]);
  assert_eq!(
    eval_cols(&and_node, &[], ExprId(2), &[m1, m2])?,
    OwnedDatum::MacAddr([0x0f, 0x0f, 0x00, 0x00, 0x10, 0x04])
  );

  let not_node = [
    ExprNode::Column(0),
    ExprNode::Unary {
      op: UnaryOp::BitNot,
      arg: ExprId(0),
    },
  ];
  assert_eq!(
    eval_cols(
      &not_node,
      &[],
      ExprId(1),
      &[Datum::MacAddr([0x00, 0xff, 0x0f, 0xf0, 0xaa, 0x55])]
    )?,
    OwnedDatum::MacAddr([0xff, 0x00, 0xf0, 0x0f, 0x55, 0xaa])
  );

  let octet_node = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::OctetLength,
      arg_li: 0..1,
    },
  ];
  assert_eq!(
    eval_cols(&octet_node, &[ExprId(0)], ExprId(1), &[a])?,
    OwnedDatum::Int4(6)
  );
  assert_eq!(
    eval_cols(&octet_node, &[ExprId(0)], ExprId(1), &[non_eui])?,
    OwnedDatum::Int4(8)
  );

  let bitlen_node = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::BitLength,
      arg_li: 0..1,
    },
  ];
  assert_eq!(
    eval_cols(&bitlen_node, &[ExprId(0)], ExprId(1), &[a])?,
    OwnedDatum::Int4(48)
  );
  assert_eq!(
    eval_cols(&bitlen_node, &[ExprId(0)], ExprId(1), &[non_eui])?,
    OwnedDatum::Int4(64)
  );
  Ok(())
}

#[test]
fn bit_and_varbit_native_casts_cmp_and_bitwise_ops() -> Result<(), Error> {
  let ctx = EvalCtx::new(&[], &[]);
  let b5 = cast_datum_mod(Datum::Int4(5), SqlType::Bit, 4, &ctx)?;
  assert!(matches!(b5, Datum::Bit(_)));
  assert_eq!(datum_to_text(b5).as_deref(), Some("0101"));

  let b_neg = cast_datum_mod(Datum::Int4(-1), SqlType::Bit, 4, &ctx)?;
  assert_eq!(datum_to_text(b_neg).as_deref(), Some("1111"));
  assert_eq!(cast_datum(b_neg, SqlType::Int4, &ctx)?, Datum::Int4(15));
  let b_i8 = cast_datum_mod(Datum::Int1(-1), SqlType::Bit, 8, &ctx)?;
  assert_eq!(cast_datum(b_i8, SqlType::Int1, &ctx)?, Datum::Int1(-1));

  // Bit(n) pads with zeros on the right; VarBit(n) truncates without padding.
  let padded = cast_datum_mod(b5, SqlType::Bit, 6, &ctx)?;
  assert_eq!(datum_to_text(padded).as_deref(), Some("010100"));
  let trunc = cast_datum_mod(padded, SqlType::VarBit, 3, &ctx)?;
  assert_eq!(datum_to_text(trunc).as_deref(), Some("010"));

  // PostgreSQL `bit_cmp` compares common MSB prefix first, then bit length.
  let wire_01 = OwnedBit::from_bits(2, &[0b0100_0000]).expect("wire 01");
  let wire_1 = OwnedBit::from_bits(1, &[0b1000_0000]).expect("wire 1");
  let wire_100 = OwnedBit::from_bits(3, &[0b1000_0000]).expect("wire 100");
  assert_eq!(bit_cmp(wire_01.as_view(), wire_1.as_view()), Ordering::Less);
  assert_eq!(
    bit_cmp(wire_1.as_view(), wire_100.as_view()),
    Ordering::Less
  );
  let lt = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_eq!(
    eval_cols(
      &lt,
      &[],
      ExprId(2),
      &[Datum::Bit(wire_01.as_view()), Datum::Bit(wire_1.as_view())]
    )?,
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval_cols(
      &lt,
      &[],
      ExprId(2),
      &[Datum::Bit(wire_1.as_view()), Datum::Bit(wire_100.as_view())]
    )?,
    OwnedDatum::Bool(true)
  );

  // Bitwise ~, &, |, #, <<, >>, ||.
  let b10 = OwnedBit::from_bits(10, &[0b1011_0011, 0b0100_0000]).expect("b10");
  let b10_mask = OwnedBit::from_bits(10, &[0b1111_0000, 0b1100_0000]).expect("b10_mask");
  let not_res = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Unary {
        op: UnaryOp::BitNot,
        arg: ExprId(0),
      },
    ],
    &[],
    ExprId(1),
    &[Datum::Bit(b10.as_view())],
  )?;
  assert_eq!(
    datum_to_text(not_res.as_datum()).as_deref(),
    Some("0100110010")
  );

  for (op, expected) in [
    (BinaryOp::BitAnd, "1011000001"),
    (BinaryOp::BitOr, "1111001111"),
    (BinaryOp::BitXor, "0100001110"),
  ] {
    let res = eval_cols(
      &[
        ExprNode::Column(0),
        ExprNode::Column(1),
        ExprNode::Binary {
          op,
          left: ExprId(0),
          right: ExprId(1),
        },
      ],
      &[],
      ExprId(2),
      &[Datum::Bit(b10.as_view()), Datum::Bit(b10_mask.as_view())],
    )?;
    assert_eq!(datum_to_text(res.as_datum()).as_deref(), Some(expected));
  }

  // Length mismatch raises an error.
  assert!(matches!(
    eval_cols(
      &[
        ExprNode::Column(0),
        ExprNode::Column(1),
        ExprNode::Binary {
          op: BinaryOp::BitAnd,
          left: ExprId(0),
          right: ExprId(1),
        },
      ],
      &[],
      ExprId(2),
      &[Datum::Bit(wire_01.as_view()), Datum::Bit(wire_1.as_view()),],
    ),
    Err(Error::InvalidArgument(_))
  ));

  let shl3 = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Int4(3),
      ExprNode::Binary {
        op: BinaryOp::Shl,
        left: ExprId(0),
        right: ExprId(1),
      },
    ],
    &[],
    ExprId(2),
    &[Datum::Bit(b10.as_view())],
  )?;
  assert_eq!(
    datum_to_text(shl3.as_datum()).as_deref(),
    Some("1001101000")
  );

  let shr3 = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Int4(3),
      ExprNode::Binary {
        op: BinaryOp::Shr,
        left: ExprId(0),
        right: ExprId(1),
      },
    ],
    &[],
    ExprId(2),
    &[Datum::Bit(b10.as_view())],
  )?;
  assert_eq!(
    datum_to_text(shr3.as_datum()).as_deref(),
    Some("0001011001")
  );

  // Concatenation of two Bit values stays native Datum::Bit.
  let cat = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::Binary {
        op: BinaryOp::Concat,
        left: ExprId(0),
        right: ExprId(1),
      },
    ],
    &[],
    ExprId(2),
    &[
      Datum::Bit(wire_01.as_view()),
      Datum::Bit(wire_100.as_view()),
    ],
  )?;
  assert!(matches!(cat, OwnedDatum::Bit(_)));
  assert_eq!(datum_to_text(cat.as_datum()).as_deref(), Some("01100"));

  // Built-ins over native Datum::Bit.
  assert_eq!(
    eval_cols(
      &[
        ExprNode::Column(0),
        ExprNode::FuncCall {
          id: FuncId::BitToInt8,
          arg_li: 0..1,
        },
      ],
      &[ExprId(0)],
      ExprId(1),
      &[b5],
    )?,
    OwnedDatum::Int8(5)
  );
  assert_eq!(
    eval_cols(
      &[
        ExprNode::Column(0),
        ExprNode::Int4(1),
        ExprNode::FuncCall {
          id: FuncId::GetBit,
          arg_li: 0..2,
        },
      ],
      &[ExprId(0), ExprId(1)],
      ExprId(2),
      &[b5],
    )?,
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    eval_cols(
      &[
        ExprNode::Column(0),
        ExprNode::FuncCall {
          id: FuncId::BitLength,
          arg_li: 0..1,
        },
      ],
      &[ExprId(0)],
      ExprId(1),
      &[Datum::Bit(b10.as_view())],
    )?,
    OwnedDatum::Int4(10)
  );
  assert_eq!(
    eval_cols(
      &[
        ExprNode::Column(0),
        ExprNode::FuncCall {
          id: FuncId::OctetLength,
          arg_li: 0..1,
        },
      ],
      &[ExprId(0)],
      ExprId(1),
      &[Datum::Bit(b10.as_view())],
    )?,
    OwnedDatum::Int4(2)
  );
  Ok(())
}

#[test]
fn tsvector_and_tsquery_native_casts_and_eval() -> Result<(), Error> {
  let ctx = EvalCtx::new(&[], &[]);
  let tsv = cast_datum(
    Datum::Text("The quick brown foxes"),
    SqlType::TsVector,
    &ctx,
  )?;
  assert!(matches!(tsv, Datum::TsVector(_)));
  let tsq = cast_datum(Datum::Text("quick & fox"), SqlType::TsQuery, &ctx)?;
  assert!(matches!(tsq, Datum::TsQuery(_)));

  // Native text rendering matches PostgreSQL display strings.
  let tsv_roundtrip = cast_datum(tsv, SqlType::Text, &ctx)?;
  assert_eq!(
    datum_to_text(tsv),
    tsv_roundtrip.as_text().map(str::to_owned)
  );
  let tsq_roundtrip = cast_datum(tsq, SqlType::Text, &ctx)?;
  assert_eq!(
    datum_to_text(tsq),
    tsq_roundtrip.as_text().map(str::to_owned)
  );

  // Native match and rank built-ins accept Datum::TsVector / Datum::TsQuery.
  let matched = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::FuncCall {
        id: FuncId::TsvectorMatch,
        arg_li: 0..2,
      },
    ],
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[tsv, tsq],
  )?;
  assert_eq!(matched, OwnedDatum::Bool(true));

  let rank = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::FuncCall {
        id: FuncId::TsRank,
        arg_li: 0..2,
      },
    ],
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[tsv, tsq],
  )?;
  assert!(matches!(rank, OwnedDatum::Float8(score) if score > 0.0));

  // Setweight, strip, concat preserve native Datum::TsVector when given Datum::TsVector.
  let weighted = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Text("A"),
      ExprNode::FuncCall {
        id: FuncId::Setweight,
        arg_li: 0..2,
      },
    ],
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[tsv],
  )?;
  assert!(matches!(weighted, OwnedDatum::TsVector(_)));

  let stripped = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::FuncCall {
        id: FuncId::Strip,
        arg_li: 0..1,
      },
    ],
    &[ExprId(0)],
    ExprId(1),
    &[weighted.as_datum()],
  )?;
  assert!(matches!(stripped, OwnedDatum::TsVector(_)));

  let raw_vec2 = to_tsvector("database engine", TsConfig::Auto)
    .encode()
    .expect("encode");
  let owned_vec2 = OwnedTsVector::from_wire(raw_vec2.into_boxed_slice()).expect("valid");
  let concated = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::FuncCall {
        id: FuncId::TsvectorConcat,
        arg_li: 0..2,
      },
    ],
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[tsv, Datum::TsVector(owned_vec2.as_view())],
  )?;
  assert!(matches!(concated, OwnedDatum::TsVector(_)));

  // Ordering and equality over native TsVector / TsQuery.
  let eq_node = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_eq!(
    eval_cols(&eq_node, &[], ExprId(2), &[tsv, tsv])?,
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval_cols(&eq_node, &[], ExprId(2), &[tsq, tsq])?,
    OwnedDatum::Bool(true)
  );

  // Batch mask and project cleanly fall back (`Ok(None)` / `Ok(false)`) for non-SIMD types.
  for ty in [
    SqlType::MacAddr,
    SqlType::MacAddr8,
    SqlType::Bit,
    SqlType::TsVector,
    SqlType::TsQuery,
  ] {
    let view = StubColView { ty, rows: 4 };
    let ir = ExprIr::from_node_li(&eq_node);
    let param = match ty {
      SqlType::MacAddr => Datum::MacAddr([1, 2, 3, 4, 5, 6]),
      SqlType::MacAddr8 => Datum::MacAddr8([1, 2, 3, 4, 5, 6, 7, 8]),
      SqlType::Bit => {
        let wire = encode_bit_wire(3, &[0b1010_0000]).expect("bit wire");
        // Verify BitRef view validation alongside batch fallback.
        let _ = BitRef::from_wire(&wire).expect("valid bit wire");
        Datum::Null
      }
      SqlType::TsVector => {
        let raw = TsVector::from_text("hello", TsConfig::Auto)
          .encode()
          .expect("vec");
        let _ = TsVectorRef::from_wire(&raw).expect("valid vec");
        Datum::Null
      }
      _ => {
        let raw = to_tsquery("hello", TsConfig::Auto).expect("q").encode();
        let _ = TsQueryRef::from_wire(&raw).expect("valid q");
        Datum::Null
      }
    };
    let mask = eval_batch_mask(&ir, ExprId(2), &view, &[param])?;
    assert_eq!(mask, None);
    let mut sink = DummySink::default();
    let projected = eval_batch_project_into(
      &ir,
      ExprId(2),
      &view,
      &[param],
      EvalPolicy::default(),
      &mut sink,
    )?;
    assert!(!projected);
    assert_eq!(sink.count, 0);
  }

  // Native array round-trip via ArrayGet and SqlArrayBuilder.
  let mut bit_arr_builder = SqlArrayBuilder::with_capacity(SqlType::Bit, 2, false, 0)?;
  let b_a = OwnedBit::from_bits(4, &[0b1010_0000]).expect("b_a");
  let b_b = OwnedBit::from_bits(4, &[0b0101_0000]).expect("b_b");
  bit_arr_builder.push_datum(Datum::Bit(b_a.as_view()))?;
  bit_arr_builder.push_datum(Datum::Bit(b_b.as_view()))?;
  let built_arr = bit_arr_builder.finish()?;
  let arr_ref = SqlArrayRef::from_bytes(built_arr.as_bytes()).expect("array ref");
  let elem = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Int4(2),
      ExprNode::FuncCall {
        id: FuncId::ArrayGet,
        arg_li: 0..2,
      },
    ],
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[Datum::Array(arr_ref)],
  )?;
  assert_eq!(datum_to_text(elem.as_datum()).as_deref(), Some("0101"));

  let q_raw = TsQuery::parse("alpha & beta").expect("q").encode();
  let owned_q = OwnedTsQuery::from_wire(q_raw.into_boxed_slice()).expect("owned q");
  let mut q_arr_builder = SqlArrayBuilder::with_capacity(SqlType::TsQuery, 1, false, 0)?;
  q_arr_builder.push_datum(Datum::TsQuery(owned_q.as_view()))?;
  let built_q_arr = q_arr_builder.finish()?;
  let q_arr_ref = SqlArrayRef::from_bytes(built_q_arr.as_bytes()).expect("q array ref");
  let q_elem = eval_single(
    &[
      ExprNode::Null,
      ExprNode::Int4(1),
      ExprNode::FuncCall {
        id: FuncId::ArrayGet,
        arg_li: 0..2,
      },
    ],
    &[ExprId(0), ExprId(1)],
    ExprId(2),
  )?;
  assert_eq!(q_elem, OwnedDatum::Null);
  let q_elem2 = eval_cols(
    &[
      ExprNode::Column(0),
      ExprNode::Int4(1),
      ExprNode::FuncCall {
        id: FuncId::ArrayGet,
        arg_li: 0..2,
      },
    ],
    &[ExprId(0), ExprId(1)],
    ExprId(2),
    &[Datum::Array(q_arr_ref)],
  )?;
  assert!(matches!(q_elem2, OwnedDatum::TsQuery(_)));
  Ok(())
}

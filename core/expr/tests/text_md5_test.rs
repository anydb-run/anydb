//! `md5(text)` built-in vectors from RFC 1321.

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{EvalCtx, ExprId, ExprIr, ExprNode, FuncId, eval_row};

fn md5(text: &'static str) -> String {
  let node_li = [
    ExprNode::Text(text),
    ExprNode::FuncCall {
      id: FuncId::Md5,
      arg_li: 0..1,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0)]);
  let ctx = EvalCtx::new(&[], &[]);
  let out: OwnedDatum = eval_row(&ir, ExprId(1), &ctx)
    .map(Datum::into_owned)
    .expect("md5 evaluates");
  out.as_datum().as_text().expect("text result").to_owned()
}

#[test]
fn md5_matches_rfc1321_vectors() {
  for (input, expected) in [
    ("", "d41d8cd98f00b204e9800998ecf8427e"),
    ("a", "0cc175b9c0f1b6a831c399e269772661"),
    ("abc", "900150983cd24fb0d6963f7d28e17f72"),
    ("message digest", "f96b697d7cb7938d525a2f31aaf161d0"),
    (
      "abcdefghijklmnopqrstuvwxyz",
      "c3fcd3d76192e4007dfb496cca67e13b",
    ),
    (
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
      "d174ab98d277d9f5a5611c2c9f419d9f",
    ),
    (
      "12345678901234567890123456789012345678901234567890123456789012345678901234567890",
      "57edf4a22be3c955ac49da2e2107b67a",
    ),
  ] {
    assert_eq!(md5(input), expected, "input {input:?}");
  }
}

#[test]
fn md5_spans_a_block_boundary() {
  const A64: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const A55: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const A56: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  assert_eq!(md5(A55), "ef1772b6dff9a122358552954ad0df65");
  assert_eq!(md5(A56), "3b0c8ac703f828b04c6c197006d17218");
  assert_eq!(md5(A64), "014842d480b571495a4a0363793f7367");
}

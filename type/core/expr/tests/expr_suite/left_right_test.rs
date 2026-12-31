//! `left`/`right` locate a prefix or suffix boundary without counting the
//! whole value.

use std::iter::repeat_n;

use anydb_base::Datum;
use anydb_expr::FuncId;

use crate::support::call_params;

fn slice(id: FuncId, value: &str, count: i64) -> String {
  let param_li = [Datum::Text(value), Datum::Int8(count)];
  let out = call_params(id, &param_li).expect("slice should succeed");
  out.as_datum().as_text().expect("text result").to_owned()
}

#[test]
fn left_and_right_handle_boundaries_on_mixed_text() {
  let text = "aé中😀b";
  let cases = [
    (FuncId::Left, 1, "a"),
    (FuncId::Left, 2, "aé"),
    (FuncId::Left, -1, "aé中😀"),
    (FuncId::Left, 0, ""),
    (FuncId::Left, 10, text),
    (FuncId::Left, -10, ""),
    (FuncId::Left, i64::MAX, text),
    (FuncId::Left, i64::MIN, ""),
    (FuncId::Right, 1, "b"),
    (FuncId::Right, 2, "😀b"),
    (FuncId::Right, -1, "é中😀b"),
    (FuncId::Right, 0, ""),
    (FuncId::Right, 10, text),
    (FuncId::Right, -10, ""),
    (FuncId::Right, i64::MAX, text),
    (FuncId::Right, i64::MIN, ""),
  ];
  for (id, count, expected) in cases {
    assert_eq!(slice(id, text, count), expected, "{id} count={count}");
  }
}

#[test]
fn left_and_right_handle_empty_and_large_values() {
  for id in [FuncId::Left, FuncId::Right] {
    for count in [1, -1, 0, i64::MAX, i64::MIN] {
      assert_eq!(slice(id, "", count), "", "{id} count={count}");
    }
  }

  let mut large = String::with_capacity(1 << 20);
  large.push('头');
  large.extend(repeat_n('x', (1 << 20) - 6));
  large.push('尾');
  assert_eq!(slice(FuncId::Left, &large, 1), "头");
  assert_eq!(slice(FuncId::Left, &large, -1), &large[..large.len() - 3]);
  assert_eq!(slice(FuncId::Right, &large, 1), "尾");
  assert_eq!(slice(FuncId::Right, &large, -1), &large[3..]);
}

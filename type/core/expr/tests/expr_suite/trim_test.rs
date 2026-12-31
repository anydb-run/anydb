//! Default trim character sets remove only ordinary spaces.

use anydb_base::Datum;
use anydb_expr::FuncId;

use crate::support::call_params;

fn trimmed(id: FuncId, value: &str, char_set: Option<&str>) -> String {
  let mut param_li = vec![Datum::Text(value)];
  if let Some(set) = char_set {
    param_li.push(Datum::Text(set));
  }
  let out = call_params(id, &param_li).expect("trim should succeed");
  out.as_datum().as_text().expect("text result").to_owned()
}

#[test]
fn default_trim_removes_only_ordinary_spaces() {
  for id in [FuncId::Btrim, FuncId::Trim] {
    assert_eq!(trimmed(id, "  x  ", None), "x");
    assert_eq!(trimmed(id, "\tx\t", None), "\tx\t");
    assert_eq!(trimmed(id, "\nx\n", None), "\nx\n");
    assert_eq!(trimmed(id, "\u{a0}x\u{a0}", None), "\u{a0}x\u{a0}");
  }

  assert_eq!(trimmed(FuncId::Ltrim, "  x  ", None), "x  ");
  assert_eq!(trimmed(FuncId::Ltrim, "\t x", None), "\t x");
  assert_eq!(trimmed(FuncId::Ltrim, "\n x", None), "\n x");
  assert_eq!(trimmed(FuncId::Ltrim, "\u{a0} x", None), "\u{a0} x");
  assert_eq!(trimmed(FuncId::Ltrim, "x\t ", None), "x\t ");

  assert_eq!(trimmed(FuncId::Rtrim, "  x  ", None), "  x");
  assert_eq!(trimmed(FuncId::Rtrim, "x\t ", None), "x\t");
  assert_eq!(trimmed(FuncId::Rtrim, "x \t", None), "x \t");
  assert_eq!(trimmed(FuncId::Rtrim, "x \n", None), "x \n");
  assert_eq!(trimmed(FuncId::Rtrim, "x \u{a0}", None), "x \u{a0}");
  assert_eq!(trimmed(FuncId::Rtrim, " x\t", None), " x\t");
}

#[test]
fn explicit_char_set_controls_removed_characters() {
  for id in [FuncId::Btrim, FuncId::Trim] {
    assert_eq!(trimmed(id, "\tx\t", Some("\t")), "x");
    assert_eq!(trimmed(id, " x ", Some("\t")), " x ");
  }
  assert_eq!(trimmed(FuncId::Ltrim, "\tx\t", Some("\t")), "x\t");
  assert_eq!(trimmed(FuncId::Rtrim, "\tx\t", Some("\t")), "\tx");
  assert_eq!(trimmed(FuncId::Rtrim, "x\t", Some("\t")), "x");
  assert_eq!(trimmed(FuncId::Rtrim, "x\t", None), "x\t");
}

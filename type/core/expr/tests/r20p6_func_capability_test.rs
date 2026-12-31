//! Tests for `FuncId::purity`.

use anydb_expr::{FuncId, FuncPurity, RoutineId};

#[test]
fn func_purity_classifies_core_categories() {
  for id in [
    FuncId::Rtrim,
    FuncId::Ltrim,
    FuncId::Btrim,
    FuncId::Trim,
    FuncId::Lower,
    FuncId::Upper,
    FuncId::Length,
    FuncId::CharLength,
    FuncId::OctetLength,
    FuncId::BitLength,
    FuncId::Substr,
    FuncId::Substring,
    FuncId::Position,
    FuncId::Strpos,
    FuncId::Reverse,
    FuncId::Left,
    FuncId::Right,
    FuncId::StartsWith,
    FuncId::Ascii,
    FuncId::Ceil,
    FuncId::Floor,
    FuncId::Sign,
  ] {
    assert_eq!(id.purity(), FuncPurity::PureTotal, "{id} must be PureTotal");
    assert!(id.is_pure_total(), "{id} must report is_pure_total");
  }

  for id in [
    FuncId::Abs,
    FuncId::Mod,
    FuncId::Sqrt,
    FuncId::Ln,
    FuncId::Log,
    FuncId::Log10,
    FuncId::SplitPart,
    FuncId::RegexpReplace,
    FuncId::Decode,
    FuncId::Encode,
    FuncId::Chr,
  ] {
    assert_eq!(
      id.purity(),
      FuncPurity::PureFallible,
      "{id} must be PureFallible"
    );
    assert!(!id.is_pure_total(), "{id} must not report is_pure_total");
  }

  for id in [
    FuncId::Now,
    FuncId::CurrentDate,
    FuncId::CurrentTimestamp,
    FuncId::DateTrunc,
    FuncId::Extract,
    FuncId::DatePart,
    FuncId::User,
    FuncId::SysContext,
  ] {
    assert_eq!(id.purity(), FuncPurity::Stable, "{id} must be Stable");
    assert!(!id.is_pure_total());
  }

  for id in [
    FuncId::Random,
    FuncId::ClockTimestamp,
    FuncId::UuidV4,
    FuncId::UuidV7,
    FuncId::GenRandomUuid,
    FuncId::Sleep,
    FuncId::Notify,
  ] {
    assert_eq!(id.purity(), FuncPurity::Volatile, "{id} must be Volatile");
    assert!(!id.is_pure_total());
  }

  assert_eq!(FuncId::ExtFunc.purity(), FuncPurity::System);
  assert!(!FuncId::ExtFunc.is_pure_total());
  if let Some(rid) = RoutineId::new(42) {
    assert_eq!(FuncId::SqlUdf(rid).purity(), FuncPurity::System);
    assert!(!FuncId::SqlUdf(rid).is_pure_total());
  }
}

//! Billing projection schema, fixed-point decimals and integer parsers.

use core::str::from_utf8;

/// Billing status: confirmed usage without a price quote yet.
pub const STATUS_PENDING: &str = "pending";
/// Billing status: confirmed zero fee.
pub const STATUS_ZERO: &str = "zero";
/// Billing status: confirmed positive fee.
pub const STATUS_PRICED: &str = "priced";

/// Top-level fields of one billing projection row.
pub const BILL_FIELD_LI: [&str; 9] = [
  "status",
  "usage_as_of_ms",
  "usage_version",
  "settlement_version",
  "currency",
  "amount",
  "user_detail",
  "upstream",
  "downstream",
];

/// Fields of one per-user fee detail.
pub const USER_BILL_FIELD_LI: [&str; 3] = ["user", "currency", "amount"];

/// Fields of one currency and amount pair.
pub const MONEY_FIELD_LI: [&str; 2] = ["currency", "amount"];

/// Fields of one payment record.
pub const PAYMENT_FIELD_LI: [&str; 3] = ["transaction", "currency", "amount"];

/// Parses one canonical unsigned 64-bit decimal without leading zeros or signs.
#[must_use]
pub fn parse_u64(raw: &[u8]) -> Option<u64> {
  if raw.is_empty() || raw.len() > 20 || !raw.iter().all(u8::is_ascii_digit) {
    return None;
  }
  if raw.len() > 1 && raw[0] == b'0' {
    return None;
  }
  from_utf8(raw).ok()?.parse().ok()
}

/// Parses one canonical positive unsigned 64-bit decimal.
#[must_use]
pub fn parse_nonzero_u64(raw: &[u8]) -> Option<u64> {
  parse_u64(raw).filter(|&value| value != 0)
}

/// Parses one canonical positive unsigned 32-bit decimal.
#[must_use]
pub fn parse_nonzero_u32(raw: &[u8]) -> Option<u32> {
  parse_nonzero_u64(raw).and_then(|value| u32::try_from(value).ok())
}

/// Whether a UTC billing month is valid (`YYYYMM`).
#[must_use]
pub fn valid_month(month: u32) -> bool {
  (100001..=999912).contains(&month) && (1..=12).contains(&(month % 100))
}

/// Whether a base currency is a three-letter uppercase ISO style code.
#[must_use]
pub fn valid_currency(currency: &str) -> bool {
  currency.len() == 3 && currency.bytes().all(|byte| byte.is_ascii_uppercase())
}

/// Canonical non-negative fixed-point decimal without exponent notation.
#[must_use]
pub fn canonical_decimal(text: &str) -> Option<String> {
  if text.is_empty() {
    return None;
  }
  let (int_part, frac_part) = match text.split_once('.') {
    Some((int_part, frac_part)) => {
      if frac_part.is_empty() || frac_part.contains('.') {
        return None;
      }
      (int_part, Some(frac_part))
    }
    None => (text, None),
  };
  if int_part.is_empty() || !int_part.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  if let Some(frac) = frac_part
    && !frac.bytes().all(|byte| byte.is_ascii_digit())
  {
    return None;
  }
  let int_part = int_part.trim_start_matches('0');
  let int_part = if int_part.is_empty() { "0" } else { int_part };
  let frac_part = frac_part.unwrap_or("").trim_end_matches('0');
  if frac_part.is_empty() {
    return Some(int_part.to_owned());
  }
  Some([int_part, ".", frac_part].concat())
}

/// Whether a canonical decimal is exactly zero.
#[must_use]
pub fn decimal_is_zero(canonical: &str) -> bool {
  canonical == "0"
}

/// Whether `text` is already in canonical non-negative fixed-point form.
#[must_use]
pub fn valid_canonical_decimal(text: &str) -> bool {
  canonical_decimal(text).as_deref() == Some(text)
}

/// Whether a currency and amount pair is valid and canonical.
#[must_use]
pub fn valid_money(currency: &str, amount: &str) -> bool {
  valid_currency(currency) && valid_canonical_decimal(amount)
}

/// Whether a transaction identifier is bounded and free of control characters.
#[must_use]
pub fn valid_transaction(transaction: &str) -> bool {
  !transaction.is_empty() && transaction.len() <= 256 && !transaction.chars().any(char::is_control)
}

/// One currency and amount pair read from a billing projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MoneyView<'a> {
  /// Currency code.
  pub currency: &'a str,
  /// Canonical amount.
  pub amount: &'a str,
}

/// One per-user fee detail read from a billing projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UserBillView<'a> {
  /// User identifier.
  pub user: u64,
  /// Currency code.
  pub currency: &'a str,
  /// Canonical amount.
  pub amount: &'a str,
}

/// Complete field view of one billing projection row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BillRow<'a> {
  /// Pricing status.
  pub status: &'a str,
  /// Usage cutoff in milliseconds.
  pub usage_as_of_ms: u64,
  /// Usage version source.
  pub usage_source: u64,
  /// Usage version org.
  pub usage_org: u64,
  /// Usage version month.
  pub usage_month: u32,
  /// Usage version cutoff in milliseconds.
  pub usage_version_as_of_ms: u64,
  /// Usage version revision.
  pub usage_revision: u64,
  /// Settlement version.
  pub settlement_version: u64,
  /// Base currency.
  pub currency: Option<&'a str>,
  /// Base amount.
  pub amount: Option<&'a str>,
  /// Sorted per-user fee breakdown.
  pub user_detail: &'a [UserBillView<'a>],
  /// Optional upstream fee.
  pub upstream: Option<MoneyView<'a>>,
  /// Optional downstream price.
  pub downstream: Option<MoneyView<'a>>,
}

/// Validates the complete billing projection schema.
#[must_use]
pub fn check_bill(row: &BillRow<'_>) -> bool {
  if row.settlement_version == 0
    || row.usage_as_of_ms == 0
    || row.usage_source == 0
    || row.usage_org == 0
    || !valid_month(row.usage_month)
    || row.usage_as_of_ms != row.usage_version_as_of_ms
  {
    return false;
  }
  match row.status {
    STATUS_PENDING => {
      if row.currency.is_some()
        || row.amount.is_some()
        || !row.user_detail.is_empty()
        || row.upstream.is_some()
        || row.downstream.is_some()
      {
        return false;
      }
    }
    STATUS_ZERO | STATUS_PRICED => {
      let (Some(currency), Some(amount)) = (row.currency, row.amount) else {
        return false;
      };
      if !valid_money(currency, amount) || decimal_is_zero(amount) != (row.status == STATUS_ZERO) {
        return false;
      }
    }
    _ => return false,
  }
  if row
    .user_detail
    .windows(2)
    .any(|pair| pair[0].user >= pair[1].user)
  {
    return false;
  }
  if row
    .user_detail
    .iter()
    .any(|detail| !valid_money(detail.currency, detail.amount))
  {
    return false;
  }
  row
    .upstream
    .iter()
    .chain(row.downstream.iter())
    .all(|money| valid_money(money.currency, money.amount))
}

/// Validates one payment record.
#[must_use]
pub fn check_payment(transaction: &str, currency: &str, amount: &str) -> bool {
  valid_transaction(transaction) && valid_money(currency, amount)
}

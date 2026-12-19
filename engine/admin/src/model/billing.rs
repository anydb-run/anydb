//! Billing, payment, and persisted row models.

use super::*;

/// Per-user fee detail inside one bill row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserBill {
  /// User identifier.
  pub user: u64,
  /// Three-letter uppercase ISO currency code.
  pub currency: String,
  /// Canonical non-negative decimal amount.
  pub amount: Decimal,
}

/// Pricing state of one whole-database bill entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BillStatus {
  /// Confirmed usage exists but no quote has been published.
  Pending,
  /// Confirmed zero fee.
  Zero,
  /// Confirmed positive fee.
  Priced,
}

impl BillStatus {
  /// Canonical lowercase status string.
  #[must_use]
  pub const fn text(self) -> &'static str {
    match self {
      Self::Pending => STATUS_PENDING,
      Self::Zero => STATUS_ZERO,
      Self::Priced => STATUS_PRICED,
    }
  }
}

/// One cumulative whole-database bill referencing a confirmed usage version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bill {
  /// Pricing status.
  pub status: BillStatus,
  /// Usage cutoff in UTC milliseconds.
  pub usage_as_of_ms: u64,
  /// Confirmed usage version reference.
  pub usage_version: UsageVersion,
  /// Monotonic settlement version.
  pub settlement_version: u64,
  /// Optional currency code (required when `Zero` or `Priced`).
  pub currency: Option<String>,
  /// Optional decimal amount (required when `Zero` or `Priced`).
  pub amount: Option<Decimal>,
  /// Optional per-user breakdown.
  #[serde(default)]
  pub user_detail: Vec<UserBill>,
  /// Optional upstream fee.
  #[serde(default)]
  pub upstream: Option<Money>,
  /// Optional downstream price.
  #[serde(default)]
  pub downstream: Option<Money>,
}

impl Bill {
  /// Validates the bill record against `org` and `month`.
  pub fn check(&self, org: u64, month: u32) -> Result<()> {
    if !valid_month(month)
      || self.settlement_version == 0
      || self.usage_as_of_ms == 0
      || self.usage_as_of_ms != self.usage_version.as_of_ms
    {
      return Err(Error::Snapshot);
    }
    self.usage_version.check(org, month)?;
    let detail_li: Vec<UserBillView<'_>> = self
      .user_detail
      .iter()
      .map(|detail| UserBillView {
        user: detail.user,
        currency: &detail.currency,
        amount: detail.amount.as_str(),
      })
      .collect();
    let upstream = self.upstream.as_ref().map(|money| MoneyView {
      currency: &money.currency,
      amount: money.amount.as_str(),
    });
    let downstream = self.downstream.as_ref().map(|money| MoneyView {
      currency: &money.currency,
      amount: money.amount.as_str(),
    });
    let row = BillRow {
      status: self.status.text(),
      usage_as_of_ms: self.usage_as_of_ms,
      usage_source: self.usage_version.source,
      usage_org: self.usage_version.org,
      usage_month: self.usage_version.month,
      usage_version_as_of_ms: self.usage_version.as_of_ms,
      usage_revision: self.usage_version.revision,
      settlement_version: self.settlement_version,
      currency: self.currency.as_deref(),
      amount: self.amount.as_ref().map(Decimal::as_str),
      user_detail: &detail_li,
      upstream,
      downstream,
    };
    if !check_bill(&row) {
      return Err(Error::Snapshot);
    }
    Ok(())
  }
}

/// One actual payment record keyed by its transaction identifier.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Payment {
  /// Upstream payment transaction identifier.
  pub transaction: String,
  /// Three-letter uppercase ISO currency code.
  pub currency: String,
  /// Canonical non-negative decimal amount.
  pub amount: Decimal,
}

impl Payment {
  /// Validates payment identity and monetary fields.
  pub fn check(&self) -> Result<()> {
    if !check_payment(&self.transaction, &self.currency, self.amount.as_str()) {
      return Err(Error::Snapshot);
    }
    Ok(())
  }
}

/// Row returned when scanning published usage manifests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageManifestRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// Canonical `<engine>:<db_id>` field.
  pub field: String,
  /// Manifest payload.
  pub manifest: UsageManifest,
}

/// Row returned when scanning published user usage details.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UsageDetailRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// User identifier.
  pub user_id: u64,
  /// Canonical `<engine>:<db_id>` field.
  pub field: String,
  /// Detail payload.
  pub detail: UsageDetail,
}

/// Row returned when scanning published bills.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BillEntryRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// Canonical `<engine>:<db_id>` field.
  pub field: String,
  /// Bill payload.
  pub bill: Bill,
}

/// Row returned when scanning published payments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PaymentEntryRow {
  /// Organization identifier.
  pub org_id: u64,
  /// UTC billing month (`YYYYMM`).
  pub month: u32,
  /// Transaction identifier.
  pub transaction: String,
  /// Payment payload.
  pub payment: Payment,
}

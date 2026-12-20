#![cfg_attr(docsrs, feature(doc_cfg))]

//! Protocol-agnostic admin control plane, `<prefix>_sys` admin table layouts
//! (`208..=215`), and TiKV implementation shared across database engines.

pub mod codec;
pub mod error;
pub mod key;
pub mod model;
pub mod rule;
pub mod spi;
pub mod tikv;

pub use error::{Error, Result};
pub use key::{
  SYS_ADMIN_ACCOUNT_FROZEN, SYS_ADMIN_BILL, SYS_ADMIN_GROUP, SYS_ADMIN_GROUP_ORG,
  SYS_ADMIN_GROUP_USER, SYS_ADMIN_ORG_WEIGHT, SYS_ADMIN_PAYMENT, SYS_ADMIN_USAGE_PUB,
};
pub use model::{
  AccountFrozen, AdminIdentity, Bill, BillEntryRow, BillStatus, CpuGroup, DbGrantView, DbView,
  Decimal, Money, MutationCommit, OrgCpuGroup, OrgView, Page, Payment, PaymentEntryRow,
  UsageDetail, UsageDetailRow, UsageField, UsageGapStatus, UsageManifest, UsageManifestRow,
  UsageReading, UsageVersion, UserBill, UserCpuGroup, UserView,
};
pub use rule::{DEFAULT_GROUP, DEFAULT_GROUP_LI};
pub use spi::{
  AdminPlaneSpi, BillAdminSpi, FrozenAdminSpi, GroupAdminSpi, OrgAdminSpi, UsageAdminSpi,
  UsageManifestDetail, UserAdminSpi,
};
pub use tikv::TiKvAdminPlane;

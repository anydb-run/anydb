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
pub use key::{SYS_ADMIN_ACCOUNT_FROZEN, SYS_ADMIN_USAGE_PUB};
pub use model::{
  AccountFrozen, AdminIdentity, DbGrantView, DbView, MutationCommit, OrgView, Page, UsageDetail,
  UsageDetailRow, UsageField, UsageGapStatus, UsageManifest, UsageManifestRow, UsageReading,
  UserView,
};
pub use spi::{
  AdminPlaneSpi, FrozenAdminSpi, OrgAdminSpi, UsageAdminSpi, UsageManifestDetail, UserAdminSpi,
};
pub use tikv::TiKvAdminPlane;

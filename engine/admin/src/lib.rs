#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

//! Protocol-agnostic admin control plane over R03 static tables (`anydb_rel_sys`)
//! and capability-driven `SessionIdentity` + `CapMask` authorization.

pub mod codec;
pub mod error;
pub mod key;
pub mod kv;
pub mod model;
pub mod rule;
pub mod spi;

pub use error::{Error, Result};
pub use kv::KvAdminPlane;
pub use model::{
  AccountFrozen, AdminIdentity, CAP_PLATFORM_ADMIN, CAP_TENANT_ADMIN, CAP_VIEW, DbEngine,
  DbGrantView, DbReceipt, DbRequest, DbResourceState, DbView, MutationCommit, OrgView, Page,
  UsageDetail, UsageDetailRow, UsageField, UsageGapStatus, UsageManifest, UsageManifestRow,
  UsageReading, UserView,
};
pub use spi::{
  AdminPlaneSpi, FrozenAdminSpi, OrgAdminSpi, UsageAdminSpi, UsageManifestDetail, UserAdminSpi,
};

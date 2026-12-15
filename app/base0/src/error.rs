use anydb_admin::error::Error as AdminError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
  #[error("the site, origin or upstream organization does not match the billing route")]
  Route,
  #[error("the provisioning receipt does not match the authenticated source")]
  Receipt,
  #[error("a database in the upstream catalog has no local project binding")]
  Unattributed,
  #[error("the upstream catalog is malformed or changed during pagination")]
  Catalog,
  #[error("invalid or duplicate database or principal in the billing manifest")]
  Manifest,
  #[error("the database or database user has no published entry")]
  Missing,
  #[error("the database or database user is awaiting a reading")]
  Pending,
  #[error("inconsistent database name or reading timestamp")]
  Snapshot,
  #[error(transparent)]
  Reader(#[from] AdminError),
}

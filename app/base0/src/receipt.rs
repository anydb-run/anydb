//! Authenticated database creation receipts bound to one local project.
use base0_trait::router::Route;
use site_db::{
  SiteDb,
  bill::{Resource, error::SyncError},
  raw::OrgProjectRaw,
};

use crate::{AnyDbSource, error::Error};

/// A receipt issued after the trusted provisioner verified the upstream source.
#[derive(Clone, Copy, Debug)]
pub struct Receipt<'a> {
  pub site_id: u64,
  pub origin: u64,
  pub instance: u64,
  pub upstream_org: u64,
  pub engine: &'a str,
  pub db_id: u64,
  pub ref_id: Option<u64>,
}

impl AnyDbSource<'_> {
  /// Bind a verified receipt to one project. Replays succeed only for the same project and reference.
  pub async fn bind<R: OrgProjectRaw>(
    &self,
    route: &Route<SiteDb<R>>,
    actor: u64,
    local_org: u64,
    project: u64,
    receipt: &Receipt<'_>,
  ) -> Result<(), SyncError<R::Err, Error>> {
    if receipt.site_id != route.site_id
      || receipt.origin != self.origin
      || receipt.instance != self.instance
      || receipt.upstream_org == 0
      || receipt.upstream_org != self.reader.org_id()
      || receipt.db_id == 0
      || receipt.engine.trim().is_empty()
      || receipt.engine.contains(':')
      || local_org == 0
      || project == 0
    {
      return Err(SyncError::Source(Error::Receipt));
    }
    let r = Resource {
      origin: receipt.origin,
      engine: receipt.engine,
      db_id: receipt.db_id,
    };
    route
      .db
      .project()
      .bind(actor, local_org, project, r, receipt.ref_id)
      .await?;
    Ok(())
  }
}

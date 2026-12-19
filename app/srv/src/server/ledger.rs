//! Trusted monthly billing projection. Run off the request path after all
//! writers covering this database have confirmed the requested interval.
use core::{future::Future, result::Result as CoreResult};
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use anydb_admin_core::{
  AdminIdentity, Error as AdminError, UsageAdminSpi, UsageGapStatus, UsageReading,
  rule::usage::scope_through_hour,
};
use anydb_admin_core::spi::UsagePendingReq;
use anydb_base::{
  DatabaseId, EngineKind, GuardedError, OrgId, RoleId, RoleScope, TimeoutBudget, UserId, guarded,
  tso_physical_ms,
};
use anydb_kv::KvClient;
use anydb_org::{DEFAULT_ORG, DbInstall, DbReceipt, DbReservation, Error, seed_org_id};
use anydb_usage::{
  Error as UsageError, GapEvidence, GapRecovery, HOUR_MS, OperatorIdentity, RecoveryReport,
  StorageState, TiKvUsageStore, UsageOwner, UsageStore as _,
};
use hio::sync::AbortToken;

use crate::error::{Error as ServerError, Result};

/// Maximum resources requested from one directory page.
const DIRECTORY_PAGE_CNT: u32 = 64;

/// Failure raised while reading the directory or publishing a snapshot.
#[derive(Debug, thiserror::Error)]
pub enum PublishError {
  /// Usage store or source progress failure.
  #[error(transparent)]
  Usage(#[from] UsageError),
  /// Ledger publication rejection.
  #[error(transparent)]
  Admin(#[from] AdminError),
  /// Trusted directory read failure.
  #[error(transparent)]
  Org(#[from] anydb_org::Error),
}

/// Result alias of ledger publication.
pub type PublishResult<T> = CoreResult<T, PublishError>;

impl From<PublishError> for ServerError {
  fn from(error: PublishError) -> Self {
    match error {
      PublishError::Usage(error) => Self::Usage(error),
      PublishError::Admin(error) => Self::Admin(error),
      PublishError::Org(error) => Self::Server(error.to_string()),
    }
  }
}

/// Builds the trusted platform system identity used by the background publisher.
#[must_use]
pub fn platform_identity() -> AdminIdentity {
  AdminIdentity {
    org_id: seed_org_id(DEFAULT_ORG),
    org_name: DEFAULT_ORG.to_owned(),
    role_id: RoleId::new(1),
    role_name: "system".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: true,
  }
}

/// Cursor of one trusted directory page ordered by `(org, db)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ResourceCursor {
  /// Organization owning the next resource.
  pub org: u64,
  /// Database identifier of the next resource.
  pub db: u64,
}

/// One trusted directory resource ready for billing publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryResource {
  /// Directory-verified database receipt.
  pub receipt: DbReceipt,
  /// Whether retirement has started for this generation.
  pub retired: bool,
}

/// One trusted source binding resolved by the directory itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DirectoryBinding {
  /// Trusted upstream source.
  pub source: u64,
  /// Upstream binding that resolved to the organization.
  pub binding: u64,
  /// Organization owning the binding.
  pub org: u64,
}

/// One page of trusted directory resources.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DirectoryPage {
  /// Resources of this page.
  pub entry_li: Vec<DirectoryResource>,
  /// Source bindings observed while reading this page.
  pub binding_li: Vec<DirectoryBinding>,
  /// Cursor for the next page.
  pub next: Option<ResourceCursor>,
}

/// Paginated trusted directory source including active and retiring resources.
pub trait ResourceDirectory {
  /// Reads one page after `after`, ordered by `(org, db)`.
  fn page(
    &self,
    after: Option<ResourceCursor>,
    limit: u32,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = PublishResult<DirectoryPage>>;
}

/// Lookup seam verifying a caller-supplied database receipt against the directory.
pub trait DirectoryLookup {
  /// Resolves the organization id bound to `(source, binding)`.
  fn lookup_org(
    &self,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = PublishResult<Option<u64>>>;

  /// Resolves the database receipt bound to a creation request ticket.
  fn lookup_db(
    &self,
    source: u64,
    binding: u64,
    namespace: u64,
    ticket: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = PublishResult<Option<DbReceipt>>>;
}

/// Database receipt verified against the trusted directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedDb {
  receipt: DbReceipt,
}

impl VerifiedDb {
  /// Verifies `request` against `directory` before any ledger write runs.
  pub async fn resolve<D: DirectoryLookup>(
    directory: &D,
    request: &DbReceipt,
    budget: TimeoutBudget,
  ) -> PublishResult<Self> {
    let res = &request.resource.reservation;
    if res.source == 0
      || res.binding == 0
      || res.ticket == 0
      || res.org_id.get() == 0
      || receipt_invalid(request)
    {
      return Err(AdminError::Conflict("invalid database receipt").into());
    }
    let org = directory
      .lookup_org(res.source, res.binding, budget)
      .await?
      .ok_or(AdminError::Conflict("missing bound organization"))?;
    let resolved = directory
      .lookup_db(res.source, res.binding, res.namespace, res.ticket, budget)
      .await?
      .ok_or(AdminError::Conflict("missing directory database receipt"))?;
    let resolved_res = &resolved.resource.reservation;
    if org == 0
      || resolved_res.org_id.get() != org
      || resolved_res.source != res.source
      || resolved_res.binding != res.binding
      || resolved_res.namespace != res.namespace
      || resolved_res.ticket != res.ticket
      || resolved_res.org_id != res.org_id
      || resolved.resource.db_id != request.resource.db_id
      || resolved.resource.user_id != request.resource.user_id
      || resolved.resource.role_id != request.resource.role_id
      || resolved_res.engine != res.engine
      || resolved.login != request.login
      || resolved.org_name != request.org_name
    {
      return Err(AdminError::Conflict("database receipt does not match directory").into());
    }
    Ok(Self { receipt: resolved })
  }

  /// Verified directory receipt.
  #[must_use]
  pub const fn receipt(&self) -> &DbReceipt {
    &self.receipt
  }
}

fn receipt_invalid(receipt: &DbReceipt) -> bool {
  let res = &receipt.resource.reservation;
  receipt.resource.db_id.get() == 0
    || receipt.resource.user_id.get() == 0
    || receipt.resource.role_id.get() == 0
    || res.name.is_empty()
    || receipt.org_name.is_empty()
    || receipt.login.is_empty()
}

/// One deduplicated resource identity of a publication pass.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ResourceKey {
  source: u64,
  org: u64,
  engine: EngineKind,
  db: u64,
}

impl<B: KvClient + Clone + 'static> ResourceDirectory for anydb_org::TiKvOrgStore<B> {
  async fn page(
    &self,
    after: Option<ResourceCursor>,
    limit: u32,
    budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PublishResult<DirectoryPage> {
    let page = self
      .list_billing_resource_li(
        after.map(|cursor| anydb_org::BillingCursor {
          org_id: OrgId::new(cursor.org),
          db_id: DatabaseId::new(cursor.db),
        }),
        limit,
        budget,
      )
      .await?;
    Ok(DirectoryPage {
      binding_li: page
        .entry_li
        .iter()
        .map(|resource| DirectoryBinding {
          source: resource.source,
          binding: resource.binding,
          org: resource.org_id.get(),
        })
        .collect(),
      entry_li: page
        .entry_li
        .into_iter()
        .map(|resource| DirectoryResource {
          receipt: DbReceipt {
            resource: DbInstall {
              reservation: DbReservation {
                org_id: resource.org_id,
                token: resource.generation,
                engine: resource.engine,
                name: resource.name,
                source: resource.source,
                binding: resource.binding,
                namespace: resource.namespace,
                ticket: resource.ticket,
              },
              db_id: resource.db_id,
              user_id: resource.user_id,
              role_id: resource.role_id,
              ready: !resource.retired,
            },
            org_name: resource.org_name,
            login: format!("db_{}", resource.db_id.get()).into(),
          },
          retired: resource.retired,
        })
        .collect(),
      next: page.next_after.map(|cursor| ResourceCursor {
        org: cursor.org_id.get(),
        db: cursor.db_id.get(),
      }),
    })
  }
}

/// Source and binding pair identifying one organization.
type OrgBindingKey = (u64, u64);
/// Source, binding, namespace and ticket identifying one database request.
type DbTicketKey = (u64, u64, u64, u64);

/// Directory snapshot built from one complete paginated pass.
struct SnapshotDirectory {
  org_map: BTreeMap<OrgBindingKey, u64>,
  db_map: BTreeMap<DbTicketKey, DbReceipt>,
}

impl SnapshotDirectory {
  fn new(
    resource_li: &[DirectoryResource],
    binding_li: &[DirectoryBinding],
  ) -> PublishResult<Self> {
    let mut org_map = BTreeMap::new();
    for binding in binding_li {
      if binding.source == 0 || binding.binding == 0 || binding.org == 0 {
        return Err(AdminError::Conflict("invalid directory binding").into());
      }
      let binding_key = (binding.source, binding.binding);
      if let Some(&org) = org_map.get(&binding_key) {
        if org != binding.org {
          return Err(AdminError::Conflict("directory binding conflict").into());
        }
      } else {
        org_map.insert(binding_key, binding.org);
      }
    }
    let mut db_map = BTreeMap::new();
    for resource in resource_li {
      let receipt = &resource.receipt;
      let res = &receipt.resource.reservation;
      let binding_key = (res.source, res.binding);
      if org_map.get(&binding_key) != Some(&res.org_id.get()) {
        return Err(AdminError::Conflict("directory resource org mismatch").into());
      }
      let db_key = (res.source, res.binding, res.namespace, res.ticket);
      if let Some(prior) = db_map.get(&db_key) {
        if prior != receipt {
          return Err(AdminError::Conflict("directory ticket conflict").into());
        }
        continue;
      }
      db_map.insert(db_key, receipt.clone());
    }
    Ok(Self { org_map, db_map })
  }
}

impl DirectoryLookup for SnapshotDirectory {
  async fn lookup_org(
    &self,
    source: u64,
    binding: u64,
    _budget: TimeoutBudget,
  ) -> PublishResult<Option<u64>> {
    Ok(self.org_map.get(&(source, binding)).copied())
  }

  async fn lookup_db(
    &self,
    source: u64,
    binding: u64,
    namespace: u64,
    ticket: u64,
    _budget: TimeoutBudget,
  ) -> PublishResult<Option<DbReceipt>> {
    Ok(
      self
        .db_map
        .get(&(source, binding, namespace, ticket))
        .cloned(),
    )
  }
}

impl<B: KvClient + Clone + 'static> DirectoryLookup for anydb_org::TiKvOrgStore<B> {
  async fn lookup_org(
    &self,
    source: u64,
    binding: u64,
    budget: TimeoutBudget,
  ) -> PublishResult<Option<u64>> {
    Ok(
      self
        .lookup_bound_org(source, binding, budget)
        .await?
        .map(OrgId::get),
    )
  }

  async fn lookup_db(
    &self,
    source: u64,
    binding: u64,
    namespace: u64,
    ticket: u64,
    budget: TimeoutBudget,
  ) -> PublishResult<Option<DbReceipt>> {
    Ok(
      self
        .lookup_db(
          anydb_org::DbRequest {
            source,
            binding,
            namespace,
            ticket,
          },
          budget,
        )
        .await?,
    )
  }
}

/// One failed batch that must be retried before a scheduler advances.
#[derive(Clone, Debug)]
struct RetryBatch {
  receipt: DbReceipt,
  end_hour: u64,
}

/// Summary of one automatic directory publication pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PublishReport {
  /// Deduplicated resources read from the directory.
  pub resource_cnt: usize,
  /// Resources registered as pending before publication.
  pub pending_cnt: usize,
  /// Resources whose confirmed snapshot changed.
  pub published_cnt: usize,
  /// Resources without a confirmed engine hour yet.
  pub skipped_cnt: usize,
  /// Retiring resources included in this pass.
  pub retired_cnt: usize,
  /// Retried batches discarded because publication reported a conflict.
  pub retry_conflict_cnt: usize,
}

/// Publishes trusted directory resources through their confirmed engine hours.
#[derive(Debug, Default)]
pub struct UsagePublisher {
  retry: Option<RetryBatch>,
}

/// Reads the complete trusted directory and builds one immutable snapshot.
async fn scan_directory<D: ResourceDirectory>(
  directory: &D,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> PublishResult<(BTreeMap<ResourceKey, DirectoryResource>, SnapshotDirectory)> {
  let mut resource_map = BTreeMap::<ResourceKey, DirectoryResource>::new();
  let mut binding_li = Vec::new();
  let mut after = None;
  let mut previous = None;
  loop {
    let page = directory
      .page(after, DIRECTORY_PAGE_CNT, budget, abort)
      .await?;
    binding_li.extend(page.binding_li);
    for resource in page.entry_li {
      let res = &resource.receipt.resource.reservation;
      let key = ResourceKey {
        source: res.source,
        org: res.org_id.get(),
        engine: res.engine,
        db: resource.receipt.resource.db_id.get(),
      };
      resource_map.insert(key, resource);
    }
    let Some(next) = page.next else {
      break;
    };
    if after == Some(next) || previous == Some(next) {
      return Err(AdminError::Conflict("directory pagination cursor did not advance").into());
    }
    previous = after;
    after = Some(next);
  }
  let entry_li: Vec<_> = resource_map.values().cloned().collect();
  let snapshot = SnapshotDirectory::new(&entry_li, &binding_li)?;
  Ok((resource_map, snapshot))
}

/// Whether a directory read failed because the trusted binding or resource
/// changed rather than from a transient storage failure.
fn directory_changed(error: &PublishError) -> bool {
  matches!(
    error,
    PublishError::Admin(AdminError::Conflict(_))
      | PublishError::Org(
        Error::CorruptKey | Error::CorruptValue | Error::UnknownOrg | Error::Retired,
      )
  )
}

impl UsagePublisher {
  /// Creates an idle scheduler.
  #[must_use]
  pub const fn new() -> Self {
    Self { retry: None }
  }

  /// Whether one failed original batch is waiting to be retried.
  #[must_use]
  pub const fn retry_pending(&self) -> bool {
    self.retry.is_some()
  }

  /// Reads the complete directory, registers pending rows, then publishes each
  /// resource in ascending confirmed-time order onto `publisher`.
  pub async fn run<B, D, P>(
    &mut self,
    store: &TiKvUsageStore<B>,
    directory: &D,
    publisher: &P,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PublishResult<PublishReport>
  where
    B: KvClient + Clone + 'static,
    D: ResourceDirectory,
    P: UsageAdminSpi,
  {
    let identity = platform_identity();
    let mut report = PublishReport::default();
    let (resource_map, snapshot) = match scan_directory(directory, budget, abort).await {
      Ok(scanned) => scanned,
      Err(error) => {
        if let Some(batch) = self.retry.take()
          && !directory_changed(&error)
        {
          self.retry = Some(batch);
        }
        return Err(error);
      }
    };
    if let Some(batch) = self.retry.take() {
      let verified = match VerifiedDb::resolve(&snapshot, &batch.receipt, budget).await {
        Ok(verified) => verified,
        Err(error) => {
          if !directory_changed(&error) {
            self.retry = Some(batch);
          }
          return Err(error);
        }
      };
      match publish_verified(store, publisher, &verified, batch.end_hour, budget, abort).await {
        Ok(changed) => report.published_cnt += usize::from(changed),
        Err(PublishError::Admin(AdminError::Conflict(reason))) => {
          report.retry_conflict_cnt += 1;
          let receipt = &batch.receipt;
          let res = &receipt.resource.reservation;
          log::warn!(
            "anydbd: ledger retry conflict discarded org={} engine={} db={} end_hour={} reason={reason}",
            res.org_id.get(),
            res.engine.as_str(),
            receipt.resource.db_id.get(),
            batch.end_hour,
          );
        }
        Err(error) => {
          self.retry = Some(batch);
          return Err(error);
        }
      }
    }
    report.resource_cnt = resource_map.len();
    report.retired_cnt = resource_map.values().filter(|v| v.retired).count();

    // Billing periods follow the PD TSO physical clock, never node wall time.
    let now_hour = tso_physical_ms(store.writer_epoch().await?) / HOUR_MS;
    let now_month = match now_hour.checked_add(1) {
      Some(hour) => scope_through_hour(hour)?.0,
      None => return Err(AdminError::Snapshot.into()),
    };
    let mut engine_hour = BTreeMap::<EngineKind, Option<u64>>::new();
    let mut paused_engine = BTreeSet::new();
    let mut pending_li = Vec::new();
    let mut schedule = Vec::new();
    for (key, resource) in resource_map {
      let engine = resource.receipt.resource.reservation.engine;
      if let Entry::Vacant(entry) = engine_hour.entry(engine) {
        let hour = match store.publishable_hour(engine, budget, abort).await {
          Ok(hour) => hour,
          Err(UsageError::InvalidUsage) => {
            paused_engine.insert(engine);
            None
          }
          Err(error) => return Err(error.into()),
        };
        entry.insert(hour);
      }
      let hour = engine_hour.get(&engine).copied().flatten();
      let (month, end_hour) = match hour {
        Some(hour) if hour > 0 => (scope_through_hour(hour)?.0, Some(hour)),
        _ => {
          report.skipped_cnt += 1;
          (now_month, None)
        }
      };
      let verified = VerifiedDb::resolve(&snapshot, &resource.receipt, budget).await?;
      pending_li.push((month, verified.clone()));
      if let Some(end_hour) = end_hour
        && !paused_engine.contains(&engine)
      {
        schedule.push((end_hour, key, verified));
      }
    }
    for (month, verified) in &pending_li {
      let receipt = verified.receipt();
      let res = &receipt.resource.reservation;
      if publisher
        .publish_pending_usage(UsagePendingReq {
          identity: &identity,
          org_id: res.org_id,
          month: *month,
          engine: res.engine,
          db_id: receipt.resource.db_id,
          name: res.name.as_str(),
          source: res.source,
          budget,
        })
        .await?
      {
        report.pending_cnt += 1;
      }
    }
    schedule.sort_by(|left, right| (left.0, &left.1).cmp(&(right.0, &right.1)));
    for (end_hour, _key, verified) in schedule {
      match publish_verified(store, publisher, &verified, end_hour, budget, abort).await {
        Ok(changed) => report.published_cnt += usize::from(changed),
        Err(error) => {
          self.retry = Some(RetryBatch {
            receipt: verified.receipt().clone(),
            end_hour,
          });
          return Err(error);
        }
      }
    }
    if !paused_engine.is_empty() {
      return Err(UsageError::InvalidUsage.into());
    }
    Ok(report)
  }
}

/// Reconciles one interrupted usage source through the privileged platform
/// operator entry.
pub async fn recover_usage_gap<B: KvClient + Clone + 'static>(
  store: &TiKvUsageStore<B>,
  operator: &OperatorIdentity,
  evidence: GapEvidence,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> PublishResult<RecoveryReport> {
  let platform_org = seed_org_id(DEFAULT_ORG);
  let operator = operator.authorize_platform(platform_org.get(), DEFAULT_ORG)?;
  let recovery = GapRecovery { operator, evidence };
  Ok(store.recover_gap(&recovery, budget, abort).await?)
}

/// Inputs of one database publication entry.
pub struct PublishContext<'a, B, D, P>
where
  B: KvClient + Clone + 'static,
  D: DirectoryLookup,
  P: UsageAdminSpi,
{
  /// Store holding confirmed usage counters.
  pub store: &'a TiKvUsageStore<B>,
  /// Trusted directory resolving the database receipt.
  pub directory: &'a D,
  /// Publisher receiving the verified rows.
  pub publisher: &'a P,
  /// Database receipt requested by the caller.
  pub receipt: &'a DbReceipt,
  /// Exclusive upper hour of the publication window.
  pub end_hour: u64,
  /// Timeout budget of the store operations.
  pub budget: TimeoutBudget,
  /// Cancellation token of the store operations.
  pub abort: &'a AbortToken,
}

/// Publish one UTC month through an exclusive hour, including idle storage.
pub async fn publish_database<B, D, P>(context: PublishContext<'_, B, D, P>) -> Result<bool>
where
  B: KvClient + Clone + 'static,
  D: DirectoryLookup,
  P: UsageAdminSpi,
{
  let PublishContext {
    store,
    directory,
    publisher,
    receipt,
    end_hour,
    budget,
    abort,
  } = context;
  let verified = VerifiedDb::resolve(directory, receipt, budget).await?;
  publish_verified(store, publisher, &verified, end_hour, budget, abort)
    .await
    .map_err(Into::into)
}

/// Publish one already-verified database through an exclusive hour.
async fn publish_verified<B, P>(
  store: &TiKvUsageStore<B>,
  publisher: &P,
  verified: &VerifiedDb,
  end_hour: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> PublishResult<bool>
where
  B: KvClient + Clone + 'static,
  P: UsageAdminSpi,
{
  let identity = platform_identity();
  let receipt = verified.receipt();
  let res = &receipt.resource.reservation;
  let (month, begin_hour) = scope_through_hour(end_hour)?;
  let owner = UsageOwner {
    org_id: res.org_id,
    engine: res.engine,
    db_id: receipt.resource.db_id,
    user_id: None,
  };
  let mut raw = store
    .confirmed_usage(owner, begin_hour, end_hour, budget, abort)
    .await?;
  raw.entry(Some(receipt.resource.user_id)).or_default();
  let mut share_li: Vec<_> = raw
    .into_iter()
    .map(|(user, share)| {
      let gap = match share.storage_state {
        StorageState::Confirmed => UsageGapStatus::Confirmed,
        StorageState::Missing => UsageGapStatus::Missing,
        StorageState::Unconfirmed => UsageGapStatus::Unconfirmed,
      };
      (
        user.map_or(0, UserId::get),
        UsageReading::from_cumulative(
          end_hour * HOUR_MS,
          share.cpu_ns,
          share.storage.closing_byte,
          share.storage.byte_ms,
        )
        .with_gap(gap),
      )
    })
    .collect();
  share_li.sort_unstable_by_key(|v| v.0);
  if share_li.iter().any(|(_, usage)| {
    usage.gap.rejects_zero() && usage.storage_byte == 0 && usage.storage_byte_day == 0
  }) {
    return Err(AdminError::Snapshot.into());
  }
  match guarded(
    publisher.publish_database_usage(&identity, receipt, month, &share_li, budget),
    budget,
    abort,
  )
  .await
  {
    Ok(changed) => Ok(changed),
    Err(GuardedError::Inner(error)) => Err(error.into()),
    Err(GuardedError::Aborted) => Err(UsageError::Canceled.into()),
    Err(GuardedError::Expired(kind)) => Err(UsageError::Timeout(kind).into()),
  }
}

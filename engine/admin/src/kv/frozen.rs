//! Account freeze operations backed by R03 `principal` (`2`, `.frozen`).

use core::cell::Cell;

use anydb_base::{DatabaseId, KeyRange, MetaUsageDelta, OrgId, TimeoutBudget, now_ms};
use anydb_rel_sys::{PRINCIPAL_SCHEMA, PrincipalRow, PrincipalRowKey};
use anydb_spi_kv::{KeyRange as KvKeyRange, KvStore};
use anydb_spi_rel::{RelKey, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey};
use anydb_spi_type::{Datum, IndexId};
use anydb_store::{KvRelTable, KvRelTxn};
use ordkey::next_key;

use super::KvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{ALLOC_PRINCIPAL, PRINCIPAL_USER, decode_rel_row, parse_rel_row_key, schema_to_table_meta},
  model::{AccountFrozen, AdminIdentity, Page},
  spi::FrozenAdminSpi,
};

const MAX_LOGIN_LEN: usize = 512;
const IDX_PRINCIPAL_TENANT_NAME: IndexId = IndexId::new(1);

thread_local! {
  /// Monotonic per-core generation bumped whenever a frozen flag changes locally.
  static FROZEN_GEN: Cell<u64> = const { Cell::new(0) };
}

fn check_login(login: &str) -> Result<()> {
  if login.is_empty() || login.len() > MAX_LOGIN_LEN {
    return Err(Error::InvalidInput("invalid login identifier"));
  }
  Ok(())
}

type PrincipalIndexKey = (KvRelTable, ShardKey, Vec<u8>);

fn principal_name_index_key(org_id: u64, login: &str) -> Result<PrincipalIndexKey> {
  let tbl = KvRelTable::new(schema_to_table_meta(&PRINCIPAL_SCHEMA));
  let shard = ShardKey::from_u64(org_id);
  let idx_key = tbl
    .index_key(
      &shard,
      IDX_PRINCIPAL_TENANT_NAME,
      &[Datum::Uint8(org_id), Datum::Text(login)],
    )
    .map_err(|_| Error::Corrupt)?;
  Ok((tbl, shard, idx_key.into_vec()))
}

fn decode_principal_pk(org_id: u64, handle: &[u8]) -> Result<PrincipalRowKey> {
  let mut pk = PrincipalRowKey::decode(handle).map_err(|_| Error::Corrupt)?;
  pk.tenant_id = org_id;
  Ok(pk)
}

fn decode_principal_row(org_id: u64, raw: &[u8]) -> Result<PrincipalRow> {
  let mut row: PrincipalRow = decode_rel_row(raw)?;
  row.tenant_id = org_id;
  Ok(row)
}

impl<B: KvStore + Clone + 'static> KvAdminPlane<B> {
  /// Current per-core invalidation generation for frozen account flags.
  #[inline]
  pub fn frozen_gen() -> u64 {
    FROZEN_GEN.with(Cell::get)
  }

  /// Advances the per-core frozen generation so cached login probes revalidate.
  #[inline]
  pub fn invalidate_frozen_local() {
    FROZEN_GEN.with(|cell| cell.set(cell.get().saturating_add(1)));
  }

  async fn lookup_principal_by_name(
    &self,
    org_id: u64,
    login: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<PrincipalRow>> {
    let (tbl, shard, idx_key) = principal_name_index_key(org_id, login)?;
    let Some(handle) = self.get_one(idx_key, budget).await? else {
      return Ok(None);
    };
    let pk = decode_principal_pk(org_id, &handle)?;
    let row_key = tbl
      .row_key(&shard, &pk.to_handle())
      .map_err(|_| Error::Corrupt)?;
    let Some(raw) = self.get_one(row_key.into_vec(), budget).await? else {
      return Ok(None);
    };
    Ok(Some(decode_principal_row(org_id, &raw)?))
  }

  async fn lookup_principal_by_name_txn(
    &self,
    txn: &KvRelTxn<B>,
    org_id: u64,
    login: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<PrincipalRow>> {
    let (_, shard, idx_key) = principal_name_index_key(org_id, login)?;
    let Some(handle) = txn
      .get_raw(&idx_key)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?
    else {
      return Ok(None);
    };
    let pk = decode_principal_pk(org_id, &handle)?;
    let Some(buf) = txn
      .get(PrincipalRow::TABLE, &shard, &pk.to_handle(), &[])
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?
    else {
      return Ok(None);
    };
    Ok(Some(decode_principal_row(org_id, buf.val())?))
  }

  /// Whether `login` is frozen inside `org_id` via O(1) R03 `principal` lookup.
  pub async fn is_account_frozen(
    &self,
    org_id: OrgId,
    login: &str,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if org_id.get() == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    check_login(login)?;
    Ok(
      self
        .lookup_principal_by_name(org_id.get(), login, budget)
        .await?
        .is_some_and(|row| row.frozen),
    )
  }

  /// Scans frozen `PrincipalRow` entries narrowed by tenant and login predicates.
  pub async fn scan_frozen_filtered(
    &self,
    identity: &AdminIdentity,
    org_filter: Option<u64>,
    login_filter: Option<&str>,
    cap: usize,
    budget: TimeoutBudget,
  ) -> Result<Vec<AccountFrozen>> {
    identity.require_viewer()?;
    if cap == 0 {
      return Ok(Vec::new());
    }
    if !identity.is_platform_admin()
      && org_filter.is_some_and(|org_id| org_id != identity.org_id().get())
    {
      return Ok(Vec::new());
    }
    if let (Some(org_id), Some(login)) = (org_filter, login_filter) {
      if org_id != 0
        && self
          .is_account_frozen(OrgId::new(org_id), login, budget)
          .await?
      {
        return Ok(vec![AccountFrozen {
          login: login.to_owned(),
          org_id,
        }]);
      }
      return Ok(Vec::new());
    }

    let tbl = KvRelTable::new(schema_to_table_meta(&PRINCIPAL_SCHEMA));
    let (mut cursor, end) = if identity.is_platform_admin() {
      match org_filter {
        Some(org_id) => {
          let r = tbl
            .row_range(&ShardKey::from_u64(org_id))
            .map_err(|_| Error::Corrupt)?;
          (r.start, r.end)
        }
        None => (b"s".to_vec(), b"t".to_vec()),
      }
    } else {
      let r = tbl
        .row_range(&ShardKey::from_u64(identity.org_id().get()))
        .map_err(|_| Error::Corrupt)?;
      (r.start, r.end)
    };
    const CHUNK: usize = 256;
    let mut out = Vec::new();
    let ts = self.snapshot_ts(budget).await?;
    while out.len() < cap {
      let pair_li = self
        .scan_range_at(
          KeyRange::new(cursor.as_slice(), end.as_slice()),
          CHUNK as u32,
          ts,
          budget,
        )
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < CHUNK;
      let mut last_key = None;
      for (key, val) in pair_li {
        last_key = Some(key.clone());
        let Some((kind, tenant_id, table_id, _)) = parse_rel_row_key(&key) else {
          continue;
        };
        if kind != b's' || table_id != PrincipalRow::TABLE {
          continue;
        }
        let mut row: PrincipalRow = decode_rel_row(&val)?;
        row.tenant_id = tenant_id;
        if row.frozen && login_filter.is_none_or(|login| row.name == login) {
          out.push(AccountFrozen {
            login: row.name,
            org_id: row.tenant_id,
          });
          if out.len() >= cap {
            break;
          }
        }
      }
      if out.len() >= cap || exhausted {
        break;
      }
      let Some(last) = last_key else {
        break;
      };
      cursor = next_key(&last);
      if !end.is_empty() && cursor >= end {
        break;
      }
    }
    Ok(out)
  }
}

impl<B: KvStore + Clone + 'static> FrozenAdminSpi for KvAdminPlane<B> {
  async fn freeze_account(
    &self,
    identity: &AdminIdentity,
    login: &str,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_platform()?;
    check_login(login)?;
    if org_id.get() == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    let mut txn = self
      .begin_rel(org_id.get(), PrincipalRow::TABLE, budget)
      .await?;
    let now = now_ms();
    let existing = self
      .lookup_principal_by_name_txn(&txn, org_id.get(), login, budget)
      .await?;
    if let Some(mut row) = existing {
      if row.frozen {
        txn
          .rollback()
          .await
          .map_err(|err| Self::map_rel_err(err, budget))?;
        return Ok(false);
      }
      row.frozen = true;
      row.updated_ms = now;
      PrincipalRow::put(&mut txn, &row)
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
    } else {
      let pid = Self::alloc_id(&mut txn, ALLOC_PRINCIPAL, budget).await?;
      let row = PrincipalRow {
        principal_id: pid,
        tenant_id: org_id.get(),
        name: login.to_owned(),
        kind: PRINCIPAL_USER,
        disabled: false,
        frozen: true,
        created_ms: now,
        updated_ms: now,
      };
      PrincipalRow::put(&mut txn, &row)
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      self.meter_meta(org_id, DatabaseId::new(0), MetaUsageDelta::new(0, 0, 0, 1));
    }
    txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    Self::invalidate_frozen_local();
    Ok(true)
  }

  async fn unfreeze_account(
    &self,
    identity: &AdminIdentity,
    login: &str,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_platform()?;
    check_login(login)?;
    if org_id.get() == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    let mut txn = self
      .begin_rel(org_id.get(), PrincipalRow::TABLE, budget)
      .await?;
    let Some(mut row) = self
      .lookup_principal_by_name_txn(&txn, org_id.get(), login, budget)
      .await?
    else {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Ok(false);
    };
    if !row.frozen {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Ok(false);
    }
    row.frozen = false;
    row.updated_ms = now_ms();
    PrincipalRow::put(&mut txn, &row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    Self::invalidate_frozen_local();
    Ok(true)
  }

  async fn get_frozen_org(
    &self,
    identity: &AdminIdentity,
    login: &str,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    identity.require_viewer()?;
    check_login(login)?;
    if org_id.get() == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    let target = identity.resolve_org(Some(org_id))?;
    let found = self.is_account_frozen(target, login, budget).await?;
    Ok(found.then_some(target.get()))
  }

  async fn list_frozen_page(
    &self,
    identity: &AdminIdentity,
    after: Option<&[u8]>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<AccountFrozen>> {
    identity.require_viewer()?;
    let limit = Self::page_limit(limit);
    let tbl = KvRelTable::new(schema_to_table_meta(&PRINCIPAL_SCHEMA));
    let (base_start, end) = if identity.is_platform_admin() {
      (b"s".to_vec(), b"t".to_vec())
    } else {
      let r = tbl
        .row_range(&ShardKey::from_u64(identity.org_id().get()))
        .map_err(|_| Error::Corrupt)?;
      (r.start, r.end)
    };
    let mut cursor = match after {
      Some(last_key) => next_key(last_key).max(base_start),
      None => base_start,
    };
    let mut item_li = Vec::with_capacity(limit + 1);
    let mut key_li: Vec<Vec<u8>> = Vec::with_capacity(limit + 1);
    let chunk_limit = (limit + 1).clamp(64, 512);
    let ts = self.snapshot_ts(budget).await?;

    loop {
      if !end.is_empty() && cursor >= end {
        break;
      }
      let kv_range = KvKeyRange::forward(cursor.clone(), end.clone(), chunk_limit);
      let deadline = budget.effective_deadline_checked()?;
      let pair_li = self
        .control
        .scan(&kv_range, Some(ts), deadline)
        .await
        .map_err(|err| Self::map_kv_err(err, budget))?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < chunk_limit;
      let mut last_scanned = None;
      for pair in pair_li {
        last_scanned = Some(pair.key.clone());
        let Some((kind, tenant_id, table_id, _)) = parse_rel_row_key(&pair.key) else {
          continue;
        };
        if kind != b's' || table_id != PrincipalRow::TABLE {
          continue;
        }
        let mut row: PrincipalRow = decode_rel_row(&pair.val)?;
        row.tenant_id = tenant_id;
        if row.frozen {
          key_li.push(pair.key);
          item_li.push(AccountFrozen {
            login: row.name,
            org_id: row.tenant_id,
          });
          if item_li.len() > limit {
            break;
          }
        }
      }
      if item_li.len() > limit || exhausted {
        break;
      }
      let Some(last) = last_scanned else {
        break;
      };
      cursor = next_key(&last);
    }

    let has_more = item_li.len() > limit;
    item_li.truncate(limit);
    key_li.truncate(limit);
    let next = if has_more { key_li.pop() } else { None };
    Ok(Page { item_li, next })
  }
}

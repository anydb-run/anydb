//! DKIM key rotation, promotion, revocation, and RSA secret export.

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelRow, RelStaticTable};
use anydb_spi_type::TenantId;
use anydb_store::KvRelTxn;

use super::{DKIM_RETIRE_MS, finish_read, finish_write, normalize_domain};
use crate::{
  dkim::{
    DkimEnsureResult, DkimPublicSlot, RSA_PQ_SECRET_LEN, Zeroizing, decrypt_rsa_secret,
    decrypt_secret, dkim_aad, dkim_txt_value_from_secret, generate_rsa_secret,
  },
  error::{Error, Result},
  model::{
    DKIM_ACTIVE, DKIM_ALG_ED25519, DKIM_ALG_RSA2048, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED,
    DKIM_WARMUP, DkimKeyRecord, DkimKeyRecordKey,
  },
  platform::MailPlane,
};

fn slot_selector(slot: u8) -> Result<&'static str> {
  match slot {
    0 => Ok("s1"),
    1 => Ok("s2"),
    _ => Err(Error::InvalidRow("dkim slot must be 0 or 1")),
  }
}

/// Picks the inactive slot and the next monotonic generation from both existing slots.
#[must_use]
fn next_rotation_target(slot0: Option<&DkimKeyRecord>, slot1: Option<&DkimKeyRecord>) -> (u8, u32) {
  let active_slot = [slot0, slot1]
    .into_iter()
    .flatten()
    .find(|key| key.state == DKIM_ACTIVE)
    .map(|key| key.slot);
  let new_slot = if active_slot == Some(0) { 1 } else { 0 };
  let next_generation = [slot0, slot1]
    .into_iter()
    .flatten()
    .map(|key| key.generation)
    .max()
    .unwrap_or(0)
    + 1;
  (new_slot, next_generation)
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Seals one fresh RSA secret bound to `(domain_id, slot, generation)` via the active keyring.
  fn seal_dkim_secret(
    &self,
    tid: u64,
    domain_id: u64,
    slot: u8,
    generation: u32,
  ) -> Result<(u32, Vec<u8>)> {
    let enc_key_ver = self.dkim_keyring.active_ver().ok_or(Error::Crypto)?;
    let aad = dkim_aad(tid, domain_id, slot, u64::from(generation), enc_key_ver);
    let (_plain, encrypted) = generate_rsa_secret(&self.dkim_keyring, tid, 0, enc_key_ver, &aad)?;
    Ok((enc_key_ver, encrypted))
  }

  /// Loads one DKIM key slot row.
  pub async fn get_dkim_key(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    slot: u8,
  ) -> Result<Option<DkimKeyRecord>> {
    let txn = self.begin_for(tenant_id, DkimKeyRecord::TABLE).await?;
    let key = DkimKeyRecordKey {
      tenant_id: tenant_id.get(),
      domain_id,
      slot,
    };
    let res = DkimKeyRecord::get(&txn, &key).await.map_err(Error::from);
    finish_read(txn, res).await
  }

  /// Starts a warmup rotation on the inactive slot and stores a compact RSA secret.
  pub async fn dkim_begin_rotation(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    _now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    let mut txn = self.begin_dkim_txn(tenant_id).await?;
    let res: Result<DkimKeyRecord> = async {
      let tid = tenant_id.get();
      let slot0 = DkimKeyRecord::get(
        &txn,
        &DkimKeyRecordKey {
          tenant_id: tid,
          domain_id,
          slot: 0,
        },
      )
      .await?;
      let slot1 = DkimKeyRecord::get(
        &txn,
        &DkimKeyRecordKey {
          tenant_id: tid,
          domain_id,
          slot: 1,
        },
      )
      .await?;
      let (new_slot, next_generation) = next_rotation_target(slot0.as_ref(), slot1.as_ref());
      let (enc_key_ver, encrypted) =
        self.seal_dkim_secret(tid, domain_id, new_slot, next_generation)?;
      let record = DkimKeyRecord {
        domain_id,
        slot: new_slot,
        tenant_id: tid,
        alg: DKIM_ALG_RSA2048,
        generation: next_generation,
        state: DKIM_WARMUP,
        enc_key_ver,
        enc_secret: encrypted,
        promoted_ms: 0,
        retire_until_ms: 0,
      };
      DkimKeyRecord::put(&mut txn, &record).await?;
      Ok(record)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Opens one transaction scoped to `DkimKeyRecord` for atomic rotation checks.
  pub async fn begin_dkim_txn(&self, tenant_id: TenantId) -> Result<KvRelTxn<S>> {
    self.begin_for(tenant_id, DkimKeyRecord::TABLE).await
  }

  /// Stages an atomic slot promotion (`other_slot -> DKIM_RETIRING`, `new_slot -> DKIM_ACTIVE`)
  /// inside caller-owned `txn`.
  pub async fn apply_dkim_promote_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    tenant_id: TenantId,
    domain_id: u64,
    new_slot: u8,
    now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    if new_slot >= 2 {
      return Err(Error::InvalidRow("dkim slot must be 0 or 1"));
    }
    let tid = tenant_id.get();
    let new_key = DkimKeyRecordKey {
      tenant_id: tid,
      domain_id,
      slot: new_slot,
    };
    let mut record = DkimKeyRecord::get(txn, &new_key)
      .await?
      .ok_or(Error::NotFound)?;
    if record.state != DKIM_WARMUP {
      return Err(Error::InvalidRow("dkim slot must be warmup"));
    }
    let other_key = DkimKeyRecordKey {
      tenant_id: tid,
      domain_id,
      slot: 1 - new_slot,
    };
    if let Some(mut other) = DkimKeyRecord::get(txn, &other_key).await?
      && matches!(other.state, DKIM_ACTIVE | DKIM_WARMUP)
    {
      other.state = DKIM_RETIRING;
      other.retire_until_ms = now_ms.saturating_add(DKIM_RETIRE_MS);
      DkimKeyRecord::put(txn, &other).await?;
    }
    record.state = DKIM_ACTIVE;
    record.promoted_ms = now_ms;
    record.retire_until_ms = 0;
    DkimKeyRecord::put(txn, &record).await?;
    Ok(record)
  }

  /// Atomically promotes one warmup slot and retires the previous active slot in a single txn.
  pub async fn dkim_promote(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    new_slot: u8,
    now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    let mut txn = self.begin_dkim_txn(tenant_id).await?;
    let res = self
      .apply_dkim_promote_in_txn(&mut txn, tenant_id, domain_id, new_slot, now_ms)
      .await;
    finish_write(txn, res).await
  }

  /// Purges all retiring slots whose 48-hour grace period has elapsed in a single txn.
  pub async fn dkim_purge(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    now_ms: u64,
  ) -> Result<usize> {
    let mut txn = self.begin_dkim_txn(tenant_id).await?;
    let tid = tenant_id.get();
    let res: Result<usize> = async {
      let mut purged = 0usize;
      for slot in 0..2u8 {
        let key = DkimKeyRecordKey {
          tenant_id: tid,
          domain_id,
          slot,
        };
        let Some(mut record) = DkimKeyRecord::get(&txn, &key).await? else {
          continue;
        };
        if record.state == DKIM_RETIRING && record.retire_until_ms <= now_ms {
          record.state = DKIM_EMPTY;
          record.enc_secret.clear();
          record.promoted_ms = 0;
          record.retire_until_ms = 0;
          DkimKeyRecord::put(&mut txn, &record).await?;
          purged += 1;
        }
      }
      Ok(purged)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Stages immediate DKIM rotation (`new_slot -> DKIM_ACTIVE`, `other_slot -> DKIM_REVOKED`)
  /// inside caller-owned `txn`.
  pub async fn apply_dkim_rotate_immediate_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    tenant_id: TenantId,
    domain_id: u64,
    now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    let tid = tenant_id.get();
    let slot0 = DkimKeyRecord::get(
      txn,
      &DkimKeyRecordKey {
        tenant_id: tid,
        domain_id,
        slot: 0,
      },
    )
    .await?;
    let slot1 = DkimKeyRecord::get(
      txn,
      &DkimKeyRecordKey {
        tenant_id: tid,
        domain_id,
        slot: 1,
      },
    )
    .await?;
    let (new_slot, next_generation) = next_rotation_target(slot0.as_ref(), slot1.as_ref());
    let (enc_key_ver, encrypted) =
      self.seal_dkim_secret(tid, domain_id, new_slot, next_generation)?;
    let other_slot = if new_slot == 0 { slot1 } else { slot0 };
    if let Some(mut other) = other_slot
      && matches!(other.state, DKIM_ACTIVE | DKIM_WARMUP | DKIM_RETIRING)
    {
      other.state = DKIM_REVOKED;
      other.enc_secret.clear();
      other.retire_until_ms = now_ms;
      DkimKeyRecord::put(txn, &other).await?;
    }
    let record = DkimKeyRecord {
      domain_id,
      slot: new_slot,
      tenant_id: tid,
      alg: DKIM_ALG_RSA2048,
      generation: next_generation,
      state: DKIM_ACTIVE,
      enc_key_ver,
      enc_secret: encrypted,
      promoted_ms: now_ms,
      retire_until_ms: 0,
    };
    DkimKeyRecord::put(txn, &record).await?;
    Ok(record)
  }

  /// Immediately rotates to a fresh active key on the inactive slot and revokes any previous slot
  /// within a single atomic transaction.
  pub async fn dkim_rotate_immediate(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    let mut txn = self.begin_dkim_txn(tenant_id).await?;
    let res = self
      .apply_dkim_rotate_immediate_in_txn(&mut txn, tenant_id, domain_id, now_ms)
      .await;
    finish_write(txn, res).await
  }

  /// Decrypts and returns the RSA-2048 `(p, q)` prime secret of a slot inside zeroizing memory.
  pub async fn dkim_export_rsa_secret(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    slot: u8,
  ) -> Result<Zeroizing<[u8; RSA_PQ_SECRET_LEN]>> {
    let Some(record) = self.get_dkim_key(tenant_id, domain_id, slot).await? else {
      return Err(Error::NotFound);
    };
    if !record.has_secret() {
      return Err(Error::InvalidRow("dkim slot has no secret"));
    }
    let enc_key_ver = record.enc_key_ver;
    let aad = dkim_aad(
      tenant_id.get(),
      domain_id,
      slot,
      u64::from(record.generation),
      enc_key_ver,
    );
    let plain = decrypt_rsa_secret(
      &self.dkim_keyring,
      tenant_id.get(),
      0,
      enc_key_ver,
      &aad,
      &record.enc_secret,
    )?;
    let pq: &[u8; RSA_PQ_SECRET_LEN] = plain.as_slice().try_into().map_err(|_| Error::Crypto)?;
    Ok(Zeroizing::new(*pq))
  }

  /// Derives the public TXT record for one stored DKIM slot without exposing secret material.
  fn derive_public_slot(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    domain_norm: &str,
    record: &DkimKeyRecord,
  ) -> Result<DkimPublicSlot> {
    if record.enc_secret.is_empty() {
      return Err(Error::InvalidRow("dkim slot has no secret"));
    }
    let selector = slot_selector(record.slot)?;
    let enc_key_ver = record.enc_key_ver;
    let tid = tenant_id.get();
    let aad = dkim_aad(
      tid,
      domain_id,
      record.slot,
      u64::from(record.generation),
      enc_key_ver,
    );
    let txt = match record.alg {
      DKIM_ALG_RSA2048 => {
        let plain = decrypt_rsa_secret(
          &self.dkim_keyring,
          tid,
          0,
          enc_key_ver,
          &aad,
          &record.enc_secret,
        )?;
        dkim_txt_value_from_secret(record.alg, &plain)?
      }
      DKIM_ALG_ED25519 => {
        let plain = decrypt_secret(
          &self.dkim_keyring,
          tid,
          0,
          enc_key_ver,
          &aad,
          &record.enc_secret,
        )?;
        dkim_txt_value_from_secret(record.alg, &plain)?
      }
      _ => return Err(Error::InvalidRow("unsupported dkim algorithm")),
    };
    Ok(DkimPublicSlot {
      slot: record.slot,
      selector: selector.to_owned(),
      state: record.state,
      generation: record.generation,
      host: format!("{selector}._domainkey.{domain_norm}"),
      txt,
    })
  }

  /// Idempotently ensures at least one `DKIM_ACTIVE` key slot exists for `(tenant_id, domain_id)`
  /// and returns DNS TXT records for all eligible slots with zero secret key material.
  ///
  /// Only when neither slot 0 (`s1`) nor slot 1 (`s2`) is `DKIM_ACTIVE` does this initialize slot 0
  /// via [`MailPlane::apply_dkim_rotate_immediate_in_txn`]. If any active slot already exists, it
  /// never triggers a rotation so existing `s1`/`s2` keys stay untouched (`created = false`).
  pub async fn dkim_ensure_public_slots(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    domain_norm: &str,
    include_warmup: bool,
    now_ms: u64,
  ) -> Result<DkimEnsureResult> {
    if self.dkim_keyring.active_ver().is_none() {
      return Err(Error::Crypto);
    }
    let clean_domain = normalize_domain(domain_norm)?;
    let tid = tenant_id.get();

    let mut txn = self.begin_dkim_txn(tenant_id).await?;
    let mut created = false;
    let slots_res: Result<(Option<DkimKeyRecord>, Option<DkimKeyRecord>)> = async {
      let slot0 = DkimKeyRecord::get(
        &txn,
        &DkimKeyRecordKey {
          tenant_id: tid,
          domain_id,
          slot: 0,
        },
      )
      .await?;
      let slot1 = DkimKeyRecord::get(
        &txn,
        &DkimKeyRecordKey {
          tenant_id: tid,
          domain_id,
          slot: 1,
        },
      )
      .await?;
      let has_active = [slot0.as_ref(), slot1.as_ref()]
        .into_iter()
        .flatten()
        .any(|key| key.state == DKIM_ACTIVE);
      if has_active {
        Ok((slot0, slot1))
      } else {
        let activated = self
          .apply_dkim_rotate_immediate_in_txn(&mut txn, tenant_id, domain_id, now_ms)
          .await?;
        created = true;
        if activated.slot == 0 {
          Ok((Some(activated), slot1))
        } else {
          Ok((slot0, Some(activated)))
        }
      }
    }
    .await;

    let (slot0, slot1) = if created {
      finish_write(txn, slots_res).await?
    } else {
      finish_read(txn, slots_res).await?
    };

    let mut slots = Vec::with_capacity(2);
    for record in [slot0, slot1].into_iter().flatten() {
      match record.state {
        DKIM_EMPTY | DKIM_REVOKED => continue,
        DKIM_WARMUP if !include_warmup => continue,
        DKIM_ACTIVE | DKIM_WARMUP | DKIM_RETIRING => {
          slots.push(self.derive_public_slot(tenant_id, domain_id, &clean_domain, &record)?);
        }
        _ => return Err(Error::InvalidRow("unknown dkim slot state")),
      }
    }

    Ok(DkimEnsureResult { created, slots })
  }
}

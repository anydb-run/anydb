//! Versioned migration switch commit records and conditional source deletion traits.

use core::future::Future;

use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
};
use anydb_spi_type::Epoch;

use crate::error::{HealErr, HealResult};

const SWITCH_MAGIC: [u8; 4] = *b"MSWT";
const SWITCH_VERSION: u16 = 1;

/// Returns `true` when two object metadata snapshots represent the exact same version.
#[inline]
pub(crate) fn meta_matches(a: &ObjMeta, b: &ObjMeta) -> bool {
  a.version == b.version
    && a.epoch == b.epoch
    && a.etag == b.etag
    && a.checksum == b.checksum
    && a.size_byte == b.size_byte
}

/// Durable switch record proving destination holds the verified copy of a source generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwitchCommit {
  /// Logical object key being migrated.
  pub key: ObjKey,
  /// Pinned source generation version.
  pub src_version: u64,
  /// Pinned source fencing epoch.
  pub src_epoch: Epoch,
  /// Verified destination generation version.
  pub dst_version: u64,
  /// Verified payload length in bytes.
  pub size_byte: u64,
  /// Algorithm-tagged payload checksum.
  pub checksum: Checksum,
}

impl SwitchCommit {
  /// Encodes this commit record into a CRC32C-protected binary frame.
  pub fn encode(&self) -> Vec<u8> {
    let kb = self.key.as_str().as_bytes();
    let mut out = Vec::with_capacity(6 + 4 + kb.len() + 37 + 4);
    out.extend_from_slice(&SWITCH_MAGIC);
    out.extend_from_slice(&SWITCH_VERSION.to_le_bytes());
    out.extend_from_slice(&(kb.len() as u32).to_le_bytes());
    out.extend_from_slice(kb);
    out.extend_from_slice(&self.src_version.to_le_bytes());
    out.extend_from_slice(&self.src_epoch.0.to_le_bytes());
    out.extend_from_slice(&self.dst_version.to_le_bytes());
    out.extend_from_slice(&self.size_byte.to_le_bytes());
    out.push(self.checksum.alg.tag());
    out.extend_from_slice(&self.checksum.value.to_le_bytes());
    let crc = Checksum::crc32c(&out).value;
    out.extend_from_slice(&crc.to_le_bytes());
    out
  }

  /// Decodes and CRC32C-verifies a binary switch commit frame.
  pub fn decode(raw: &[u8]) -> HealResult<Self> {
    if raw.len() < 14 {
      return Err(HealErr::Switch(Box::from("truncated switch commit frame")));
    }
    let body_end = raw.len() - 4;
    let body = &raw[..body_end];
    let want_crc = u32::from_le_bytes([
      raw[body_end],
      raw[body_end + 1],
      raw[body_end + 2],
      raw[body_end + 3],
    ]);
    Checksum::new(ChecksumAlg::Crc32c, want_crc)
      .verify(body)
      .map_err(|e| HealErr::Switch(e.to_string().into()))?;
    if body[0..4] != SWITCH_MAGIC {
      return Err(HealErr::Switch(Box::from("invalid switch commit magic")));
    }
    let ver = u16::from_le_bytes([body[4], body[5]]);
    if ver != SWITCH_VERSION {
      return Err(HealErr::Switch(
        format!("unsupported switch commit version {ver}").into(),
      ));
    }
    let key_len = u32::from_le_bytes([body[6], body[7], body[8], body[9]]) as usize;
    let fixed_start = 10_usize
      .checked_add(key_len)
      .ok_or_else(|| HealErr::Switch(Box::from("switch commit key length overflow")))?;
    let expected_end = fixed_start
      .checked_add(37)
      .ok_or_else(|| HealErr::Switch(Box::from("switch commit length overflow")))?;
    if body.len() != expected_end {
      return Err(HealErr::Switch(Box::from("switch commit length mismatch")));
    }
    let key_str = str::from_utf8(&body[10..fixed_start])
      .map_err(|_| HealErr::Switch(Box::from("invalid UTF-8 key in switch commit")))?;
    let key = ObjKey::parse(key_str).map_err(|e| HealErr::Switch(e.to_string().into()))?;
    let f = &body[fixed_start..];
    let src_version = u64::from_le_bytes([f[0], f[1], f[2], f[3], f[4], f[5], f[6], f[7]]);
    let src_epoch = Epoch(u64::from_le_bytes([
      f[8], f[9], f[10], f[11], f[12], f[13], f[14], f[15],
    ]));
    let dst_version = u64::from_le_bytes([f[16], f[17], f[18], f[19], f[20], f[21], f[22], f[23]]);
    let size_byte = u64::from_le_bytes([f[24], f[25], f[26], f[27], f[28], f[29], f[30], f[31]]);
    let alg = ChecksumAlg::from_tag(f[32]).map_err(|e| HealErr::Switch(e.to_string().into()))?;
    let checksum_val = u32::from_le_bytes([f[33], f[34], f[35], f[36]]);
    Ok(Self {
      key,
      src_version,
      src_epoch,
      dst_version,
      size_byte,
      checksum: Checksum::new(alg, checksum_val),
    })
  }
}

/// Object store supporting version-conditional deletion of a pinned source generation.
pub trait ConditionalDeleteStore: ObjStore {
  /// Deletes `key` only when its current committed metadata matches `expected`.
  ///
  /// Returns `Ok(true)` if that exact generation was deleted, or `Ok(false)` if
  /// the object was already absent or overwritten by a newer generation.
  fn delete_if_match(
    &self,
    key: &ObjKey,
    expected: &ObjMeta,
  ) -> impl Future<Output = ObjResult<bool>>;
}

impl ConditionalDeleteStore for MemObjStore {
  async fn delete_if_match(&self, key: &ObjKey, expected: &ObjMeta) -> ObjResult<bool> {
    let cur = match self.head(key).await {
      Ok(meta) => meta,
      Err(ObjErr::NotFound) => return Ok(false),
      Err(err) => return Err(err),
    };
    if !meta_matches(&cur, expected) {
      return Ok(false);
    }
    self.delete(key).await
  }
}

/// Durable switch journal decoupling destination cutover from source deletion.
pub trait LocatorSwitch {
  /// Returns the committed switch record for `(key, src_version)` if already committed.
  fn lookup_commit(
    &self,
    key: &ObjKey,
    src_version: u64,
  ) -> impl Future<Output = HealResult<Option<SwitchCommit>>>;

  /// Atomically persists the switch commit once destination verification succeeds.
  fn commit_switch(&self, commit: &SwitchCommit) -> impl Future<Output = HealResult<()>>;
}

fn switch_key(key: &ObjKey, src_version: u64) -> HealResult<ObjKey> {
  ObjKey::parse(&format!(
    "sys/mig/switch/{src_version:016x}/{}",
    key.as_str()
  ))
  .map_err(|e| HealErr::Switch(e.to_string().into()))
}

/// [`LocatorSwitch`] persisted inside any [`ObjStore`] using `PutMode::IfAbsent`.
#[derive(Clone)]
pub struct StoreLocatorSwitch<M> {
  store: M,
}

impl<M: ObjStore> StoreLocatorSwitch<M> {
  /// Wraps a metadata object store used to durably record migration switches.
  pub fn new(store: M) -> Self {
    Self { store }
  }
}

impl<M: ObjStore> LocatorSwitch for StoreLocatorSwitch<M> {
  async fn lookup_commit(
    &self,
    key: &ObjKey,
    src_version: u64,
  ) -> HealResult<Option<SwitchCommit>> {
    let skey = switch_key(key, src_version)?;
    match self.store.get(&skey).await {
      Ok(raw) => Ok(Some(SwitchCommit::decode(&raw)?)),
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(HealErr::Switch(err.to_string().into())),
    }
  }

  async fn commit_switch(&self, commit: &SwitchCommit) -> HealResult<()> {
    let skey = switch_key(&commit.key, commit.src_version)?;
    let encoded = commit.encode();
    match self.store.put(&skey, &encoded, PutCond::if_absent()).await {
      Ok(_) => Ok(()),
      Err(ObjErr::AlreadyExists) => {
        let existing_raw = self
          .store
          .get(&skey)
          .await
          .map_err(|e| HealErr::Switch(e.to_string().into()))?;
        let existing = SwitchCommit::decode(&existing_raw)?;
        if &existing == commit {
          Ok(())
        } else {
          Err(HealErr::Switch(Box::from(
            "conflicting switch commit already recorded for source version",
          )))
        }
      }
      Err(err) => Err(HealErr::Switch(err.to_string().into())),
    }
  }
}

/// No-op switch used by the simple two-store [`crate::PoolRebalancer::rebalance_prefix`] API.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopLocatorSwitch;

impl LocatorSwitch for NoopLocatorSwitch {
  async fn lookup_commit(
    &self,
    _key: &ObjKey,
    _src_version: u64,
  ) -> HealResult<Option<SwitchCommit>> {
    Ok(None)
  }

  async fn commit_switch(&self, _commit: &SwitchCommit) -> HealResult<()> {
    Ok(())
  }
}

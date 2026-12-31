//! Versioned migration switch commit records.

use core::future::Future;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, CodecKind, DeleteCond, ObjErr, ObjKey, ObjMeta, ObjStore,
  ObjStreamStore, PutCond, StreamGetReq,
};
use anydb_spi_type::Epoch;
use crc32c_simd::{crc32c, seal_tagged_frame, verify_tagged_frame};
use icode::{Decode, Encode};

use crate::error::{HealErr, HealResult};

const SWITCH_MAGIC: [u8; 4] = *b"MSWT";
const SWITCH_VERSION: u16 = 1;

#[derive(Encode, Decode)]
struct EncodedSwitchCommit {
  key: String,
  src_version: u64,
  src_epoch: u64,
  dst_version: u64,
  size_byte: u64,
  checksum_alg: u8,
  checksum_val: u32,
}

/// Returns `true` when two object metadata snapshots represent the exact same version.
#[inline]
pub(crate) fn meta_matches(a: &ObjMeta, b: &ObjMeta) -> bool {
  a.version == b.version
    && a.epoch == b.epoch
    && a.etag == b.etag
    && a.checksum == b.checksum
    && a.size_byte == b.size_byte
}

/// Confirms a destination copy by comparing its stored metadata (`length` + `checksum`).
///
/// The destination store already computed the digest while writing, so re-reading the payload
/// only doubles read amplification and is never required here.
pub(crate) async fn verify_dst_meta_matches<D: ObjStore>(
  dst: &D,
  key: &ObjKey,
  expected_size: u64,
  expected_checksum: Checksum,
) -> HealResult<Option<ObjMeta>> {
  match dst.head(key).await {
    Ok(meta) if meta.size_byte == expected_size && meta.checksum == expected_checksum => {
      Ok(Some(meta))
    }
    Ok(_) | Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(HealErr::Obj(err.to_string().into())),
  }
}

/// Verifies destination metadata and streams the payload back to confirm length and digest.
///
/// Used by healed-shard verification, where a fresh bitrot check of the read path is the point.
/// Rebalance paths use [`verify_dst_meta_matches`] instead to avoid doubling read amplification.
pub(crate) async fn verify_dst_stream_matches<D: ObjStore + ObjStreamStore>(
  dst: &D,
  key: &ObjKey,
  expected_size: u64,
  expected_checksum: Checksum,
  chunk_byte: usize,
) -> HealResult<Option<ObjMeta>> {
  let dst_meta = match dst.head(key).await {
    Ok(meta) => meta,
    Err(ObjErr::NotFound) => return Ok(None),
    Err(err) => return Err(HealErr::Obj(err.to_string().into())),
  };
  if dst_meta.size_byte != expected_size || dst_meta.checksum != expected_checksum {
    return Ok(None);
  }
  let mut req = StreamGetReq::new(key.clone());
  req.chunk_byte = chunk_byte;
  let mut hasher = ChecksumHasher::new(expected_checksum.alg);
  let mut seen = 0_u64;
  dst
    .get_stream(req, |chunk| {
      seen = seen.saturating_add(chunk.len() as u64);
      hasher.update(&chunk);
      async { Ok(()) }
    })
    .await
    .map_err(|e| HealErr::Obj(e.to_string().into()))?;
  if seen != expected_size || hasher.finalize() != expected_checksum {
    return Ok(None);
  }
  Ok(Some(dst_meta))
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
  /// Encodes this commit record into an `icode` + CRC32C-protected binary frame.
  pub fn encode(&self) -> Vec<u8> {
    let wire = EncodedSwitchCommit {
      key: self.key.as_str().to_owned(),
      src_version: self.src_version,
      src_epoch: self.src_epoch.0,
      dst_version: self.dst_version,
      size_byte: self.size_byte,
      checksum_alg: self.checksum.alg.tag(),
      checksum_val: self.checksum.value,
    };
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&SWITCH_MAGIC);
    out.extend_from_slice(&SWITCH_VERSION.to_le_bytes());
    out.extend_from_slice(&icode::encode(&wire));
    out.extend_from_slice(&0_u32.to_le_bytes());
    let _ = seal_tagged_frame(&mut out);
    out
  }

  /// Decodes and CRC32C-verifies an `icode` binary switch commit frame.
  pub fn decode(raw: &[u8]) -> HealResult<Self> {
    if raw.len() < 10 {
      return Err(HealErr::Switch(Box::from("truncated switch commit frame")));
    }
    let Some(body) = verify_tagged_frame(raw) else {
      let body_end = raw.len() - 4;
      let want_crc = u32::from_le_bytes([
        raw[body_end],
        raw[body_end + 1],
        raw[body_end + 2],
        raw[body_end + 3],
      ]);
      let actual_crc = crc32c(&raw[..body_end]);
      return Err(HealErr::Switch(
        format!(
          "switch commit checksum mismatch: expected {want_crc:#010x}, got {actual_crc:#010x}"
        )
        .into(),
      ));
    };
    if body[0..4] != SWITCH_MAGIC {
      return Err(HealErr::Switch(Box::from("invalid switch commit magic")));
    }
    let ver = u16::from_le_bytes([body[4], body[5]]);
    if ver != SWITCH_VERSION {
      return Err(HealErr::Switch(
        format!("unsupported switch commit version {ver}").into(),
      ));
    }
    let wire: EncodedSwitchCommit = icode::decode(&body[6..])
      .map_err(|_| HealErr::Switch(Box::from("corrupt switch commit payload")))?;
    let key = ObjKey::parse(&wire.key).map_err(|e| HealErr::Switch(e.to_string().into()))?;
    let alg = ChecksumAlg::from_tag(wire.checksum_alg)
      .map_err(|e| HealErr::Switch(e.to_string().into()))?;
    Ok(Self {
      key,
      src_version: wire.src_version,
      src_epoch: Epoch(wire.src_epoch),
      dst_version: wire.dst_version,
      size_byte: wire.size_byte,
      checksum: Checksum::new(alg, wire.checksum_val),
    })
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

  /// Removes the durable switch record after the pinned source generation is confirmed deleted.
  ///
  /// The default implementation is a no-op for stateless switches; durable journals must
  /// override it so completed switch records cannot accumulate forever.
  fn clear_commit(&self, key: &ObjKey, src_version: u64) -> impl Future<Output = HealResult<()>> {
    let _ = (key, src_version);
    async { Ok(()) }
  }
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

  /// Deletes the switch record for `(key, src_version)`, treating absence as success.
  pub async fn remove_commit(&self, key: &ObjKey, src_version: u64) -> HealResult<()> {
    let skey = switch_key(key, src_version)?;
    match self.store.delete(&skey, DeleteCond::any()).await {
      Ok(_) | Err(ObjErr::NotFound) => Ok(()),
      Err(err) => Err(HealErr::Switch(err.to_string().into())),
    }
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
      Ok(obj) => Ok(Some(SwitchCommit::decode(&obj.data)?)),
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(HealErr::Switch(err.to_string().into())),
    }
  }

  async fn commit_switch(&self, commit: &SwitchCommit) -> HealResult<()> {
    let skey = switch_key(&commit.key, commit.src_version)?;
    let encoded = commit.encode();
    match self
      .store
      .put(
        &skey,
        &encoded,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
    {
      Ok(_) => Ok(()),
      Err(ObjErr::AlreadyExists) => {
        let existing_obj = self
          .store
          .get(&skey)
          .await
          .map_err(|e| HealErr::Switch(e.to_string().into()))?;
        let existing = SwitchCommit::decode(&existing_obj.data)?;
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

  async fn clear_commit(&self, key: &ObjKey, src_version: u64) -> HealResult<()> {
    self.remove_commit(key, src_version).await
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

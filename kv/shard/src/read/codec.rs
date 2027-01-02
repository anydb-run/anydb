//! Wire format, roster validation, and typed requests for shard read protection.

use anydb_spi_obj::{ObjErr, ObjKey, ObjMeta, ObjStore, PutCond};
use anydb_spi_type::{Epoch, HlcTs, NodeId, ShardId};
use crypto_base::Sha256Hasher;

use super::ActiveRoster;
use crate::error::{ReadProtectionKind, ShardErr, ShardResult};

const GUARD_MAGIC: [u8; 4] = *b"ARG3";
const GUARD_LEN: usize = 84;
const ROSTER_MAGIC: [u8; 4] = *b"ARRS";
const ROSTER_HEAD_LEN: usize = 64;
const ROSTER_MEMBER_LEN: usize = 16;
pub(super) const ROSTER_DIGEST_LEN: usize = 32;
pub(super) const ZERO_ROSTER_DIGEST: [u8; ROSTER_DIGEST_LEN] = [0_u8; ROSTER_DIGEST_LEN];
const ROSTER_DIGEST_DOMAIN: &[u8] = b"ANYDB_ROSTER_V1";

/// Distinct reader-domain member sharing a physical shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CoverageMember {
  /// Cluster node hosting this member.
  pub node_id: NodeId,
  /// Execution core identifier on `node_id`.
  pub core_id: u32,
  /// Logical keyspace served through the shard.
  pub keyspace_id: u32,
}

/// Authoritative shard reader roster bound to one monotonic coverage version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageRoster {
  /// Monotonic coverage configuration version (`> 0`).
  pub coverage_ver: u64,
  /// Complete list of members that must report for this coverage version.
  pub member_li: Vec<CoverageMember>,
}

impl CoverageRoster {
  pub(super) fn canonicalize(
    &self,
    shard: ShardId,
  ) -> ShardResult<(Vec<CoverageMember>, [u8; ROSTER_DIGEST_LEN])> {
    if self.coverage_ver == 0 {
      return Err(invalid_read_protection(
        shard,
        "coverage_ver must be greater than zero",
      ));
    }
    if self.member_li.is_empty() {
      return Err(invalid_read_protection(
        shard,
        "coverage roster cannot be empty",
      ));
    }
    let member_cnt = u32::try_from(self.member_li.len())
      .map_err(|_| invalid_read_protection(shard, "invalid roster member count"))?;
    let mut sorted = self.member_li.clone();
    sorted.sort_unstable();
    if sorted.windows(2).any(|pair| pair[0] == pair[1]) {
      return Err(invalid_read_protection(
        shard,
        "duplicate member in coverage roster",
      ));
    }
    let digest = roster_digest(self.coverage_ver, member_cnt, &sorted);
    Ok((sorted, digest))
  }
}

/// Cryptographic SHA-256 digest of coverage version, member count, and sorted member list.
fn roster_digest(
  coverage_ver: u64,
  member_cnt: u32,
  member_li: &[CoverageMember],
) -> [u8; ROSTER_DIGEST_LEN] {
  let mut hasher = Sha256Hasher::new();
  hasher.update(ROSTER_DIGEST_DOMAIN);
  hasher.update(&coverage_ver.to_be_bytes());
  hasher.update(&member_cnt.to_be_bytes());
  for member in member_li {
    hasher.update(&member.node_id.0.to_be_bytes());
    hasher.update(&member.core_id.to_be_bytes());
    hasher.update(&member.keyspace_id.to_be_bytes());
  }
  let mut digest = hasher.finalize();
  if digest == ZERO_ROSTER_DIGEST {
    digest[ROSTER_DIGEST_LEN - 1] = 1;
  }
  digest
}

/// Authoritative per-member safe-point report for one shard epoch and coverage version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemberSafeReport {
  /// Reporting member identity.
  pub member: CoverageMember,
  /// Shard ownership epoch observed by the reporter.
  pub owner_epoch: Epoch,
  /// Coverage version under which this report was collected.
  pub coverage_ver: u64,
  /// Oldest active snapshot timestamp on this member, or `None` if idle.
  pub oldest_active_ts: Option<HlcTs>,
  /// Safe upper timestamp observed by this member (`HlcTs::ZERO` blocks advancement).
  pub safe_upper_ts: HlcTs,
  /// Monotonic observation timestamp in the shard owner's clock domain.
  pub observed_at_ms: u64,
  /// Validity window of this report in milliseconds (`> 0`).
  pub ttl_ms: u64,
}

impl MemberSafeReport {
  pub(super) fn validate_and_floor(
    &self,
    shard: ShardId,
    epoch: Epoch,
    coverage_ver: u64,
    now_ms: u64,
  ) -> ShardResult<(HlcTs, u64)> {
    if self.owner_epoch != epoch {
      return Err(ShardErr::Fenced {
        shard,
        expected: epoch,
        actual: self.owner_epoch,
      });
    }
    if self.coverage_ver != coverage_ver {
      return Err(read_protection_err(
        shard,
        ReadProtectionKind::Transient,
        "member report coverage version mismatch",
      ));
    }
    if self.ttl_ms == 0 {
      return Err(invalid_read_protection(
        shard,
        "member report ttl_ms must be > 0",
      ));
    }
    if self.observed_at_ms > now_ms {
      return Err(read_protection_err(
        shard,
        ReadProtectionKind::Transient,
        "member report timestamp ahead of local clock",
      ));
    }
    let expire_ms = self.observed_at_ms.saturating_add(self.ttl_ms);
    if now_ms >= expire_ms {
      return Err(read_protection_err(
        shard,
        ReadProtectionKind::Transient,
        "member report expired or disconnected",
      ));
    }
    let bound = self
      .oldest_active_ts
      .map_or(self.safe_upper_ts, |ts| ts.min(self.safe_upper_ts));
    Ok((bound, expire_ms))
  }
}

/// Request to register a bounded-TTL reader protection pin on one shard incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaderRegReq {
  /// Target shard identifier.
  pub shard: ShardId,
  /// Expected shard ownership epoch.
  pub epoch: Epoch,
  /// Caller-assigned non-zero reader identity.
  pub reader_id: u64,
  /// Coverage member owning this reader.
  pub member: CoverageMember,
  /// Snapshot timestamp to protect.
  pub read_ts: HlcTs,
  /// Lease duration in milliseconds (`> 0`).
  pub ttl_ms: u64,
}

/// Active bounded-TTL reader protection lease bound to one shard incarnation and monotonic token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaderLease {
  /// Target shard identifier.
  pub shard: ShardId,
  /// Shard ownership epoch that admitted this reader.
  pub epoch: Epoch,
  /// Coverage version of the active roster when this reader registered or renewed.
  pub coverage_ver: u64,
  /// Caller-assigned non-zero reader identity.
  pub reader_id: u64,
  /// Monotonic unique registration token within this epoch.
  pub token: u64,
  /// Coverage member owning this reader.
  pub member: CoverageMember,
  /// Protected snapshot timestamp.
  pub read_ts: HlcTs,
  /// Expiration timestamp in the shard manager's monotonic clock domain.
  pub expire_ms: u64,
}

/// Verifiable shard-level MVCC reclamation authorization bound to one epoch and coverage version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcFloorProof {
  /// Target shard identifier.
  pub shard: ShardId,
  /// Shard ownership epoch that proved and persisted this bound.
  pub epoch: Epoch,
  /// Coverage version under which all roster members reported.
  pub coverage_ver: u64,
  /// First readable snapshot (inclusive); versions strictly below this floor are reclaimable.
  pub floor: HlcTs,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct GuardRecord {
  pub(super) floor: HlcTs,
  pub(super) reserved: HlcTs,
  pub(super) coverage_ver: u64,
  pub(super) roster_member_cnt: u32,
  pub(super) roster_digest: [u8; ROSTER_DIGEST_LEN],
  pub(super) proof_epoch: u64,
}

/// Durable reader roster record bound to one epoch fence and monotonic coverage version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RosterRecord {
  pub(super) coverage_ver: u64,
  pub(super) digest: [u8; ROSTER_DIGEST_LEN],
  pub(super) member_li: Vec<CoverageMember>,
}

pub(super) fn storage_err(shard: ShardId, err: ObjErr) -> ShardErr {
  match err {
    ObjErr::StaleEpoch { expected, actual } => ShardErr::Fenced {
      shard,
      expected,
      actual,
    },
    err @ (ObjErr::Corrupt { .. }
    | ObjErr::ChecksumAlgMismatch { .. }
    | ObjErr::UnknownChecksumAlg { .. }) => ShardErr::ReadProtection {
      shard,
      kind: ReadProtectionKind::Invalid,
      reason: err.to_string().into(),
    },
    other => ShardErr::ReadProtection {
      shard,
      kind: ReadProtectionKind::Transient,
      reason: other.to_string().into(),
    },
  }
}

pub(super) fn read_protection_err(
  shard: ShardId,
  kind: ReadProtectionKind,
  reason: &str,
) -> ShardErr {
  ShardErr::ReadProtection {
    shard,
    kind,
    reason: reason.into(),
  }
}

pub(super) fn invalid_read_protection(shard: ShardId, reason: &str) -> ShardErr {
  read_protection_err(shard, ReadProtectionKind::Invalid, reason)
}

fn read_u64_be(shard: ShardId, slice: &[u8], reason: &str) -> ShardResult<u64> {
  let bytes: [u8; 8] = slice
    .try_into()
    .map_err(|_| invalid_read_protection(shard, reason))?;
  Ok(u64::from_be_bytes(bytes))
}

fn read_u32_be(shard: ShardId, slice: &[u8], reason: &str) -> ShardResult<u32> {
  let bytes: [u8; 4] = slice
    .try_into()
    .map_err(|_| invalid_read_protection(shard, reason))?;
  Ok(u32::from_be_bytes(bytes))
}

fn read_digest(shard: ShardId, slice: &[u8], reason: &str) -> ShardResult<[u8; ROSTER_DIGEST_LEN]> {
  slice
    .try_into()
    .map_err(|_| invalid_read_protection(shard, reason))
}

impl GuardRecord {
  pub(super) fn verify_meta(
    shard: ShardId,
    key: &ObjKey,
    meta: &ObjMeta,
    record: &[u8],
  ) -> ShardResult<()> {
    if meta.key != *key || meta.size_byte != record.len() as u64 {
      return Err(invalid_read_protection(
        shard,
        "read guard metadata mismatch",
      ));
    }
    meta
      .checksum
      .verify(record)
      .map_err(|e| storage_err(shard, e))
  }

  pub(super) fn decode(shard: ShardId, meta_epoch: Epoch, record: &[u8]) -> ShardResult<Self> {
    if record.len() != GUARD_LEN
      || record[..4] != GUARD_MAGIC
      || record[4..12] != shard.0.to_be_bytes()
    {
      return Err(invalid_read_protection(shard, "invalid read record"));
    }
    let coverage_ver = read_u64_be(shard, &record[12..20], "invalid coverage version")?;
    let floor_ms = read_u64_be(shard, &record[20..28], "invalid read floor")?;
    let floor_log = read_u32_be(shard, &record[28..32], "invalid read floor")?;
    let reserved_ms = read_u64_be(shard, &record[32..40], "invalid read ceiling")?;
    let roster_member_cnt = read_u32_be(shard, &record[40..44], "invalid roster member count")?;
    let roster_digest = read_digest(shard, &record[44..76], "invalid roster digest")?;
    let proof_epoch = read_u64_be(shard, &record[76..84], "invalid proof epoch")?;
    let floor = HlcTs::new(floor_ms, floor_log);
    // An uninitialized shard keeps only the optional reservation ceiling.
    if coverage_ver == 0 && floor == HlcTs::ZERO {
      if roster_member_cnt != 0 || roster_digest != ZERO_ROSTER_DIGEST || proof_epoch != 0 {
        return Err(invalid_read_protection(shard, "invalid read floor record"));
      }
    } else if coverage_ver == 0
      || floor == HlcTs::ZERO
      || roster_member_cnt == 0
      || roster_digest == ZERO_ROSTER_DIGEST
      || proof_epoch == 0
      || proof_epoch > meta_epoch.0
    {
      return Err(invalid_read_protection(shard, "invalid read floor record"));
    }
    Ok(Self {
      floor,
      reserved: HlcTs::new(reserved_ms, 0),
      coverage_ver,
      roster_member_cnt,
      roster_digest,
      proof_epoch,
    })
  }

  pub(super) fn encode(
    &self,
    shard: ShardId,
    owner_epoch: Epoch,
    buf: &mut [u8; GUARD_LEN],
  ) -> ShardResult<usize> {
    if self.floor > HlcTs::ZERO || self.coverage_ver > 0 {
      if self.floor == HlcTs::ZERO
        || self.coverage_ver == 0
        || self.roster_member_cnt == 0
        || self.roster_digest == ZERO_ROSTER_DIGEST
        || self.proof_epoch == 0
        || self.proof_epoch > owner_epoch.0
      {
        return Err(invalid_read_protection(
          shard,
          "incomplete read floor proof",
        ));
      }
    } else if self.roster_member_cnt != 0
      || self.roster_digest != ZERO_ROSTER_DIGEST
      || self.proof_epoch != 0
    {
      return Err(invalid_read_protection(
        shard,
        "incomplete read floor proof",
      ));
    }
    buf.fill(0);
    buf[..4].copy_from_slice(&GUARD_MAGIC);
    buf[4..12].copy_from_slice(&shard.0.to_be_bytes());
    buf[12..20].copy_from_slice(&self.coverage_ver.to_be_bytes());
    buf[20..28].copy_from_slice(&self.floor.physical_ms.to_be_bytes());
    buf[28..32].copy_from_slice(&self.floor.logical.to_be_bytes());
    buf[32..40].copy_from_slice(&self.reserved.physical_ms.to_be_bytes());
    buf[40..44].copy_from_slice(&self.roster_member_cnt.to_be_bytes());
    buf[44..76].copy_from_slice(&self.roster_digest);
    buf[76..84].copy_from_slice(&self.proof_epoch.to_be_bytes());
    Ok(GUARD_LEN)
  }
}

pub(super) async fn publish_guard_record(
  obj: &impl ObjStore,
  key: &ObjKey,
  (scope, shard, epoch): (&str, ShardId, Epoch),
  previous: u64,
  state: &GuardRecord,
) -> ShardResult<u64> {
  let mut buf = [0_u8; GUARD_LEN];
  let len = state.encode(shard, epoch, &mut buf)?;
  let record = &buf[..len];
  let cond = if previous == 0 {
    PutCond::if_absent()
  } else {
    PutCond::if_version(previous)
  };
  let meta = obj
    .put(key, record, cond.with_fence(scope, epoch))
    .await
    .map_err(|e| storage_err(shard, e))?;
  if meta.epoch != epoch || meta.version <= previous {
    return Err(invalid_read_protection(
      shard,
      "read guard acknowledgement did not advance",
    ));
  }
  GuardRecord::verify_meta(shard, key, &meta, record)?;
  // A newer-looking receipt alone cannot prove which generation is readable.
  let stored = obj.get(key).await.map_err(|e| storage_err(shard, e))?;
  if stored.meta.epoch > epoch {
    return Err(ShardErr::Fenced {
      shard,
      expected: stored.meta.epoch,
      actual: epoch,
    });
  }
  if stored.meta != meta || stored.data != record {
    return Err(invalid_read_protection(
      shard,
      "read guard differs from committed receipt",
    ));
  }
  Ok(meta.version)
}

impl RosterRecord {
  pub(super) fn verify_meta(
    shard: ShardId,
    key: &ObjKey,
    meta: &ObjMeta,
    record: &[u8],
  ) -> ShardResult<()> {
    if meta.key != *key || meta.size_byte != record.len() as u64 {
      return Err(invalid_read_protection(
        shard,
        "read roster metadata mismatch",
      ));
    }
    meta
      .checksum
      .verify(record)
      .map_err(|e| storage_err(shard, e))
  }

  pub(super) fn decode(shard: ShardId, meta_epoch: Epoch, record: &[u8]) -> ShardResult<Self> {
    if record.len() < ROSTER_HEAD_LEN
      || record[..4] != ROSTER_MAGIC
      || record[4..12] != shard.0.to_be_bytes()
    {
      return Err(invalid_read_protection(shard, "invalid read roster record"));
    }
    let record_epoch = read_u64_be(shard, &record[12..20], "invalid read roster epoch")?;
    if record_epoch == 0 || record_epoch != meta_epoch.0 {
      return Err(invalid_read_protection(shard, "read roster epoch mismatch"));
    }
    let coverage_ver = read_u64_be(shard, &record[20..28], "invalid coverage version")?;
    let count = read_u32_be(shard, &record[28..32], "invalid roster member count")?;
    let member_cnt = usize::try_from(count)
      .map_err(|_| invalid_read_protection(shard, "invalid roster member count"))?;
    let digest = read_digest(shard, &record[32..64], "invalid roster digest")?;
    if coverage_ver == 0 || digest == ZERO_ROSTER_DIGEST || member_cnt == 0 {
      return Err(invalid_read_protection(shard, "invalid read roster record"));
    }
    let expected_len = member_cnt
      .checked_mul(ROSTER_MEMBER_LEN)
      .and_then(|len| len.checked_add(ROSTER_HEAD_LEN))
      .ok_or_else(|| invalid_read_protection(shard, "invalid roster member count"))?;
    if expected_len != record.len() {
      return Err(invalid_read_protection(
        shard,
        "invalid read roster record length",
      ));
    }
    let mut member_li = Vec::with_capacity(member_cnt);
    for chunk in record[ROSTER_HEAD_LEN..].as_chunks::<ROSTER_MEMBER_LEN>().0 {
      let member = CoverageMember {
        node_id: NodeId(read_u64_be(shard, &chunk[..8], "invalid roster member")?),
        core_id: read_u32_be(shard, &chunk[8..12], "invalid roster member")?,
        keyspace_id: read_u32_be(shard, &chunk[12..16], "invalid roster member")?,
      };
      if member_li.last().is_some_and(|prev| *prev >= member) {
        return Err(invalid_read_protection(
          shard,
          "unsorted read roster members",
        ));
      }
      member_li.push(member);
    }
    if roster_digest(coverage_ver, count, &member_li) != digest {
      return Err(invalid_read_protection(
        shard,
        "read roster digest mismatch",
      ));
    }
    Ok(Self {
      coverage_ver,
      digest,
      member_li,
    })
  }

  pub(super) fn encode(&self, shard: ShardId, epoch: Epoch) -> ShardResult<Vec<u8>> {
    let count = u32::try_from(self.member_li.len())
      .map_err(|_| invalid_read_protection(shard, "invalid roster member count"))?;
    if self.member_li.windows(2).any(|pair| pair[0] >= pair[1]) {
      return Err(invalid_read_protection(
        shard,
        "unsorted read roster members",
      ));
    }
    if self.coverage_ver == 0
      || self.digest == ZERO_ROSTER_DIGEST
      || count == 0
      || epoch.0 == 0
      || roster_digest(self.coverage_ver, count, &self.member_li) != self.digest
    {
      return Err(invalid_read_protection(shard, "invalid read roster record"));
    }
    let mut buf = Vec::with_capacity(ROSTER_HEAD_LEN + self.member_li.len() * ROSTER_MEMBER_LEN);
    buf.extend_from_slice(&ROSTER_MAGIC);
    buf.extend_from_slice(&shard.0.to_be_bytes());
    buf.extend_from_slice(&epoch.0.to_be_bytes());
    buf.extend_from_slice(&self.coverage_ver.to_be_bytes());
    buf.extend_from_slice(&count.to_be_bytes());
    buf.extend_from_slice(&self.digest);
    for member in &self.member_li {
      buf.extend_from_slice(&member.node_id.0.to_be_bytes());
      buf.extend_from_slice(&member.core_id.to_be_bytes());
      buf.extend_from_slice(&member.keyspace_id.to_be_bytes());
    }
    Ok(buf)
  }
}

/// Durably commits one roster record under the epoch fence and verifies the readback.
pub(super) async fn publish_roster_record(
  obj: &impl ObjStore,
  key: &ObjKey,
  (scope, shard, epoch): (&str, ShardId, Epoch),
  previous: u64,
  state: &RosterRecord,
) -> ShardResult<u64> {
  let record = state.encode(shard, epoch)?;
  let cond = if previous == 0 {
    PutCond::if_absent()
  } else {
    PutCond::if_version(previous)
  };
  let meta = obj
    .put(key, &record, cond.with_fence(scope, epoch))
    .await
    .map_err(|e| storage_err(shard, e))?;
  if meta.epoch != epoch || meta.version <= previous {
    return Err(invalid_read_protection(
      shard,
      "read roster acknowledgement did not advance",
    ));
  }
  RosterRecord::verify_meta(shard, key, &meta, &record)?;
  // A newer-looking receipt alone cannot prove which generation is readable.
  let stored = obj.get(key).await.map_err(|e| storage_err(shard, e))?;
  if stored.meta.epoch > epoch {
    return Err(ShardErr::Fenced {
      shard,
      expected: stored.meta.epoch,
      actual: epoch,
    });
  }
  if stored.meta != meta || stored.data != record {
    return Err(invalid_read_protection(
      shard,
      "read roster differs from committed receipt",
    ));
  }
  Ok(meta.version)
}

/// Loads and validates the inherited roster against the inherited read guard state.
pub(super) async fn load_inherited_roster(
  obj: &impl ObjStore,
  key: &ObjKey,
  shard: ShardId,
  epoch: Epoch,
  guard: &GuardRecord,
) -> ShardResult<(u64, Option<ActiveRoster>)> {
  match obj.get(key).await {
    Ok(raw) => {
      if raw.meta.epoch >= epoch {
        return Err(ShardErr::Fenced {
          shard,
          expected: raw.meta.epoch,
          actual: epoch,
        });
      }
      if raw.meta.epoch == Epoch(0) || raw.meta.version == 0 {
        return Err(invalid_read_protection(shard, "invalid read roster record"));
      }
      RosterRecord::verify_meta(shard, key, &raw.meta, &raw.data)?;
      let record = RosterRecord::decode(shard, raw.meta.epoch, &raw.data)?;
      if guard.coverage_ver > 0 {
        if record.coverage_ver < guard.coverage_ver {
          return Err(invalid_read_protection(
            shard,
            "read roster regressed below read guard",
          ));
        }
        if record.coverage_ver == guard.coverage_ver {
          let member_cnt = u32::try_from(record.member_li.len())
            .map_err(|_| invalid_read_protection(shard, "invalid roster member count"))?;
          if member_cnt != guard.roster_member_cnt || record.digest != guard.roster_digest {
            return Err(invalid_read_protection(
              shard,
              "read roster digest differs from read guard",
            ));
          }
        }
      }
      Ok((
        raw.meta.version,
        Some(ActiveRoster {
          coverage_ver: record.coverage_ver,
          digest: record.digest,
          member_li: record.member_li,
        }),
      ))
    }
    // Only a fresh shard without published coverage may inherit an absent roster.
    Err(ObjErr::NotFound) if guard.coverage_ver == 0 => Ok((0, None)),
    Err(ObjErr::NotFound) => Err(invalid_read_protection(
      shard,
      "missing read roster for inherited guard",
    )),
    Err(err) => Err(storage_err(shard, err)),
  }
}

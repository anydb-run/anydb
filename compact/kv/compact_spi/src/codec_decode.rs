//! Decoders for `ACMP` job, job extension, and output SST statistics records.

use anydb_kv_format::{CodecKind, FilterKeyDomain, FilterPolicy};
use anydb_spi_compact::{CompactionJob, CompactionJobState, SstId};
use anydb_spi_type::{Epoch, JobId, ShardId};

use crate::{
  codec::{AcmpCorruptKind, JobExtWire, JobWire, OutputSstStatsMeta, OutputSstStatsWire},
  subtask::{CompactionRange, JobExtMeta, JobTierSpec, SubcompactionCheckpoint},
};

#[inline]
const fn filter_policy_from_wire(tag: u8, param: u8) -> Result<FilterPolicy, AcmpCorruptKind> {
  match tag {
    0 => Ok(FilterPolicy::Omit),
    1 if param >= 1 && param <= 64 => Ok(FilterPolicy::FastLocalBloom {
      bits_per_key: param,
    }),
    2 if param >= 1 && param <= 64 => Ok(FilterPolicy::Bf8 {
      fallback_bits_per_key: param,
    }),
    3 if param >= 1 && param <= 8 => Ok(FilterPolicy::Ribbon { result_bits: param }),
    _ => Err(AcmpCorruptKind::InvalidTierTag),
  }
}

pub(crate) fn decode_output_stats(
  raw: Vec<OutputSstStatsWire>,
) -> Result<Vec<OutputSstStatsMeta>, AcmpCorruptKind> {
  let mut out = Vec::with_capacity(raw.len());
  for s in raw {
    if s.sst_id == 0 || s.tombstone_cnt > s.entry_cnt || s.mvcc_tombstone_cnt > s.tombstone_cnt {
      return Err(AcmpCorruptKind::InvalidOutputStats);
    }
    out.push(OutputSstStatsMeta {
      sst_id: SstId(s.sst_id),
      entry_cnt: s.entry_cnt,
      tombstone_cnt: s.tombstone_cnt,
      mvcc_tombstone_cnt: s.mvcc_tombstone_cnt,
    });
  }
  Ok(out)
}

pub(crate) fn decode_jobs(jobs_raw: Vec<JobWire>) -> Result<Vec<CompactionJob>, AcmpCorruptKind> {
  let mut job_li = Vec::with_capacity(jobs_raw.len());
  for j in jobs_raw {
    let id = JobId::new(j.id).ok_or(AcmpCorruptKind::InvalidJobId)?;
    let state =
      CompactionJobState::from_tag(j.state).ok_or(AcmpCorruptKind::InvalidJobState(j.state))?;
    job_li.push(CompactionJob {
      id,
      shard: ShardId::new(j.shard),
      input_sst_li: j.input_sst_li.into_iter().map(SstId).collect(),
      output_sst_li: j.output_sst_li.into_iter().map(SstId).collect(),
      target_level: j.target_level,
      state,
      worker_id: j.worker_id.map(String::into_boxed_str),
      epoch: Epoch(j.epoch),
      manifest_ver: j.manifest_ver,
      published_manifest_ver: j.published_manifest_ver,
      heartbeat_ms: j.heartbeat_ms,
      err_msg: j.err_msg.map(String::into_boxed_str),
    });
  }
  Ok(job_li)
}

pub(crate) fn decode_ext_li(ext_raw: Vec<JobExtWire>) -> Result<Vec<JobExtMeta>, AcmpCorruptKind> {
  let mut out = Vec::with_capacity(ext_raw.len());
  for ext in ext_raw {
    let job_id = JobId::new(ext.job_id).ok_or(AcmpCorruptKind::InvalidJobId)?;
    let key_range = CompactionRange {
      start_key: ext.key_range.start_key,
      end_key: ext.key_range.end_key,
    };
    let tier_spec = match ext.tier_spec {
      None => None,
      Some(t) => {
        let compression = match CodecKind::from_tag(t.compression) {
          Ok(CodecKind::Raw) => CodecKind::Raw,
          Ok(CodecKind::Lz4Fast) => CodecKind::Lz4Fast,
          Ok(CodecKind::MzstdFrame) => CodecKind::MzstdFrame,
          Ok(CodecKind::MzstdSolidSubBlock) | Err(_) => {
            return Err(AcmpCorruptKind::InvalidTierTag);
          }
        };
        Some(JobTierSpec {
          block_size_byte: t.block_size_byte,
          compression,
          filter: filter_policy_from_wire(t.filter, t.filter_param)?,
          range_digest_max_len: t.range_digest_max_len,
          small_sst_omit_filter: t.small_sst_omit_filter,
          key_domain: FilterKeyDomain::from_tag(t.key_domain)
            .map_err(|_| AcmpCorruptKind::InvalidTierTag)?,
        })
      }
    };
    key_range
      .validate_subcompaction_boundary(JobTierSpec::domain(tier_spec))
      .map_err(|_| AcmpCorruptKind::InvalidKeyRange)?;
    let checkpoint = ext.checkpoint.map(|c| SubcompactionCheckpoint {
      resume_after_key: c.resume_after_key,
      flushed_output_sst_li: c.flushed_output_sst_li.into_iter().map(SstId).collect(),
      processed_entry_cnt: c.processed_entry_cnt,
      flushed_byte: c.flushed_byte,
    });
    let input_level_li = ext
      .input_level_li
      .into_iter()
      .map(|entry| (entry.level, SstId(entry.sst_id)))
      .collect();
    out.push(JobExtMeta {
      job_id,
      group_id: ext.group_id,
      part_idx: ext.part_idx,
      part_cnt: ext.part_cnt,
      key_range,
      tier_spec,
      max_output_bytes: ext.max_output_bytes,
      can_drop_tombstones: ext.can_drop_tombstones,
      input_level_li,
      checkpoint,
      mvcc_gc: ext.mvcc_gc.map(|(epoch, ts)| (Epoch(epoch), ts)),
    });
  }
  Ok(out)
}

//! Primary-key scan bounds for `cron_run` range predicates.

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::TableMeta;
use anydb_expr::BinaryOp;
use anydb_spi_rel::ordkey;

fn owned_u64(value: &OwnedDatum) -> Option<u64> {
  match value {
    OwnedDatum::Uint8(v) => Some(*v),
    OwnedDatum::Int8(v) => u64::try_from(*v).ok(),
    OwnedDatum::Uint4(v) => Some(u64::from(*v)),
    OwnedDatum::Int4(v) => u64::try_from(*v).ok(),
    _ => None,
  }
}

fn owned_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int8(v) => Some(*v),
    OwnedDatum::Uint8(v) => i64::try_from(*v).ok(),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Uint4(v) => Some(i64::from(*v)),
    _ => None,
  }
}

const fn empty_bounds() -> (Vec<u8>, Option<Vec<u8>>) {
  (Vec::new(), Some(Vec::new()))
}

/// Computes primary-key scan bounds for `cron_run` equality and range predicates.
pub fn static_cron_run_bounds(
  meta: &TableMeta,
  eq_li: &[(ColId, OwnedDatum)],
  range_li: &[(ColId, BinaryOp, OwnedDatum)],
) -> (Vec<u8>, Option<Vec<u8>>) {
  let Some(job_cid) = meta
    .column_li
    .iter()
    .find(|col| col.name.as_str() == "job_id")
    .map(|col| col.col_id)
  else {
    return (Vec::new(), None);
  };
  let Some(fire_cid) = meta
    .column_li
    .iter()
    .find(|col| col.name.as_str() == "fire_sec")
    .map(|col| col.col_id)
  else {
    return (Vec::new(), None);
  };
  if let Some(job) = eq_li
    .iter()
    .filter(|(cid, _)| *cid == job_cid)
    .find_map(|(_, value)| owned_u64(value))
  {
    let prefix = ordkey::encode_u64_arr(job).to_vec();
    let prefix_stop = ordkey::prefix_end(&prefix);
    if let Some((_, op, value)) = range_li.iter().find(|(cid, ..)| *cid == fire_cid) {
      let Some(fire) = owned_i64(value) else {
        return (prefix, prefix_stop);
      };
      let start = match op {
        BinaryOp::Gt => match fire.checked_add(1) {
          Some(next) => {
            let mut key = prefix.clone();
            key.extend_from_slice(&ordkey::encode_i64_arr(next));
            key
          }
          None => return empty_bounds(),
        },
        BinaryOp::Ge => {
          let mut key = prefix.clone();
          key.extend_from_slice(&ordkey::encode_i64_arr(fire));
          key
        }
        BinaryOp::Lt => {
          let mut end = prefix.clone();
          end.extend_from_slice(&ordkey::encode_i64_arr(fire));
          return (prefix, Some(end));
        }
        BinaryOp::Le => {
          let end = fire.checked_add(1).map(|next| {
            let mut key = prefix.clone();
            key.extend_from_slice(&ordkey::encode_i64_arr(next));
            key
          });
          return (prefix, end.or(prefix_stop));
        }
        BinaryOp::Eq => {
          let mut start = prefix.clone();
          start.extend_from_slice(&ordkey::encode_i64_arr(fire));
          let end = fire.checked_add(1).map(|next| {
            let mut key = prefix;
            key.extend_from_slice(&ordkey::encode_i64_arr(next));
            key
          });
          return (start, end.or(prefix_stop));
        }
        _ => prefix.clone(),
      };
      return (start, prefix_stop);
    }
    if let Some(fire) = eq_li
      .iter()
      .filter(|(cid, _)| *cid == fire_cid)
      .find_map(|(_, value)| owned_i64(value))
    {
      let mut start = prefix.clone();
      start.extend_from_slice(&ordkey::encode_i64_arr(fire));
      let end = fire.checked_add(1).map(|next| {
        let mut key = prefix;
        key.extend_from_slice(&ordkey::encode_i64_arr(next));
        key
      });
      return (start, end.or(prefix_stop));
    }
    return (prefix, prefix_stop);
  }
  if let Some((_, op, value)) = range_li.iter().find(|(cid, ..)| *cid == job_cid) {
    let Some(job) = owned_u64(value) else {
      return (Vec::new(), None);
    };
    return match op {
      BinaryOp::Gt => match job.checked_add(1) {
        Some(next) => (ordkey::encode_u64_arr(next).to_vec(), None),
        None => empty_bounds(),
      },
      BinaryOp::Ge => (ordkey::encode_u64_arr(job).to_vec(), None),
      BinaryOp::Lt => (Vec::new(), Some(ordkey::encode_u64_arr(job).to_vec())),
      BinaryOp::Le => match job.checked_add(1) {
        Some(next) => (Vec::new(), Some(ordkey::encode_u64_arr(next).to_vec())),
        None => (Vec::new(), None),
      },
      _ => (Vec::new(), None),
    };
  }
  (Vec::new(), None)
}

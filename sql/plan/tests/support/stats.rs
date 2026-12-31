use core::result::Result as CoreResult;
use std::error::Error;

use anydb_base::Datum;
use anydb_plan::stats::{AnalyzeColumnResp, frequency_key, try_encode_sample};
use anydb_spi_type::SqlType;

type ColStatSeed<'a> = (i64, u64, u64, u64, &'a [(&'a str, u64)]);

pub fn encode_table(
  phys_id: i64,
  row_cnt: u64,
  col_li: &[ColStatSeed<'_>],
) -> CoreResult<Vec<u8>, Box<dyn Error>> {
  let mut cols = Vec::with_capacity(col_li.len());
  for &(column_id, row_cnt, null_cnt, ndv, mcv) in col_li {
    let mut mcv_li = Vec::with_capacity(mcv.len());
    for &(text, count) in mcv {
      let key = frequency_key(Datum::Text(text), SqlType::Text)?;
      mcv_li.push((key.into_vec(), count));
    }
    cols.push(AnalyzeColumnResp {
      column_id,
      row_cnt,
      null_cnt,
      ndv,
      histogram: None,
      sketch: None,
      distribution: Default::default(),
      mcv_li,
    });
  }
  Ok(try_encode_sample(phys_id, row_cnt, &cols)?)
}

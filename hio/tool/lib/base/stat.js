// Numeric reducers shared by the benchmark tools.

/** Median of a non-empty list; an even count averages the two middle items. */
export const median = (li) => {
  const sorted = [...li].sort((a, b) => a - b),
    mid = sorted.length >> 1
  return sorted.length % 2 === 1
    ? sorted[mid]
    : (sorted[mid - 1] + sorted[mid]) / 2
}

// Timed batches and tail probes in hio_bench::measure_inner.
const SAMPLE_CNT = 15,
  LAT_SAMPLE_CNT = 128

// Count the warm-up, calibration, every sample set and the tail probes.
// Older reports only expose the last calibration batch. A batched row's
// throughput ratio gives its units per operation across all workers.
export const unitEst = (row) => {
  const batch = (row.unit_li ?? []).find(([key]) => key === 'batch')?.[1],
    per_op =
      row.work === 'op'
        ? 1
        : batch > 0
          ? batch
          : row.thr_s > 0
            ? row.thr_s / row.ops_s
            : 0,
    set_cnt = 1 + (row.retry_cnt ?? 0),
    op_cnt =
      set_cnt * SAMPLE_CNT * row.iter +
      (row.cal_iter ?? row.iter) +
      LAT_SAMPLE_CNT * row.lat_iter +
      1
  return { per_op, op_cnt, unit: per_op * op_cnt, set_cnt }
}

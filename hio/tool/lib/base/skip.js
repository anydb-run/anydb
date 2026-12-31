// Skip selection for the interleaved A/B report.

/**
 * Returns `[base, cur]` when either side of a measured pair skipped, or
 * `undefined` when every run of both sides produced numbers.
 *
 * Any round can skip, not only the first: an inflated sample span or a row the
 * tool cannot normalise marks that run with `skipped: true` and no numeric
 * fields, so the median reducer would report `NaN` if the list reached it.
 */
export const pairSkip = (base_li, cur_li) => {
  const base_skip = base_li.find((run) => run.skipped === true),
    cur_skip = cur_li.find((run) => run.skipped === true)
  if (base_skip === undefined && cur_skip === undefined) return undefined
  return [base_skip ?? base_li[0], cur_skip ?? cur_li[0]]
}
